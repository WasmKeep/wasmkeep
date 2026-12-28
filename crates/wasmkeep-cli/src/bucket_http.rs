//! Prefer quick answers on the cluster bucket (ADR 0061). One stock
//! object_store transport per HTTP/1 lane. The store still owns every retry.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};
use std::time::Duration;

use hyper::body::{Body, Frame, SizeHint};
use hyper_util::client::legacy::connect::HttpInfo;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpResponseBody, HttpService,
    ReqwestConnector,
};
use object_store::{ClientConfigKey as Key, ClientOptions};
use tokio::time::Instant;
use wasmkeep_server::{metrics, settle};

#[cfg(test)]
mod tests;

// A command. One client is about 80 KiB, and takes a millisecond to build.
const LANES: usize = 8;
// A node, which watches its attempts. Only as many sockets open as are busy at once.
const NODE_LANES: usize = 32;
const SMALL: usize = 64 * 1024;
const WINDOW: usize = 5;
const FRESH: Duration = Duration::from_secs(30);
const PAUSE: Duration = Duration::from_secs(30);
const FLOOR: Duration = Duration::from_millis(100);

#[derive(Debug)]
pub(crate) struct Connector {
    prefer_fast: bool,
    attempts: Option<Arc<settle::Settle>>,
}

impl Connector {
    pub(crate) fn new(attempts: Option<Arc<settle::Settle>>) -> Self {
        Self {
            prefer_fast: std::env::var("WASMKEEP_BUCKET_PREFER_FAST").as_deref() != Ok("0"),
            attempts,
        }
    }

    // These store builders differ only in retry and delete policy. With
    // static credentials there are no separate metadata endpoint options.
    pub(crate) fn for_stores(self, builder: AmazonS3Builder) -> AmazonS3Builder {
        if self.prefer_fast
            && builder
                .get_config_value(&AmazonS3ConfigKey::AccessKeyId)
                .is_some()
        {
            builder.with_http_connector(Shared(self, Mutex::new(None)))
        } else {
            builder.with_http_connector(self)
        }
    }

    // The kit never reads the process's bucket settings.
    pub(crate) fn kit(attempts: Arc<settle::Settle>) -> Self {
        Self {
            prefer_fast: true,
            attempts: Some(attempts),
        }
    }
}

#[derive(Debug)]
struct Shared(Connector, Mutex<Option<HttpClient>>);

impl HttpConnector for Shared {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let mut cached = self.1.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(client) = cached.as_ref() {
            return Ok(client.clone());
        }
        let client = self.0.connect(options)?;
        *cached = Some(client.clone());
        Ok(client)
    }
}

impl HttpConnector for Connector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let get = |key| options.get_config_value(&key);
        let duration = |key| get(key).and_then(|s| humantime::parse_duration(&s).ok());
        let max_idle = get(Key::PoolMaxIdlePerHost).map(|s| s.parse::<usize>().unwrap_or(0));
        // Leave room for the shared client under an explicit idle limit.
        let most = if self.attempts.is_some() {
            NODE_LANES
        } else {
            LANES
        };
        let lanes = max_idle.map_or(most, |n| most.min(n.saturating_sub(1)));
        // Keep multiplexing if HTTP/2 can be negotiated. Pass invalid settings
        // through to the stock connector too, so it reports the usual error.
        let enabled = |key| {
            get(key).is_some_and(|s| {
                matches!(
                    s.to_ascii_lowercase().as_str(),
                    "true" | "1" | "yes" | "y" | "on"
                )
            })
        };
        let http1 = enabled(Key::Http1Only) && !enabled(Key::Http2Only);
        let client = if self.prefer_fast && http1 && lanes >= 2 {
            let idle = duration(Key::PoolIdleTimeout).unwrap_or(Duration::from_secs(90));
            let connector = ReqwestConnector::default();
            let overflow_idle = max_idle.map(|n| n - lanes);
            let overflow = match overflow_idle {
                Some(n) => connector.connect(&options.clone().with_pool_max_idle_per_host(n))?,
                None => connector.connect(options)?,
            };
            // Building the TLS verifier can take milliseconds. Do this before
            // the first request. No sockets are opened here.
            let options = options.clone().with_pool_max_idle_per_host(1);
            let lanes = (0..lanes)
                .map(|_| {
                    Ok(Lane {
                        client: Some(connector.connect(&options)?),
                        ..Lane::default()
                    })
                })
                .collect::<object_store::Result<_>>()?;
            let pool = Arc::new(Pool {
                state: Mutex::new(State {
                    lanes,
                    retired: None,
                }),
                idle,
                options: Arc::new(options),
                overflow: Mutex::new(Overflow::default()),
                overflow_idle: overflow_idle.unwrap_or(usize::MAX),
            });
            metrics::watch_bucket_pool(pool.clone());
            HttpClient::new(Transport { pool, overflow })
        } else {
            HttpClient::new(Stock(ReqwestConnector::default().connect(options)?))
        };
        Ok(match &self.attempts {
            Some(attempts) => settle::observe(client, Arc::clone(attempts)),
            None => client,
        })
    }
}

#[derive(Debug)]
struct Stock(HttpClient);

#[async_trait::async_trait]
impl HttpService for Stock {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let start = Instant::now();
        let response = self.0.execute(request).await?;
        metrics::bucket_first_byte(start.elapsed());
        Ok(response)
    }
}

#[derive(Default, Debug)]
struct History {
    samples: [Duration; WINDOW],
    count: usize,
    previous: Option<Instant>,
    last: Option<Instant>,
}

impl History {
    fn record(&mut self, time: Duration, now: Instant) {
        self.samples.rotate_right(1);
        self.samples[0] = time;
        self.count = (self.count + 1).min(WINDOW);
        self.previous = self.last.replace(now);
    }

    fn median(&self) -> Duration {
        let mut samples = self.samples;
        samples[..self.count].sort_unstable();
        samples[self.count / 2]
    }

    fn slower_than(&self, peer: &Self) -> bool {
        // If the whole bucket just slowed down, old answers can make
        // an unused connection look fast. Require a concurrent comparison.
        if peer.last <= self.previous
            || peer.count < WINDOW
            || peer.samples.iter().any(|&s| s >= FLOOR)
        {
            return false;
        }
        let threshold = FLOOR.max(peer.median() * 3);
        self.count == WINDOW
            && self.samples[0] >= threshold
            && self.samples.iter().filter(|&&s| s >= threshold).count() >= 4
    }
}

type Socket = (SocketAddr, SocketAddr);

#[derive(Default, Debug)]
struct Lane {
    // A request takes the client until the response ends. A retired lane
    // has no client until its replacement is ready.
    client: Option<HttpClient>,
    socket: Option<Socket>,
    idle_since: Option<Instant>,
    history: History,
}

impl Lane {
    fn expired(&self, now: Instant, idle: Duration) -> bool {
        self.idle_since
            .is_some_and(|at| now.duration_since(at) >= idle)
    }

    fn forget(&mut self) {
        self.socket = None;
        self.history = History::default();
    }
}

#[derive(Debug)]
struct State {
    lanes: Vec<Lane>,
    retired: Option<Instant>,
}

impl State {
    fn refresh(&mut self, now: Instant, idle: Duration) {
        for lane in &mut self.lanes {
            if lane.expired(now, idle) {
                lane.forget();
            }
            if lane
                .history
                .last
                .is_some_and(|at| now.duration_since(at) >= FRESH)
            {
                lane.history = History::default();
            }
        }
    }

    fn take(&mut self) -> Option<(usize, HttpClient)> {
        // A warm, measured socket before an unmeasured one. A busy socket
        // never participates, even if it was the quickest one.
        let (index, lane) = self
            .lanes
            .iter_mut()
            .enumerate()
            .filter(|(_, l)| l.client.is_some())
            .min_by_key(|(_, l)| (l.socket.is_none(), l.history.count == 0, l.history.median()))?;
        lane.idle_since = None;
        Some((index, lane.client.take()?))
    }

    fn retire_slow(&mut self, now: Instant) -> Option<usize> {
        if self
            .retired
            .is_some_and(|at| now.duration_since(at) < PAUSE)
        {
            return None;
        }
        let candidate = self
            .lanes
            .iter()
            .enumerate()
            .filter(|(_, l)| {
                l.client.is_some() && l.history.count == WINDOW && l.history.samples[0] >= FLOOR
            })
            .filter(|(_, l)| {
                self.lanes
                    .iter()
                    .any(|peer| l.history.slower_than(&peer.history))
            })
            .max_by_key(|(_, l)| l.history.median());
        let (index, _) = candidate?;
        self.lanes[index] = Lane::default();
        self.retired = Some(now);
        metrics::bucket_slow_closed();
        Some(index)
    }
}

// HttpInfo first becomes visible at the response headers. Keep an idle
// timestamp after the body ends. Prune even when nobody scrapes the gauge.
#[derive(Default)]
struct Overflow {
    sockets: HashMap<Socket, Option<Instant>>,
    swept: Option<Instant>,
}

impl Overflow {
    fn answered(&mut self, socket: Socket, now: Instant, idle: Duration) {
        if self.swept.is_none_or(|at| now.duration_since(at) >= idle) {
            self.sockets
                .retain(|_, end| end.is_none_or(|at| now.duration_since(at) < idle));
            self.swept = Some(now);
        }
        self.sockets.insert(socket, None);
    }
}

struct Pool {
    state: Mutex<State>,
    idle: Duration,
    options: Arc<ClientOptions>,
    overflow: Mutex<Overflow>,
    overflow_idle: usize,
}

// ClientOptions may include credentials for a proxy.
impl std::fmt::Debug for Pool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pool").finish_non_exhaustive()
    }
}

impl Pool {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn overflow(&self) -> MutexGuard<'_, Overflow> {
        self.overflow.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn take(&self) -> Option<(usize, HttpClient)> {
        let mut state = self.lock();
        state.refresh(Instant::now(), self.idle);
        state.take()
    }

    fn replace(self: &Arc<Self>, index: usize) {
        // The lane stays unavailable during a rebuild. Overflow works even
        // if the runtime is shutting down or a new client cannot be built.
        let pool = Arc::downgrade(self);
        let options = self.options.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn_blocking(
                move || match ReqwestConnector::default().connect(&options) {
                    Ok(client) => {
                        if let Some(pool) = pool.upgrade() {
                            pool.lock().lanes[index].client = Some(client);
                        }
                    }
                    Err(_) => tracing::warn!("could not replace a bucket connection"),
                },
            );
        }
    }
}

impl metrics::BucketPool for Pool {
    fn open_connections(&self) -> usize {
        let now = Instant::now();
        let lanes = self
            .lock()
            .lanes
            .iter()
            .filter(|l| l.socket.is_some() && !l.expired(now, self.idle))
            .count();
        let mut busy = 0;
        let mut idle = 0;
        for end in self.overflow().sockets.values() {
            match end {
                None => busy += 1,
                Some(at) if now.duration_since(*at) < self.idle => idle += 1,
                Some(_) => {}
            }
        }
        lanes + busy + idle.min(self.overflow_idle)
    }
}

#[derive(Debug)]
struct Transport {
    pool: Arc<Pool>,
    overflow: HttpClient,
}

/// Release on EOF, error or cancellation. An overflow socket is known only
/// once its headers arrive.
struct Checkout {
    pool: Arc<Pool>,
    lane: Option<(usize, HttpClient)>,
    overflow: Option<Socket>,
    complete: bool,
}

impl Drop for Checkout {
    fn drop(&mut self) {
        let now = Instant::now();
        let Some((index, client)) = self.lane.take() else {
            if let Some(socket) = self.overflow {
                let mut overflow = self.pool.overflow();
                if self.complete {
                    overflow.sockets.insert(socket, Some(now));
                } else {
                    overflow.sockets.remove(&socket);
                }
            }
            return;
        };
        let mut state = self.pool.lock();
        let lane = &mut state.lanes[index];
        lane.client = Some(client);
        lane.idle_since = Some(now);
        if !self.complete {
            lane.forget();
        }
        state.refresh(now, self.pool.idle);
        if let Some(index) = state.retire_slow(now) {
            drop(state);
            self.pool.replace(index);
        }
    }
}

fn large(request: &HttpRequest) -> bool {
    let uri = request.uri();
    request.body().content_length() > SMALL
        || request
            .headers()
            .get(hyper::header::RANGE)
            .and_then(|h| h.to_str().ok())
            .and_then(|h| h.strip_prefix("bytes="))
            .and_then(|range| range.split_once('-'))
            .is_some_and(
                |(start, end)| match (start.parse::<u64>(), end.parse::<u64>()) {
                    (Ok(start), Ok(end)) => end.saturating_sub(start) >= SMALL as u64,
                    (_, Ok(suffix)) if start.is_empty() => suffix > SMALL as u64,
                    _ => false,
                },
            )
        || uri
            .query()
            .is_some_and(|q| q.split('&').any(|p| p.starts_with("partNumber=")))
        || uri
            .path()
            .rsplit_once('/')
            .is_some_and(|(parent, name)| parent.ends_with("/snapshot") && name.ends_with(".ltx"))
}

#[async_trait::async_trait]
impl HttpService for Transport {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let mut lease = Checkout {
            pool: self.pool.clone(),
            lane: if large(&request) {
                None
            } else {
                self.pool.take()
            },
            overflow: None,
            complete: false,
        };
        let client = lease
            .lane
            .as_ref()
            .map_or(&self.overflow, |(_, client)| client);
        let start = Instant::now();
        let response = client.execute(request).await?;
        let now = Instant::now();
        let elapsed = now.duration_since(start);
        metrics::bucket_first_byte(elapsed);
        let socket = response
            .extensions()
            .get::<HttpInfo>()
            .map(|i| (i.local_addr(), i.remote_addr()));
        let closing = response
            .headers()
            .get_all(hyper::header::CONNECTION)
            .iter()
            .any(|v| {
                v.to_str()
                    .is_ok_and(|v| v.split(',').any(|t| t.trim().eq_ignore_ascii_case("close")))
            });
        if let Some((index, _)) = lease.lane {
            let mut state = self.pool.lock();
            let lane = &mut state.lanes[index];
            if socket != lane.socket || closing {
                lane.forget();
            }
            if !closing {
                lane.socket = socket;
                if socket.is_some()
                    && response
                        .body()
                        .size_hint()
                        .upper()
                        .is_some_and(|n| n <= SMALL as u64)
                {
                    lane.history.record(elapsed, now);
                }
            }
        } else if let Some(socket) = socket {
            if closing {
                self.pool.overflow().sockets.remove(&socket);
            } else {
                self.pool.overflow().answered(socket, now, self.pool.idle);
                lease.overflow = Some(socket);
            }
        }
        if response.body().is_end_stream() {
            lease.complete = true;
            return Ok(response);
        }
        Ok(response.map(|body| {
            HttpResponseBody::new(Reading {
                body,
                lease: Some(lease),
            })
        }))
    }
}

struct Reading {
    body: HttpResponseBody,
    lease: Option<Checkout>,
}

impl Body for Reading {
    type Data = bytes::Bytes;
    type Error = HttpError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, HttpError>>> {
        if self.lease.is_none() {
            return Poll::Ready(None);
        }
        let frame = std::task::ready!(Pin::new(&mut self.body).poll_frame(cx));
        let failed = matches!(frame, Some(Err(_)));
        if (frame.is_none() || failed || self.body.is_end_stream())
            && let Some(mut lease) = self.lease.take()
        {
            lease.complete = !failed;
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.lease.is_none() || self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}
