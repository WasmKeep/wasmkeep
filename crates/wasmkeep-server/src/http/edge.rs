//! The ports that take clients from the internet itself, where no proxy is in front
//! ([`Edge`]): HTTPS, and plain HTTP that sends them on to it. They are for clients alone:
//! other nodes come by the cluster port.

use std::collections::HashMap;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::{Duration, Instant};

use hyper::header::{HeaderName, HeaderValue};
use hyper::{HeaderMap, Method, Request, Response, StatusCode};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use wasmtime_wasi_http::p2::body::HyperOutgoingBody;

use super::{Arrival, ServeLimits, Served, serve_connection, stall, text_response};
use crate::https::{Answer, Certificates};

/// The ports for clients that come from the internet, beside the plain one.
#[derive(Debug, Default)]
pub struct Edge {
    /// HTTPS, with the certificates it shows.
    pub https: Option<(TcpSocket, Arc<Certificates>)>,
    /// Plain HTTP, which sends clients on to HTTPS. Not without it.
    pub http: Option<HttpPort>,
}

/// The port that sends clients on to HTTPS.
#[derive(Debug)]
pub struct HttpPort {
    /// Bound, not yet listening.
    pub socket: TcpSocket,
    /// The folder a certificate authority's challenges are answered from (certbot's
    /// `--webroot`): the files below its `.well-known/acme-challenge/`.
    pub acme_webroot: Option<PathBuf>,
    /// The port that clients reach HTTPS at, where that is not the one it listens on: behind
    /// an address that maps ports.
    pub https_port: Option<u16>,
}

/// Where a certificate authority asks for its challenges (RFC 8555, section 8.3).
const CHALLENGES: &str = "/.well-known/acme-challenge/";

/// What the port for plain HTTP answers.
pub(crate) struct ToHttps {
    certificates: Arc<Certificates>,
    /// The HTTPS port, as clients reach it.
    port: u16,
    webroot: Option<PathBuf>,
}

impl ToHttps {
    /// The answer to `req`, if it is not one for the process itself (its health).
    pub(super) async fn answer<B>(
        &self,
        req: &Request<B>,
        from: IpAddr,
    ) -> Option<Response<HyperOutgoingBody>> {
        let path = req.uri().path();
        if matches!(path, super::HEALTH_PATH | super::READY_PATH) {
            return None;
        }
        let challenge = match path.strip_prefix(CHALLENGES) {
            Some(token) => self.challenge(req, token, from).await,
            None => None,
        };
        let mut response = challenge.unwrap_or_else(|| self.sent_on(req));
        let close = HeaderValue::from_static("close");
        response
            .headers_mut()
            .insert(hyper::header::CONNECTION, close);
        Some(response)
    }

    /// The answer to a certificate authority that asks for `token`: of a certificate that is
    /// ordered here, else from the folder. `None`: neither is set up for this name.
    async fn challenge<B>(
        &self,
        req: &Request<B>,
        token: &str,
        from: IpAddr,
    ) -> Option<Response<HyperOutgoingBody>> {
        let read = matches!(*req.method(), Method::GET | Method::HEAD);
        let ordered = match super::apps::authority(req) {
            Ok(host) if read => self.certificates.answer(&host, token, client(from)).await,
            _ => None,
        };
        if let Some(Answer::Text(text)) = &ordered {
            return Some(text_response(StatusCode::OK, text));
        }
        if let Some(webroot) = &self.webroot
            && let Some(text) = in_folder(webroot.clone(), token.to_owned()).await
        {
            return Some(text_response(StatusCode::OK, &text));
        }
        match ordered {
            Some(Answer::Later) => Some(later("the answer could not be read\n")),
            None if self.webroot.is_none() => None,
            _ => Some(text_response(StatusCode::NOT_FOUND, "no such challenge\n")),
        }
    }

    /// The same request at the HTTPS port: for a host that a certificate is for, so that
    /// nobody is sent to a page that says it is not safe.
    fn sent_on<B>(&self, req: &Request<B>) -> Response<HyperOutgoingBody> {
        let host = match super::apps::authority(req) {
            Ok(host) => host,
            Err(status) => return text_response(status, NO_HOST),
        };
        if self.certificates.waits(&host) {
            // The port it would be sent to cannot answer for this name yet.
            return later("this name has no certificate yet: it is being ordered\n");
        }
        if !self.certificates.covers(&host) {
            return not_ours();
        }
        let port = match self.port {
            443 => String::new(),
            port => format!(":{port}"),
        };
        let path = req.uri().path_and_query().map_or("/", |p| p.as_str());
        let path = if path.starts_with('/') { path } else { "/" };
        let to = HeaderValue::from_str(&format!("https://{host}{port}{path}"));
        let mut response = text_response(StatusCode::PERMANENT_REDIRECT, "");
        match to {
            Ok(to) => {
                response.headers_mut().insert(hyper::header::LOCATION, to);
                response
            }
            Err(_) => text_response(StatusCode::BAD_REQUEST, "bad path\n"),
        }
    }
}

/// The text of the challenge `token` under `webroot`: of a small file of that very name,
/// not a link.
async fn in_folder(webroot: PathBuf, token: String) -> Option<String> {
    let named = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_');
    if token.is_empty() || token.len() > 128 || !token.bytes().all(named) {
        return None;
    }
    let read = move || {
        use std::io::Read as _;
        let path = webroot.join(&CHALLENGES[1..]).join(token);
        let file = open_plainly(&path).ok()?;
        if !file.metadata().ok()?.is_file() {
            return None;
        }
        let mut text = String::new();
        file.take(4096).read_to_string(&mut text).ok()?;
        Some(text)
    };
    tokio::task::spawn_blocking(read).await.ok().flatten()
}

/// Opens the file of this very name: not where a link leads, and without a wait for the
/// other end of a pipe.
fn open_plainly(path: &Path) -> std::io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use rustix::fs::OFlags;
        use std::os::unix::fs::OpenOptionsExt as _;
        let flags = OFlags::NOFOLLOW | OFlags::NONBLOCK;
        options.custom_flags(flags.bits() as i32);
    }
    options.open(path)
}

/// Time a client has to complete its handshake.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// Handshakes that one client address may have under way: from its first message, for which
/// the node signs, to its last. Its next ones wait. More than a browser opens at once.
const HANDSHAKES: usize = 16;
/// How often a refused address is told in the log, at most.
const TELL_EVERY: Duration = Duration::from_secs(60);

/// The connections of each client address, of which none may hold more than its share.
#[derive(Debug)]
pub(super) struct Addresses {
    /// 0: no limit.
    most: usize,
    held: Mutex<HashMap<IpAddr, Held>>,
    /// When a refusal was told last, and the refusals since.
    told: Mutex<(Option<Instant>, u64)>,
}

/// What one address holds.
#[derive(Debug)]
struct Held {
    connections: usize,
    /// Its handshakes under way ([`HANDSHAKES`]).
    handshakes: Arc<Semaphore>,
}

/// A connection's place in its address's share, held while it takes requests. A WebSocket
/// gives it back at its upgrade, as it does its place on the port: the limits on sockets
/// count it from there.
#[derive(Debug)]
struct Place {
    of: Arc<Addresses>,
    address: IpAddr,
    handshakes: Arc<Semaphore>,
}

/// What counts as one client: an IPv4 address, or an IPv6 network of 64 bits.
fn client(address: IpAddr) -> IpAddr {
    match address.to_canonical() {
        IpAddr::V6(v6) => IpAddr::V6((u128::from(v6) >> 64 << 64).into()),
        v4 => v4,
    }
}

impl Addresses {
    pub(super) fn new(most: usize) -> Self {
        Self {
            most,
            held: Mutex::default(),
            told: Mutex::default(),
        }
    }

    fn take(self: &Arc<Self>, address: IpAddr) -> Option<Place> {
        let address = client(address);
        let mut held = self.held.lock().unwrap_or_else(|p| p.into_inner());
        let of_it = held.entry(address).or_insert_with(|| Held {
            connections: 0,
            handshakes: Arc::new(Semaphore::new(HANDSHAKES)),
        });
        if self.most != 0 && of_it.connections >= self.most {
            return None;
        }
        of_it.connections += 1;
        Some(Place {
            of: Arc::clone(self),
            address,
            handshakes: Arc::clone(&of_it.handshakes),
        })
    }

    /// Tells a refusal, and how many there were since the last that was told.
    fn tell(&self, address: IpAddr) {
        let mut told = self.told.lock().unwrap_or_else(|p| p.into_inner());
        if told.0.is_some_and(|at| at.elapsed() < TELL_EVERY) {
            told.1 += 1;
            return;
        }
        let unsaid = std::mem::take(&mut told.1);
        told.0 = Some(Instant::now());
        crate::traces::warn!(
            address = %client(address),
            limit = self.most,
            also_refused = unsaid,
            "a client address has as many connections as one may hold; more are closed \
             (--max-connections-per-address)"
        );
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut held = self.of.held.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(of_it) = held.get_mut(&self.address) {
            of_it.connections -= 1;
            if of_it.connections == 0 {
                held.remove(&self.address);
            }
        }
    }
}

/// The answer to a request over HTTPS that is for no host here: one that names none or two,
/// or a host that no certificate is for. The health of the process is asked by any name.
pub(super) fn wrong_host<B>(
    certificates: &Certificates,
    req: &Request<B>,
) -> Option<Response<HyperOutgoingBody>> {
    if matches!(req.uri().path(), super::HEALTH_PATH | super::READY_PATH) {
        return None;
    }
    let mut response = match super::apps::authority(req) {
        Ok(host) if certificates.covers(&host) => return None,
        Ok(_) => not_ours(),
        Err(status) => text_response(status, NO_HOST),
    };
    let close = HeaderValue::from_static("close");
    let headers = response.headers_mut();
    headers.insert(hyper::header::CONNECTION, close);
    Some(response)
}

const NO_HOST: &str = "a request needs its Host, once\n";

/// Seconds after which a client may try again that was told [`later`].
const LATER: &str = "10";

fn later(text: &str) -> Response<HyperOutgoingBody> {
    let mut response = text_response(StatusCode::SERVICE_UNAVAILABLE, text);
    let after = HeaderValue::from_static(LATER);
    let headers = response.headers_mut();
    headers.insert(hyper::header::RETRY_AFTER, after);
    response
}

fn not_ours() -> Response<HyperOutgoingBody> {
    let text = "no certificate here is for this host\n";
    text_response(StatusCode::MISDIRECTED_REQUEST, text)
}

/// Header fields that [`say_where_from`] adds, and their bytes at most: the owner of an
/// actor takes a request that came over HTTPS elsewhere with that much more.
pub(super) const SAID_HEADERS: usize = 3;
pub(super) const SAID_BYTES: usize = 512;

/// Says for a client on the HTTPS port what a proxy would say of it, in the headers that
/// every SDK and most frameworks read, and drops what it says itself: its address, the host
/// that it asked for, and that it came over HTTPS. A hop to another node carries them on.
pub(super) fn say_where_from(headers: &mut HeaderMap, address: IpAddr) {
    let said = |n: &&HeaderName| {
        // As the many libraries read it that take `_` and `-` for the same.
        let n = n.as_str().replace('_', "-");
        n.starts_with("x-forwarded") || matches!(n.as_str(), "forwarded" | "x-real-ip")
    };
    let said: Vec<_> = headers.keys().filter(said).cloned().collect();
    for name in said {
        headers.remove(name);
    }
    let mut hosts = headers.get_all(hyper::header::HOST).iter();
    if let (Some(host), None) = (hosts.next().cloned(), hosts.next())
        // The longest name there is, and a port.
        && host.len() <= 260
    {
        headers.insert("x-forwarded-host", host);
    }
    if let Ok(address) = HeaderValue::from_str(&address.to_canonical().to_string()) {
        headers.insert("x-forwarded-for", address);
    }
    headers.insert("x-forwarded-proto", HeaderValue::from_static("https"));
}

/// Takes connections from `listener` and gives each, with its place among `slots`, to
/// `serve`. Never returns.
pub(super) async fn accept_on(
    listener: &TcpListener,
    slots: &Slots,
    connections: &mut JoinSet<()>,
    mut serve: impl FnMut(&mut JoinSet<()>, TcpStream, SocketAddr, Slot),
) {
    let mut accept_errors = 0u32;
    loop {
        // Reap finished connection tasks so the set does not grow.
        while connections.try_join_next().is_some() {}
        let (stream, peer, slot) = match slots.accept(listener).await {
            Ok(conn) => conn,
            Err(e) => {
                // Per-connection accept errors (e.g. EMFILE) must not
                // kill the server, nor spin it: back off, and log the
                // first of a run and then every hundredth.
                if accept_errors.is_multiple_of(100) {
                    crate::traces::warn!(error = %e, "accept failed");
                }
                accept_errors = accept_errors.saturating_add(1);
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        accept_errors = 0;
        // Responses are streamed in several writes (headers, chunks, the
        // final chunk); Nagle would hold the last one back for an ACK.
        if let Err(e) = stream.set_nodelay(true) {
            tracing::debug!(%peer, error = %e, "set_nodelay failed");
        }
        serve(connections, stream, peer, slot);
    }
}

/// The places on the edge ports, of `most` that the node has: the plain port keeps some for
/// whoever looks after the node, however many strangers there are.
pub(super) fn places(most: usize) -> usize {
    most - (most / 10).clamp(1, 256).min(most.saturating_sub(1))
}

/// The listeners are polled by one task (`join!` in serve_served). Only
/// that task takes places, so capacity cannot fall between the check and
/// a successful poll_accept. Connection tasks only give places back.
pub(super) struct Places {
    free: AtomicUsize,
    listener: futures_util::task::AtomicWaker,
}

impl Places {
    pub(super) fn new(n: usize) -> Arc<Self> {
        Arc::new(Self {
            free: n.into(),
            listener: futures_util::task::AtomicWaker::new(),
        })
    }

    fn available(&self, cx: &std::task::Context<'_>) -> bool {
        if self.free.load(Ordering::Acquire) != 0 {
            return true;
        }
        self.listener.register(cx.waker());
        self.free.load(Ordering::Acquire) != 0
    }

    fn take(self: &Arc<Self>) -> Permit {
        self.free.fetch_sub(1, Ordering::Relaxed);
        Permit(Arc::clone(self))
    }
}

pub(super) struct Permit(Arc<Places>);

impl Drop for Permit {
    fn drop(&mut self) {
        if self.0.free.fetch_add(1, Ordering::Release) == 0 {
            self.0.listener.wake();
        }
    }
}

pub(super) struct Slots {
    pub(super) all: Arc<Places>,
    pub(super) edge: Option<Arc<Places>>,
}

pub(super) type Slot = (Permit, Option<Permit>);

impl Slots {
    async fn accept(
        &self,
        listener: &TcpListener,
    ) -> std::io::Result<(TcpStream, SocketAddr, Slot)> {
        std::future::poll_fn(|cx| {
            // Check on every poll. While full, leave clients in the
            // backlog. While idle, leave every place for another port.
            if !self.all.available(cx) || self.edge.as_ref().is_some_and(|e| !e.available(cx)) {
                return Poll::Pending;
            }
            listener.poll_accept(cx).map_ok(|(stream, peer)| {
                (
                    stream,
                    peer,
                    (self.all.take(), self.edge.as_ref().map(Places::take)),
                )
            })
        })
        .await
    }
}

/// Runs `handshake`, of which each step waits for one of `turns`: the signatures of a flood
/// take that part of the node's threads and no more, and actors, leases and timers have the
/// rest. A turn lasts as long as the step computes, never as long as a client takes.
async fn in_turns<F: Future>(turns: &Semaphore, handshake: F) -> F::Output {
    let mut handshake = std::pin::pin!(handshake);
    loop {
        let turn = turns.acquire().await;
        let step = std::future::poll_fn(|cx| Poll::Ready(handshake.as_mut().poll(cx))).await;
        drop(turn);
        if let Poll::Ready(output) = step {
            return output;
        }
        // Until what the handshake waits for wakes this task.
        let mut woken = false;
        std::future::poll_fn(|_| {
            if std::mem::replace(&mut woken, true) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }
}

/// The HTTPS port, listening.
pub(super) struct Https {
    pub(super) listener: TcpListener,
    tls: Arc<rustls::ServerConfig>,
    certificates: Arc<Certificates>,
    addresses: Arc<Addresses>,
    /// [`in_turns`].
    turns: Arc<Semaphore>,
}

impl Https {
    pub(super) fn new(
        listener: TcpListener,
        certificates: &Arc<Certificates>,
        addresses: Arc<Addresses>,
    ) -> Result<Self, String> {
        Ok(Self {
            listener,
            tls: certificates.server_config()?,
            certificates: Arc::clone(certificates),
            addresses,
            turns: Arc::new(Semaphore::new(
                std::thread::available_parallelism().map_or(1, |n| (n.get() / 4).max(1)),
            )),
        })
    }

    /// Takes clients. Never returns.
    pub(super) async fn serve(
        &self,
        slots: &Slots,
        connections: &mut JoinSet<()>,
        app: &Served,
        limits: &ServeLimits,
        stop: &watch::Receiver<bool>,
    ) {
        accept_on(
            &self.listener,
            slots,
            connections,
            |tasks, stream, peer, slot| {
                // Before the handshake, which is what costs.
                let Some(place) = self.addresses.take(peer.ip()) else {
                    crate::metrics::https_connection("address_full");
                    self.addresses.tell(peer.ip());
                    return;
                };
                let (app, mut stop) = (app.clone(), stop.clone());
                let (tls, turns) = (Arc::clone(&self.tls), Arc::clone(&self.turns));
                let arrival = Arrival::Https(Arc::clone(&self.certificates));
                let head = limits.header_read_timeout;
                let stream = stall::WriteIdle::new(stream, limits.write_idle_timeout);
                tasks.spawn(async move {
                    let (_slot, place) = (slot, place);
                    let shaken = tokio::time::timeout(
                        HANDSHAKE_TIMEOUT,
                        shake(stream, tls, &place.handshakes, &turns),
                    );
                    let shaken = tokio::select! {
                        shaken = shaken => shaken,
                        // A stop waits for requests, not for one who has asked nothing.
                        () = async { let _ = stop.wait_for(|s| *s).await; } => return,
                    };
                    let outcome = match shaken {
                        Ok(Ok(tls)) => {
                            crate::metrics::https_connection("ok");
                            return serve_connection(tls, app, arrival, head, stop, peer).await;
                        }
                        Ok(Err(e)) => {
                            tracing::debug!(%peer, error = %e, "HTTPS: handshake failed");
                            "failed"
                        }
                        Err(_) => "timed_out",
                    };
                    crate::metrics::https_connection(outcome);
                });
            },
        )
        .await;
    }
}

/// The handshake with a client: from its first message on it is one of the `handshakes` of
/// its address.
async fn shake(
    stream: stall::WriteIdle<TcpStream>,
    tls: Arc<rustls::ServerConfig>,
    handshakes: &Semaphore,
    turns: &Semaphore,
) -> std::io::Result<tokio_rustls::server::TlsStream<stall::WriteIdle<TcpStream>>> {
    let first = tokio_rustls::LazyConfigAcceptor::new(rustls::server::Acceptor::default(), stream);
    let first = first.await?;
    let _under_way = handshakes.acquire().await;
    in_turns(turns, first.into_stream(tls)).await
}

/// The port for plain HTTP, listening.
pub(super) struct Http {
    pub(super) listener: TcpListener,
    to: Arc<ToHttps>,
    addresses: Arc<Addresses>,
}

impl Http {
    pub(super) fn new(
        listener: TcpListener,
        (webroot, port): (Option<PathBuf>, Option<u16>),
        https: &Https,
    ) -> std::io::Result<Self> {
        Ok(Self {
            listener,
            to: Arc::new(ToHttps {
                certificates: Arc::clone(&https.certificates),
                port: match port {
                    Some(port) => port,
                    None => https.listener.local_addr()?.port(),
                },
                webroot,
            }),
            addresses: Arc::clone(&https.addresses),
        })
    }

    /// Takes clients. Never returns.
    pub(super) async fn serve(
        &self,
        slots: &Slots,
        connections: &mut JoinSet<()>,
        app: &Served,
        limits: &ServeLimits,
        stop: &watch::Receiver<bool>,
    ) {
        accept_on(
            &self.listener,
            slots,
            connections,
            |tasks, stream, peer, slot| {
                // One share of an address for both ports: they have one pool of places.
                let Some(place) = self.addresses.take(peer.ip()) else {
                    self.addresses.tell(peer.ip());
                    return;
                };
                let arrival = Arrival::Http(Arc::clone(&self.to));
                let (app, stop, head) = (app.clone(), stop.clone(), limits.header_read_timeout);
                let stream = stall::WriteIdle::new(stream, limits.write_idle_timeout);
                tasks.spawn(async move {
                    let (_slot, _place) = (slot, place);
                    serve_connection(stream, app, arrival, head, stop, peer).await;
                });
            },
        )
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_client_says_nothing_of_where_it_comes_from() {
        let mut headers = HeaderMap::new();
        for (name, value) in [
            ("host", "shop.test:8443"),
            ("x-forwarded-for", "192.0.2.9"),
            ("x-forwarded-for", "192.0.2.10"),
            ("x-forwarded-proto", "http"),
            ("x-forwarded-proto-version", "h3"),
            ("x-forwarded", "for=192.0.2.9"),
            ("forwarded", "for=192.0.2.9"),
            ("x-real-ip", "192.0.2.9"),
            ("x_forwarded_for", "192.0.2.9"),
            ("x_real-ip", "192.0.2.9"),
            ("x-forward", "kept"),
        ] {
            headers.append(name, value.parse().unwrap());
        }
        say_where_from(&mut headers, "::ffff:192.0.2.1".parse().unwrap());
        let mut left: Vec<_> = headers
            .iter()
            .map(|(n, v)| format!("{n}: {}", v.to_str().unwrap()))
            .collect();
        left.sort_unstable();
        let want = [
            "host: shop.test:8443",
            "x-forward: kept",
            "x-forwarded-for: 192.0.2.1",
            "x-forwarded-host: shop.test:8443",
            "x-forwarded-proto: https",
        ];
        assert_eq!(left, want);
        // Which host it is, is not known: nothing is said.
        headers.append("host", "other.test".parse().unwrap());
        say_where_from(&mut headers, "2001:db8::1".parse().unwrap());
        assert!(!headers.contains_key("x-forwarded-host"));
        assert_eq!(headers["x-forwarded-for"], "2001:db8::1");
    }

    #[tokio::test]
    async fn a_full_listener_leaves_clients_in_the_backlog() {
        let slots = Slots {
            all: Places::new(1),
            edge: Some(Places::new(1)),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let first = TcpStream::connect(addr).await.unwrap();
        let (_stream, peer, slot) = slots.accept(&listener).await.unwrap();
        assert_eq!(peer, first.local_addr().unwrap());

        let second = TcpStream::connect(addr).await.unwrap();
        let mut waiting = Box::pin(slots.accept(&listener));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        drop(waiting);
        // The kernel still has the connection, even if the waiter goes away.
        let (_, peer) = tokio::time::timeout(Duration::from_secs(1), listener.accept())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(peer, second.local_addr().unwrap());

        let third = TcpStream::connect(addr).await.unwrap();
        let release = async {
            tokio::task::yield_now().await;
            drop(slot)
        };
        let (_, accepted) = tokio::join!(
            release,
            tokio::time::timeout(Duration::from_secs(1), slots.accept(&listener))
        );
        assert_eq!(accepted.unwrap().unwrap().1, third.local_addr().unwrap());
    }

    #[test]
    fn the_plain_port_keeps_some_places() {
        for (most, edge) in [(1, 1), (2, 1), (10, 9), (200, 180), (10_000, 9_744)] {
            assert_eq!(places(most), edge, "{most}");
        }
    }

    /// Of many that compute, no more at once than there are turns; one that waits for its
    /// client holds none.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_turn_lasts_as_long_as_the_step_computes() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let turns = Arc::new(Semaphore::new(1));
        let (now, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let slow = {
            let turns = Arc::clone(&turns);
            tokio::spawn(async move { in_turns(&turns, std::future::pending::<()>()).await })
        };
        let tasks: Vec<_> = (0..20)
            .map(|_| {
                let (turns, now, most) = (turns.clone(), now.clone(), most.clone());
                let step = async move {
                    for _ in 0..3 {
                        let at_once = now.fetch_add(1, Ordering::SeqCst) + 1;
                        most.fetch_max(at_once, Ordering::SeqCst);
                        std::thread::sleep(Duration::from_millis(1));
                        now.fetch_sub(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    7
                };
                tokio::spawn(async move { in_turns(&turns, step).await })
            })
            .collect();
        for task in tasks {
            let done = tokio::time::timeout(Duration::from_secs(10), task).await;
            assert_eq!(done.unwrap().unwrap(), 7);
        }
        assert_eq!(most.load(Ordering::SeqCst), 1);
        slow.abort();
    }

    #[test]
    fn an_address_has_its_share_and_gets_it_back() {
        let all = Arc::new(Addresses::new(2));
        let of = |ip: &str| all.take(ip.parse().unwrap());
        let (a, _b) = (of("192.0.2.1").unwrap(), of("192.0.2.1").unwrap());
        assert!(of("192.0.2.1").is_none());
        // The same client, as a socket for both families names it.
        assert!(of("::ffff:192.0.2.1").is_none());
        let other = of("192.0.2.2").unwrap();
        drop(a);
        let _again = of("192.0.2.1").unwrap();
        assert!(of("192.0.2.1").is_none());
        // One network of 64 bits is one client.
        let _six = (of("2001:db8::1").unwrap(), of("2001:db8::ff:2").unwrap());
        assert!(of("2001:db8::3").is_none());
        let next = of("2001:db8:0:1::1").unwrap();
        drop((other, next));
        assert_eq!(
            all.held.lock().unwrap().len(),
            2,
            "nothing is kept of those that went"
        );
        let none = Arc::new(Addresses::new(0));
        let many: Vec<_> = (0..1_000)
            .map(|_| none.take("192.0.2.1".parse().unwrap()))
            .collect();
        assert!(many.iter().all(Option::is_some), "0 is no limit");
    }
}
