//! Shared by the scale benches (`restart.rs`, `alarm_recovery.rs`): a
//! blocking keep-alive HTTP client, a node on its own Tokio runtime (so it
//! can be stopped as a crash stops a process), and the alarm events the
//! process has run, read from the metrics page. `tests/bench_client.rs`
//! tests the client's retry rule.

#![allow(dead_code, reason = "not every bench uses every helper")]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant};

use wasmkeep_runtime::{ComponentCache, Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService};

#[path = "../../tests/support/guests.rs"]
mod guests;

/// The test actor (`tests/guests/test-actor`): `POST /alarm?at=MS` sets an
/// alarm, `on-alarm` records a run in its database.
pub(crate) fn test_actor() -> &'static [u8] {
    static WASM: std::sync::OnceLock<Vec<u8>> = std::sync::OnceLock::new();
    WASM.get_or_init(|| guests::build_guest("tests/guests/test-actor", "test_actor"))
}

/// This bench's own component cache directory, emptied when the process
/// first asks for it: `target/tmp/bench-components/<bench>`. Opening a cache
/// scans and prunes its directory, and a node's start opens one, so a
/// directory shared with the tests (holding their artifacts) made
/// `restart/serving/*` slower by what it held. Here it holds only this
/// bench's test actor, compiled once by the first start.
fn component_cache_dir() -> &'static std::path::Path {
    static DIR: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();
    DIR.get_or_init(|| {
        let tmp = option_env!("CARGO_TARGET_TMPDIR").map_or_else(
            || std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp"),
            std::path::PathBuf::from,
        );
        let bench = std::env::current_exe()
            .ok()
            .and_then(|p| p.file_stem().map(|s| s.to_string_lossy().into_owned()))
            // Cargo names the binary `<bench>-<hash>`: one directory per
            // bench, whatever the build.
            .map(|s| {
                s.rsplit_once('-')
                    .map_or(s.clone(), |(name, _)| name.to_owned())
            })
            .unwrap_or_else(|| "scale".into());
        let dir = tmp.join("bench-components").join(bench);
        match std::fs::remove_dir_all(&dir) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => panic!("{}: {e}", dir.display()),
        }
        std::fs::create_dir_all(&dir).unwrap();
        dir
    })
}

/// Keep-alive HTTP/1.1 client over a blocking socket.
pub(crate) struct Client {
    addr: SocketAddr,
    stream: TcpStream,
    buf: Vec<u8>,
}

impl Client {
    pub(crate) fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).unwrap();
        stream.set_nodelay(true).unwrap();
        Self {
            addr,
            stream,
            buf: vec![0; 4096],
        }
    }

    /// Sends `method path` with an empty body; returns the status, or
    /// `None` if the server closed first.
    pub(crate) fn send(&mut self, method: &str, path: &str) -> Option<u16> {
        self.answer(method, path).map(|a| a.status)
    }

    /// Like `send`, with the answer's `Retry-After` (in seconds) if it has
    /// one.
    fn answer(&mut self, method: &str, path: &str) -> Option<Answer> {
        write!(
            self.stream,
            "{method} {path} HTTP/1.1\r\nHost: bench\r\nContent-Length: 0\r\n\r\n"
        )
        .ok()?;
        let mut total = 0;
        loop {
            if total == self.buf.len() {
                self.buf.resize(total * 2, 0);
            }
            let n = self.stream.read(&mut self.buf[total..]).ok()?;
            if n == 0 {
                return None;
            }
            total += n;
            let got = &self.buf[..total];
            let Some(end) = got.windows(4).position(|w| w == b"\r\n\r\n") else {
                continue;
            };
            let head = std::str::from_utf8(&got[..end])
                .unwrap()
                .to_ascii_lowercase();
            let length = head
                .lines()
                .find_map(|l| l.strip_prefix("content-length:"))
                .map(|v| v.trim().parse::<usize>().unwrap());
            let done = match length {
                Some(length) => total >= end + 4 + length,
                None => got.ends_with(b"0\r\n\r\n"),
            };
            if done {
                let retry_after = head
                    .lines()
                    .find_map(|l| l.strip_prefix("retry-after:"))
                    .and_then(|v| v.trim().parse::<u64>().ok())
                    .map(Duration::from_secs);
                let status = head[9..12].parse().unwrap();
                // Kept for a failure's message only (its first 200 bytes).
                let body = if status == 200 {
                    String::new()
                } else {
                    let body = &got[end + 4..];
                    String::from_utf8_lossy(&body[..body.len().min(200)]).into_owned()
                };
                return Some(Answer {
                    status,
                    retry_after,
                    body,
                });
            }
        }
    }

    /// Sends until a 200, reconnecting if the server closed or is not
    /// listening yet; `pause` between attempts. A 500 fails at once.
    pub(crate) fn until_ok(addr: SocketAddr, method: &str, path: &str, pause: Duration) -> Self {
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            if let Ok(stream) = TcpStream::connect(addr) {
                stream.set_nodelay(true).unwrap();
                let mut client = Self {
                    addr,
                    stream,
                    buf: vec![0; 4096],
                };
                loop {
                    match client.answer(method, path) {
                        Some(Answer { status: 200, .. }) => return client,
                        // A node starting may answer 503 (not ready) or
                        // 404 for a while; an event that failed never
                        // becomes a 200 by waiting.
                        Some(Answer {
                            status: 500, body, ..
                        }) => panic!("{method} {path}: 500 {body:?}"),
                        Some(_) => std::thread::sleep(pause),
                        None => break,
                    }
                    assert!(Instant::now() < deadline, "{method} {path}: never 200");
                }
            }
            assert!(Instant::now() < deadline, "{method} {path}: never 200");
            std::thread::sleep(pause);
        }
    }

    /// Like `send`, and the answer must be a 200 (reconnecting once if the
    /// server closed an idle connection).
    pub(crate) fn ok(&mut self, method: &str, path: &str) {
        let status = self.send(method, path).or_else(|| {
            *self = Self::connect(self.addr);
            self.send(method, path)
        });
        assert_eq!(status, Some(200), "{method} {path}");
    }

    /// Like `ok`, but a 503 with `Retry-After` is sent again after the
    /// time it names, for up to two minutes: a node that refuses admission
    /// before the event runs ("actor capacity unavailable", while idle
    /// actors hibernate to make room) asks for exactly that. Any other
    /// answer that is not a 200 fails at once, a 500 above all. Returns
    /// the refusals retried.
    pub(crate) fn ok_retrying(&mut self, method: &str, path: &str) -> u64 {
        let deadline = Instant::now() + Duration::from_secs(120);
        let mut retried = 0;
        loop {
            let answer = self.answer(method, path).or_else(|| {
                *self = Self::connect(self.addr);
                self.answer(method, path)
            });
            match answer {
                Some(Answer { status: 200, .. }) => return retried,
                Some(Answer {
                    status: 503,
                    retry_after: Some(pause),
                    ..
                }) if Instant::now() + pause < deadline => {
                    retried += 1;
                    std::thread::sleep(pause);
                }
                other => panic!(
                    "{method} {path}: {:?} after {retried} retried refusals \
                     (only a 503 with Retry-After is retried)",
                    other.map(|a| (a.status, a.retry_after, a.body))
                ),
            }
        }
    }
}

/// A response's status, `Retry-After` and (unless a 200) the start of its
/// body.
struct Answer {
    status: u16,
    retry_after: Option<Duration>,
    body: String,
}

/// Sends `POST <path_of(i)>` for every `i` in `0..n` over `threads`
/// connections; every answer must be a 200, after retrying any 503 that
/// carries `Retry-After` ([`Client::ok_retrying`]). Says on stderr how
/// many it retried.
pub(crate) fn post_all(
    addr: SocketAddr,
    n: usize,
    threads: usize,
    path_of: impl Fn(usize) -> String + Sync,
) {
    let retried = std::sync::atomic::AtomicU64::new(0);
    std::thread::scope(|s| {
        for t in 0..threads {
            let (path_of, retried) = (&path_of, &retried);
            s.spawn(move || {
                let mut client = Client::connect(addr);
                for i in (t..n).step_by(threads) {
                    let r = client.ok_retrying("POST", &path_of(i));
                    retried.fetch_add(r, std::sync::atomic::Ordering::Relaxed);
                }
            });
        }
    });
    let retried = retried.into_inner();
    if retried > 0 {
        eprintln!("post_all: {n} requests, {retried} refusals (503, Retry-After) retried");
    }
}

/// A node running on its own Tokio runtime: `kill` drops every task at once,
/// as a crash would (nothing released, nothing flushed beyond what was).
pub(crate) struct Node {
    pub(crate) addr: SocketAddr,
    rt: Option<tokio::runtime::Runtime>,
}

impl Node {
    /// Starts a node serving the test actor as class `t`, with `config`;
    /// returns once it listens (it may not serve yet).
    pub(crate) fn start(mut config: ActorConfig) -> Self {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let wasm = test_actor();
        let addr = rt.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            if let Some(cluster) = config.cluster.as_mut() {
                cluster.advertise = format!("http://{addr}");
            }
            let runtime = Runtime::new(&RuntimeConfig::default()).unwrap();
            let cache = ComponentCache::new(runtime.clone(), component_cache_dir()).unwrap();
            let component = cache.get_or_compile(wasm).unwrap();
            let classes = vec![("t".to_owned(), component, wasm.to_vec())];
            let service = ActorService::new(runtime, config, classes).unwrap();
            tokio::spawn(wasmkeep_server::serve(
                listener,
                service,
                std::future::pending(),
            ));
            addr
        });
        Self { addr, rt: Some(rt) }
    }

    /// Stops every task now, as a crash would. Blocking threads (an
    /// SQLite statement, the start-up alarm scan) are not waited for.
    pub(crate) fn kill(mut self) {
        if let Some(rt) = self.rt.take() {
            rt.shutdown_background();
        }
    }

    /// Stops every task, then waits (up to a minute) for blocking threads
    /// still running, such as the start-up alarm scan, so they do not
    /// overlap what is measured next.
    pub(crate) fn stop_and_drain(mut self) {
        if let Some(rt) = self.rt.take() {
            rt.shutdown_timeout(Duration::from_secs(60));
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        if let Some(rt) = self.rt.take() {
            rt.shutdown_background();
        }
    }
}

/// Successful `on-alarm` runs in this process so far, every node together
/// (the metrics are per process).
pub(crate) fn alarms_fired() -> u64 {
    wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default())
        .lines()
        .filter(|l| {
            l.starts_with("wasmkeep_events_total{")
                && l.contains("kind=\"alarm\"")
                && l.contains("outcome=\"ok\"")
        })
        .filter_map(|l| l.rsplit(' ').next()?.parse::<u64>().ok())
        .sum()
}

/// Alarm runs refused by admission and retried, in this process so far.
pub(crate) fn admission_retries() -> u64 {
    wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default())
        .lines()
        .find_map(|l| l.strip_prefix("wasmkeep_alarm_admission_retries_total "))
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

/// Milliseconds since the epoch.
pub(crate) fn now_ms() -> u64 {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}
