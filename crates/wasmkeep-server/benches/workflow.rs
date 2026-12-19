//! Workflow replay cost (ADR 0019): every event that moves a workflow
//! forward replays its recorded steps from the top, so its cost grows with
//! them, against the event's 50 ms CPU budget.
//!
//! `workflow/replay/<n>`: one run of an instance with `n` recorded steps,
//! parked on a sleep (the runner loads the steps, replays them, finds the
//! park, sets the alarm), through an `actors.call` from a driver actor.
//! `n` = 0 is the baseline: HTTP, the call, the runner's own reads.
//! Replay cost per step = (replay/n - replay/0) / n. Recording the steps
//! first is not measured.
//!
//! A replay that does not answer `parked` is reported with what the node
//! stated for it: the causes it counted in
//! `wasmkeep_admission_unavailable_total` and the WARN and ERROR lines it
//! logged. A transient cause is retried a few times, each said on stderr,
//! and only the attempt that answered `parked` is timed; anything else
//! fails the bench with what the node said.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // bench code

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use criterion::{Criterion, criterion_group, criterion_main};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService};

#[path = "../tests/support/guests.rs"]
mod guests;

const SIZES: [u64; 5] = [0, 10, 100, 1_000, 5_000];

/// Keep-alive HTTP/1.1 client; POSTs return the response's text.
struct Client {
    stream: TcpStream,
    buf: Vec<u8>,
}

impl Client {
    fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).unwrap();
        stream.set_nodelay(true).unwrap();
        Self {
            stream,
            buf: vec![0; 1 << 16],
        }
    }

    /// Posts `path`; the answer must be a 200.
    fn post(&mut self, path: &str) -> String {
        let text = self.answer(path);
        assert!(text.starts_with("HTTP/1.1 200"), "{text}");
        text
    }

    /// Posts `path`; returns the whole response (status line, head and
    /// body) once its body has ended, chunked or with a length.
    fn answer(&mut self, path: &str) -> String {
        write!(
            self.stream,
            "POST {path} HTTP/1.1\r\nHost: bench\r\nContent-Length: 0\r\n\r\n"
        )
        .unwrap();
        let mut total = 0;
        loop {
            if total == self.buf.len() {
                self.buf.resize(total * 2, 0);
            }
            let n = self.stream.read(&mut self.buf[total..]).unwrap();
            assert!(n > 0, "POST {path}: connection closed with no answer");
            total += n;
            let got = &self.buf[..total];
            let Some(end) = got.windows(4).position(|w| w == b"\r\n\r\n") else {
                continue;
            };
            let head = String::from_utf8_lossy(&got[..end]).to_ascii_lowercase();
            let length = head
                .lines()
                .find_map(|l| l.strip_prefix("content-length:"))
                .map(|v| v.trim().parse::<usize>().unwrap());
            let done = match length {
                Some(length) => total >= end + 4 + length,
                None => got.ends_with(b"0\r\n\r\n"),
            };
            if done {
                return String::from_utf8_lossy(got).into_owned();
            }
        }
    }
}

/// Causes of `wasmkeep_admission_unavailable_total` a loaded single node
/// may count for a moment, so a replay is retried after one: the actor's
/// activation was cut (its wall clock, on a busy machine), or its
/// ownership could not be settled now (a cooldown after a failed
/// acquisition). The others cannot pass on their own here: a value the
/// class requires, an existence check, the app refused, a newer deploy.
const TRANSIENT: [&str; 2] = ["activation", "ownership"];

/// How many times one replay is retried after a transient cause, and the
/// pause before each.
const RETRIES: u32 = 5;
const RETRY_PAUSE: Duration = Duration::from_millis(200);

/// The node's WARN and ERROR lines, kept in memory to report with an
/// answer that was not `parked` (the node logs why it could not run an
/// actor, once per cause a minute).
#[derive(Clone, Default)]
struct NodeLog(Arc<Mutex<Vec<u8>>>);

impl Write for NodeLog {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl NodeLog {
    /// Sends this process's WARN and ERROR lines to a new log.
    fn install() -> Self {
        let log = Self::default();
        let writer = log.clone();
        tracing_subscriber::fmt()
            .with_max_level(tracing_subscriber::filter::LevelFilter::WARN)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .init();
        log
    }

    fn len(&self) -> usize {
        self.0.lock().unwrap().len()
    }

    /// What was logged from `mark` on.
    fn since(&self, mark: usize) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()[mark..]).into_owned()
    }
}

/// This process's `wasmkeep_admission_unavailable_total`, by cause.
fn unavailable() -> Vec<(String, u64)> {
    wasmkeep_server::metrics::render(wasmkeep_server::metrics::Gauges::default())
        .lines()
        .filter_map(|l| {
            let rest = l.strip_prefix("wasmkeep_admission_unavailable_total{cause=\"")?;
            let (cause, n) = rest.split_once("\"} ")?;
            Some((cause.to_owned(), n.trim().parse().ok()?))
        })
        .collect()
}

/// Replays that must answer `parked`, over one connection, with what the
/// node counted and logged up to the last answer that was not.
struct Replays {
    client: Client,
    log: NodeLog,
    mark: usize,
    counted: Vec<(String, u64)>,
}

impl Replays {
    fn new(client: Client, log: NodeLog) -> Self {
        Self {
            mark: log.len(),
            counted: unavailable(),
            client,
            log,
        }
    }

    /// Posts `path` until it answers `parked`; returns how long that
    /// answer took, so a retried replay's earlier attempts and pauses are
    /// not in the sample. Another answer (a body other than `parked`, or
    /// a status other than 200) is retried, up to [`RETRIES`] times, only
    /// if the node counted a cause for it and every cause it counted is in
    /// [`TRANSIENT`]; otherwise the bench fails with the answer, the
    /// causes and the node's lines since the last answer that was not
    /// `parked`.
    fn run(&mut self, path: &str) -> Duration {
        let mut retried = 0;
        loop {
            let start = Instant::now();
            let body = self.client.answer(path);
            let took = start.elapsed();
            if body.starts_with("HTTP/1.1 200") && body.contains("200:parked") {
                return took;
            }
            let now = unavailable();
            let causes: Vec<&str> = now
                .iter()
                .filter(|(cause, n)| {
                    self.counted
                        .iter()
                        .find(|(c, _)| c == cause)
                        .is_none_or(|(_, before)| n > before)
                })
                .map(|(cause, _)| cause.as_str())
                .collect();
            let said = self.log.since(self.mark);
            let transient = !causes.is_empty() && causes.iter().all(|c| TRANSIENT.contains(c));
            if !transient || retried == RETRIES {
                panic!(
                    "{path}: not parked after {retried} retries; the node counted \
                     {causes:?} in wasmkeep_admission_unavailable_total (only \
                     {TRANSIENT:?} are retried)\nanswer:\n{body}\n\
                     node WARN/ERROR lines:\n{said}"
                );
            }
            retried += 1;
            eprintln!(
                "{path}: not parked, the node counted {causes:?}; retrying \
                 ({retried}/{RETRIES})\nanswer:\n{body}\nnode WARN/ERROR lines:\n{said}"
            );
            self.counted = now;
            self.mark = self.log.len();
            std::thread::sleep(RETRY_PAUSE);
        }
    }
}

/// The driver's call to `wf/n-<n>` at `path`.
fn via_driver(n: u64, path: &str) -> String {
    format!("/actor/t/driver/call?to=wf/n-{n}&path={path}")
}

fn benches(c: &mut Criterion) {
    let log = NodeLog::install();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let _entered = rt.enter();
    let runtime = Runtime::new(&RuntimeConfig::default()).unwrap();
    let mut classes = Vec::new();
    for (class, dir, name) in [
        ("wf", "tests/guests/wf-bench", "wf_bench"),
        ("t", "tests/guests/test-actor", "test_actor"),
    ] {
        let wasm = guests::build_guest(dir, name);
        let component = runtime.compile(&wasm).unwrap();
        classes.push((class.to_owned(), component, wasm));
    }
    let data = tempfile::tempdir().unwrap();
    let service = ActorService::new(runtime, ActorConfig::new(data.path()), classes).unwrap();
    let addr = rt.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(wasmkeep_server::serve(
            listener,
            service,
            std::future::pending(),
        ));
        addr
    });
    let mut client = Client::connect(addr);

    // Record every size's steps first: start, then run until parked (each
    // run records as many steps as its event allows).
    for n in SIZES {
        client.post(&via_driver(n, "/wasmkeep-workflow/v1/start"));
        let deadline = Instant::now() + Duration::from_secs(300);
        let mut runs = 0;
        while !client
            .post(&via_driver(n, "/bench/replay"))
            .contains("200:parked")
        {
            runs += 1;
            assert!(
                Instant::now() < deadline,
                "wf/n-{n} never parked ({runs} runs)"
            );
        }
        eprintln!("wf/n-{n}: recorded in {runs} runs");
    }

    let mut replays = Replays::new(client, log);
    let mut group = c.benchmark_group("workflow/replay");
    group
        .sample_size(20)
        .measurement_time(Duration::from_secs(5));
    for n in SIZES {
        let path = via_driver(n, "/bench/replay");
        group.bench_function(n.to_string(), |b| {
            b.iter_custom(|iters| (0..iters).map(|_| replays.run(&path)).sum());
        });
    }
    group.finish();
}

criterion_group!(workflow, benches);
criterion_main!(workflow);
