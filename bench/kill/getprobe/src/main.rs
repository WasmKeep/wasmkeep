//! Small GETs through the node's own bucket client, beside a node, to tell
//! the bucket from the node
//! (`bench/results/2026-12-24-v0.18.3-restore-reads/gates.md`).
//!
//! ```text
//! getprobe steady --bucket s3://BUCKET/PREFIX --out FILE [--history KEYPREFIX] [--watch ...]
//! getprobe burst  --bucket s3://BUCKET/PREFIX --out FILE --watch IP:PORT ... --turn 0
//! ```
//!
//! The store is opened as `wasmkeep serve` opens it: `from_env()` and the
//! bucket's name. `steady` reads one object 5 times a second, one at a time;
//! `burst` keeps 24 reads in flight for 10 s, 15 s and 110 s after each death
//! of a node (`--watch` every node, so that all probes count alike). A death is what `node.py` says at a `--watch` address (`down`).
//! Deaths are counted from 0; with `--turn N` the bursts run at every third
//! death (N, N + 3, ...). With `--quiet-turn N`, `steady` stops from those
//! deaths to the next.
//!
//! The object is 1.2 KB, written at the start under `PREFIX/probe/` and left
//! there with the rest of the test's prefix. With `--history`, it is instead
//! an object already under that prefix (relative to PREFIX), chosen again each
//! minute from the first page of its listing. With `--fresh yes` beside it, each
//! object under that prefix is read once, in the order it was written, and never
//! again: what a restore does. It then keeps up with the writes. `burst` with
//! both reads that many different objects at once, listed before each burst;
//! `--part 0` to `2` takes a third of the actors, so that three probes never read
//! the same object.
//!
//! One line per read: `start_ms total_us in_flight status turn head_us` (`head_us`:
//! until the answer's head was there; the rest is its body), and once a second `# start_ms sockets N`, the process's open sockets.

// A benchmark harness: a broken setup should stop the run loudly.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::Write as _;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures_util::StreamExt as _;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

const IN_FLIGHT: usize = 24;
/// The most a burst reads of them; it may end before `BURST`.
const UNREAD: usize = 2400;
const BURST: Duration = Duration::from_secs(10);
const AFTER: [Duration; 2] = [Duration::from_secs(15), Duration::from_secs(110)];

struct Args {
    burst: bool,
    bucket: String,
    out: String,
    history: Option<String>,
    fresh: bool,
    part: Option<u32>,
    watch: Vec<String>,
    turn: Option<i64>,
    quiet_turn: Option<i64>,
}

fn args() -> Args {
    let mut words = std::env::args().skip(1);
    let burst = match words.next().as_deref() {
        Some("burst") => true,
        Some("steady") => false,
        _ => panic!("getprobe steady|burst --bucket URL --out FILE ..."),
    };
    let mut args = Args {
        burst,
        bucket: String::new(),
        out: String::new(),
        history: None,
        fresh: false,
        part: None,
        watch: Vec::new(),
        turn: None,
        quiet_turn: None,
    };
    while let Some(name) = words.next() {
        let value = words
            .next()
            .unwrap_or_else(|| panic!("{name} needs a value"));
        match name.as_str() {
            "--bucket" => args.bucket = value,
            "--out" => args.out = value,
            "--history" => args.history = Some(value),
            "--part" => args.part = Some(value.parse().unwrap()),
            "--fresh" => args.fresh = value == "yes",
            "--watch" => args.watch.push(value),
            "--turn" => args.turn = Some(value.parse().unwrap()),
            "--quiet-turn" => args.quiet_turn = Some(value.parse().unwrap()),
            _ => panic!("unknown option {name}"),
        }
    }
    args
}

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis()
}

struct Probe {
    store: Arc<dyn ObjectStore>,
    key: Mutex<Path>,
    /// Objects a burst reads once each; empty: `key`, over and over.
    unread: Mutex<std::collections::VecDeque<Path>>,
    out: Mutex<std::fs::File>,
    in_flight: AtomicU64,
    /// Deaths seen, less one: the turn of the last one. -1 before the first.
    death: AtomicI64,
}

impl Probe {
    fn line(&self, text: &str) {
        self.out
            .lock()
            .unwrap()
            .write_all(format!("{text}\n").as_bytes())
            .unwrap();
    }

    async fn read(&self) {
        let key = self.key.lock().unwrap().clone();
        self.read_key(key).await;
    }

    async fn read_key(&self, key: Path) {
        let others = self.in_flight.fetch_add(1, Ordering::Relaxed);
        let (at, begun) = (now_ms(), Instant::now());
        let mut head = 0;
        let got = async {
            let answer = self.store.get(&key).await?;
            head = begun.elapsed().as_micros();
            answer.bytes().await
        }
        .await;
        let took = begun.elapsed().as_micros();
        self.in_flight.fetch_sub(1, Ordering::Relaxed);
        let status = match got {
            Ok(_) => "ok",
            Err(object_store::Error::NotFound { .. }) => "not-found",
            Err(_) => "error",
        };
        let turn = self.death.load(Ordering::Relaxed);
        self.line(&format!("{at} {took} {others} {status} {turn} {head}"));
    }

    /// Lists objects not read yet for a burst: up to `UNREAD`, from where the
    /// last listing ended, so that none is read twice.
    async fn fill(&self, under: &Path, part: Option<u32>) {
        let after = self.key.lock().unwrap().clone();
        let found = if after.prefix_matches(under) {
            self.store.list_with_offset(Some(under), &after)
        } else {
            self.store.list(Some(under))
        };
        let keys: std::collections::VecDeque<Path> = found
            .filter_map(|o| std::future::ready(o.ok().map(|o| o.location)))
            .filter(|key| {
                // `.../ACTOR/wal/SEGMENT`: the actor decides the third.
                let ours = key.as_ref().split_once("/wal/").is_some_and(|(actor, _)| {
                    let sum: u32 = actor.bytes().map(u32::from).sum();
                    part.is_none_or(|p| sum % 3 == p)
                });
                std::future::ready(ours)
            })
            .take(UNREAD)
            .collect()
            .await;
        self.line(&format!("# {} listed {} unread", now_ms(), keys.len()));
        if let Some(last) = keys.back() {
            *self.key.lock().unwrap() = last.clone();
        }
        *self.unread.lock().unwrap() = keys;
    }

    /// Keeps `IN_FLIGHT` reads going for `BURST`.
    async fn burst(self: &Arc<Self>, unread: bool) {
        let end = Instant::now() + BURST;
        let lanes: Vec<_> = (0..IN_FLIGHT)
            .map(|_| {
                let probe = Arc::clone(self);
                tokio::spawn(async move {
                    while Instant::now() < end {
                        if !unread {
                            probe.read().await;
                            continue;
                        }
                        let next = probe.unread.lock().unwrap().pop_front();
                        let Some(key) = next else { break };
                        probe.read_key(key).await;
                    }
                })
            })
            .collect();
        for lane in lanes {
            lane.await.unwrap();
        }
    }
}

/// Whether `node.py` at `address` says its node is down; `None` without an
/// answer.
async fn down(address: &str) -> Option<bool> {
    let ask = async {
        let mut stream = tokio::net::TcpStream::connect(address).await.ok()?;
        stream.write_all(b"GET / HTTP/1.0\r\n\r\n").await.ok()?;
        let mut answer = String::new();
        stream.read_to_string(&mut answer).await.ok()?;
        Some(answer.trim_end().ends_with("down"))
    };
    tokio::time::timeout(Duration::from_secs(2), ask)
        .await
        .ok()
        .flatten()
}

fn sockets() -> usize {
    std::fs::read_dir("/proc/self/fd").map_or(0, |fds| {
        fds.flatten()
            .filter(|fd| {
                std::fs::read_link(fd.path())
                    .is_ok_and(|to| to.to_string_lossy().starts_with("socket:"))
            })
            .count()
    })
}

#[tokio::main]
async fn main() {
    let args = args();
    let (bucket, prefix) = args
        .bucket
        .strip_prefix("s3://")
        .and_then(|rest| rest.split_once('/'))
        .expect("--bucket s3://BUCKET/PREFIX");
    let store: Arc<dyn ObjectStore> = Arc::new(
        object_store::aws::AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .build()
            .unwrap(),
    );
    let own = Path::from(format!("{prefix}/probe/object-{}", std::process::id()));
    if args.history.is_none() {
        store.put(&own, vec![b'x'; 1200].into()).await.unwrap();
    }
    let probe = Arc::new(Probe {
        store,
        key: Mutex::new(own),
        unread: Mutex::default(),
        out: Mutex::new(std::fs::File::create(&args.out).unwrap()),
        in_flight: AtomicU64::new(0),
        death: AtomicI64::new(-1),
    });

    let seconds = Arc::clone(&probe);
    tokio::spawn(async move {
        loop {
            seconds.line(&format!("# {} sockets {}", now_ms(), sockets()));
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });

    // Deaths, as node.py tells them.
    let watcher = Arc::clone(&probe);
    let mine = args.turn;
    let part = args.part;
    let bursts = args.burst;
    let watch = args.watch.clone();
    let under = args
        .history
        .as_ref()
        .filter(|_| args.burst && args.fresh)
        .map(|h| Path::from(format!("{prefix}/{h}")));
    tokio::spawn(async move {
        // Down before it was ever seen up is not a death.
        let mut was = vec![true; watch.len()];
        loop {
            for (i, address) in watch.iter().enumerate() {
                let Some(is) = down(address).await else {
                    continue;
                };
                if is && !was[i] {
                    let turn = watcher.death.fetch_add(1, Ordering::Relaxed) + 1;
                    watcher.line(&format!("# {} death {turn} {address}", now_ms()));
                    if bursts && mine.is_none_or(|m| turn % 3 == m) {
                        let probe = Arc::clone(&watcher);
                        let died = Instant::now();
                        let under = under.clone();
                        tokio::spawn(async move {
                            for after in AFTER {
                                if let Some(under) = &under {
                                    probe.fill(under, part).await;
                                }
                                tokio::time::sleep(after.saturating_sub(died.elapsed())).await;
                                probe.burst(under.is_some()).await;
                            }
                        });
                    }
                }
                was[i] = is;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    });

    if args.burst {
        std::future::pending::<()>().await;
    }
    let mut chosen: Option<Instant> = None;
    let mut waiting: std::collections::VecDeque<Path> = std::collections::VecDeque::new();
    let mut last: Option<Path> = None;
    let mut listed: Option<Instant> = None;
    let mut tick = tokio::time::interval(Duration::from_millis(200));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let turn = probe.death.load(Ordering::Relaxed);
        if args.quiet_turn.is_some_and(|q| turn >= 0 && turn % 3 == q) {
            continue;
        }
        if args.fresh
            && let Some(history) = &args.history
        {
            if waiting.is_empty() {
                if listed.is_some_and(|at| at.elapsed() < Duration::from_secs(1)) {
                    continue;
                }
                listed = Some(Instant::now());
                let under = Path::from(format!("{prefix}/{history}"));
                let found = match &last {
                    Some(last) => probe.store.list_with_offset(Some(&under), last),
                    None => probe.store.list(Some(&under)),
                };
                waiting = found
                    .take(1000)
                    .filter_map(|o| std::future::ready(o.ok().map(|o| o.location)))
                    .collect()
                    .await;
            }
            let Some(next) = waiting.pop_front() else {
                continue;
            };
            last = Some(next.clone());
            *probe.key.lock().unwrap() = next;
            probe.read().await;
            continue;
        }
        if let Some(history) = &args.history
            && chosen.is_none_or(|at| at.elapsed() > Duration::from_secs(60))
        {
            let under = Path::from(format!("{prefix}/{history}"));
            let page: Vec<_> = probe
                .store
                .list(Some(&under))
                .take(1000)
                .filter_map(|o| std::future::ready(o.ok()))
                .collect()
                .await;
            chosen = Some(Instant::now());
            // The newest of the page: the oldest are deleted first.
            let Some(object) = page.last() else {
                probe.line(&format!("# {} nothing under {under}", now_ms()));
                continue;
            };
            probe.line(&format!("# {} object {} bytes", now_ms(), object.size));
            *probe.key.lock().unwrap() = object.location.clone();
        }
        probe.read().await;
    }
}
