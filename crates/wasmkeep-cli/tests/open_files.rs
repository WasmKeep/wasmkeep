//! A node whose open-files limit is low (the common default of 1,024) keeps
//! serving new actors: it sizes its resident-actor and connection caps to
//! the descriptors it may open, instead of failing when they run out (each
//! resident actor holds three).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

mod support;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Warnings only, but the line naming the address the node bound
/// (`wasmkeep`, the binary's target; the library crates stay at warn).
const QUIET_BUT_LISTENING: &str = "warn,wasmkeep=info,wasmkeep_server=warn,wasmkeep_cluster=warn,\
     wasmkeep_runtime=warn,wasmkeep_storage=warn";

struct Node(Child);

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn guest_wasm(example: &str, artifact: &str) -> PathBuf {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples")
        .join(example);
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let status = Command::new(cargo)
        .current_dir(&root)
        .args([
            "build",
            "--release",
            "--locked",
            "--target",
            "wasm32-wasip2",
        ])
        .status()
        .unwrap();
    assert!(status.success(), "building examples/counter failed");
    root.join(format!("target/wasm32-wasip2/release/{artifact}.wasm"))
}

#[derive(Debug)]
struct Reply {
    status: u16,
    retry_after: Option<String>,
    body: String,
}

fn request(addr: SocketAddr, method: &str, path: &str) -> Option<Reply> {
    let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(2)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(30))).ok()?;
    // A loopback metrics listener answers IP addresses and localhost only.
    let host = if path == "/metrics" { "localhost" } else { "t" };
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {host}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    s.write_all(req.as_bytes()).ok()?;
    let mut raw = String::new();
    s.read_to_string(&mut raw).ok()?;
    let (headers, body) = raw.split_once("\r\n\r\n")?;
    let status = headers.split_whitespace().nth(1)?.parse().ok()?;
    let retry_after = headers.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("retry-after")
            .then(|| value.trim().to_owned())
    });
    let chunked = headers.lines().any(|line| {
        line.split_once(':').is_some_and(|(name, value)| {
            name.eq_ignore_ascii_case("transfer-encoding") && value.trim() == "chunked"
        })
    });
    let mut decoded = String::new();
    if chunked {
        let mut rest = body;
        loop {
            let (length, tail) = rest.split_once("\r\n")?;
            let length = usize::from_str_radix(length, 16).ok()?;
            if length == 0 {
                break;
            }
            decoded.push_str(tail.get(..length)?);
            rest = tail.get(length + 2..)?;
        }
    } else {
        decoded.push_str(body);
    }
    Some(Reply {
        status,
        retry_after,
        body: decoded,
    })
}

fn value(addr: SocketAddr, method: &str, actor: usize) -> u64 {
    let path = format!("/actor/counter/a{actor}");
    let deadline = Instant::now() + Duration::from_secs(10);
    for _ in 0..1000 {
        // Retry only an explicit refusal: a broken connection might hide a
        // committed POST, so retrying it could mask a duplicated mutation.
        let reply = request(addr, method, &path).expect("request failed after readiness");
        match reply.status {
            200 => return reply.body.trim().parse().expect("counter value"),
            503 => {
                assert_eq!(reply.retry_after.as_deref(), Some("1"), "{reply:?}");
                assert!(Instant::now() < deadline, "actor {actor} never admitted");
                // Deliberately retry sooner than the advisory one-second
                // client delay to stress admission while eviction finishes.
                std::thread::sleep(Duration::from_millis(5));
            }
            _ => panic!("actor {actor}: expected 200 or retryable 503, got {reply:?}"),
        }
    }
    panic!("actor {actor}: bounded admission retries exhausted")
}

#[cfg(target_os = "linux")]
fn open_descriptors(pid: u32) -> Option<usize> {
    std::fs::read_dir(format!("/proc/{pid}/fd"))
        .ok()
        .map(Iterator::count)
}

#[cfg(not(target_os = "linux"))]
fn open_descriptors(_pid: u32) -> Option<usize> {
    None
}

struct DescriptorSampler {
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<Option<usize>>>,
}

impl DescriptorSampler {
    fn start(pid: u32) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = Arc::clone(&stop);
        let thread = std::thread::spawn(move || {
            let mut peak = open_descriptors(pid)?;
            while !stopping.load(Ordering::Relaxed) {
                peak = peak.max(open_descriptors(pid).unwrap_or(peak));
                std::thread::sleep(Duration::from_millis(2));
            }
            Some(peak)
        });
        Self {
            stop,
            thread: Some(thread),
        }
    }

    fn finish(mut self) -> Option<usize> {
        self.stop.store(true, Ordering::Relaxed);
        self.thread.take().unwrap().join().unwrap()
    }
}

impl Drop for DescriptorSampler {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[test]
fn a_low_open_files_limit_caps_residents_instead_of_failing() {
    let wasm = guest_wasm("counter", "counter");
    let chat = guest_wasm("chat-room", "chat_room");
    let metrics_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let metrics_addr = metrics_listener.local_addr().unwrap();
    drop(metrics_listener);
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("node.log");
    // Hard limit 1,024: the node cannot raise it, so it must fit inside.
    let node = Node(
        Command::new("bash")
            .args([
                "-c",
                "ulimit -Sn 1024 && ulimit -Hn 1024 && exec \"$@\"",
                "open-files-test",
                env!("CARGO_BIN_EXE_wasmkeep"),
                "serve",
                "--actor",
            ])
            .arg(format!("counter={}", wasm.display()))
            .arg("--actor")
            .arg(format!("chat={}", chat.display()))
            .args(["--metrics-listen", &metrics_addr.to_string()])
            .arg("--data-dir")
            .arg(dir.path().join("data"))
            .arg("--cache-dir")
            .arg(dir.path().join("cache"))
            // Bound by the server, read from its log (support/mod.rs).
            .args(["--listen", "127.0.0.1:0", "--idle-timeout-secs", "600"])
            // Warnings, and the line naming the address.
            .env("RUST_LOG", QUIET_BUT_LISTENING)
            .stderr(std::fs::File::create(&log).unwrap())
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let mut node = node;
    let addr = support::listening_on(&mut node.0, &log, Duration::from_secs(60));
    let started = Instant::now();
    while !request(addr, "GET", "/_wasmkeep/health").is_some_and(|reply| reply.status == 200) {
        assert!(started.elapsed() < Duration::from_secs(60), "never started");
        std::thread::sleep(Duration::from_millis(100));
    }
    // Keep upgraded transports open while SQLite residency churns. Raw
    // clients suffice here; protocol behavior is covered by the socket suite.
    let sockets: Vec<_> = (0..8).map(|_| {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        stream.write_all(b"GET /actor/chat/room HTTP/1.1\r\nHost: test\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n").unwrap();
        let mut header = Vec::new();
        while !header.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            stream.read_exact(&mut byte).unwrap();
            header.push(byte[0]);
        }
        assert!(String::from_utf8_lossy(&header).starts_with("HTTP/1.1 101"));
        stream
    }).collect();
    let page = request(metrics_addr, "GET", "/metrics").unwrap();
    assert_eq!(page.status, 200);
    assert!(page.body.contains("wasmkeep_socket_sessions 8\n"));
    assert!(
        page.body
            .contains("wasmkeep_socket_limit_requested 50000\n")
    );
    // What the 1,024 descriptors leave once the connectors' sockets are
    // reserved (ADR 0032, section 8).
    let (_, rest) = wasmkeep_server::fds::connector_reserve(1024, 1);
    let sized = wasmkeep_server::fds::budget(
        rest,
        wasmkeep_server::fds::Budget {
            public_connections: 10_000,
            resident_actors: 900,
            socket_sessions: 50_000,
            ..Default::default()
        },
    );
    assert!(
        page.body.contains(&format!(
            "wasmkeep_socket_limit_effective {}\n",
            sized.socket_sessions
        )),
        "{}",
        page.body
    );
    let descriptors = DescriptorSampler::start(node.0.id());
    const ACTORS: usize = 2000;
    const CLIENTS: usize = 8;
    const PER_CLIENT: usize = 32;
    // More than six complete residency turnovers at the 1,024-descriptor
    // limit: every new actor commits once, with no ambiguous POST retries.
    for actor in 0..ACTORS {
        assert_eq!(value(addr, "POST", actor), 1, "actor {actor}");
    }
    // Simultaneous requests mix old actors being restored and new actors
    // being admitted. Each client owns its names, so exact values remain
    // deterministic even when admission refuses and the client retries.
    let barrier = std::sync::Barrier::new(CLIENTS);
    std::thread::scope(|scope| {
        let mut clients = Vec::new();
        for client in 0..CLIENTS {
            let barrier = &barrier;
            clients.push(scope.spawn(move || {
                barrier.wait();
                for offset in 0..PER_CLIENT {
                    let actor = client * PER_CLIENT + offset;
                    assert_eq!(value(addr, "POST", actor), 2, "existing actor {actor}");
                    assert_eq!(value(addr, "POST", ACTORS + actor), 1, "new actor {actor}");
                }
            }));
        }
        for client in clients {
            client.join().unwrap();
        }
    });
    for actor in 0..ACTORS + CLIENTS * PER_CLIENT {
        let expected = if actor < CLIENTS * PER_CLIENT { 2 } else { 1 };
        assert_eq!(
            value(addr, "GET", actor),
            expected,
            "restored actor {actor}"
        );
    }
    // The clients use only eight concurrent connections, covered by the
    // reserved headroom; assert the actor budget, not the OS hard ceiling.
    let resident_limit = sized.resident_actors;
    let descriptor_budget = wasmkeep_server::fds::PER_ACTOR * resident_limit as u64
        + wasmkeep_server::fds::RESERVED
        + 2 * sockets.len() as u64;
    if let Some(peak) = descriptors.finish() {
        assert!(
            peak as u64 <= descriptor_budget,
            "sampled {peak} open descriptors; expected actor budget plus headroom <= {descriptor_budget}"
        );
        eprintln!("verified 2,256 counter states; sampled peak {peak} open descriptors");
    } else {
        eprintln!(
            "verified 2,256 counter states; descriptor sampling unavailable on this platform"
        );
    }
    assert_eq!(
        request(addr, "GET", "/_wasmkeep/health").unwrap().status,
        200
    );
    assert_eq!(
        request(metrics_addr, "GET", "/metrics").unwrap().status,
        200
    );
    drop(sockets);
    // And the node said why it capped them.
    let said = std::fs::read_to_string(&log).unwrap();
    assert!(
        said.contains("descriptor admission estimate reduced requested limits"),
        "missing descriptor-cap warning"
    );
    assert!(said.contains("socket session capacity limited by the open-files limit"));
    let lower = said.to_ascii_lowercase();
    assert!(
        !lower.contains("too many open files")
            && !lower.contains("emfile")
            && !lower.contains("os error 24"),
        "server logged descriptor exhaustion"
    );
}

#[test]
fn an_eight_instance_cli_node_can_run_an_actor_call() {
    let guest = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../wasmkeep-server/tests/guests/test-actor");
    let status = Command::new(std::env::var("CARGO").unwrap_or_else(|_| "cargo".into()))
        .current_dir(&guest)
        .args([
            "build",
            "--release",
            "--locked",
            "--target",
            "wasm32-wasip2",
        ])
        .status()
        .unwrap();
    assert!(status.success());
    let wasm = guest.join("target/wasm32-wasip2/release/test_actor.wasm");
    let dir = tempfile::tempdir().unwrap();
    let node = Node(
        Command::new(env!("CARGO_BIN_EXE_wasmkeep"))
            .args(["serve", "--actor"])
            .arg(format!("t={}", wasm.display()))
            .arg("--data-dir")
            .arg(dir.path().join("data"))
            .arg("--cache-dir")
            .arg(dir.path().join("cache"))
            // Bound by the server, read from its log (support/mod.rs).
            .args(["--listen", "127.0.0.1:0", "--max-instances", "8"])
            .env("RUST_LOG", QUIET_BUT_LISTENING)
            // Kept: it once never answered within 60 s under full-suite
            // load, with nothing to say why. The log goes to stderr.
            .stderr(std::fs::File::create(dir.path().join("serve.log")).unwrap())
            .stdout(std::fs::File::create(dir.path().join("serve.out")).unwrap())
            .spawn()
            .unwrap(),
    );
    let mut node = node;
    let addr = support::listening_on(
        &mut node.0,
        &dir.path().join("serve.log"),
        Duration::from_secs(60),
    );
    let started = Instant::now();
    while !request(addr, "GET", "/_wasmkeep/health").is_some_and(|reply| reply.status == 200) {
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "never started; its output:\n{}",
            std::fs::read_to_string(dir.path().join("serve.log")).unwrap_or_default()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    let reply = request(addr, "POST", "/actor/t/a/call?to=t/b&path=/fired").unwrap();
    assert_eq!(reply.status, 200, "{reply:?}");
    assert_eq!(reply.body.trim(), "200:0", "{reply:?}");
    assert!(
        dir.path()
            .join("data/state/default/default/actors/t/b.db")
            .exists()
    );
}

#[test]
fn a_256_open_files_limit_still_serves_an_actor() {
    let wasm = guest_wasm("counter", "counter");
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("node.log");
    let mut node = Node(
        Command::new("bash")
            .args([
                "-c",
                "ulimit -Sn 256 && ulimit -Hn 256 && exec \"$@\"",
                "low-files",
                env!("CARGO_BIN_EXE_wasmkeep"),
                "serve",
                "--actor",
            ])
            .arg(format!("counter={}", wasm.display()))
            .args(["--listen", "127.0.0.1:0", "--data-dir"])
            .arg(dir.path().join("data"))
            .arg("--cache-dir")
            .arg(dir.path().join("cache"))
            .env("RUST_LOG", QUIET_BUT_LISTENING)
            .stderr(std::fs::File::create(&log).unwrap())
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let addr = support::listening_on(&mut node.0, &log, Duration::from_secs(60));
    assert_eq!(value(addr, "POST", 0), 1);
    let said = std::fs::read_to_string(log).unwrap();
    assert!(said.contains("degraded"));
    assert!(said.contains("socket session capacity limited by the open-files limit"));
}
