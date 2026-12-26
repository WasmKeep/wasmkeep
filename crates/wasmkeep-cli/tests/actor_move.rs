//! `wasmkeep actor move`, run as a binary against a small S3 stand-in
//! that keeps its connections open, as real buckets do (moto closes each
//! one, so pooled connections are never reused against it).
//!
//! A request sent on a connection pooled by another runtime of the same
//! process, one that runs nothing while the command waits, hangs until
//! object_store's 30 s timeout: a move took 30 s that way. And a
//! bucket may answer 409 to one of two overwrites of `control/changed` at
//! once, which parallel moves must not report as a failure.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::collections::HashMap;
use std::net::SocketAddr;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};

/// What the stand-in answers and counts.
#[derive(Default)]
struct Bucket {
    objects: Mutex<HashMap<String, Vec<u8>>>,
    /// A node removes each move before the writer's second listing.
    drop_moves: bool,
    /// Race a rotation as the bucket accepts its switch.
    delete_on_rotation: bool,
    /// Whether each writer's first overwrite of `control/changed` is
    /// answered 409 (writers told apart by the pid in the body,
    /// `cli <pid> <nanos>`).
    conflict_first: bool,
    /// The writers that met their conflict.
    conflicted_pids: Mutex<std::collections::HashSet<String>>,
    /// Overwrites of `control/changed` taken.
    announced: AtomicUsize,
    /// Overwrites of `control/changed` answered 409.
    conflicted: AtomicUsize,
    /// Connections accepted.
    connections: AtomicUsize,
    /// Requests answered, on every connection.
    requests: AtomicUsize,
}

/// One connection, kept open for as many requests as the client sends.
async fn serve(sock: tokio::net::TcpStream, bucket: Arc<Bucket>) {
    let (read, mut write) = sock.into_split();
    let mut read = BufReader::new(read);
    loop {
        let mut line = String::new();
        if read.read_line(&mut line).await.unwrap_or(0) == 0 {
            return;
        }
        let mut parts = line.split_whitespace();
        let (method, target) = (
            parts.next().unwrap_or("").to_owned(),
            parts.next().unwrap_or("").to_owned(),
        );
        let mut length = 0;
        loop {
            let mut header = String::new();
            if read.read_line(&mut header).await.unwrap_or(0) == 0 {
                return;
            }
            let header = header.trim_end();
            if header.is_empty() {
                break;
            }
            if let Some((name, value)) = header.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                length = value.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; length];
        if read.read_exact(&mut body).await.is_err() {
            return;
        }
        bucket.requests.fetch_add(1, Ordering::SeqCst);
        let (status, reply) = answer(&bucket, &method, &target, body);
        // A HEAD answer carries no body: one would be read as the start
        // of the next answer on this connection.
        let reply = if method == "HEAD" { Vec::new() } else { reply };
        let head = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nContent-Type: application/xml\r\n\
             ETag: \"e\"\r\nLast-Modified: Thu, 26 Nov 2026 00:00:00 GMT\r\n\r\n",
            reply.len()
        );
        if write.write_all(head.as_bytes()).await.is_err() || write.write_all(&reply).await.is_err()
        {
            return;
        }
    }
}

fn answer(bucket: &Bucket, method: &str, target: &str, body: Vec<u8>) -> (&'static str, Vec<u8>) {
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let key = path.trim_start_matches('/').to_owned();
    match method {
        "GET" if query.contains("list-type=2") => {
            let url = reqwest::Url::parse(&format!("http://bucket{target}")).unwrap();
            let prefix = url
                .query_pairs()
                .find(|(key, _)| key == "prefix")
                .map(|(_, value)| value.into_owned())
                .unwrap_or_default();
            let bucket_prefix = format!("{key}/");
            let objects = bucket.objects.lock().unwrap();
            let mut keys: Vec<_> = objects
                .keys()
                .filter_map(|key| key.strip_prefix(&bucket_prefix))
                .filter(|key| key.starts_with(&prefix))
                .collect();
            keys.sort_unstable();
            // These tests use ASCII path segments and hex actor names.
            let contents: String = keys.iter().map(|key| format!(
                "<Contents><Key>{key}</Key><LastModified>2026-11-26T00:00:00Z</LastModified><Size>0</Size><ETag>e</ETag></Contents>"
            )).collect();
            ("200 OK", format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><Name>b</Name><KeyCount>{}</KeyCount><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>", keys.len()
            ).into_bytes())
        }
        "GET" | "HEAD" => match bucket.objects.lock().unwrap().get(&key) {
            Some(body) => ("200 OK", body.clone()),
            None => (
                "404 Not Found",
                b"<?xml version=\"1.0\"?><Error><Code>NoSuchKey</Code></Error>".to_vec(),
            ),
        },
        "PUT" => {
            if bucket.delete_on_rotation
                && let Some(app) = key.strip_suffix("/secrets/current")
            {
                bucket
                    .objects
                    .lock()
                    .unwrap()
                    .insert(format!("{app}/deleted"), b"deleted".to_vec());
            }
            if key.ends_with("/control/changed") {
                let pid = String::from_utf8_lossy(&body)
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("")
                    .to_owned();
                let conflict =
                    bucket.conflict_first && bucket.conflicted_pids.lock().unwrap().insert(pid);
                if conflict {
                    bucket.conflicted.fetch_add(1, Ordering::SeqCst);
                    return (
                        "409 Conflict",
                        b"<?xml version=\"1.0\"?><Error><Code>OperationAborted</Code></Error>"
                            .to_vec(),
                    );
                }
                bucket.announced.fetch_add(1, Ordering::SeqCst);
            }
            if !bucket.drop_moves || !key.contains("/moves/") {
                bucket.objects.lock().unwrap().insert(key, body);
            }
            ("200 OK", Vec::new())
        }
        "DELETE" => {
            bucket.objects.lock().unwrap().remove(&key);
            ("204 No Content", Vec::new())
        }
        _ => ("405 Method Not Allowed", Vec::new()),
    }
}

/// Starts the stand-in on a runtime of its own; it lives as long as the
/// test process. Its app is finalized: no request is written into one that holds
/// nothing yet.
fn stand_in(bucket: Arc<Bucket>) -> SocketAddr {
    use wasmkeep_cluster::app_format::floor;
    bucket.objects.lock().unwrap().insert(
        "b/p/formats/acme/shop/floor".to_owned(),
        floor::encode(floor::OLDEST),
    );
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            tx.send(listener.local_addr().unwrap()).unwrap();
            loop {
                let (sock, _) = listener.accept().await.unwrap();
                bucket.connections.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(serve(sock, Arc::clone(&bucket)));
            }
        });
    });
    rx.recv().unwrap()
}

fn move_cmd(addr: SocketAddr, name: &str) -> Command {
    let mut cmd = bucket_cmd(addr);
    cmd.args([
        "actor",
        "move",
        "--app",
        "acme/shop",
        &format!("room/{name}"),
        "--to",
        "node-b",
        "--force",
        "--bucket",
        "s3://b/p",
    ]);
    cmd
}

fn bucket_cmd(addr: SocketAddr) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_wasmkeep"));
    cmd.env_remove("AWS_SESSION_TOKEN")
        .env_remove("AWS_PROFILE")
        .env_remove("AWS_ENDPOINT_URL")
        .env_remove("HTTP_PROXY")
        .env_remove("HTTPS_PROXY")
        .env_remove("http_proxy")
        .env_remove("https_proxy")
        .env_remove("ALL_PROXY")
        .env_remove("all_proxy")
        .env("NO_PROXY", "127.0.0.1")
        .env("no_proxy", "127.0.0.1")
        .env("AWS_ACCESS_KEY_ID", "test")
        .env("AWS_SECRET_ACCESS_KEY", "test")
        .env("AWS_REGION", "us-east-1")
        .env("AWS_ENDPOINT", format!("http://{addr}"))
        .env("AWS_ALLOW_HTTP", "true");
    cmd
}

fn succeeded_quietly(out: &Output) {
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{err}");
    assert!(!err.contains("warning"), "{err}");
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("Asked the owner"),
        "{err}"
    );
}

/// About ten requests on one bucket: well under a second here. The bound
/// leaves room for a loaded machine, and none for a 30 s timeout.
const BOUND: Duration = Duration::from_secs(20);

#[test]
fn a_move_reuses_its_connections_without_waiting_for_a_timeout() {
    let bucket = Arc::new(Bucket::default());
    let addr = stand_in(Arc::clone(&bucket));
    let started = Instant::now();
    let out = move_cmd(addr, "lobby").output().unwrap();
    let took = started.elapsed();
    succeeded_quietly(&out);
    assert!(took < BOUND, "actor move took {took:?}");
    // The point of the test: every request after the first went on the
    // connection the first one opened (one per runtime before the fix).
    let (connections, requests) = (
        bucket.connections.load(Ordering::SeqCst),
        bucket.requests.load(Ordering::SeqCst),
    );
    assert!(requests > 1, "{requests} requests");
    assert_eq!(
        connections, 1,
        "{connections} connections for {requests} requests"
    );
    assert_eq!(bucket.announced.load(Ordering::SeqCst), 1);
    assert!(
        bucket
            .objects
            .lock()
            .unwrap()
            .keys()
            .any(|k| k.contains("/state/acme/shop/moves/room/")),
        "no move request written"
    );
}

/// A bucket that takes the connection and never answers, or that nobody listens
/// for: each command says so, and which bucket, within seconds and not at the end
/// of the client's three minutes of retries.
#[test]
fn a_bucket_that_does_not_answer_is_named_within_seconds() {
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let gone = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let (to_silent, to_gone) = (silent.local_addr().unwrap(), gone.local_addr().unwrap());
    drop(gone);
    let commands: [&[&str]; 5] = [
        &["actor", "list", "acme/shop", "room"],
        &["actor", "where", "room/x", "--app", "acme/shop"],
        &["actor", "move", "room/x", "--to", "b", "--app", "acme/shop"],
        &["actor", "delete", "room/x", "--app", "acme/shop"],
        &["deploy", "--rollback", "--app", "acme/shop"],
    ];
    let started = Instant::now();
    let running: Vec<_> = [to_silent, to_gone]
        .into_iter()
        .flat_map(|addr| commands.map(|command| (addr, command)))
        .map(|(addr, command)| {
            let child = bucket_cmd(addr)
                .args(command)
                .args(["--bucket", "s3://b/p"])
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            (addr == to_silent, command, child)
        })
        .collect();
    for (silent, command, child) in running {
        let out = child.wait_with_output().unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{command:?}");
        assert!(
            err.contains("Error: bucket s3://b/p: "),
            "{command:?}: {err}"
        );
        // Where nobody listens, the client's ten tries end before that or after it: the
        // pauses between them are random.
        assert!(
            !silent || err.contains("no answer within 10 s"),
            "{command:?}: {err}"
        );
        assert!(started.elapsed() < Duration::from_secs(40), "{command:?}");
    }
}

#[test]
fn parallel_moves_all_succeed_when_the_bucket_answers_a_conflict() {
    const MOVES: usize = 6;
    let bucket = Arc::new(Bucket {
        // Each move's first announce meets one, as if another were in flight.
        conflict_first: true,
        ..Bucket::default()
    });
    let addr = stand_in(Arc::clone(&bucket));
    let started = Instant::now();
    let children: Vec<_> = (0..MOVES)
        .map(|i| {
            move_cmd(addr, &format!("r{i}"))
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    for child in children {
        succeeded_quietly(&child.wait_with_output().unwrap());
    }
    let took = started.elapsed();
    assert!(took < BOUND, "{MOVES} parallel moves took {took:?}");
    assert_eq!(bucket.conflicted.load(Ordering::SeqCst), MOVES);
    assert_eq!(bucket.announced.load(Ordering::SeqCst), MOVES);
}

/// A successful PUT is not proof the request survived the node's tie cleanup.
#[test]
fn a_move_removed_before_the_second_listing_exits_undecided() {
    let bucket = Arc::new(Bucket {
        drop_moves: true,
        ..Bucket::default()
    });
    let out = move_cmd(stand_in(bucket), "gone").output().unwrap();
    assert_eq!(out.status.code(), Some(3));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("was written but is no longer listed"), "{err}");
    assert!(
        err.contains("may have been carried out or replaced"),
        "{err}"
    );
    assert!(!String::from_utf8_lossy(&out.stdout).contains("Asked the owner"));
}

#[test]
fn rotation_reports_a_deletion_racing_the_switch() {
    let bucket = Arc::new(Bucket {
        delete_on_rotation: true,
        ..Bucket::default()
    });
    let addr = stand_in(Arc::clone(&bucket));
    let dir = tempfile::tempdir().unwrap();
    let mut cmd = bucket_cmd(addr);
    cmd.args([
        "secrets",
        "rotate-key",
        "--bucket",
        "s3://b/p",
        "--app",
        "acme/shop",
        "--nodes-have-new-key",
    ]);
    for flag in ["--key", "--new-key"] {
        let path = dir.path().join(flag);
        wasmkeep_server::secrets::SecretsKey::generate()
            .unwrap()
            .write_new(&path)
            .unwrap();
        cmd.arg(flag).arg(path);
    }
    let out = cmd.output().unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        bucket
            .objects
            .lock()
            .unwrap()
            .contains_key("b/p/apps/acme/shop/deleted"),
        "{err}"
    );
    assert!(!out.status.success());
    assert!(
        err.contains("deleted while this wrote") && err.contains("app delete --app acme/shop"),
        "{err}"
    );
}
