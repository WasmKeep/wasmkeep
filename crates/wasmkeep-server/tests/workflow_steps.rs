//! All named step handlers and clients on the same engine. The app runs
//! over in-memory HTTP. Only the payment provider listens on a port.
#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::convert::Infallible;
use std::path::Path;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService};

#[path = "support/guests.rs"]
mod guests;
#[path = "support/skips.rs"]
mod skips;

fn node(data: &Path, rolled: bool) -> ActorService {
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 32,
        ..Default::default()
    })
    .unwrap();
    let class =
        |name: &str, wasm: Vec<u8>| (name.to_owned(), guests::compile(&runtime, &wasm), wasm);
    let mut classes = vec![
        class(
            "orders",
            guests::build_guest("../../examples/patterns/workflow", "workflow"),
        ),
        class(
            "app",
            guests::build_guest("../../examples/workflows/app", "workflows_app"),
        ),
    ];
    let mut settings = include_str!("../../../examples/order-steps/orders.env").to_string();
    if rolled {
        classes.push(class(
            "order-steps",
            guests::build_guest("../../examples/order-steps", "order_steps"),
        ));
        settings = settings.replace("DEFINITION=v1", "DEFINITION=v2");
    }
    settings.push_str("RETENTION_MS=60000\n");
    let mut config = ActorConfig::new(data);
    config.config.insert(
        "orders".into(),
        wasmkeep_server::env::parse(&settings).unwrap(),
    );
    ActorService::new(runtime, config, classes).unwrap()
}

async fn request(service: &ActorService, method: &str, path: &str) -> (u16, String) {
    send(service, method, path, Bytes::new()).await
}

async fn send(service: &ActorService, method: &str, path: &str, body: Bytes) -> (u16, String) {
    let (status, body) = raw(service, "app", method, path, body).await;
    (status, String::from_utf8(body.to_vec()).unwrap())
}

async fn raw(
    service: &ActorService,
    class: &'static str,
    method: &str,
    path: &str,
    body: Bytes,
) -> (u16, Bytes) {
    let (client, server) = tokio::io::duplex(8192);
    let svc = service.clone();
    tokio::spawn(async move {
        let handler = hyper::service::service_fn(move |req| {
            let svc = svc.clone();
            async move { Ok::<_, Infallible>(svc.handle(class, "main", req).await) }
        });
        hyper::server::conn::http1::Builder::new()
            .serve_connection(TokioIo::new(server), handler)
            .await
            .unwrap();
    });
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(client))
        .await
        .unwrap();
    tokio::spawn(conn);
    let req = http::Request::builder()
        .method(method)
        .uri(path)
        .header("host", "test")
        .body(Full::new(body))
        .unwrap();
    let reply = sender.send_request(req).await.unwrap();
    let status = reply.status().as_u16();
    if path.contains("/wasmkeep-steps/") {
        let header = include_str!("../../wasmkeep-sdk/src/workflow/steps/wire-vectors.txt")
            .lines()
            .find_map(|line| line.strip_prefix("header|"))
            .unwrap();
        let (name, value) = header.split_once('|').unwrap();
        let values: Vec<_> = reply.headers().get_all(name).iter().collect();
        assert_eq!(values, [value], "{path} answered {status}");
    }
    let bytes = reply.into_body().collect().await.unwrap().to_bytes();
    (status, bytes)
}

async fn until(svc: &ActorService, expected: &str) -> String {
    if expected == "deleted" {
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
    let start = Instant::now();
    loop {
        let (status, body) = request(svc, "GET", "/orders/one").await;
        if expected == "deleted" && status == 404 {
            return body;
        }
        assert_eq!(status, 200, "{body}");
        if expected != "deleted" && body.contains(expected) {
            return body;
        }
        assert!(
            start.elapsed() < Duration::from_secs(15),
            "waiting for {expected}, got {body}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_started_before_its_handler_survives_a_restart_and_keeps_its_definition() {
    let data = tempfile::tempdir().unwrap();
    let first = node(data.path(), false);
    // The app wraps the engine's refusal. No run should claim the name.
    let (status, body) = send(&first, "POST", "/orders/one", vec![1; 65_537].into()).await;
    assert_eq!(status, 502, "{body}");
    assert!(body.contains("refused (413)"), "{body}");
    assert_eq!(request(&first, "GET", "/orders/one").await.0, 404);
    let (status, body) = send(&first, "POST", "/orders/one", vec![1; 65_536].into()).await;
    assert_eq!(status, 200, "{body}");
    let waiting = until(&first, "state: waiting").await;
    assert!(
        waiting.contains("positions: 0\n") && waiting.contains("wake_at: "),
        "{waiting}"
    );
    first.shutdown(Duration::from_secs(5)).await;
    drop(first);

    // Only v1 is implemented. The new default must not reach this run.
    let second = node(data.path(), true);
    let waiting = until(&second, "waiting_for: approved").await;
    assert!(waiting.contains("positions: 2\n"), "{waiting}");
    let cancelled = request(&second, "POST", "/orders/one/cancel").await;
    assert_eq!(cancelled, (200, "state: cancelled\npositions: 2\n".into()));
    // Exercise the shared engine's retention alarm once, including reuse of the name.
    until(&second, "deleted").await;

    // This start uses v2. The missing definition is retried.
    assert_eq!(request(&second, "POST", "/orders/one").await.0, 200);
    let waiting = until(&second, "state: waiting").await;
    assert!(
        waiting.contains("positions: 0\n") && waiting.contains("wake_at: "),
        "{waiting}"
    );
    second.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_alarm_is_rearmed_at_the_saved_time() {
    let data = tempfile::tempdir().unwrap();
    let svc = node(data.path(), false);
    assert_eq!(request(&svc, "POST", "/orders/one").await.0, 200);
    assert_eq!(request(&svc, "POST", "/orders/one/cancel").await.0, 200);
    svc.shutdown(Duration::from_secs(5)).await;
    drop(svc);

    let path = data
        .path()
        .join("state/default/default/actors/orders/one.db");
    let db = rusqlite::Connection::open(path).unwrap();
    let at = || {
        db.query_row("SELECT at FROM _wasmkeep_alarm", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap()
    };
    let saved = at();
    db.execute("DELETE FROM _wasmkeep_alarm", []).unwrap();
    let svc = node(data.path(), true);
    let (status, body) = request(&svc, "GET", "/orders/one").await;
    assert_eq!(status, 502, "{body}");
    assert!(body.contains("workflow lost its alarm"), "{body}");
    assert_eq!(request(&svc, "GET", "/orders/one").await.0, 200);
    assert_eq!(at(), saved);
    svc.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusal_leaves_no_empty_engine() {
    let data = tempfile::tempdir().unwrap();
    let svc = node(data.path(), false);
    assert_eq!(
        raw(
            &svc,
            "orders",
            "POST",
            "/wasmkeep-workflow/v1/start",
            Bytes::new()
        )
        .await
        .0,
        403
    );
    svc.shutdown(Duration::from_secs(5)).await;
    assert!(
        !data
            .path()
            .join("state/default/default/actors/orders/main.db")
            .exists()
    );
}

// Separate cases let a local run omit standard Go when only TinyGo is installed.
macro_rules! contract {
    ($module:ident, $lang:literal) => {
        mod $module {
            use super::*;

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn named_steps() {
                if let Some((app, handler)) = pair($lang) {
                    same_key_requires_the_same_bytes(handler.clone()).await;
                    approve_retry_and_cancel(app, handler).await;
                }
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn payment_provider() {
                if let Some((app, handler)) = pair($lang) {
                    retry_then_ship(app, handler).await;
                }
            }
        }
    };
}

contract!(rust, "rust");
contract!(python, "py");
contract!(tinygo, "go");
contract!(go_standard, "go-std");
contract!(c, "c");
contract!(zig, "zig");

fn pair(lang: &str) -> Option<(Vec<u8>, Vec<u8>)> {
    if lang == "rust" {
        return Some((
            guests::build_guest("../../examples/workflows/app", "workflows_app"),
            guests::build_guest("../../examples/order-steps", "order_steps"),
        ));
    }
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples");
    Some((
        skips::built(&root.join(format!("{lang}-jobs/jobs.wasm")))?,
        skips::built(&root.join(format!("{lang}-order-steps/order_steps.wasm")))?,
    ))
}

fn orders(data: &Path, app: Vec<u8>, handler: Vec<u8>, provider: Option<&str>) -> ActorService {
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 32,
        ..Default::default()
    })
    .unwrap();
    let classes = [
        (
            "orders",
            guests::build_guest("../../examples/patterns/workflow", "workflow"),
        ),
        ("app", app),
        ("order-steps", handler),
    ]
    .into_iter()
    .map(|(name, wasm)| (name.to_owned(), guests::compile(&runtime, &wasm), wasm))
    .collect();
    let mut config = ActorConfig::new(data);
    let settings = include_str!("../../../examples/order-steps/orders.env");
    config.config.insert(
        "orders".into(),
        wasmkeep_server::env::parse(&format!("{settings}\nRETENTION_MS=60000")).unwrap(),
    );
    if let Some(url) = provider {
        config.egress = wasmkeep_server::EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]);
        config.env.extend(
            "order-steps",
            wasmkeep_server::env::parse(&format!("PROVIDER_URL={url}")).unwrap(),
        );
    }
    ActorService::new(runtime, config, classes).unwrap()
}

async fn approve_retry_and_cancel(app: Vec<u8>, handler: Vec<u8>) {
    let data = tempfile::tempdir().unwrap();
    let svc = orders(data.path(), app, handler, None);
    assert_eq!(request(&svc, "GET", "/orders/one").await.0, 404);
    assert_eq!(send(&svc, "POST", "/orders/one", "tea".into()).await.0, 200);
    let waiting = until(&svc, "waiting_for: approved").await;
    assert!(waiting.contains("positions: 2\n"), "{waiting}");
    assert_eq!(request(&svc, "POST", "/orders/one").await.1, waiting);
    assert_eq!(request(&svc, "POST", "/orders/one/approve").await.0, 200);
    // No provider configured. The charge must be retried, never lost.
    let retry = until(&svc, "state: waiting").await;
    assert!(
        retry.contains("positions: 2\n") && !retry.contains("waiting_for:"),
        "{retry}"
    );
    let cancelled = request(&svc, "POST", "/orders/one/cancel").await;
    assert_eq!(cancelled, (200, "state: cancelled\npositions: 2\n".into()));
    assert_eq!(request(&svc, "POST", "/orders/one/approve").await.0, 409);
    assert_eq!(request(&svc, "GET", "/orders/one").await, cancelled);
    svc.shutdown(Duration::from_secs(5)).await;
}

fn frame(name: &str, input: &[u8]) -> Bytes {
    frame_for(name, input, 2, "0123456789abcdef0123456789abcdef-2")
}

fn frame_for(name: &str, input: &[u8], position: u64, key: &str) -> Bytes {
    let mut b = vec![];
    let field = |b: &mut Vec<u8>, v: &[u8]| {
        b.extend((v.len() as u32).to_be_bytes());
        b.extend(v);
    };
    field(&mut b, b"v1");
    b.extend(position.to_be_bytes());
    field(&mut b, name.as_bytes());
    field(&mut b, key.as_bytes());
    field(&mut b, input);
    b.extend(0_u64.to_be_bytes());
    b.into()
}

async fn same_key_requires_the_same_bytes(handler: Vec<u8>) {
    let runtime = Runtime::new(&RuntimeConfig {
        max_instances: 32,
        ..Default::default()
    })
    .unwrap();
    let relay = guests::build_guest("tests/guests/test-actor", "test_actor");
    let data = tempfile::tempdir().unwrap();
    let classes = [("orders", relay), ("order-steps", handler)]
        .into_iter()
        .map(|(name, wasm)| (name.to_owned(), guests::compile(&runtime, &wasm), wasm))
        .collect();
    let svc = ActorService::new(runtime, ActorConfig::new(data.path()), classes).unwrap();
    let run = |body| {
        raw(
            &svc,
            "orders",
            "POST",
            "/relay/wasmkeep-steps/v1/run?to=order-steps/main",
            body,
        )
    };
    assert_eq!(
        raw(
            &svc,
            "order-steps",
            "POST",
            "/wasmkeep-steps/v1/run",
            Bytes::new()
        )
        .await,
        (403, "step caller refused".into())
    );
    assert_eq!(
        raw(
            &svc,
            "orders",
            "POST",
            "/relay/wasmkeep-steps/v1/unknown?to=order-steps/main",
            Bytes::new()
        )
        .await
        .0,
        404
    );
    let wrong_name = raw(
        &svc,
        "orders",
        "POST",
        "/relay/wasmkeep-steps/v1/run?to=order-steps/other",
        frame("ship", b"tea"),
    )
    .await;
    assert_eq!(wrong_name, (403, "step caller refused".into()));
    let actors = data.path().join("state/default/default/actors/order-steps");
    for name in ["main", "other"] {
        let db = actors.join(format!("{name}.db"));
        let start = Instant::now();
        while db.exists() {
            assert!(
                start.elapsed() < Duration::from_secs(2),
                "left {}",
                db.display()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    assert_eq!(run(Bytes::new()).await, (400, "invalid step".into()));
    for (size, status) in [(128, 404), (129, 400)] {
        assert_eq!(run(frame(&"a".repeat(size), b"")).await.0, status);
        let key = format!("{}-0", "k".repeat(size - 2));
        assert_eq!(run(frame_for("unknown", b"", 0, &key)).await.0, status);
    }
    assert_eq!(run(frame("unknown", &vec![0; 65537])).await.0, 400);
    for (size, status) in [(4096_u32, 404), (4097, 400)] {
        let mut event = frame("unknown", b"").to_vec();
        *event.last_mut().unwrap() = 1;
        event.extend(size.to_be_bytes());
        event.resize(event.len() + size as usize, 0);
        assert_eq!(run(event.into()).await.0, status);
    }
    assert_eq!(
        run(vec![0; 133121].into()).await,
        (413, "body exceeds 133120 bytes".into())
    );
    assert_eq!(
        run(frame("unknown", b"")).await,
        (404, "no handler for this definition and step".into())
    );
    assert_eq!(
        run(frame("ship", &vec![1; 65536])).await,
        (422, "invalid or oversized step reply".into())
    );
    // A retry must leave the position free for another attempt.
    let mut charge = frame("charge", b"tea").to_vec();
    charge.pop();
    charge.extend([1, 0, 0, 0, 0]);
    let approved = Bytes::from(charge);
    let retry = run(approved.clone()).await;
    assert_eq!(
        retry,
        (
            200,
            Bytes::from_static(b"\0\0\0\x05retry\0\0\0\x10set PROVIDER_URL\0\0\0\0\0\0\0\0")
        )
    );
    let delete = |id| {
        raw(
            &svc,
            "orders",
            "POST",
            "/relay/wasmkeep-steps/v1/delete?to=order-steps/main",
            id,
        )
    };
    let id = Bytes::from_static(b"0123456789abcdef0123456789abcdef");
    assert_eq!(delete(Bytes::new()).await, (400, "invalid run id".into()));
    // The same position with a timeout settles as a permanent failure.
    let mut timeout = frame("charge", b"tea").to_vec();
    *timeout.last_mut().unwrap() = 2;
    let timeout = Bytes::from(timeout);
    let failure = run(timeout.clone()).await;
    assert_eq!(
        failure,
        (
            200,
            Bytes::from_static(b"\0\0\0\x04fail\0\0\0\x12approval timed out")
        )
    );
    assert_eq!(run(timeout).await, failure);
    assert_eq!(
        run(approved).await,
        (409, "same key with different work".into())
    );
    assert_eq!(delete(id.clone()).await.0, 200);
    let answer = run(frame("ship", b"tea")).await;
    assert_eq!(
        answer,
        (
            200,
            Bytes::from_static(b"\0\0\0\x04done\0\0\0\x0bshipped tea")
        )
    );
    assert_eq!(
        delete("00000000000000000000000000000000".into()).await.0,
        200
    );
    assert_eq!(run(frame("ship", b"tea")).await, answer);
    assert_eq!(
        run(frame("ship", b"coffee")).await,
        (409, "same key with different work".into())
    );
    assert_eq!(delete(id).await.0, 200);
    assert_eq!(run(frame("ship", b"coffee")).await.0, 200);
    assert_eq!(
        delete("0123456789abcdef0123456789abcdef".into()).await.0,
        200
    );
    let later = |input| frame_for("ship", input, u64::MAX, "shop-42-18446744073709551615");
    let mut extended = later(b"tea").to_vec();
    extended.extend(b"\0\0\0\x03USD");
    assert_eq!(run(extended.into()).await.0, 400);
    assert_eq!(run(later(b"tea")).await, answer);
    // A refusal must not discard saved work.
    assert_eq!(
        raw(
            &svc,
            "order-steps",
            "POST",
            "/wasmkeep-steps/v1/run",
            Bytes::new()
        )
        .await
        .0,
        403
    );
    assert_eq!(delete("shop".into()).await.0, 200);
    assert_eq!(run(later(b"coffee")).await.0, 409);
    assert_eq!(delete("shop-42".into()).await.0, 200);
    assert_eq!(run(later(b"coffee")).await.0, 200);

    let db = rusqlite::Connection::open(actors.join("main.db")).unwrap();
    db.execute("UPDATE wasmkeep_step_reply SET form=2", [])
        .unwrap();
    assert_eq!(run(frame("ship", b"tea")).await.0, 500);
    assert_eq!(delete("shop-42".into()).await.0, 500);
    svc.shutdown(Duration::from_secs(5)).await;
}

// Only the payment provider needs a port. Return 503 on the first
// charge attempt. Every client must observe the same four settled steps.
async fn retry_then_ship(app: Vec<u8>, handler: Vec<u8>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/pay", listener.local_addr().unwrap());
    let data = tempfile::tempdir().unwrap();
    let svc = orders(data.path(), app, handler, Some(&url));
    let (tx, mut rx) = tokio::sync::mpsc::channel(2);
    let provider = tokio::spawn(async move {
        for status in [503, 200] {
            let (stream, _) = listener.accept().await.unwrap();
            let send = tx.clone();
            let payment =
                hyper::service::service_fn(move |req: http::Request<hyper::body::Incoming>| {
                    let send = send.clone();
                    async move {
                        let key = req.headers()["idempotency-key"]
                            .to_str()
                            .unwrap()
                            .to_owned();
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        send.send((key, body)).await.unwrap();
                        Ok::<_, Infallible>(
                            http::Response::builder()
                                .status(status)
                                .header("connection", "close")
                                .body(Full::new(Bytes::from_static(b"paid")))
                                .unwrap(),
                        )
                    }
                });
            hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(stream), payment)
                .await
                .unwrap();
        }
    });
    assert_eq!(send(&svc, "POST", "/orders/one", "tea".into()).await.0, 200);
    until(&svc, "waiting_for: approved").await;
    assert_eq!(request(&svc, "POST", "/orders/one/approve").await.0, 200);
    let done = until(&svc, "state: completed").await;
    assert_eq!(
        done,
        "state: completed\npositions: 4\noutput: shipped paid\n"
    );
    provider.await.unwrap();
    let first = rx.recv().await.unwrap();
    assert!(first.0.ends_with("-2") && first.0.len() == 34);
    assert_eq!(first.1, "tea");
    assert_eq!(rx.recv().await.unwrap(), first);
    svc.shutdown(Duration::from_secs(5)).await;
}
