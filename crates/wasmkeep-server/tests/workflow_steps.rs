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
    settings.push_str("RETENTION_MS=500\n");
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
    let bytes = reply.into_body().collect().await.unwrap().to_bytes();
    (status, bytes)
}

async fn until(svc: &ActorService, expected: &str) -> String {
    let start = Instant::now();
    loop {
        let (status, body) = request(svc, "GET", "/orders/one").await;
        if expected == "deleted" && status == 404 {
            return body;
        }
        assert_eq!(status, 200, "{body}");
        if body.contains(expected) {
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
        wasmkeep_server::env::parse(&format!("{settings}\nRETENTION_MS=1500")).unwrap(),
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
    assert_eq!(
        request(&svc, "POST", "/orders/one/cancel").await,
        (200, "state: cancelled\npositions: 2\n".into())
    );
    assert_eq!(request(&svc, "POST", "/orders/one/approve").await.0, 409);
    until(&svc, "deleted").await;
    svc.shutdown(Duration::from_secs(5)).await;
}

fn frame(name: &str, input: &[u8]) -> Bytes {
    let mut b = vec![];
    let field = |b: &mut Vec<u8>, v: &[u8]| {
        b.extend((v.len() as u32).to_be_bytes());
        b.extend(v);
    };
    field(&mut b, b"v1");
    b.extend(2_u64.to_be_bytes());
    field(&mut b, name.as_bytes());
    field(&mut b, b"0123456789abcdef0123456789abcdef-2");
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
    let wrong_name = raw(
        &svc,
        "orders",
        "POST",
        "/relay/wasmkeep-steps/v1/run?to=order-steps/other",
        frame("ship", b"tea"),
    )
    .await;
    assert_eq!(wrong_name, (403, "step caller refused".into()));
    assert_eq!(run(Bytes::new()).await, (400, "invalid step".into()));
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
    assert_eq!(delete("bad".into()).await, (400, "invalid run id".into()));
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
