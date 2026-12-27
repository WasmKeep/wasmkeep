//! The ordinary Rust client, the named step engine and a handler on the
//! single-node host. The HTTP connection stays in memory.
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
    let (client, server) = tokio::io::duplex(8192);
    let svc = service.clone();
    tokio::spawn(async move {
        let handler = hyper::service::service_fn(move |req| {
            let svc = svc.clone();
            async move { Ok::<_, Infallible>(svc.handle("app", "main", req).await) }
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
    (status, String::from_utf8(bytes.to_vec()).unwrap())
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
