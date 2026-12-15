//! The shipped example's three components, through their public HTTP API.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use std::time::Duration;
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService};
#[path = "support/guests.rs"]
mod guests;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn example_http_api_splits_and_merges() {
    let runtime = Runtime::new(&RuntimeConfig::default()).unwrap();
    let data = tempfile::tempdir().unwrap();
    let mut config = ActorConfig::new(data.path());
    for class in ["kv", "directory"] {
        config.access.set(class, wasmkeep_server::Access::Internal);
    }
    config.env.extend(
        "app",
        [("ADMIN_TOKEN".into(), "test-token".into())]
            .into_iter()
            .collect(),
    );
    let classes = ["kv", "directory", "app"]
        .into_iter()
        .map(|class| {
            let wasm = guests::build_guest(
                &format!("../../examples/sharded-kv/{class}"),
                &format!("sharded_kv_{class}"),
            );
            (class.into(), guests::compile(&runtime, &wasm), wasm)
        })
        .collect();
    let service = ActorService::new(runtime, config, classes).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(wasmkeep_server::serve(listener, service, async {
        let _ = stopped.await;
    }));
    let c = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    let api = format!("http://{addr}/actor/app/main");
    for token in ["", "wrong"] {
        for op in ["setup", "check?highest=1"] {
            assert_eq!(
                c.post(format!("{api}/admin/{op}"))
                    .bearer_auth(token)
                    .send()
                    .await
                    .unwrap()
                    .status(),
                403,
                "{op}"
            );
        }
    }
    for path in ["kv/users", "kv/users.0", "directory/shard:users"] {
        assert!(matches!(
            c.get(format!("http://{addr}/actor/{path}/status"))
                .header("x-wasmkeep-caller", "default/app/main")
                .send()
                .await
                .unwrap()
                .status()
                .as_u16(),
            403 | 404
        ));
    }
    assert_eq!(
        c.post(format!("{api}/admin/setup"))
            .bearer_auth("test-token")
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        c.get(format!("{api}/kv/missing"))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    for i in 0..16 {
        let r = c
            .put(format!("{api}/kv/k{i}"))
            .body(format!("value-{i}"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
        assert!(r.text().await.unwrap().trim().parse::<u64>().unwrap() > 0);
    }
    for path in ["split?lo=no&at=2", "split?lo=0", "merge?lo=0&keep=bad"] {
        assert_eq!(
            c.post(format!("{api}/admin/{path}"))
                .bearer_auth("test-token")
                .send()
                .await
                .unwrap()
                .status(),
            400
        );
    }
    for (change, entries) in [
        ("split?lo=0&at=9223372036854775808", 2),
        ("merge?lo=9223372036854775808&keep=left", 1),
    ] {
        let r = c
            .post(format!("{api}/admin/{change}"))
            .bearer_auth("test-token")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200, "{change}");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let r = c
                .get(format!("{api}/admin/status"))
                .bearer_auth("test-token")
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), 200);
            if r.text().await.unwrap().starts_with("idle ") {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{change} did not finish"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let r = c
            .get(format!("{api}/admin/map"))
            .bearer_auth("test-token")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
        assert_eq!(r.text().await.unwrap().lines().count(), entries);
        for i in 0..16 {
            let r = c.get(format!("{api}/kv/k{i}")).send().await.unwrap();
            assert_eq!(r.status(), 200);
            assert_eq!(r.text().await.unwrap(), format!("value-{i}"));
        }
    }
    // After the split and the merge back, both shards exist: `check` with
    // their highest number is clean (not held, which it reports); without
    // the number it never is.
    let r = c
        .post(format!("{api}/admin/check?highest=1"))
        .bearer_auth("test-token")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.text().await.unwrap(), "not-held 0\nnot-held 1\nclean\n");
    let r = c
        .post(format!("{api}/admin/check"))
        .bearer_auth("test-token")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 409);
    assert!(r.text().await.unwrap().ends_with("not clean\n"));
    let r = c
        .get(format!("{api}/kv?prefix=k1&after=k10"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.text().await.unwrap(), "k11\nk12\nk13\nk14\nk15\n");
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(30), server)
        .await
        .expect("the server did not stop")
        .unwrap()
        .unwrap();
}
