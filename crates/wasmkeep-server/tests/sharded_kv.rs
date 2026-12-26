//! The shipped example's three components, through their public HTTP API.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use std::time::Duration;
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService};
#[path = "support/guests.rs"]
mod guests;
#[path = "support/skips.rs"]
mod skips;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn example_http_api_splits_and_merges() {
    let runtime = Runtime::new(&RuntimeConfig::default()).unwrap();
    let data = tempfile::tempdir().unwrap();
    let mut config = ActorConfig::new(data.path());
    for class in ["kv", "directory", "operator"] {
        config.access.set(class, wasmkeep_server::Access::Internal);
    }
    config.env.extend(
        "app",
        [("ADMIN_TOKEN".into(), "test-token".into())]
            .into_iter()
            .collect(),
    );
    let classes = ["kv", "directory", "app", "operator"]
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
        // The shard that served the key and the map version it served
        // under (bench/shardcheck.py reads them): one shard, users.0.
        assert_eq!(shard_of(&r), Some(("kv/users.0".to_owned(), 1)), "k{i}");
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
        let mut shards = std::collections::BTreeSet::new();
        for i in 0..16 {
            let r = c.get(format!("{api}/kv/k{i}")).send().await.unwrap();
            assert_eq!(r.status(), 200);
            let (shard, version) = shard_of(&r).expect("x-shard and x-shard-map");
            // Every change publishes a newer map version for the ranges it
            // moved.
            assert!(version >= 1, "{change}: k{i} under {version}");
            shards.insert(shard);
            assert_eq!(r.text().await.unwrap(), format!("value-{i}"));
        }
        assert!(
            shards.len() <= entries,
            "{change}: keys answered by {shards:?}"
        );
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

/// The answer's `x-shard` and `x-shard-map` headers, if both are there.
fn shard_of(r: &reqwest::Response) -> Option<(String, u64)> {
    let header = |name| r.headers().get(name)?.to_str().ok();
    Some((
        header("x-shard")?.to_owned(),
        header("x-shard-map")?.parse().ok()?,
    ))
}

/// The Python SDK's mapped client and admin (`examples/py-sharded-kv`, a
/// front in Python, prebuilt by its `build.sh`) against the same Rust
/// classes: four fronts write while the map is split and merged under their
/// writes; every acknowledged write reads back, the listing is whole, and
/// `check` is clean. Skipped when not built, or fails with
/// `WASMKEEP_REQUIRE_LANGS=1` (CI).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn python_front_writes_under_a_split() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("wasmkeep=info")
        .with_test_writer()
        .try_init();
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/py-sharded-kv/sharded-kv.wasm");
    let Some(app) = skips::built(&path) else {
        return;
    };
    let runtime = Runtime::new(&RuntimeConfig {
        // Ten times the default: this build instantiates the Python component in 6 to 11 ms
        // of it on a fast machine, a release build in less than 1.
        cpu_budget: Duration::from_millis(500),
        max_instances: 64,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let data = tempfile::tempdir().unwrap();
    let mut config = ActorConfig::new(data.path());
    for class in ["kv", "directory", "operator"] {
        config.access.set(class, wasmkeep_server::Access::Internal);
    }
    let mut classes: Vec<_> = ["kv", "directory", "operator"]
        .into_iter()
        .map(|class| {
            let wasm = guests::build_guest(
                &format!("../../examples/sharded-kv/{class}"),
                &format!("sharded_kv_{class}"),
            );
            (class.into(), guests::compile(&runtime, &wasm), wasm)
        })
        .collect();
    classes.push(("app".into(), guests::compile(&runtime, &app), app));
    let service = ActorService::new(runtime, config, classes).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(wasmkeep_server::serve(listener, service, async {
        let _ = stopped.await;
    }));
    let c = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(60))
        .build()
        .unwrap();
    let api = format!("http://{addr}/actor/app");
    let send = async |method: &str, url: String, body: String| {
        let r = c
            .request(method.parse().unwrap(), url)
            .body(body)
            .send()
            .await
            .unwrap();
        (r.status().as_u16(), r.text().await.unwrap())
    };
    let idle = async |what: &str| {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        loop {
            let (status, body) =
                send("GET", format!("{api}/main/admin/status"), String::new()).await;
            assert_eq!(status, 200, "{body}");
            if body.starts_with("idle ") {
                return body;
            }
            assert!(tokio::time::Instant::now() < deadline, "{what}: {body}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    assert_eq!(
        send("POST", format!("{api}/main/admin/setup?n=2"), String::new()).await,
        (200, "2\n".into())
    );
    let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut writers = Vec::new();
    for w in 0..4 {
        let (c, api, done) = (c.clone(), api.clone(), done.clone());
        writers.push(tokio::spawn(async move {
            let mut written = std::collections::BTreeMap::new();
            let mut i = 0;
            while !done.load(std::sync::atomic::Ordering::Relaxed) || i < 10 {
                let key = format!("w{w}-{i:04}");
                let r = c
                    .put(format!("{api}/w{w}/kv/{key}"))
                    .body(format!("v{i}"))
                    .send()
                    .await
                    .unwrap();
                let status = r.status();
                let body = r.text().await.unwrap();
                assert_eq!(status, 200, "PUT {key}: {body}");
                written.insert(key, format!("v{i}"));
                i += 1;
            }
            written
        }));
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let (status, body) = send(
        "POST",
        format!("{api}/main/admin/split?lo=0&at=4611686018427387904"),
        String::new(),
    )
    .await;
    assert_eq!(status, 200, "split: {body}");
    assert!(idle("the split").await.starts_with("idle 3\n"));
    let (status, body) = send(
        "POST",
        format!("{api}/main/admin/merge?lo=4611686018427387904&keep=left"),
        String::new(),
    )
    .await;
    assert_eq!(status, 200, "merge: {body}");
    idle("the merge").await;
    done.store(true, std::sync::atomic::Ordering::Relaxed);
    let mut all = std::collections::BTreeMap::new();
    for w in writers {
        all.extend(w.await.unwrap());
    }
    for (key, value) in &all {
        assert_eq!(
            send("GET", format!("{api}/main/kv/{key}"), String::new()).await,
            (200, value.clone()),
            "{key}"
        );
    }
    let (status, listed) = send("GET", format!("{api}/main/kv?prefix=w"), String::new()).await;
    assert_eq!(status, 200);
    assert_eq!(
        listed.lines().map(str::to_owned).collect::<Vec<_>>(),
        all.keys().cloned().collect::<Vec<_>>()
    );
    let (_, status_text) = send("GET", format!("{api}/main/admin/status"), String::new()).await;
    let rows: u64 = status_text
        .lines()
        .skip(1)
        .map(|l| l.rsplit(' ').next().unwrap().parse::<u64>().unwrap())
        .sum();
    assert_eq!(rows, all.len() as u64, "{status_text}");
    assert_eq!(
        send(
            "POST",
            format!("{api}/main/admin/check?highest=2"),
            String::new()
        )
        .await,
        (200, "not-held 0\nnot-held 1\nnot-held 2\nclean\n".into())
    );
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(30), server)
        .await
        .expect("the server did not stop")
        .unwrap()
        .unwrap();
}
