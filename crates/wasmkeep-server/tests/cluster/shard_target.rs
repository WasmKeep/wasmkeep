//! ADR 0049, section 5, "the target, any step": a change whose **target**
//! shard's node dies (no drain, no release) inside each step P1 to P8.
//! `shard_cluster.rs` kills the source's node at the same cuts; here the
//! source, the keeper and the directory run on node a, the target alone on
//! node b, and the clients and the observer on node c. The source is held
//! inside the step by the fixture's hook, b is killed, and the source then
//! goes on while b is still dead: its next call to the target fails until
//! another node takes the target over from the bucket.
//!
//! Each step runs twice: a split (`users.0` hands `[2^63, max)` to the new
//! `users.1`) and, after an uncut split, a merge (`users.0` hands its range
//! to `users.1`), so the target is b's in both. One kill per cluster: where
//! the target comes back after a kill depends on who calls it first.
//!
//! The hooks fire after the target's answer, which it gives only once its
//! write is flushed; a target killed inside its own handler, before the
//! flush, is not covered here.
use super::*;
use std::collections::BTreeMap;
use std::sync::atomic::AtomicU64;

/// A node on its own runtime and thread, so that a kill drops every task
/// at once, as a process death does.
pub(super) struct ShardNode {
    pub(super) addr: SocketAddr,
    kill: Option<oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
    _data: tempfile::TempDir,
}
impl ShardNode {
    pub(super) fn kill(&mut self) {
        let _ = self.kill.take().unwrap().send(());
        self.thread.take().unwrap().join().unwrap();
    }
}
impl Drop for ShardNode {
    fn drop(&mut self) {
        if self.kill.is_some() {
            self.kill();
        }
    }
}

async fn shard_node(id: &'static str, store: Arc<dyn ObjectStore>, wasm: Vec<u8>) -> ShardNode {
    shard_node_held(id, store, wasm, None).await
}
/// [`shard_node`], the shard class deployed with `hold` as its
/// `WASMKEEP_SHARD_HOLD`.
pub(super) async fn shard_node_held(
    id: &'static str,
    store: Arc<dyn ObjectStore>,
    wasm: Vec<u8>,
    hold: Option<&'static str>,
) -> ShardNode {
    let data = tempfile::tempdir().unwrap();
    let path = data.path().to_owned();
    let (started, ready) = oneshot::channel();
    let (kill, killed) = oneshot::channel::<()>();
    let thread = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let runtime = Runtime::new(&RuntimeConfig {
                max_instances: 32,
                ..RuntimeConfig::default()
            })
            .unwrap();
            let component = guests::compile(&runtime, &wasm);
            let mut config = ActorConfig::new(path);
            // Every class says which node runs it (`/matrix/node`).
            for class in ["kv", "directory", "driver", "app", "operator"] {
                config
                    .env
                    .extend(class, [("NODE".into(), id.into())].into_iter().collect());
            }
            config.env.extend(
                "app",
                [("ADMIN_TOKEN".into(), "test-token".into())]
                    .into_iter()
                    .collect(),
            );
            if let Some(hold) = hold {
                let hold = ("WASMKEEP_SHARD_HOLD".into(), hold.into());
                config.env.extend("kv", [hold].into_iter().collect());
            }
            for class in ["kv", "directory"] {
                config.access.set(class, wasmkeep_server::Access::Internal);
            }
            let mut cluster = super::cluster_config(id, advertised(addr), store);
            // Longer than a busy runner stands still: a node that loses its lease meanwhile
            // loses the actors that the test has placed there.
            cluster.lease = LeaseConfig::new(4_000, 400, 200, 300).unwrap();
            cluster.heartbeat = Duration::from_millis(200);
            cluster.alarm_sweep = Duration::from_millis(200);
            cluster.failover_wait = Some(Duration::ZERO);
            // Actors wake where they are first asked for, as the test places them.
            cluster.placement = false;
            cluster.restore_wait = Some(Duration::from_secs(1));
            config.cluster = Some(cluster);
            let cluster_port = cluster_listener(&mut config).await;
            let service = ActorService::new(
                runtime,
                config,
                ["kv", "directory", "driver", "app", "operator"]
                    .into_iter()
                    .map(|c| (c.into(), component.clone(), wasm.clone()))
                    .collect(),
            )
            .unwrap();
            service.node_id_checked().await.unwrap();
            spawn_serve(
                listener,
                cluster_port,
                wasmkeep_server::App {
                    front: None,
                    actors: Some(service),
                },
                std::future::pending(),
            );
            started.send(addr).ok().unwrap();
            let _ = killed.await;
        });
        // No drain and no lease release: as on process death.
        rt.shutdown_timeout(Duration::from_secs(2));
    });
    let addr = ready.await.unwrap();
    ShardNode {
        addr,
        kill: Some(kill),
        thread: Some(thread),
        _data: data,
    }
}

pub(super) async fn http(
    client: &reqwest::Client,
    addr: SocketAddr,
    actor: &str,
    method: reqwest::Method,
    path: &str,
    body: &str,
) -> (u16, String) {
    match client
        .request(method, format!("http://{addr}/actor/{actor}{path}"))
        .bearer_auth("test-token")
        .body(body.to_owned())
        .send()
        .await
    {
        Ok(r) => {
            let s = r.status().as_u16();
            match r.text().await {
                // A node killed with an app event in flight can answer this
                // host error when its lease guard cuts the guest: retried
                // like a 503, within the caller's deadline. A missing key or
                // a wrong value is never retried.
                Ok(b) if s == 500 && b == "actor error\n" => (503, b),
                Ok(b) => (s, b),
                Err(e) => (503, e.to_string()),
            }
        }
        Err(e) => (503, e.to_string()),
    }
}
pub(super) async fn get(
    client: &reqwest::Client,
    addr: SocketAddr,
    actor: &str,
    path: &str,
) -> (u16, String) {
    http(client, addr, actor, reqwest::Method::GET, path, "").await
}
pub(super) async fn eventually(
    client: &reqwest::Client,
    addr: SocketAddr,
    actor: &str,
    path: &str,
    want: &str,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(50);
    loop {
        let result = get(client, addr, actor, path).await;
        if result == (200, want.into()) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{path}: {result:?}, want {want}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}
/// [`get`], asked again while the answer is a 503, which says "retry": a node
/// not heard of for its horizon (a machine that stands still is enough) is
/// refused, and the app's client gives a request up after 500 ms. What it
/// answers in the end is the caller's to check, and is never asked again.
async fn answered(
    client: &reqwest::Client,
    addr: SocketAddr,
    actor: &str,
    path: &str,
) -> (u16, String) {
    answered_to(client, addr, actor, reqwest::Method::GET, path, "").await
}
/// [`answered`], for a request that may be sent twice.
async fn answered_to(
    client: &reqwest::Client,
    addr: SocketAddr,
    actor: &str,
    method: reqwest::Method,
    path: &str,
    body: &str,
) -> (u16, String) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(50);
    loop {
        let r = http(client, addr, actor, method.clone(), path, body).await;
        if r.0 != 503 || tokio::time::Instant::now() >= deadline {
            return r;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
/// The node running `address`, asked through `via`'s driver `driver`.
async fn node_of(client: &reqwest::Client, via: SocketAddr, driver: &str, address: &str) -> String {
    let r = answered(client, via, driver, &format!("/matrix/node-of/{address}")).await;
    assert_eq!(r.0, 200, "where is {address}: {r:?}");
    r.1
}
pub(super) async fn operator(
    client: &reqwest::Client,
    addr: SocketAddr,
    change: &str,
) -> (u16, String) {
    http(
        client,
        addr,
        "app/operator",
        reqwest::Method::POST,
        change,
        "",
    )
    .await
}

/// Writes every key in turn through node `addr`, each time checking first
/// that the key still holds its last acknowledged value and after that it
/// holds the new one. Returns the acknowledged values and the retries.
fn writer(
    client: reqwest::Client,
    addr: SocketAddr,
    keys: Vec<String>,
    stop: Arc<AtomicBool>,
    writes: Arc<AtomicU64>,
) -> tokio::task::JoinHandle<(BTreeMap<String, String>, u64)> {
    tokio::spawn(async move {
        let mut acked: BTreeMap<String, String> =
            keys.iter().map(|k| (k.clone(), "seed".into())).collect();
        let mut retries = 0;
        // Reads `key` until it answers, then checks it holds `want`.
        async fn read(
            client: &reqwest::Client,
            addr: SocketAddr,
            key: &str,
            want: &str,
            retries: &mut u64,
        ) {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(65);
            loop {
                let r = get(client, addr, "app/reader", &format!("/kv/{key}")).await;
                if r.0 == 200 {
                    assert_eq!(r.1, want, "{key}: an acknowledged value was lost");
                    return;
                }
                assert_eq!(r.0, 503, "{key}: a known key disappeared: {r:?}");
                *retries += 1;
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "{key}: the read did not recover: {r:?}"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        for round in 0.. {
            for key in &keys {
                if stop.load(Ordering::SeqCst) {
                    return (acked, retries);
                }
                // The previous acknowledgement before overwriting it: a lost
                // write must not be hidden by the next successful PUT.
                read(&client, addr, key, &acked[key], &mut retries).await;
                let value = format!("value-{round}-{key}");
                let deadline = tokio::time::Instant::now() + Duration::from_secs(65);
                loop {
                    let r = http(
                        &client,
                        addr,
                        "app/writer",
                        reqwest::Method::PUT,
                        &format!("/kv/{key}"),
                        &value,
                    )
                    .await;
                    if r.0 == 200 {
                        break;
                    }
                    assert_eq!(r.0, 503, "{key}: unexpected write answer: {r:?}");
                    retries += 1;
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "{key}: the write did not recover: {r:?}"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                acked.insert(key.clone(), value.clone());
                writes.fetch_add(1, Ordering::SeqCst);
                read(&client, addr, key, &value, &mut retries).await;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        unreachable!()
    })
}

#[derive(Clone, Copy, PartialEq)]
enum Leg {
    Split,
    Merge,
}

macro_rules! target_cuts {
    ($($split:ident, $merge:ident => $step:literal),+ $(,)?) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $split() { target_killed($step, Leg::Split).await; }
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $merge() { target_killed($step, Leg::Merge).await; }
    )+};
}
// The cuts of `shard_cluster.rs`, the same hooks.
target_cuts! {
    target_p1_intent_split, target_p1_intent_merge => "P1",
    target_p2_grant_split, target_p2_grant_merge => "P2",
    target_p3_copy_split, target_p3_copy_merge => "P3",
    target_p4_fence_split, target_p4_fence_merge => "P4",
    target_p5_seal_split, target_p5_seal_merge => "P5",
    target_p6_commit_split, target_p6_commit_merge => "P6",
    target_p7_open_split, target_p7_open_merge => "P7",
    target_p8_clean_split, target_p8_clean_merge => "P8",
}

async fn target_killed(step: &'static str, leg: Leg) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("wasmkeep_server=warn,wasmkeep_runtime=warn")
        .with_test_writer()
        .try_init();
    let name = if leg == Leg::Split { "split" } else { "merge" };
    let guest = guests::build_guest("../wasmkeep-sdk/tests/shard-guest", "shard_guest");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = shard_node("a", store.clone(), guest.clone()).await;
    let mut b = shard_node("b", store.clone(), guest.clone()).await;
    let c = shard_node("c", store, guest).await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(35))
        .build()
        .unwrap();
    // Placement: each actor wakes on the node first asked for it.
    assert_eq!(
        answered(&client, c.addr, "driver/observer", "/matrix/seen").await,
        (200, String::new())
    );
    for address in ["kv/users", "directory/shard:users", "kv/users.0"] {
        assert_eq!(node_of(&client, a.addr, "driver/at-a", address).await, "a");
    }
    assert_eq!(
        node_of(&client, b.addr, "driver/at-b", "kv/users.1").await,
        "b"
    );
    assert_eq!(operator(&client, a.addr, "/admin/setup").await.0, 200);
    let (status, keys) = answered(&client, a.addr, "driver/control", "/matrix/keys").await;
    assert_eq!(status, 200);
    let keys: Vec<String> = keys.lines().map(str::to_owned).collect();
    assert_eq!(keys.len(), 16);
    for key in &keys {
        let (put, path) = (reqwest::Method::PUT, format!("/kv/{key}"));
        let r = answered_to(&client, c.addr, "app/writer", put, &path, "seed").await;
        assert_eq!(r.0, 200, "{key}: {r:?}");
    }
    let stop = Arc::new(AtomicBool::new(false));
    let writes = Arc::new(AtomicU64::new(0));
    let writer = writer(
        client.clone(),
        c.addr,
        keys.clone(),
        stop.clone(),
        writes.clone(),
    );
    let wait_for_writes = async |from: u64| {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(40);
        while writes.load(Ordering::SeqCst) < from + 16 {
            assert!(!writer.is_finished(), "{step} {name}: the writer failed");
            assert!(
                tokio::time::Instant::now() < deadline,
                "{step} {name}: writes did not resume"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    wait_for_writes(0).await;
    let (change, count) = match leg {
        Leg::Split => ("/admin/split?lo=0&at=9223372036854775808", 2),
        Leg::Merge => {
            // An uncut split first, under the writes: `users.1` stays on b.
            let r = operator(&client, a.addr, "/admin/split?lo=0&at=9223372036854775808").await;
            // A 503: asked for, and not seen to its end. The map says when it is.
            assert!(matches!(r.0, 200 | 503), "the uncut split: {r:?}");
            eventually(&client, c.addr, "driver/control", "/matrix/map", "2 true").await;
            ("/admin/merge?lo=0&keep=right", 1)
        }
    };
    // The source is users.0 on a in both legs, and the target users.1 on b.
    assert_eq!(
        answered(
            &client,
            a.addr,
            "driver/control",
            &format!("/matrix/prepare/0/{step}/release")
        )
        .await,
        (200, "a".into())
    );
    let before = writes.load(Ordering::SeqCst);
    let operation = {
        let client = client.clone();
        let addr = a.addr;
        tokio::spawn(async move { operator(&client, addr, change).await })
    };
    // Direct probes of both shards, concurrent with the writes and the
    // change: never two of them serving one key.
    let probe_stop = Arc::new(AtomicBool::new(false));
    let probe = {
        let (client, keys, stop, addr) = (client.clone(), keys.clone(), probe_stop.clone(), c.addr);
        tokio::spawn(async move {
            let mut samples = 0;
            while !stop.load(Ordering::SeqCst) {
                for key in &keys {
                    let r = get(
                        &client,
                        addr,
                        "driver/probe",
                        &format!("/matrix/probe/0/{key}"),
                    )
                    .await;
                    assert!(r.0 == 200 || r.0 == 503, "two shards served {key}: {r:?}");
                    if r.0 == 200 {
                        samples += 1;
                    } else {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    if stop.load(Ordering::SeqCst) {
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            samples
        })
    };
    let mark = format!("users.0 {step} a");
    eventually(&client, c.addr, "driver/observer", "/matrix/seen", &mark).await;
    // The source is held inside the step on a. The victim runs the target
    // and nothing else of the change: the source's node is a (the mark),
    // the keeper and the directory are on a, the observer on c.
    assert_eq!(
        node_of(&client, c.addr, "driver/at-c", "kv/users.1").await,
        "b"
    );
    for address in ["kv/users", "directory/shard:users"] {
        assert_eq!(node_of(&client, c.addr, "driver/at-c", address).await, "a");
    }
    assert_eq!(
        node_of(&client, c.addr, "driver/at-c", "driver/observer").await,
        "c"
    );
    b.kill();
    // The source goes on while the target's node is dead.
    assert_eq!(
        http(
            &client,
            c.addr,
            "driver/observer",
            reqwest::Method::POST,
            "/matrix/released",
            &mark
        )
        .await,
        (200, mark.clone())
    );
    eprintln!("{step} {name}: target's node b killed, source released");
    eventually(
        &client,
        c.addr,
        "driver/control",
        "/matrix/map",
        &format!("{count} true"),
    )
    .await;
    let result = operation.await.unwrap();
    assert!(matches!(result.0, 200 | 503), "operator: {result:?}");
    wait_for_writes(before).await;
    probe_stop.store(true, Ordering::SeqCst);
    assert!(probe.await.unwrap() > 0, "no ownership samples");
    // Every point is served once now that the change has ended.
    for key in &keys {
        assert_eq!(
            answered(
                &client,
                c.addr,
                "driver/probe",
                &format!("/matrix/probe/0/{key}")
            )
            .await,
            (200, "1".into()),
            "{key}"
        );
    }
    // The target was taken over by a survivor.
    let now = node_of(&client, c.addr, "driver/at-c", "kv/users.1").await;
    assert!(now == "a" || now == "c", "users.1 now on {now:?}");
    stop.store(true, Ordering::SeqCst);
    let (acked, retries) = writer.await.unwrap();
    for (key, value) in &acked {
        assert_eq!(
            answered(&client, c.addr, "app/verify", &format!("/kv/{key}")).await,
            (200, value.clone()),
            "{key}"
        );
    }
    let (s, list) = answered(&client, c.addr, "app/verify", "/kv?prefix=k").await;
    assert_eq!(s, 200);
    let listed: Vec<_> = list.lines().collect();
    assert_eq!(listed, acked.keys().map(String::as_str).collect::<Vec<_>>());
    eprintln!(
        "{step} {name}: users.1 resumed on {now}; {} acknowledged writes, {retries} retries, \
         last values and the list verified",
        writes.load(Ordering::SeqCst)
    );
    drop(a);
    drop(c);
}
