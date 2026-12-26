//! ADR 0049: a split on three nodes sharing a bucket, its source's node
//! killed (no release) inside the change; another node takes the actors over
//! from the bucket and the change resumes from the source's recorded step.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use object_store::{ObjectStore, memory::InMemory};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService, App, ClusterConfig, LeaseConfig};
#[path = "support/guests.rs"]
mod guests;

struct Node {
    addr: SocketAddr,
    service: ActorService,
    kill: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
    _data: tempfile::TempDir,
}
impl Node {
    fn kill(&mut self) {
        let _ = self.kill.take().unwrap().send(());
        self.thread.take().unwrap().join().unwrap();
    }
}
impl Drop for Node {
    fn drop(&mut self) {
        if self.kill.is_some() {
            self.kill();
        }
    }
}
async fn node(id: &'static str, store: Arc<dyn ObjectStore>, wasm: Vec<u8>) -> Node {
    let data = tempfile::tempdir().unwrap();
    let path = data.path().to_owned();
    let (started, ready) = tokio::sync::oneshot::channel();
    let (kill, killed) = tokio::sync::oneshot::channel();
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
            config
                .env
                .extend("kv", [("NODE".into(), id.into())].into_iter().collect());
            config.env.extend(
                "app",
                [("ADMIN_TOKEN".into(), "test-token".into())]
                    .into_iter()
                    .collect(),
            );
            for class in ["kv", "directory"] {
                config.access.set(class, wasmkeep_server::Access::Internal);
            }
            let mut cluster = ClusterConfig::over_one_client(id, format!("http://{addr}"), store);
            cluster.lease = LeaseConfig::new(2000, 400, 200, 100).unwrap();
            cluster.heartbeat = Duration::from_millis(200);
            // c is the observer; it must not take an alarm while b is the designated survivor.
            cluster.alarm_sweep = if id == "c" {
                Duration::from_secs(3600)
            } else {
                Duration::from_millis(200)
            };
            cluster.failover_wait = Some(Duration::ZERO);
            cluster.placement = false;
            config.cluster = Some(cluster);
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
            tokio::spawn(wasmkeep_server::serve(
                listener,
                App {
                    front: None,
                    actors: Some(service.clone()),
                },
                std::future::pending(),
            ));
            started.send((addr, service)).ok().unwrap();
            let _ = killed.await;
        });
        // No drain and no lease release: as on process death.
        rt.shutdown_timeout(Duration::from_secs(2));
    });
    let (addr, service) = ready.await.unwrap();
    Node {
        addr,
        service,
        kill: Some(kill),
        thread: Some(thread),
        _data: data,
    }
}
async fn command(addr: SocketAddr, cmd: &str) -> (u16, String) {
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(
            format!(
                "GET /actor/driver/main/test/{cmd} HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        let mut raw = String::new();
        s.read_to_string(&mut raw).await.unwrap();
        let (h, b) = raw.split_once("\r\n\r\n").unwrap();
        let mut body = b.to_owned();
        if h.to_ascii_lowercase()
            .contains("transfer-encoding: chunked")
        {
            let (mut rest, mut out) = (b, String::new());
            while let Some((n, tail)) = rest.split_once("\r\n") {
                let n = usize::from_str_radix(n, 16).unwrap();
                if n == 0 {
                    break;
                }
                out.push_str(&tail[..n]);
                rest = &tail[n + 2..];
            }
            body = out;
        }
        (h.split_whitespace().nth(1).unwrap().parse().unwrap(), body)
    })
    .await
    .expect("the command timed out")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_resumes_on_another_node_after_its_node_dies() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("wasmkeep_server=warn,wasmkeep_runtime=warn")
        .with_test_writer()
        .try_init();
    let guest = guests::build_guest("../wasmkeep-sdk/tests/shard-guest", "shard_guest");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut a = node("a", store.clone(), guest.clone()).await;
    let b = node("b", store.clone(), guest.clone()).await;
    let c = node("c", store.clone(), guest.clone()).await;
    let (status, body) = command(a.addr, "start-split").await;
    assert_eq!((status, body.as_str()), (200, "ok"));
    // The driver, the keeper, the directory and both shards woke on a.
    assert!(a.service.resident() >= 5, "{} on a", a.service.resident());
    assert_eq!((b.service.resident(), c.service.resident()), (0, 0));
    a.kill();
    // Node b takes the actors over once a's leases run out; until then the
    // command fails and is sent again.
    let mut last = (0, String::new());
    for _ in 0..30 {
        last = command(b.addr, "await-split").await;
        if last == (200, "ok".into()) {
            // The change ended on b, from what a left in the bucket.
            assert!(b.service.resident() >= 5, "{} on b", b.service.resident());
            return;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("the split did not resume: {last:?}");
}

// One test per ADR step, each with both a split and its inverse merge.
// Hooks suspend a real event after the named fact; no polling can miss a
// fast P4..P7 alarm, and no protocol state is manufactured by the test.
macro_rules! cuts {
    ($($name:ident => $step:literal),+ $(,)?) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() { split_and_merge_with_kills($step).await; }
    )+};
}
cuts! {
    p1_intent => "P1",       // asked flushed, before begin
    p2_grant => "P2",        // keeper answered begin; source has not adopted it
    p3_copy => "P3",         // target answered a non-final page; cursor not adopted
    p4_fence => "P4",        // closed flushed, before the last page leaves
    p5_seal => "P5",         // target answered the sealed page; seal not adopted
    p6_commit => "P6",       // keeper answered the directory commit; version not adopted
    p7_open => "P7",         // target answered open durably; source not yet cleaning
    p8_clean => "P8",        // rows/range removed, done answered; before keeper end
}

async fn http(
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
                // A node killed with an app event in flight can answer
                // this host error when its lease guard cuts the guest.
                // Retry the same operation, bounded by the caller's deadline;
                // never turn a missing key or a successful wrong value into a retry.
                Ok(b) if s == 500 && b == "actor error\n" => (503, b),
                Ok(b) => (s, b),
                Err(e) => (503, e.to_string()),
            }
        }
        Err(e) => (503, e.to_string()),
    }
}
async fn get(client: &reqwest::Client, addr: SocketAddr, actor: &str, path: &str) -> (u16, String) {
    http(client, addr, actor, reqwest::Method::GET, path, "").await
}
async fn eventually(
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

async fn split_and_merge_with_kills(step: &'static str) {
    use std::sync::atomic::{AtomicBool, AtomicU16, AtomicUsize, Ordering};
    let _ = tracing_subscriber::fmt()
        .with_env_filter("wasmkeep_server=warn,wasmkeep_runtime=warn")
        .with_test_writer()
        .try_init();
    let guest = guests::build_guest("../wasmkeep-sdk/tests/shard-guest", "shard_guest");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut a = node("a", store.clone(), guest.clone()).await;
    let mut b = node("b", store.clone(), guest.clone()).await;
    let c = node("c", store, guest).await;
    eprintln!("{step}: three nodes ready");
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(35))
        .build()
        .unwrap();
    assert_eq!(
        get(&client, c.addr, "driver/observer", "/matrix/seen").await,
        (200, String::new())
    );
    assert_eq!(
        http(
            &client,
            a.addr,
            "app/operator",
            reqwest::Method::POST,
            "/admin/setup",
            ""
        )
        .await
        .0,
        200
    );
    assert_eq!(
        get(&client, a.addr, "driver/control", "/matrix/warm").await,
        (200, "ok".into())
    );
    let (status, keys) = get(&client, a.addr, "driver/control", "/matrix/keys").await;
    assert_eq!(status, 200);
    let keys: Vec<String> = keys.lines().map(str::to_owned).collect();
    assert_eq!(keys.len(), 16);
    for key in &keys {
        assert_eq!(
            http(
                &client,
                b.addr,
                "app/writer",
                reqwest::Method::PUT,
                &format!("/kv/{key}"),
                "seed"
            )
            .await
            .0,
            200
        );
    }
    assert_eq!(
        get(&client, b.addr, "app/writer", "/kv?prefix=k")
            .await
            .1
            .lines()
            .count(),
        keys.len()
    );
    // The source, target, keeper and directory were all woken on a.
    assert!(a.service.resident() >= 6);
    eprintln!("{step}: seeded {} keys", keys.len());
    let port = Arc::new(AtomicU16::new(b.addr.port()));
    let stop = Arc::new(AtomicBool::new(false));
    let writes = Arc::new(AtomicUsize::new(0));
    let writer = {
        let (client, keys, port, stop, writes) = (
            client.clone(),
            keys.clone(),
            port.clone(),
            stop.clone(),
            writes.clone(),
        );
        tokio::spawn(async move {
            let mut acked: std::collections::BTreeMap<String, String> =
                keys.iter().map(|k| (k.clone(), "seed".into())).collect();
            let mut round = 0;
            let mut retries = 0;
            loop {
                for key in &keys {
                    if stop.load(Ordering::SeqCst) {
                        return (acked, retries);
                    }
                    let deadline = tokio::time::Instant::now() + Duration::from_secs(65);
                    // Check the previous acknowledgement before overwriting it:
                    // a lost write must not be hidden by the next successful PUT.
                    loop {
                        let addr = SocketAddr::from(([127, 0, 0, 1], port.load(Ordering::SeqCst)));
                        let r = get(&client, addr, "app/reader", &format!("/kv/{key}")).await;
                        if r.0 == 200 {
                            assert_eq!(
                                &r.1, &acked[key],
                                "acknowledged value lost before overwrite"
                            );
                            break;
                        }
                        assert_eq!(r.0, 503, "a known key disappeared: {r:?}");
                        retries += 1;
                        assert!(
                            tokio::time::Instant::now() < deadline,
                            "read failed to recover: {r:?}"
                        );
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    let value = format!("value-{round}-{key}");
                    loop {
                        let addr = SocketAddr::from(([127, 0, 0, 1], port.load(Ordering::SeqCst)));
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
                        assert_eq!(r.0, 503, "unexpected write answer: {r:?}");
                        retries += 1;
                        assert!(
                            tokio::time::Instant::now() < deadline,
                            "write failed to recover: {r:?}"
                        );
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    acked.insert(key.clone(), value.clone());
                    writes.fetch_add(1, Ordering::SeqCst);
                    loop {
                        let addr = SocketAddr::from(([127, 0, 0, 1], port.load(Ordering::SeqCst)));
                        let r = get(&client, addr, "app/reader", &format!("/kv/{key}")).await;
                        if r.0 == 200 {
                            assert_eq!(r.1, value, "wrong value during {step}");
                            break;
                        }
                        assert_eq!(r.0, 503, "a known key disappeared: {r:?}");
                        retries += 1;
                        assert!(
                            tokio::time::Instant::now() < deadline,
                            "read failed to recover: {r:?}"
                        );
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                round += 1;
            }
        })
    };
    // Wait for real concurrent traffic before arming the first cut.
    let ready_by = tokio::time::Instant::now() + Duration::from_secs(40);
    while writes.load(Ordering::SeqCst) < 16 {
        assert!(
            !writer.is_finished() && tokio::time::Instant::now() < ready_by,
            "writer failed to start"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for (source, owner, survivor, count, change) in [
        (
            0,
            "a",
            b.addr,
            2,
            "/admin/split?lo=0&at=9223372036854775808",
        ),
        (
            1,
            "b",
            c.addr,
            1,
            "/admin/merge?lo=9223372036854775808&keep=left",
        ),
    ] {
        let addr = if source == 0 { a.addr } else { b.addr };
        assert_eq!(
            get(
                &client,
                addr,
                "driver/control",
                &format!("/matrix/prepare/{source}/{step}")
            )
            .await,
            (200, owner.into())
        );
        eprintln!("{step}: armed source {source} on {owner}");
        let before = writes.load(Ordering::SeqCst);
        let operator = {
            let client = client.clone();
            tokio::spawn(async move {
                http(
                    &client,
                    addr,
                    "app/operator",
                    reqwest::Method::POST,
                    change,
                    "",
                )
                .await
            })
        };
        // Direct ownership probes run concurrently with the writes/change.
        let probe_stop = Arc::new(AtomicBool::new(false));
        let probe = {
            let (client, keys, port, stop) = (
                client.clone(),
                keys.clone(),
                port.clone(),
                probe_stop.clone(),
            );
            tokio::spawn(async move {
                let mut samples = 0;
                while !stop.load(Ordering::SeqCst) {
                    for key in &keys {
                        let addr = SocketAddr::from(([127, 0, 0, 1], port.load(Ordering::SeqCst)));
                        let r = get(
                            &client,
                            addr,
                            "driver/probe",
                            &format!("/matrix/probe/{source}/{key}"),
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
        eventually(
            &client,
            c.addr,
            "driver/observer",
            "/matrix/seen",
            &format!("users.{source} {step} {owner}"),
        )
        .await;
        // The observer proves the event is suspended inside the selected
        // step on this exact node. Shutdown neither drains nor releases.
        if source == 0 {
            a.kill();
        } else {
            b.kill();
        }
        port.store(survivor.port(), Ordering::SeqCst);
        eventually(
            &client,
            survivor,
            "driver/control",
            "/matrix/map",
            &format!("{count} true"),
        )
        .await;
        let result = operator.await.unwrap();
        assert!(matches!(result.0, 200 | 503), "operator: {result:?}");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(40);
        while writes.load(Ordering::SeqCst) < before + 16 {
            assert!(!writer.is_finished(), "writer failed during the change");
            assert!(
                tokio::time::Instant::now() < deadline,
                "writes did not resume"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        probe_stop.store(true, Ordering::SeqCst);
        assert!(probe.await.unwrap() > 0, "no ownership samples");
        // All points are served once once the change has ended.
        for key in &keys {
            assert_eq!(
                get(
                    &client,
                    survivor,
                    "driver/probe",
                    &format!("/matrix/probe/{source}/{key}")
                )
                .await,
                (200, "1".into())
            );
        }
        eprintln!(
            "{step}: {} killed at users.{source}; {count} ranges restored, {} writes acknowledged",
            owner,
            writes.load(Ordering::SeqCst)
        );
    }
    stop.store(true, Ordering::SeqCst);
    let (acked, retries) = writer.await.unwrap();
    for (key, value) in &acked {
        assert_eq!(
            get(&client, c.addr, "app/verify", &format!("/kv/{key}")).await,
            (200, value.clone())
        );
    }
    let (s, list) = get(&client, c.addr, "app/verify", "/kv?prefix=k").await;
    assert_eq!(s, 200);
    let listed: Vec<_> = list.lines().collect();
    assert_eq!(listed, acked.keys().map(String::as_str).collect::<Vec<_>>());
    eprintln!(
        "{step}: {} acknowledged writes, {retries} retries, all last values and the list verified",
        writes.load(Ordering::SeqCst)
    );
}
