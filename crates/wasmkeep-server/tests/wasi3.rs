//! The WASI 0.3 world, experimental (ADR 0048 and its amendment of
//! 2026-12-05): actor classes built for it, on a node that opted in, beside
//! classes built for 0.2; the refusals without the opt-in; the event's
//! rules (the CPU budget, the wall, nothing after the event, the egress
//! check, the body cap); and the deploy's checks (the word `wasi3`, and
//! ADR 0052's refusal of an import this build does not link, for a
//! component given, kept or rolled back to).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::apps::{AppRef, Changes, DeployError};
use wasmkeep_server::{ActorConfig, ActorService};

#[path = "support/guests.rs"]
mod guests;

fn counter_p3() -> &'static [u8] {
    static WASM: OnceLock<Vec<u8>> = OnceLock::new();
    WASM.get_or_init(|| guests::build_guest("../../examples/counter-p3", "counter_p3"))
}

fn probe() -> &'static [u8] {
    static WASM: OnceLock<Vec<u8>> = OnceLock::new();
    WASM.get_or_init(|| guests::build_guest("tests/guests/wasi3-actor", "wasi3_actor"))
}

fn counter() -> &'static [u8] {
    static WASM: OnceLock<Vec<u8>> = OnceLock::new();
    WASM.get_or_init(|| guests::build_guest("../../examples/counter", "counter"))
}

fn runtime(wasi3: bool) -> Runtime {
    Runtime::new(&RuntimeConfig {
        max_instances: 32,
        experimental_wasi_0_3: wasi3,
        ..RuntimeConfig::default()
    })
    .unwrap()
}

/// An opted-in node serving `classes`, each `(name, wasm)`.
async fn start(data: &Path, classes: &[(&str, &[u8])]) -> SocketAddr {
    let runtime = runtime(true);
    let classes = classes
        .iter()
        .map(|(name, wasm)| {
            (
                (*name).to_owned(),
                runtime.compile(wasm).unwrap(),
                wasm.to_vec(),
            )
        })
        .collect();
    let service = ActorService::new(runtime, ActorConfig::new(data), classes).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    std::mem::forget(stop); // serve for the rest of the test process
    tokio::spawn(wasmkeep_server::serve(listener, service, async {
        let _ = stopped.await;
    }));
    addr
}

/// `(status, body)` of a request with `Connection: close`.
async fn request(addr: SocketAddr, method: &str, path: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let raw = String::from_utf8_lossy(&raw).into_owned();
    let status = raw.split_whitespace().nth(1).unwrap().parse().unwrap();
    let body = raw.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    let body = if raw
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        let mut out = String::new();
        let mut rest = body;
        while let Some((size, tail)) = rest.split_once("\r\n") {
            let n = usize::from_str_radix(size.trim(), 16).unwrap_or(0);
            if n == 0 {
                break;
            }
            out.push_str(&tail[..n]);
            rest = &tail[n + 2..];
        }
        out
    } else {
        body.to_owned()
    };
    (status, body)
}

async fn value(addr: SocketAddr, method: &str, path: &str) -> u64 {
    let (status, body) = request(addr, method, path).await;
    assert_eq!(status, 200, "{body}");
    body.trim().parse().unwrap_or_else(|_| panic!("{body:?}"))
}

/// ADR 0048's second readiness condition, on the pinned Wasmtime: the Rust
/// counter built for 0.3 serves 100 concurrent requests to one actor and
/// answers exactly 1 to 100, beside a 0.2 counter in the same process.
#[tokio::test(flavor = "multi_thread")]
async fn a_0_3_counter_serves_beside_a_0_2_one_one_event_at_a_time() {
    let data = tempfile::tempdir().unwrap();
    let addr = start(data.path(), &[("p3", counter_p3()), ("p2", counter())]).await;
    assert_eq!(value(addr, "GET", "/actor/p3/a").await, 0);
    for expected in 1..=3 {
        assert_eq!(value(addr, "POST", "/actor/p3/a").await, expected);
    }
    assert_eq!(value(addr, "GET", "/actor/p3/b").await, 0);
    assert_eq!(value(addr, "POST", "/actor/p2/a").await, 1);
    assert_eq!(request(addr, "PUT", "/actor/p3/a").await.0, 405);

    let tasks: Vec<_> = (0..100)
        .map(|_| tokio::spawn(async move { value(addr, "POST", "/actor/p3/hot").await }))
        .collect();
    let mut seen = Vec::new();
    for t in tasks {
        seen.push(t.await.unwrap());
    }
    seen.sort_unstable();
    assert_eq!(seen, (1..=100).collect::<Vec<u64>>());
    assert_eq!(value(addr, "GET", "/actor/p3/hot").await, 100);
}

/// The state of a 0.3 actor survives the process, as a 0.2 actor's does.
#[tokio::test(flavor = "multi_thread")]
async fn a_0_3_actors_state_survives_a_restart() {
    let data = tempfile::tempdir().unwrap();
    let addr = start(data.path(), &[("p3", counter_p3())]).await;
    for _ in 0..3 {
        value(addr, "POST", "/actor/p3/a").await;
    }
    let again = start(data.path(), &[("p3", counter_p3())]).await;
    assert_eq!(value(again, "GET", "/actor/p3/a").await, 3);
}

/// A 0.3 actor is told its incarnation as a 0.2 one is (ADR 0049, amendment
/// of 2026-12-22). It has an instance per event, and reads the value from
/// its database once per hold all the same: a read would fail here.
#[tokio::test(flavor = "multi_thread")]
async fn a_0_3_actor_is_told_its_incarnation_read_once() {
    let data = tempfile::tempdir().unwrap();
    let test_actor = guests::build_guest("tests/guests/test-actor", "test_actor");
    let addr = start(data.path(), &[("p3", probe()), ("t", &test_actor)]).await;
    let ask = "/actor/t/maker/call?to=p3/a&path=%2F%3Fheader%3Dx-wasmkeep-incarnation";
    let (status, first) = request(addr, "POST", ask).await;
    let value = first.trim().strip_prefix("200:").unwrap();
    assert_eq!((status, value.len()), (200, 18), "{first}");
    assert!(value.ends_with(".0"), "{first}");
    wasmkeep_storage::faults::fail_next("meta:life");
    assert_eq!(request(addr, "POST", ask).await, (200, first));
}

/// Without the opt-in the engine refuses a 0.3 component, naming the
/// import and the flag, before Wasmtime's own validation would; a 0.2
/// component is compiled as before. A node with it refuses a component
/// importing an interface of 0.3 it does not provide, by name.
#[test]
fn without_the_opt_in_a_0_3_component_is_refused_naming_the_flag() {
    let e = runtime(false)
        .compile(counter_p3())
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("--experimental-wasi-0-3") && e.contains("wasi:") && e.contains("@0.3."),
        "{e}"
    );
    runtime(false).compile(counter()).unwrap();

    let on = runtime(true);
    for import in ["wasi:sockets/types@0.3.0", "wasi:filesystem/preopens@0.3.0"] {
        let wasm =
            wat::parse_str(format!(r#"(component (import "{import}" (instance)))"#)).unwrap();
        let component = on.compile(&wasm).unwrap();
        let (class, e) = ActorService::validate(&on, &[("bad".into(), component)]).unwrap_err();
        assert_eq!(class, "bad");
        assert!(
            e.contains(import) && e.contains("does not provide"),
            "{import}: {e}"
        );
    }
}

/// A suspended task is not charged to the CPU budget; guest CPU is, and
/// the instance is discarded, the node serving on. The wall cuts an event
/// that waits too long.
#[tokio::test(flavor = "multi_thread")]
async fn the_cpu_budget_and_the_wall_hold() {
    let data = tempfile::tempdir().unwrap();
    let addr = start(data.path(), &[("t", probe())]).await;
    assert_eq!(value(addr, "POST", "/actor/t/a?sleep=200").await, 1);
    let (status, _) = request(addr, "POST", "/actor/t/a?spin").await;
    assert_eq!(status, 500);
    assert_eq!(value(addr, "POST", "/actor/t/a").await, 2);
}

/// Work a guest leaves when its event ends never runs (ADR 0048, section
/// 4): the task's write is not in a later event, and the next event starts
/// on a fresh instance.
#[tokio::test(flavor = "multi_thread")]
async fn work_left_behind_never_runs() {
    let data = tempfile::tempdir().unwrap();
    let addr = start(data.path(), &[("t", probe())]).await;
    assert_eq!(value(addr, "POST", "/actor/t/a?bg=50").await, 1);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(value(addr, "GET", "/actor/t/a?sleep=100").await, 1);
    assert_eq!(value(addr, "POST", "/actor/t/a").await, 2);
}

/// Outbound HTTP from a 0.3 guest goes through the node's egress check: a
/// loopback address the policy does not allow is refused before any
/// connection, as for a 0.2 guest.
#[tokio::test(flavor = "multi_thread")]
async fn outbound_http_goes_through_the_egress_check() {
    let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = target.local_addr().unwrap().port();
    let accepted = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(2), target.accept())
            .await
            .is_ok()
    });
    let data = tempfile::tempdir().unwrap();
    let addr = start(data.path(), &[("t", probe())]).await;
    let (status, body) = request(addr, "GET", &format!("/actor/t/a?fetch=127.0.0.1:{port}")).await;
    assert_eq!(status, 200, "{body}");
    assert!(body.starts_with("error: "), "{body}");
    assert!(
        !accepted.await.unwrap(),
        "the guest reached a refused address"
    );
}

/// The response body is read whole before it goes out, at most 16 MiB:
/// past that the event fails, and the node serves on.
#[tokio::test(flavor = "multi_thread")]
async fn a_body_over_the_cap_fails_the_event() {
    let data = tempfile::tempdir().unwrap();
    let addr = start(data.path(), &[("t", probe())]).await;
    assert_eq!(request(addr, "GET", "/actor/t/a?big").await.0, 500);
    assert_eq!(value(addr, "POST", "/actor/t/a").await, 1);
}

/// A synchronous export of a 0.3 guest (`on-alarm`) that waits on a 0.3
/// import does not take the node down: the alarm runs or fails, and the
/// actor serves on.
#[tokio::test(flavor = "multi_thread")]
async fn a_synchronous_hook_awaiting_a_0_3_import_leaves_the_node_serving() {
    let data = tempfile::tempdir().unwrap();
    let addr = start(data.path(), &[("t", probe())]).await;
    assert_eq!(value(addr, "POST", "/actor/t/a?alarm").await, 1);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let now = value(addr, "GET", "/actor/t/a").await;
    assert!(now == 1 || now == 101, "{now}");
    assert_eq!(value(addr, "POST", "/actor/t/b").await, 1);
}

/// A live heartbeat of node `id` serving `default/shop` with `words`.
async fn heartbeat(store: &Arc<dyn ObjectStore>, id: &str, words: &str) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let body = format!(
        "wasmkeep-node 3\nlive test\n{now}\n{id}\nhttp://10.0.0.9:8080\n{}\ndefault/shop\n\n\nserving\nsecrets\n{words}\n",
        wasmkeep_cluster::VERSION
    );
    store
        .put(
            &format!("nodes/{id}").as_str().into(),
            body.into_bytes().into(),
        )
        .await
        .unwrap();
}

const WORDS: &str = "take front handoff ends flush rate_limits restore actor-restore \
                     recorded-head multi-app assets blobs place apart genfloor connect";

/// ADR 0048, amendment, section 6: a version holding a 0.3 component is
/// deployed only while every live node of the app announces `wasi3`.
#[tokio::test]
async fn a_deploy_of_a_0_3_component_needs_wasi3_on_every_live_node() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = runtime(true);
    // Finalized, as an app with nodes is.
    let floor = wasmkeep_cluster::app_format::floor::OLDEST;
    let body = wasmkeep_cluster::app_format::floor::encode(floor);
    let key = "formats/default/shop/floor".into();
    store.put(&key, body.into()).await.unwrap();
    heartbeat(&store, "n1", &format!("{WORDS} wasi3")).await;
    heartbeat(&store, "n2", WORDS).await;
    let e = app
        .deploy(&rt, vec![("p3".into(), counter_p3().to_vec())])
        .await
        .unwrap_err();
    assert!(
        matches!(&e, DeployError::NodesWithoutWasi3 { nodes, .. } if nodes == "n2"),
        "{e}"
    );
    assert!(e.to_string().contains("--experimental-wasi-0-3"), "{e}");
    // A 0.2 class deploys beside such a node.
    app.deploy(&rt, vec![("p2".into(), counter().to_vec())])
        .await
        .unwrap();
    heartbeat(&store, "n2", &format!("{WORDS} wasi3")).await;
    app.deploy(
        &rt,
        vec![
            ("p2".into(), counter().to_vec()),
            ("p3".into(), counter_p3().to_vec()),
        ],
    )
    .await
    .unwrap();
    // Keeping it in the next version needs the word as well.
    heartbeat(&store, "n2", WORDS).await;
    let kept = Changes {
        expire: vec![("p2".into(), Some(3600))],
        ..Changes::default()
    };
    let e = app.deploy_changes(&rt, kept).await.unwrap_err();
    assert!(matches!(e, DeployError::NodesWithoutWasi3 { .. }), "{e}");
}

/// A component built for a newer `wasmkeep`: it imports an interface this
/// build does not link.
fn from_a_newer_wasmkeep() -> Vec<u8> {
    wat::parse_str(
        r#"(component
            (import "wasmkeep:actor/storage@0.2.0" (instance))
            (import "wasmkeep:actor/storage-async@0.3.0" (instance)))"#,
    )
    .unwrap()
}

/// ADR 0052, section 9: every component a deploy publishes or brings back
/// is refused if it imports a `wasmkeep:*` interface this build does not
/// link, whatever the live nodes announce: given, kept, or rolled back to.
#[tokio::test]
async fn a_component_importing_what_this_build_does_not_link_is_refused() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = runtime(true);
    let refused = |e: &DeployError, who: &str| {
        let e = e.to_string();
        assert!(
            e.contains(&format!(
                "{who} imports `wasmkeep:actor/storage-async@0.3.0`, which this wasmkeep"
            )) && e.contains("Nothing was written"),
            "{e}"
        );
    };

    // Given.
    let e = app
        .deploy(&rt, vec![("c".into(), from_a_newer_wasmkeep())])
        .await
        .unwrap_err();
    refused(&e, "class c");

    // Kept: v1's component replaced in the bucket as a newer deployer
    // would have written it, then a deploy that keeps it.
    let v1 = app
        .deploy(&rt, vec![("c".into(), counter().to_vec())])
        .await
        .unwrap();
    let key = format!("apps/default/shop/{}/c.wasm", v1.version);
    store
        .put(&key.as_str().into(), from_a_newer_wasmkeep().into())
        .await
        .unwrap();
    let kept = Changes {
        expire: vec![("c".into(), Some(3600))],
        ..Changes::default()
    };
    let e = app.deploy_changes(&rt, kept).await.unwrap_err();
    refused(&e, "class c");
    assert_eq!(app.current().await.unwrap().unwrap().version, v1.version);

    // Rolled back to: v2 replaces the class, then v1 (holding the newer
    // component) is refused as the rollback's target.
    let v2 = app
        .deploy(&rt, vec![("d".into(), counter().to_vec())])
        .await
        .unwrap();
    let e = app.rollback(false).await.unwrap_err();
    refused(&e, "class c");
    assert_eq!(app.current().await.unwrap().unwrap().version, v2.version);

    // With every word announced, the same.
    heartbeat(&store, "n1", &format!("{WORDS} wasi3")).await;
    let e = app.rollback(false).await.unwrap_err();
    refused(&e, "class c");
}

/// The engine's live fiber stacks and component instances, as its pooling
/// allocator counts them.
fn stacks(engine: &wasmtime::Engine) -> (usize, u64) {
    let m = engine.pooling_allocator_metrics().unwrap();
    (m.stacks(), m.component_instances())
}

/// #546: a 0.3 actor holds one fiber stack during its event, as a 0.2
/// actor does, so the stack pool sized to the instance pool is enough on
/// an opted-in node. 100 concurrent requests to one actor never hold more
/// than one; 24 actors each suspended mid-event (a wait on a 0.3 clock, a
/// task left behind, an alarm set) hold one each; none is held after the
/// events, the instances being discarded.
#[tokio::test(flavor = "multi_thread")]
async fn a_0_3_actor_holds_one_fiber_stack() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    const ACTORS: u64 = 24;
    let data = tempfile::tempdir().unwrap();
    let rt = runtime(true);
    let engine = rt.engine().clone();
    let classes = [("p3", counter_p3()), ("t", probe())]
        .into_iter()
        .map(|(name, wasm)| (name.to_owned(), rt.compile(wasm).unwrap(), wasm.to_vec()))
        .collect();
    let service = ActorService::new(rt, ActorConfig::new(data.path()), classes).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    std::mem::forget(stop); // serve for the rest of the test process
    tokio::spawn(wasmkeep_server::serve(listener, service, async {
        let _ = stopped.await;
    }));

    // One actor, 100 concurrent requests: the sampler may miss a peak,
    // never invent one.
    let peak = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(AtomicBool::new(false));
    let sampler = {
        let (peak, done, engine) = (Arc::clone(&peak), Arc::clone(&done), engine.clone());
        std::thread::spawn(move || {
            while !done.load(Ordering::Relaxed) {
                peak.fetch_max(stacks(&engine).0, Ordering::Relaxed);
                std::thread::sleep(Duration::from_micros(100));
            }
        })
    };
    let tasks: Vec<_> = (0..100)
        .map(|_| tokio::spawn(async move { value(addr, "POST", "/actor/p3/hot").await }))
        .collect();
    for t in tasks {
        t.await.unwrap();
    }
    done.store(true, Ordering::Relaxed);
    sampler.join().unwrap();
    assert!(peak.load(Ordering::Relaxed) <= 1, "{peak:?}");

    // 24 actors suspended mid-event at once, each in one of three ways.
    let tasks: Vec<_> = (0..ACTORS)
        .map(|i| {
            let how = ["sleep=1500", "bg=50&sleep=1500", "alarm&sleep=1500"][(i % 3) as usize];
            let path = format!("/actor/t/a{i}?{how}");
            tokio::spawn(async move { request(addr, "POST", &path).await })
        })
        .collect();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while (stacks(&engine).0 as u64) < ACTORS {
        assert!(
            std::time::Instant::now() < deadline,
            "{:?}",
            stacks(&engine)
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let (held, instances) = stacks(&engine);
    // An instance exists before its stack is taken, so wait for the
    // stacks, then check they are exactly one per instance.
    assert_eq!(
        (held as u64, instances),
        (ACTORS, ACTORS),
        "one stack per suspended 0.3 instance"
    );
    for t in tasks {
        let (status, body) = t.await.unwrap();
        assert_eq!(status, 200, "{body}");
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while stacks(&engine) != (0, 0) {
        assert!(
            std::time::Instant::now() < deadline,
            "{:?}",
            stacks(&engine)
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[path = "support/hooked_bucket.rs"]
mod hooked_bucket;

#[tokio::test]
async fn a_gated_wasi3_deploy_names_the_class_and_how_to_fix_it() {
    use wasmkeep_server::apps::Writes;

    let app = AppRef::new(Arc::new(InMemory::new()), "", "default", "shop");
    let rt = runtime(true);
    let changes = |mode| Changes {
        classes: Some(vec![("orders".into(), probe().to_vec())]),
        writes: vec![("orders".into(), mode)],
        ..Changes::default()
    };
    let e = app
        .deploy_changes(&rt, changes(Writes::Gated))
        .await
        .unwrap_err();
    let text = e.to_string();
    assert!(
        matches!(e, DeployError::Refused(_))
            && text.contains("class orders")
            && text.contains("WASI 0.3")
            && text.contains("writes = \"gated\"")
            && text.contains("Build it for WASI 0.2, or use another mode of writes"),
        "{text}"
    );
    assert!(app.current().await.unwrap().is_none());
    app.deploy_changes(&rt, changes(Writes::Strict))
        .await
        .unwrap();
}

/// Strict answers a plain write at once but keeps the actor until the
/// upload ends. The next read sees the restore if that upload fails.
#[tokio::test(flavor = "multi_thread")]
async fn serving_a_gated_wasi3_class_warns_and_runs_it_strict() {
    use hooked_bucket::{Op, When};
    use tokio::time::timeout;

    const PATH: &str = "/actor/orders/x";
    const LIMIT: Duration = Duration::from_secs(10);
    let log = tempfile::NamedTempFile::new().unwrap();
    let to = log.reopen().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || to.try_clone().unwrap())
        .finish();

    let (release, held) = tokio::sync::watch::channel(false);
    let (sent, mut attempts) = tokio::sync::watch::channel(Vec::<String>::new());
    let bucket = hooked_bucket::Shared::new(0).hooked(move |op, key, when| {
        if op == Op::Put && when == When::Before && key.contains("/wal/") {
            let mut held = held.clone();
            sent.send_modify(|keys| keys.push(key.to_string()));
            return Box::pin(async move {
                held.wait_for(|go| *go).await.unwrap();
                Err(hooked_bucket::lost())
            });
        }
        Box::pin(std::future::ready(Ok(())))
    });

    let data = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut config = ActorConfig::new(data.path());
    config.gated.insert("orders".into());
    config.mailbox.queue_capacity = 1;
    let mut cluster =
        wasmkeep_server::ClusterConfig::over_one_client("a", format!("http://{addr}"), bucket);
    cluster.lease = wasmkeep_server::LeaseConfig::new(3_000, 200, 200, 100).unwrap();
    cluster.heartbeat = Duration::from_millis(100);
    config.cluster = Some(cluster);
    let rt = runtime(true);
    let class = (
        "orders".into(),
        rt.compile(probe()).unwrap(),
        probe().to_vec(),
    );
    let service = tracing::subscriber::with_default(subscriber, || {
        ActorService::new(rt, config, vec![class]).unwrap()
    });
    let log = std::fs::read_to_string(log.path()).unwrap();
    assert!(
        log.lines().any(|line| line.contains("WARN")
            && line.contains("class=orders")
            && line.contains("writes = \"gated\"")
            && line.contains("WASI 0.3 and runs strict")),
        "{log}"
    );
    service.node_id_checked().await.unwrap();
    tokio::spawn(wasmkeep_server::serve(
        listener,
        service,
        std::future::pending(),
    ));

    assert_eq!(
        timeout(LIMIT, value(addr, "POST", PATH))
            .await
            .expect("answer held"),
        1
    );
    timeout(LIMIT, attempts.wait_for(|keys| !keys.is_empty()))
        .await
        .expect("no upload")
        .unwrap();

    // One read fills the only queue slot. The other proves it is full.
    let mut reads = tokio::task::JoinSet::new();
    for _ in 0..2 {
        reads.spawn(request(addr, "GET", PATH));
    }
    let first = timeout(LIMIT, reads.join_next())
        .await
        .expect("no refusal")
        .unwrap()
        .unwrap();
    assert_eq!(first, (429, "actor overloaded\n".into()));
    release.send_replace(true);
    let queued = timeout(LIMIT, reads.join_next())
        .await
        .expect("no read after restore")
        .unwrap()
        .unwrap();
    assert_eq!(queued, (200, "0\n".into()));
    // The tries of the write alone: the read finds no table, creates it, and
    // uploads that in its own tenure.
    let attempts = attempts.borrow();
    let tries = attempts.iter().filter(|key| **key == attempts[0]).count();
    assert_eq!(
        u32::try_from(tries).unwrap(),
        wasmkeep_cluster::tenure::UPLOAD_ATTEMPTS,
        "{attempts:?}"
    );
}
