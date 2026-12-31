//! Real leases, reconciliation and HTTP delivery under simulated scheduler
//! advertisement. Deployment tests install selected snapshots explicitly;
//! they do not exercise the bucket follower.
use super::*;
use crate::apps::{AppRef, DeployedVersion};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use sha2::{Digest, Sha256};
use tokio::sync::oneshot;
use wasmkeep_cluster::lease::LeaseConfig;

const WAIT: Duration = Duration::from_secs(15);

struct Fixture {
    store: Arc<dyn ObjectStore>,
    app: AppRef,
    selected: DeployedVersion,
}

impl Fixture {
    async fn new() -> Self {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let app = AppRef::new(store.clone(), "", "default", "default");
        let target = guests::build_guest("tests/guests/job-target", "job_target");
        for (version, path) in [("one", "/ok"), ("two", "/fail")] {
            let mut manifest = crate::apps::Manifest::parse(&format!(
                "wasmkeep-manifest 2\nclass worker {:x}\naccess worker internal\n",
                Sha256::digest(&target)
            ))
            .unwrap();
            let mut definition = job(path);
            definition.timeout_seconds = u16::from(jobs::MAX_TIMEOUT_SECONDS);
            manifest.jobs.insert("digest".into(), definition);
            manifest.assign_job_continuity(None, 1);
            store
                .put(
                    &key(&format!("{version}/worker.wasm")),
                    target.clone().into(),
                )
                .await
                .unwrap();
            store
                .put(
                    &key(&format!("{version}/manifest")),
                    format!("wasmkeep-manifest 11\n{}", manifest.identity()).into(),
                )
                .await
                .unwrap();
        }
        store
            .put(&key("current"), "one 1 3\n".into())
            .await
            .unwrap();
        let selected = app.current().await.unwrap().unwrap();
        // The pointer changes between selection and load. Both nodes must
        // start from the selected pair, not combine its sequence with "two".
        store
            .put(&key("current"), "two 2 3\n".into())
            .await
            .unwrap();
        let selected = app.deployed_version(selected).await.unwrap();
        assert_eq!(selected.current.seq, 1);
        assert_eq!(selected.version.manifest.jobs["digest"].path, "/ok");
        Self {
            store,
            app,
            selected,
        }
    }

    async fn select(&self, version: &str, seq: u64) -> DeployedVersion {
        self.store
            .put(&key("current"), format!("{version} {seq} 3\n").into())
            .await
            .unwrap();
        let selected = self.app.current().await.unwrap().unwrap();
        self.app.deployed_version(selected).await.unwrap()
    }

    async fn pair(&self) -> (Node, Node) {
        let a = Node::start("a", self.store.clone(), &self.selected).await;
        // Only the startup reconciler can create this actor: no operator or
        // target request has been made. Read its actual bucket ownership.
        wait_for_owner(&a.svc, CLASS, "digest").await;
        let b = Node::start("b", self.store.clone(), &self.selected).await;
        tokio::time::timeout(WAIT, async {
            while cluster(&a.svc).address_of("b").is_none()
                || cluster(&b.svc).address_of("a").is_none()
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("both real heartbeat addresses must become reachable");
        assert!(!owns(&b.svc, CLASS, "digest").await);
        // Pin the target on the other node before the scheduler fires.
        assert!(calls(&b.svc).await.is_empty());
        assert!(owns(&b.svc, "worker", "main").await);
        assert!(!owns(&a.svc, "worker", "main").await);
        (a, b)
    }
}

fn key(tail: &str) -> Path {
    Path::from(format!("apps/default/default/{tail}"))
}

struct Node {
    svc: ActorService,
    stop: oneshot::Sender<()>,
    server: tokio::task::JoinHandle<()>,
    _dir: tempfile::TempDir,
}

impl Node {
    async fn start(id: &str, store: Arc<dyn ObjectStore>, loaded: &DeployedVersion) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let mut node = ClusterConfig::over_one_client(id, &url, store);
        node.heartbeat = Duration::from_millis(100);
        node.lease = LeaseConfig::new(3_000, 500, 500, 100).unwrap();
        let runtime = crate::test_runtime();
        let bytes = crate::actor::scheduler::component_bytes().to_vec();
        let scheduler = (
            guests::compile(&runtime, &bytes),
            bytes,
            Version {
                seq: loaded.current.seq,
                manifest: (*loaded.version.manifest).clone(),
            },
        );
        let classes = loaded
            .version
            .classes
            .iter()
            .map(|(name, bytes)| {
                (
                    name.clone(),
                    guests::compile(&runtime, bytes),
                    bytes.clone(),
                )
            })
            .collect();
        let mut config = ActorConfig::new(dir.path());
        config.no_alarms = true;
        config.access = loaded.version.access.clone();
        config.deploy_seq = loaded.current.seq;
        config.cluster = Some(node);
        let svc =
            ActorService::with_scheduler(runtime, config, classes, Some(scheduler), true).unwrap();
        cluster(&svc).scheduler_peers_for_test(&["a", "b"]);
        let (stop, stopped) = oneshot::channel();
        let served = svc.clone();
        let server = tokio::spawn(async move {
            crate::http::serve(listener, served, async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        });
        tokio::time::timeout(WAIT, async {
            cluster(&svc).identity().await.unwrap();
            while !cluster(&svc).node_lease_valid() || svc.not_ready().is_some() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the real node lease and readiness must settle");
        Self {
            svc,
            stop,
            server,
            _dir: dir,
        }
    }

    async fn stop(self) {
        self.svc.shutdown(Duration::from_secs(3)).await;
        self.stop.send(()).unwrap();
        self.server.await.unwrap();
    }
}

fn cluster(svc: &ActorService) -> &Arc<Cluster> {
    svc.inner.cluster.as_ref().unwrap()
}

async fn owns(svc: &ActorService, class: &str, name: &str) -> bool {
    let c = cluster(svc);
    let address = ActorAddress::new("default", class, name).unwrap();
    c.owners
        .names_this_instance(&c.owner_key(&address))
        .await
        .unwrap()
}

async fn wait_for_owner(svc: &ActorService, class: &str, name: &str) {
    tokio::time::timeout(WAIT, async {
        while !owns(svc, class, name).await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("startup reconciliation must acquire the scheduler without traffic");
}

async fn fire(svc: &ActorService) {
    let address = ActorAddress::new("default", CLASS, "digest").unwrap();
    // Disable timer races but deliver the real durable alarm through its
    // mailbox, owner lease, guest callback and normal outgoing HTTP call.
    svc.inner
        .mailboxes
        .submit_wait(&address, WAIT, |state| {
            Box::pin(async move {
                state.alarm(now_ms(), false, false).await;
            })
        })
        .await
        .unwrap();
}

async fn calls(svc: &ActorService) -> Vec<Json> {
    let answer = call(svc, Caller::Command, "worker", "main", "/calls", vec![])
        .await
        .unwrap();
    assert_eq!(answer.status, 200);
    serde_json::from_slice(&answer.body).unwrap()
}

fn install(svc: &ActorService, loaded: &DeployedVersion) {
    let version = &loaded.version;
    let classes: Vec<_> = version
        .classes
        .iter()
        .map(|(name, bytes)| {
            (
                name.clone(),
                guests::compile(svc.runtime(), bytes),
                bytes.clone(),
            )
        })
        .collect();
    svc.apply_deployed_assets(
        version.assets.clone(),
        loaded.current.seq,
        &classes,
        &version.access,
        &version.config,
        &version.requires,
        &version.batched,
        &version.peer_held,
        &version.gated,
        &version.placing,
        None,
        &version.limits,
        Some(version.connections.clone()),
        Some(&version.manifest),
    )
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_reconciles_the_selected_snapshot_and_delivers_to_the_remote_owner() {
    let fixture = Fixture::new().await;
    let (a, b) = fixture.pair().await;
    assert_eq!(a.svc.deploy_seq(), 1);
    assert_eq!(b.svc.deploy_seq(), 1);
    assert_eq!(fixture.app.current().await.unwrap().unwrap().seq, 2);
    let before = ask(&b.svc, "digest", "show", b"").await;
    assert_eq!(before["sequence"], 1);
    assert_eq!(before["job"]["name"], "digest");
    apply(&a.svc).await;
    apply(&b.svc).await;
    ask(&b.svc, "digest", "pause", b"").await;
    assert_eq!(
        ask(&a.svc, "digest", "show", b"").await["job"]["paused"],
        true
    );
    ask(&b.svc, "digest", "resume", b"").await;
    let run = ask(&b.svc, "digest", "run", b"remote-one").await["job"]["active"].clone();
    assert_eq!(run["attempt"], 1);
    fire(&a.svc).await;
    let last = result(&b.svc, "digest").await;
    assert_eq!(last["kind"], "success");
    assert_eq!(last["run"], run);
    assert_eq!(calls(&b.svc).await, [run]);
    assert!(owns(&a.svc, CLASS, "digest").await);
    assert!(owns(&b.svc, "worker", "main").await);
    assert!(!owns(&a.svc, "worker", "main").await);
    assert_eq!(
        ask(&b.svc, "digest", "run", b"remote-one").await["duplicate"],
        true
    );
    b.stop().await;
    a.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clustered_deployment_handoff_fences_waiting_calls_and_rolls_back_content() {
    let fixture = Fixture::new().await;
    let (a, b) = fixture.pair().await;
    let run = ask(&b.svc, "digest", "run", b"before-deploy").await["job"]["active"].clone();
    ask(&b.svc, "digest", "pause", b"").await;
    let target = ActorAddress::new("default", "worker", "main").unwrap();
    let (entered_tx, entered_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let barrier = tokio::spawn(b.svc.inner.mailboxes.submit_wait(&target, WAIT, move |_| {
        Box::pin(async move {
            entered_tx.send(()).unwrap();
            release_rx.await.unwrap();
        })
    }));
    entered_rx.await.unwrap();
    let firing = a.svc.clone();
    let event = tokio::spawn(async move {
        fire(&firing).await;
    });
    tokio::time::timeout(WAIT, async {
        while b.svc.inner.mailboxes.waiting(&target) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the scheduler's real remote call must reach the target mailbox");
    let next = fixture.select("two", 2).await;
    install(&b.svc, &next);
    install(&a.svc, &next);
    release_tx.send(()).unwrap();
    barrier.await.unwrap().unwrap();
    event.await.unwrap();
    let shown = ask(&b.svc, "digest", "show", b"").await;
    assert_eq!(shown["sequence"], 2);
    assert_eq!(shown["job"]["paused"], true);
    assert!(shown["job"]["last"].is_null(), "{shown}");
    assert!(shown["job"]["active"].is_null(), "{shown}");
    assert!(calls(&b.svc).await.is_empty());
    assert!(a.svc.job_command(1, "digest", "resume", b"").await.is_err());
    assert_eq!(
        ask(&b.svc, "digest", "run", b"before-deploy").await["duplicate"],
        true
    );

    // Roll back the content while advancing the deployment sequence.
    let rollback = fixture.select("one", 3).await;
    install(&b.svc, &rollback);
    install(&a.svc, &rollback);
    let shown = ask(&b.svc, "digest", "show", b"").await;
    assert_eq!(shown["sequence"], 3);
    assert_eq!(shown["job"]["paused"], true);
    assert_eq!(
        ask(&b.svc, "digest", "run", b"before-deploy").await["duplicate"],
        true
    );
    ask(&b.svc, "digest", "resume", b"").await;
    let resumed = ask(&b.svc, "digest", "run", b"after-rollback").await["job"]["active"].clone();
    assert_ne!(resumed["run_id"], run["run_id"]);
    fire(&a.svc).await;
    let last = result(&b.svc, "digest").await;
    assert_eq!(last["kind"], "success");
    assert_eq!(last["run"], resumed);
    assert_eq!(calls(&b.svc).await, [resumed]);
    b.stop().await;
    a.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clean_takeover_restores_the_pending_run_and_manual_request_window() {
    let fixture = Fixture::new().await;
    let (a, b) = fixture.pair().await;
    let run = ask(&b.svc, "digest", "run", b"before-takeover").await["job"]["active"].clone();
    ask(&b.svc, "digest", "pause", b"").await;
    assert!(calls(&b.svc).await.is_empty());
    assert!(!owns(&b.svc, CLASS, "digest").await);
    a.stop().await;
    // A clean release, not a claim about a crash with an unknown target outcome.
    // B has never owned this database: the shared bucket restores the row.
    // A's old route can remain briefly after its listener closes. Retry only
    // this read while real membership and ownership reads converge.
    let shown = tokio::time::timeout(WAIT, async {
        loop {
            if let Ok(shown) = b.svc.job_command(1, "digest", "show", b"").await {
                break shown;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the released scheduler must become readable on the surviving node");
    assert_eq!(shown["job"]["active"], run);
    assert_eq!(shown["job"]["paused"], true);
    assert!(owns(&b.svc, CLASS, "digest").await);
    assert_eq!(
        ask(&b.svc, "digest", "run", b"before-takeover").await["duplicate"],
        true
    );
    fire(&b.svc).await;
    let last = result(&b.svc, "digest").await;
    assert_eq!(last["kind"], "success");
    assert_eq!(last["run"], run);
    assert_eq!(last["run"]["attempt"], 1);
    assert_eq!(calls(&b.svc).await, [run]);
    assert_eq!(
        ask(&b.svc, "digest", "run", b"before-takeover").await["duplicate"],
        true
    );
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusing_peer_delays_the_same_attempt_until_it_catches_up() {
    let fixture = Fixture::new().await;
    let (a, b) = fixture.pair().await;
    // Only the scheduler owner has the new sequence. The definition is unchanged.
    let next = fixture.select("one", 2).await;
    install(&a.svc, &next);
    let run = ask(&a.svc, "digest", "run", b"refused").await["job"]["active"].clone();
    for delay in [1000, 2000] {
        let before = now_ms();
        fire(&a.svc).await;
        let shown = ask(&a.svc, "digest", "show", b"").await;
        let row = &shown["job"];
        assert_eq!(row["active"], run, "{row}");
        assert!(
            row["started_ms"].is_null() && row["last"].is_null(),
            "{row}"
        );
        let at = row["wake_ms"].as_u64().unwrap();
        assert!((before + delay..=now_ms() + delay).contains(&at), "{row}");
        assert!(calls(&b.svc).await.is_empty());
        tokio::time::sleep(Duration::from_millis(at.saturating_sub(now_ms()) + 1)).await;
    }
    install(&b.svc, &next);
    fire(&a.svc).await;
    assert_eq!(result(&a.svc, "digest").await["run"], run);
    assert_eq!(calls(&b.svc).await, [run]);
    b.stop().await;
    a.stop().await;
}
