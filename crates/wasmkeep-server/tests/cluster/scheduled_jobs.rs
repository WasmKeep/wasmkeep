//! Public startup, bucket follower and backup executor with the packaged
//! scheduler. Run at the real format-11 floor with next-release-suites.sh.
//! These tests neither install a private snapshot nor bypass support gates.
use super::app_delete::{app_node_configured, app_node_following, app_ref};
use super::asks::answers;
use super::restore::archive_command;
use super::*;
use object_store::ObjectStoreExt as _;
use serde_json::Value as Json;
use std::collections::BTreeMap;
use wasmkeep_cluster::node_lease::OwnerRecord;
use wasmkeep_cluster::object_store::ObjectStoreBucket;
use wasmkeep_server::apps::{
    Changes, Current,
    jobs::{Job, ScheduleSet},
};
use wasmkeep_server::asks::{Ask, Call, Called, Carried, JobCall};

const JOB: &str = "nightly";
const REQUEST: &str = "activation-proof";

fn available() -> bool {
    let needed = wasmkeep_cluster::app_format::floor::Minor {
        major: 0,
        minor: 26,
    };
    if !skips::need(
        wasmkeep_cluster::upgrade::this_minor().unwrap() >= needed,
        "scheduled-job format floor 0.26",
    ) {
        return false;
    }
    if !wasmkeep_cluster::membership::RUNS_JOBS {
        panic!("activation candidate required");
    }
    true
}

fn schedules(path: &str) -> ScheduleSet {
    ScheduleSet {
        jobs: BTreeMap::from([(
            JOB.into(),
            Job {
                cron: "0 0 1 1 *".into(),
                timezone: "UTC".into(),
                class: "worker".into(),
                actor: "main".into(),
                path: path.into(),
                attempts: 1,
                timeout_seconds: 25,
            },
        )]),
        zones: BTreeMap::new(),
    }
}

fn initial_changes(with_jobs: bool) -> Changes {
    Changes {
        classes: Some(vec![
            ("probe".into(), test_actor_wasm().to_vec()),
            (
                "worker".into(),
                guests::build_guest("tests/guests/job-target", "job_target"),
            ),
        ]),
        access: vec![("worker".into(), "internal".into())],
        schedules: with_jobs.then(|| schedules("/ok")),
        ..Default::default()
    }
}

async fn initial(store: &Arc<dyn ObjectStore>, with_jobs: bool) -> Current {
    app_ref(store)
        .deploy_changes(&deploy_runtime(), initial_changes(with_jobs))
        .await
        .unwrap()
        .current
}

async fn ready(node: &Node) {
    eventually("the versioned node is ready", async || {
        send(node.addr, "GET", "/_wasmkeep/ready", "").await.status == 200
    })
    .await;
}

async fn owner(store: &Arc<dyn ObjectStore>, class: &str, name: &str) -> Option<String> {
    let root = StateRoot::new("", "default", "shop");
    let key = root.bucket_key(Family::Owners, &format!("{class}/{name}"));
    let bytes = store.get(&key.into()).await.ok()?.bytes().await.ok()?;
    OwnerRecord::decode(&bytes)?.holder.map(|(node, _)| node)
}

async fn bootstrapped(store: &Arc<dyn ObjectStore>) -> String {
    // No job operator request has been published: only startup/follower
    // reconciliation can have acquired this actor.
    eventually(
        "the scheduler acquires its lease without an operator request",
        async || owner(store, "_jobs", JOB).await.is_some(),
    )
    .await;
    owner(store, "_jobs", JOB).await.unwrap()
}

async fn job(store: &Arc<dyn ObjectStore>, seq: u64, nodes: &[&str], call: JobCall) -> Json {
    let keys = ObjectStoreBucket::new(Arc::clone(store), String::new());
    let root = StateRoot::new("", "default", "shop");
    let ask = Ask {
        run: "scheduled-job-activation".into(),
        deploy: seq,
        within_ms: 60_000,
        held: Vec::new(),
        call: Some(Carried::Plain(Call::Job(call))),
    };
    let answers = answers(&keys, &root, &ask, nodes).await;
    assert!(answers.iter().all(|answer| answer.deploy == seq));
    let mut called = answers.into_iter().filter_map(|answer| answer.called);
    let answer = called
        .next()
        .expect("one eligible node must claim the job request");
    assert!(
        called.next().is_none(),
        "more than one node made the job call"
    );
    let Carried::Plain(Called::Answered(200, body)) = answer else {
        panic!("job operation failed: {answer:?}");
    };
    let answer: Json = serde_json::from_slice(&body).unwrap();
    assert_eq!(answer["sequence"], seq);
    assert_eq!(answer["job"]["name"], JOB);
    answer
}

async fn show(store: &Arc<dyn ObjectStore>, seq: u64, nodes: &[&str]) -> Json {
    job(store, seq, nodes, JobCall::Show { name: JOB.into() }).await
}

async fn run(store: &Arc<dyn ObjectStore>, seq: u64, nodes: &[&str]) -> Json {
    job(
        store,
        seq,
        nodes,
        JobCall::Run {
            name: JOB.into(),
            request_id: REQUEST.into(),
        },
    )
    .await
}

async fn calls(node: &Node, probe: &str) -> Vec<Json> {
    // The target remains internal. A normal public test actor calls its
    // inspection endpoint through actors.call, with an ordinary typed caller.
    let response = send_runnable(
        node.addr,
        "POST",
        &format!("/actor/probe/{probe}/call?to=worker/main&path=%2Fcalls"),
        "",
    )
    .await;
    assert_eq!(response.status, 200, "{}", response.body);
    serde_json::from_str(
        response
            .body
            .trim()
            .strip_prefix("200:")
            .expect("target answered"),
    )
    .unwrap()
}

async fn received(node: &Node, probe: &str, expected: &Json) {
    eventually("the target durably records the accepted run", async || {
        calls(node, probe).await.iter().any(|call| call == expected)
    })
    .await;
    assert_eq!(
        calls(node, probe).await.as_slice(),
        std::slice::from_ref(expected)
    );
}

async fn succeeded(
    store: &Arc<dyn ObjectStore>,
    seq: u64,
    nodes: &[&str],
    expected: &Json,
) -> Json {
    eventually("the scheduler records successful completion", async || {
        let shown = show(store, seq, nodes).await;
        shown["job"]["active"].is_null()
            && shown["job"]["last"]["run"] == *expected
            && shown["job"]["last"]["status"] == 200
    })
    .await;
    let shown = show(store, seq, nodes).await;
    assert_eq!(shown["job"]["last"]["failed"], false);
    shown
}

async fn stop(node: Node, follow: tokio::task::JoinHandle<()>, data: &Path) {
    follow.abort();
    assert!(follow.await.unwrap_err().is_cancelled());
    node.service.shutdown(Duration::from_secs(5)).await;
    stop_listening(node).await;
    after_stopped(data).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn follower_adds_the_first_job_and_rollback_preserves_completed_history() {
    if !available() {
        return;
    }
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let first = initial(&store, false).await;
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let (a, fa) = app_node_following("jobs-a", dirs[0].path(), &store)
        .await
        .unwrap();
    let (b, fb) = app_node_following("jobs-b", dirs[1].path(), &store)
        .await
        .unwrap();
    ready(&a).await;
    ready(&b).await;
    settle().await;
    assert!(owner(&store, "_jobs", JOB).await.is_none());
    let app = app_ref(&store);
    let added = app
        .deploy_changes(
            &deploy_runtime(),
            Changes {
                schedules: Some(schedules("/ok")),
                only_on: Some(first.seq),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .current;
    for node in [&a, &b] {
        runs_deploy(&node.service, added.seq).await;
    }
    let scheduler_owner = bootstrapped(&store).await;
    let (target, target_id) = match scheduler_owner.as_str() {
        "jobs-a" => (&b, "jobs-b"),
        "jobs-b" => (&a, "jobs-a"),
        other => panic!("unexpected scheduler owner {other}"),
    };
    assert!(calls(target, "remote-proof").await.is_empty());
    assert_eq!(
        owner(&store, "worker", "main").await.as_deref(),
        Some(target_id)
    );
    let nodes = ["jobs-a", "jobs-b"];
    let accepted = run(&store, added.seq, &nodes).await;
    let pending = accepted["job"]["active"].clone();
    assert!(!pending.is_null(), "{accepted}");
    assert_eq!(pending["attempt"], 1);
    assert!(accepted["job"]["started_ms"].is_null());
    received(target, "remote-proof", &pending).await;
    assert_eq!(
        owner(&store, "_jobs", JOB).await.as_deref(),
        Some(scheduler_owner.as_str())
    );
    assert_eq!(
        owner(&store, "worker", "main").await.as_deref(),
        Some(target_id)
    );
    let completed = succeeded(&store, added.seq, &nodes, &pending).await;
    job(
        &store,
        added.seq,
        &nodes,
        JobCall::Pause { name: JOB.into() },
    )
    .await;

    let changed = app
        .deploy_changes(
            &deploy_runtime(),
            Changes {
                schedules: Some(schedules("/also-ok")),
                only_on: Some(added.seq),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .current;
    for node in [&a, &b] {
        runs_deploy(&node.service, changed.seq).await;
    }
    let changed_manifest = app.manifest(&changed.version).await.unwrap();
    assert_eq!(changed_manifest.job_continuity[JOB], changed.seq);
    assert_eq!(
        show(&store, changed.seq, &nodes).await["job"]["path"],
        "/also-ok"
    );

    let rolled = app.rollback(false).await.unwrap().current;
    assert!(rolled.seq > changed.seq);
    let restored = app.manifest(&rolled.version).await.unwrap();
    assert_eq!(restored.jobs[JOB].path, "/ok");
    assert_eq!(restored.job_continuity[JOB], rolled.seq);
    for node in [&a, &b] {
        runs_deploy(&node.service, rolled.seq).await;
    }
    let shown = show(&store, rolled.seq, &nodes).await;
    assert_eq!(shown["job"]["paused"], true);
    assert_eq!(shown["job"]["revision"], rolled.seq);
    assert!(shown["job"]["active"].is_null());
    assert_eq!(shown["job"]["last"], completed["job"]["last"]);
    assert_eq!(run(&store, rolled.seq, &nodes).await["duplicate"], true);
    assert_eq!(calls(target, "remote-proof").await, [pending]);
    stop(a, fa, dirs[0].path()).await;
    stop(b, fb, dirs[1].path()).await;
}

async fn restored_pending_work(keep_newer: bool) {
    let source: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let archive: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let target: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let selected = initial(&source, true).await;
    let source_dir = tempfile::tempdir().unwrap();
    let (source_node, source_follow) =
        app_node_configured("backup-source", source_dir.path(), &source, |config| {
            config.no_alarms = true
        })
        .await
        .unwrap();
    ready(&source_node).await;
    assert_eq!(bootstrapped(&source).await, "backup-source");
    let service = &source_node.service;
    let accepted = service.accept_job_run(JOB, REQUEST).await.unwrap();
    let pending = accepted["job"]["active"].clone();
    assert!(!pending.is_null());
    assert_eq!(pending["attempt"], 1);
    assert!(accepted["job"]["started_ms"].is_null());
    assert!(calls(&source_node, "before-backup").await.is_empty());
    let backup = archive_command(
        &[
            "create",
            "--bucket",
            "s3://source",
            "--to",
            "s3://archive",
            "--app",
            "default/shop",
        ],
        &source,
        &archive,
    )
    .await
    .unwrap();
    stop(source_node, source_follow, source_dir.path()).await;

    let expected = if keep_newer {
        let first = initial(&target, true).await;
        assert_eq!(first.seq, selected.seq);
        let newer = app_ref(&target)
            .deploy_changes(
                &deploy_runtime(),
                Changes {
                    config: vec![(
                        "probe".into(),
                        Some(wasmkeep_server::env::parse("RESTORE_PROOF=newer\n").unwrap()),
                    )],
                    only_on: Some(first.seq),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .current;
        assert!(newer.seq > selected.seq);
        let before = app_ref(&source).manifest(&selected.version).await.unwrap();
        let after = app_ref(&target).manifest(&newer.version).await.unwrap();
        assert_eq!(before.job_continuity, after.job_continuity);
        assert_eq!(before.jobs, after.jobs);
        archive_command(
            &[
                "restore",
                "--from",
                "s3://archive",
                "--bucket",
                "s3://target",
                "--app",
                "default/shop",
                "--run",
                &backup,
                "--in-place",
                "--deploy",
                "keep",
            ],
            &archive,
            &target,
        )
        .await;
        newer
    } else {
        archive_command(
            &[
                "restore",
                "--from",
                "s3://archive",
                "--bucket",
                "s3://target",
                "--app",
                "default/shop",
                "--run",
                &backup,
                "--deploy",
                "backup",
            ],
            &archive,
            &target,
        )
        .await;
        selected.clone()
    };
    let actual = app_ref(&target).current().await.unwrap().unwrap();
    assert_eq!(actual, expected);
    let restored_dir = tempfile::tempdir().unwrap();
    let (restored, follower) =
        app_node_configured("restored", restored_dir.path(), &target, |config| {
            let cluster = config.cluster.as_mut().unwrap();
            // The real restored-actor wait still runs, with fixture timing.
            cluster.restore_wait = Some(Duration::from_millis(50));
            cluster.alarm_sweep = Duration::from_millis(200);
        })
        .await
        .unwrap();
    ready(&restored).await;
    assert_eq!(bootstrapped(&target).await, "restored");
    // Before any job operator request on the restored app: startup replay
    // and its durable alarm must execute the actual archived pending run.
    received(&restored, "after-restore", &pending).await;
    let shown = succeeded(&target, expected.seq, &["restored"], &pending).await;
    assert_eq!(shown["job"]["revision"], selected.seq);
    assert_eq!(
        run(&target, expected.seq, &["restored"]).await["duplicate"],
        true
    );
    assert_eq!(calls(&restored, "after-restore").await, [pending]);
    stop(restored, follower, restored_dir.path()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn backup_restored_pending_job_runs_before_an_operator_request() {
    if !available() {
        return;
    }
    Box::pin(restored_pending_work(false)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn backup_restored_pending_job_follows_a_strictly_newer_kept_deploy() {
    if !available() {
        return;
    }
    Box::pin(restored_pending_work(true)).await;
}

async fn listing(store: &Arc<dyn ObjectStore>) -> BTreeMap<String, String> {
    use futures_util::TryStreamExt as _;
    store
        .list(None)
        .map_ok(|m| (m.location.to_string(), m.e_tag.unwrap()))
        .try_collect()
        .await
        .unwrap()
}

async fn probe(node: &Node, method: &str, path: &str) -> String {
    let response = send_runnable(node.addr, method, &format!("/actor/probe/one/{path}"), "").await;
    assert_eq!(response.status, 200, "{}", response.body);
    response.body.trim().to_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trial_restores_real_work_without_sending_it() {
    use super::prefixed::{PREFIX, Prefixed};
    use super::sealed_app::{seal_app, secrets_key};
    use clap::Parser;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use wasmkeep_server::{secret_store::SecretStore, secrets::CONNECTION_SCOPE, state_keys::Use};
    #[derive(Parser)]
    struct Cli {
        #[command(subcommand)]
        command: wasmkeep_cli::backup::Command,
    }
    let command = |args: &[&str]| {
        Cli::parse_from(std::iter::once("backup").chain(args.iter().copied())).command
    };
    let whole = |store: &Arc<dyn ObjectStore>| -> Arc<dyn ObjectStore> {
        Arc::new(Prefixed(store.clone()))
    };
    let secrets =
        |store: &Arc<dyn ObjectStore>| SecretStore::new(whole(store), PREFIX, "default", "shop");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (hits, mut seen) = tokio::sync::mpsc::unbounded_channel();
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            hits.send(()).unwrap();
            stream.read_u8().await.unwrap();
            stream
                .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            // Closed with something unread, the connection is reset, and the
            // answer can be lost with it.
            let _ = stream.shutdown().await;
            let _ = stream.read_to_end(&mut Vec::new()).await;
        }
    });
    let source: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let archive: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let (live, live_file) = secrets_key(dir.path(), "live");
    let (scratch, scratch_file) = secrets_key(dir.path(), "scratch");
    let live_file = live_file.to_str().unwrap();
    let mut deploy = initial_changes(true);
    deploy
        .classes
        .as_mut()
        .unwrap()
        .push(("blob".into(), super::blobs::blob_actor().to_vec()));
    let vars = wasmkeep_server::env::parse(&format!("WEBHOOK=http://{addr}/notify\n")).unwrap();
    deploy.config.push(("probe".into(), Some(vars)));
    app_ref(&source)
        .deploy_changes(&deploy_runtime(), deploy)
        .await
        .unwrap();
    let (node, follow) =
        app_node_configured("source", dir.path(), &source, |cfg| cfg.no_alarms = true)
            .await
            .unwrap();
    ready(&node).await;
    bootstrapped(&source).await;
    let pending = node.service.accept_job_run(JOB, REQUEST).await.unwrap()["job"]["active"].clone();
    assert!(!pending.is_null());
    assert_eq!(probe(&node, "POST", "durable").await, "1");
    probe(&node, "POST", "alarm?at=12345").await;
    assert_eq!(probe(&node, "GET", "alarm").await, "12345");
    stop(node, follow, dir.path()).await;
    seal_app(
        &whole(&source),
        &StateRoot::new(PREFIX, "default", "shop"),
        &live,
        Use::SealedOnly,
    )
    .await;
    secrets(&source)
        .change(std::slice::from_ref(&live), &live, |set| {
            set.set("probe", "TOKEN", "original")?;
            set.set(
                CONNECTION_SCOPE,
                "db",
                "postgres://app:example@example.org/db",
            )
        })
        .await
        .unwrap()
        .unwrap();
    let create = command(&[
        "create",
        "--bucket",
        "s3://source/wk/prod",
        "--to",
        "s3://archive",
        "--app",
        "default/shop",
        "--secrets-key",
        live_file,
    ]);
    let backup = wasmkeep_cli::backup::execute_with_stores(
        &create,
        &whole(&source),
        PREFIX,
        &archive,
        "",
        Duration::ZERO,
    )
    .await
    .unwrap()
    .unwrap();
    let original = listing(&source).await;
    let archived = listing(&archive).await;
    for trial in [true, false] {
        let target: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut args = vec![
            "restore",
            "--bucket",
            "s3://target/wk/prod",
            "--from",
            "s3://archive",
            "--app",
            "default/shop",
            "--run",
            &backup,
            "--secrets-key",
        ];
        let key = if trial {
            args.extend([
                scratch_file.to_str().unwrap(),
                "--from-secrets-key",
                live_file,
                "--trial",
            ]);
            &scratch
        } else {
            args.push(live_file);
            &live
        };
        wasmkeep_cli::backup::execute_with_stores(
            &command(&args),
            &archive,
            "",
            &whole(&target),
            PREFIX,
            Duration::ZERO,
        )
        .await
        .unwrap();
        let pinned = listing(&archive).await;
        let mut data = pinned.clone();
        assert!(data.remove(&format!("restoring/{backup}")).is_some());
        assert_eq!(data, archived);
        let app = app_ref(&target);
        let current = app.current().await.unwrap().unwrap();
        assert_eq!(
            current.trial.as_ref().map(|t| &t.run),
            trial.then_some(&backup)
        );
        if trial {
            assert!(
                !listing(&target)
                    .await
                    .keys()
                    .any(|k| k.starts_with("apps/default/shop/secrets/"))
            );
            let before = wasmkeep_cluster::upgrade::this_minor()
                .unwrap()
                .previous()
                .unwrap();
            let old_dir = tempfile::tempdir().unwrap();
            let (old, f) =
                super::app_delete::app_node_configured("old", old_dir.path(), &target, |cfg| {
                    let cluster = cfg.cluster.as_mut().unwrap();
                    cluster.version = Some(format!("{before}.0"));
                    cluster.sealing.secrets = vec![key.clone()];
                })
                .await
                .unwrap();
            let why = old.service.node_id_checked().await.unwrap_err();
            assert!(why.contains("older than the floor"), "{why}");
            f.abort();
            drop(old);
        }
        let dir = tempfile::tempdir().unwrap();
        let (_, set) = secrets(&target)
            .read_current(std::slice::from_ref(key))
            .await
            .unwrap();
        assert_eq!(set.connection("db").is_none(), trial);
        let (node, follow) = app_node_configured("restored", dir.path(), &target, |cfg| {
            cfg.egress.allow.push("127.0.0.1/32".parse().unwrap());
            cfg.secrets = set;
            let cluster = cfg.cluster.as_mut().unwrap();
            cluster.sealing.secrets = vec![key.clone()];
            cluster.restore_wait = Some(Duration::from_millis(50));
            cluster.alarm_sweep = Duration::from_millis(200);
        })
        .await
        .unwrap();
        ready(&node).await;
        assert_eq!(probe(&node, "POST", "durable").await, "2");
        let webhook = probe(&node, "POST", "webhook").await;
        let token = probe(&node, "GET", "env?name=TOKEN").await;
        if trial {
            assert!(webhook.contains("trial"), "{webhook}");
            let file = "/actor/blob/x/b/example";
            assert_eq!(
                super::blobs::call(node.addr, "PUT", file, "", b"scratch")
                    .await
                    .status,
                200
            );
            assert_eq!(
                super::blobs::call(node.addr, "GET", file, "", b"")
                    .await
                    .body,
                "scratch"
            );
            assert_eq!(token, "(none) wasi=unset");
            secrets(&target)
                .change(std::slice::from_ref(key), key, |s| {
                    s.set("probe", "TOKEN", "test")
                })
                .await
                .unwrap()
                .unwrap();
            let next = app
                .deploy_changes(
                    &deploy_runtime(),
                    Changes {
                        config: vec![(
                            "worker".into(),
                            Some(wasmkeep_server::env::parse("A=1\n").unwrap()),
                        )],
                        ..Default::default()
                    },
                )
                .await
                .unwrap()
                .current;
            assert_eq!(next.trial, current.trial);
            runs_deploy(&node.service, next.seq).await;
            assert!(probe(&node, "POST", "webhook").await.contains("trial"));
            let rolled = app.rollback(false).await.unwrap().current;
            assert_eq!(rolled.trial, current.trial);
            runs_deploy(&node.service, rolled.seq).await;
            assert_eq!(probe(&node, "GET", "fired").await, "0");
            assert_eq!(probe(&node, "GET", "alarm").await, "12345");
            assert!(calls(&node, "after").await.is_empty());
            assert!(seen.is_empty());
        } else {
            assert_eq!(token, "original wasi=unset");
            assert_eq!(webhook, "204");
            seen.try_recv().unwrap();
            received(&node, "after", &pending).await;
            eventually("ordinary alarm fires", async || {
                probe(&node, "GET", "fired").await == "1"
            })
            .await;
        }
        stop(node, follow, dir.path()).await;
        if trial {
            // The folder is a trial's, also for a start without the bucket, which knows
            // nothing of the trial.
            let mut config = ActorConfig::new(dir.path());
            (config.tenant, config.app) = ("default".into(), "shop".into());
            let why = ActorService::new(deploy_runtime(), config, vec![])
                .err()
                .unwrap()
                .to_string();
            assert!(why.contains("holds the data of a trial"), "{why}");
            super::app_delete::delete(&target).await.unwrap();
            let left = listing(&target).await;
            assert!(left.contains_key("apps/default/shop/deleted"));
            assert!(!left.contains_key("apps/default/shop/current"));
            assert!(left.contains_key("formats/default/shop/floor"));
            assert!(!left.keys().any(|k| k.starts_with("state/default/shop/")));
        }
        assert_eq!(original, listing(&source).await);
        assert_eq!(pinned, listing(&archive).await);
    }
    server.abort();
}
