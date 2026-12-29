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

async fn initial(store: &Arc<dyn ObjectStore>, with_jobs: bool) -> Current {
    app_ref(store)
        .deploy_changes(
            &deploy_runtime(),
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
            },
        )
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
