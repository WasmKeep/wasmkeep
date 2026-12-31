//! The embedded component. Calls go through the same
//! mailboxes, SQLite host, timer and Wasmtime as an application.
#![allow(clippy::unwrap_used, clippy::panic)]

use super::scheduler::Version;
use super::*;
use crate::guests;
use serde_json::Value as Json;
use std::collections::BTreeMap;
use wasmkeep_sdk::jobs::{self, Job, SCHEDULER_CLASS as CLASS};

fn service(dir: &std::path::Path, no_alarms: bool, version: Version) -> ActorService {
    let mut config = ActorConfig::new(dir);
    config.no_alarms = no_alarms;
    configured(config, version)
}

fn configured(config: ActorConfig, version: Version) -> ActorService {
    configured_reconciliation(config, version, false)
}

fn configured_reconciliation(
    mut config: ActorConfig,
    version: Version,
    reconcile: bool,
) -> ActorService {
    let runtime = crate::test_runtime();
    let bytes = crate::actor::scheduler::component_bytes().to_vec();
    let scheduler = (guests::compile(&runtime, &bytes), bytes, version);
    let target = guests::build_guest("tests/guests/job-target", "job_target");
    config.batched.insert(CLASS.into());
    config
        .expire_after_idle
        .insert(CLASS.into(), Duration::from_secs(60));
    config.access.set("worker", crate::Access::Internal);
    ActorService::with_scheduler(
        runtime.clone(),
        config,
        vec![("worker".into(), guests::compile(&runtime, &target), target)],
        Some(scheduler),
        reconcile,
    )
    .unwrap()
}

async fn call(
    service: &ActorService,
    caller: Caller,
    class: &str,
    name: &str,
    path: &str,
    body: Vec<u8>,
) -> Result<CallResponse, CallError> {
    Arc::clone(&service.inner)
        .call(
            &caller,
            &Arc::from([]),
            ActorAddress::new("default", class, name).unwrap(),
            CallRequest {
                method: "POST".into(),
                path: path.into(),
                body,
                headers: vec![("x-wasmkeep-caller".into(), "default/_command/main".into())],
            },
            Duration::from_secs(8),
            &BodyBudget::one(),
        )
        .await
}

fn version(seq: u64, jobs: BTreeMap<String, Job>) -> Version {
    let mut manifest = crate::apps::Manifest::parse(&format!(
        "wasmkeep-manifest 2\nclass worker {}\naccess worker internal\n",
        "a".repeat(64)
    ))
    .unwrap();
    manifest.jobs = jobs;
    manifest.assign_job_continuity(None, 1);
    Version { seq, manifest }
}

fn digest(path: &str) -> Version {
    version(1, BTreeMap::from([("digest".into(), job(path))]))
}

fn follow(svc: &ActorService, version: Version) {
    deploy(svc, &version, "worker").unwrap();
}

fn deploy(svc: &ActorService, version: &Version, name: &str) -> Result<(), (String, Error)> {
    let target = guests::build_guest("tests/guests/job-target", "job_target");
    let classes = [(name.into(), guests::compile(svc.runtime(), &target), target)];
    let mut access = crate::access::AccessRules::default();
    access.set("worker", crate::Access::Internal);
    svc.apply_deployed_assets(
        None,
        version.seq,
        &classes,
        &access,
        &Default::default(),
        &Default::default(),
        &Default::default(),
        &Default::default(),
        &Default::default(),
        &Default::default(),
        None,
        &Default::default(),
        None,
        Some(&version.manifest),
    )
}

#[tokio::test]
async fn deploy_swaps_the_job_snapshot_and_keeps_the_private_scheduler() {
    let dir = tempfile::tempdir().unwrap();
    let svc = service(dir.path(), true, digest("/ok"));
    apply(&svc).await;
    ask(&svc, "digest", "pause", b"").await;

    let next = version(2, digest("/fail").manifest.jobs);
    let previous = svc.inner.job_version().unwrap();
    assert!(deploy(&svc, &next, "_invalid").is_err());
    assert_eq!(svc.deploy_seq(), 1);
    assert!(Arc::ptr_eq(&previous, &svc.inner.job_version().unwrap()));
    assert_eq!(
        ask(&svc, "digest", "show", b"").await["job"]["paused"],
        true
    );

    // Asset-index persistence is the last fallible preparation. A disk
    // error there must leave both the code and the snapshot untouched.
    let indexes = dir.path().join("assets/default/default/indexes");
    std::fs::create_dir_all(&indexes).unwrap();
    let refused = deploy(&svc, &next, "worker").unwrap_err();
    assert_eq!(refused.0, "_assets");
    assert_eq!(svc.deploy_seq(), 1);
    assert!(Arc::ptr_eq(&previous, &svc.inner.job_version().unwrap()));
    {
        let classes = read(&svc.inner.classes);
        assert_eq!(classes[CLASS].seq, 1);
        assert_eq!(classes["worker"].seq, 1);
    }
    std::fs::remove_dir(&indexes).unwrap();

    deploy(&svc, &next, "worker").unwrap();
    {
        let classes = read(&svc.inner.classes);
        let scheduler = classes
            .get(CLASS)
            .expect("deploy must retain the scheduler");
        assert_eq!(scheduler.seq, 2);
        assert_eq!(classes["worker"].seq, 2);
        assert_eq!(scheduler.rules.of(CLASS), crate::Access::Internal);
        assert_eq!(scheduler.writes, crate::apps::Writes::Strict);
    }
    let current = svc
        .inner
        .job_version()
        .expect("deploy must install the snapshot");
    assert_eq!(current.seq, 2);
    assert_eq!(current.manifest.jobs["digest"].path, "/fail");
    assert!(svc.job_command(1, "digest", "apply", b"").await.is_err());
    apply(&svc).await;
    let show = ask(&svc, "digest", "show", b"").await;
    assert_eq!(show["sequence"], 2);
    assert_eq!(show["job"]["paused"], true);

    deploy(&svc, &version(3, BTreeMap::new()), "worker").unwrap();
    let current = svc.inner.job_version().unwrap();
    assert_eq!(current.seq, 3);
    assert!(current.manifest.jobs.is_empty());
    assert!(svc.class_names().iter().any(|name| name == CLASS));
    let why = svc.job_command(3, "digest", "show", b"").await.unwrap_err();
    assert!(why.contains("missing job"), "{why}");
    svc.shutdown(Duration::from_secs(3)).await;
}

/// Asks again while every place is taken: that answer says that nothing ran.
async fn ask(svc: &ActorService, name: &str, op: &str, body: &[u8]) -> Json {
    let by = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        match svc.job_command(svc.deploy_seq(), name, op, body).await {
            Err(why)
                if why.contains("actor capacity unavailable")
                    && tokio::time::Instant::now() < by => {}
            answer => return answer.unwrap(),
        }
    }
}

async fn apply(svc: &ActorService) {
    let by = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let current = svc.inner.job_version().unwrap();
        let failed = svc.apply_jobs(&current).await;
        let full = |why: &String| why.contains("actor capacity unavailable");
        if failed.is_empty() {
            return;
        }
        let again = failed.values().all(full) && tokio::time::Instant::now() < by;
        assert!(again, "{failed:?}");
    }
}

#[tokio::test]
async fn reconciliation_replays_partial_startup_and_follows_a_newer_version() {
    let dir = tempfile::tempdir().unwrap();
    let jobs = BTreeMap::from([("first".into(), job("/ok")), ("last".into(), job("/ok"))]);
    let svc = service(dir.path(), true, version(1, jobs.clone()));
    ask(&svc, "first", "apply", b"").await;
    ask(&svc, "first", "pause", b"").await;
    svc.shutdown(Duration::from_secs(3)).await;
    drop(svc);
    let mut config = ActorConfig::new(dir.path());
    config.no_alarms = true;
    let svc = configured_reconciliation(config, version(1, jobs.clone()), true);
    async fn wait_for_jobs(svc: &ActorService, count: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let found = svc
                    .inner
                    .mailboxes
                    .addresses()
                    .iter()
                    .filter(|address| address.class() == CLASS)
                    .count();
                if found == count {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the controller must apply every name without traffic");
    }
    wait_for_jobs(&svc, 2).await;
    assert_eq!(ask(&svc, "first", "show", b"").await["job"]["paused"], true);
    let mut jobs = jobs;
    jobs.insert("new".into(), job("/ok"));
    follow(&svc, version(2, jobs));
    wait_for_jobs(&svc, 3).await;
    assert_eq!(ask(&svc, "new", "show", b"").await["sequence"], 2);
    let controller = svc.inner.scheduler_reconcile.as_ref().unwrap();
    controller.start(Arc::downgrade(&svc.inner));
    svc.begin_shutdown();
    svc.shutdown(Duration::from_secs(3)).await;
    // Neither another startup request nor a newer deploy revives a stop.
    controller.start(Arc::downgrade(&svc.inner));
    follow(
        &svc,
        version(3, BTreeMap::from([("after-stop".into(), job("/ok"))])),
    );
    tokio::task::yield_now().await;
    assert!(
        !svc.inner
            .mailboxes
            .addresses()
            .iter()
            .any(|a| a.name() == "after-stop")
    );
}

#[tokio::test]
async fn startup_uses_the_publicly_loaded_selected_job_snapshot() {
    use object_store::{ObjectStoreExt, path::Path};
    use sha2::{Digest, Sha256};
    let store = Arc::new(object_store::memory::InMemory::new());
    let app = crate::apps::AppRef::new(store.clone(), "", "default", "default");
    let target = guests::build_guest("tests/guests/job-target", "job_target");
    let mut manifest = crate::apps::Manifest::parse(&format!(
        "wasmkeep-manifest 2\nclass worker {:x}\naccess worker internal\n",
        Sha256::digest(&target)
    ))
    .unwrap();
    // A complete fixed-zone TZif2 fixture. No system zone file is read.
    let mut zone = Vec::new();
    for _ in 0..2 {
        zone.extend_from_slice(b"TZif2");
        zone.extend_from_slice(&[0; 15]);
        for n in [0u32, 0, 0, 0, 1, 4] {
            zone.extend(n.to_be_bytes());
        }
        zone.extend_from_slice(&[0; 6]);
        zone.extend_from_slice(b"UTC\0");
    }
    zone.extend_from_slice(b"\nUTC0\n");
    let mut definition = job("/ok");
    definition.timezone = "Test/Fixed".into();
    manifest.jobs.insert("nightly".into(), definition);
    manifest.assign_job_continuity(None, 1);
    manifest
        .zones
        .insert("Test/Fixed".into(), zone.clone().into());
    let text = format!("wasmkeep-manifest 11\n{}", manifest.identity());
    let key = |tail: &str| Path::from(format!("apps/default/default/{tail}"));
    store
        .put(&key("one/worker.wasm"), target.into())
        .await
        .unwrap();
    store
        .put(&key("one/manifest"), text.clone().into())
        .await
        .unwrap();
    store
        .put(&key("current"), "one 7 3\n".into())
        .await
        .unwrap();
    let selected = app.current().await.unwrap().unwrap();
    store
        .put(&key("current"), "two 8 3\n".into())
        .await
        .unwrap();
    let loaded = app.deployed_version(selected).await.unwrap();
    assert_eq!(loaded.current.seq, 7);
    assert_eq!(*loaded.version.manifest, manifest);
    assert_eq!(&*loaded.version.manifest.zones["Test/Fixed"], &zone);

    let dir = tempfile::tempdir().unwrap();
    let runtime = crate::test_runtime();
    let snapshot = loaded.startup_snapshot();
    let cache =
        wasmkeep_runtime::ComponentCache::new(runtime.clone(), dir.path().join("cache")).unwrap();
    let cached = cache.path_for(super::scheduler::component_bytes());
    let classes = loaded
        .version
        .classes
        .into_iter()
        .map(|(name, bytes)| (name, guests::compile(&runtime, &bytes), bytes))
        .collect();
    let mut config = ActorConfig::new(dir.path());
    config.no_alarms = true;
    config.access = loaded.version.access;
    config.deploy_seq = 999; // The selected immutable pointer is authoritative.
    config.component_cache = Some(cache);
    let svc = ActorService::new_deployed(runtime, config, classes, snapshot)
        .await
        .unwrap();
    assert!(
        cached.is_file(),
        "the embedded component must compile through the cache"
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while !svc
            .inner
            .mailboxes
            .addresses()
            .iter()
            .any(|a| a.class() == CLASS)
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the loaded job must start without traffic");
    let show = ask(&svc, "nightly", "show", b"").await;
    assert_eq!(show["sequence"], 7);
    assert_eq!(show["job"]["name"], "nightly");
    assert_eq!(svc.inner.job_version().unwrap().manifest, manifest);
    svc.shutdown(Duration::from_secs(3)).await;
}

/// Asks again while a place is missing for one of them, as `ask` does.
async fn list(svc: &ActorService) -> Json {
    let by = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let current = svc.inner.job_version().unwrap();
        let listed = svc.list_jobs(&current).await;
        if !listed.to_string().contains("actor capacity unavailable")
            || tokio::time::Instant::now() > by
        {
            return listed;
        }
    }
}

#[tokio::test]
async fn scheduler_history_is_visible_in_metrics_and_app_usage() {
    let dir = tempfile::tempdir().unwrap();
    let svc = service(dir.path(), true, digest("/ok"));
    let id = svc.metrics_identity();
    let usage = || crate::metrics::usage_snapshot(&id.tenant, &id.app);
    let before = usage();
    apply(&svc).await;
    assert!(svc.class_names().iter().any(|c| c == "_jobs"));
    let actor_ns = crate::metrics::USAGE_FIELDS
        .iter()
        .position(|field| *field == "actor_ns")
        .unwrap();
    assert!(usage()[actor_ns] > before[actor_ns]);
    let address = ActorAddress::new("default", CLASS, "digest").unwrap();
    let header = crate::cluster::encode_address(&address);
    assert_eq!(header, "default/_jobs/digest");
    assert_eq!(crate::cluster::decode_address(&header), Some(address));
    let page = crate::metrics::render_for(svc.gauges(), id);
    assert!(page.contains(r#"class="_jobs""#));
    svc.shutdown(Duration::from_secs(3)).await;
}

#[tokio::test]
async fn scheduler_alarm_logs_the_repair_once_and_leaves_the_row() {
    let dir = tempfile::tempdir().unwrap();
    let svc = service(dir.path(), true, digest("/ok"));
    ask(&svc, "digest", "run", b"request").await;
    svc.shutdown(Duration::from_secs(3)).await;
    drop(svc);
    let storage = Storage::new(
        StorageConfig::new(dir.path()),
        crate::state_dir(&crate::StateRoot::new("", "default", "default")),
    );
    // A known form cannot have an active run without a wake time.
    storage
        .open(CLASS, "digest")
        .unwrap()
        .exec("UPDATE scheduler SET wake_ms=NULL", &[])
        .unwrap();

    let (logs, _guard) = admission_tests::capture_logs();
    let svc = service(dir.path(), false, digest("/ok"));
    let repair = "actor restore _jobs/digest";
    tokio::time::timeout(Duration::from_secs(6), async {
        while logs.lines(repair).is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let why = svc.job_command(1, "digest", "show", &[]).await.unwrap_err();
    assert!(
        why.contains("invalid scheduler row") && why.contains(repair),
        "{why}"
    );
    assert_eq!(list(&svc).await["jobs"][0]["reason"], why);
    svc.shutdown(Duration::from_secs(3)).await;
    drop(svc);
    assert_eq!(logs.lines(repair).len(), 1);
    assert_eq!(
        storage.open(CLASS, "digest").unwrap().alarm().unwrap(),
        None
    );
}

#[tokio::test]
async fn scheduler_alarm_waits_for_the_host_deploy_fence() {
    let dir = tempfile::tempdir().unwrap();
    let next = || version(2, digest("/ok").manifest.jobs);
    let svc = service(dir.path(), true, next());
    let run = ask(&svc, "digest", "run", b"request").await;
    svc.shutdown(Duration::from_secs(3)).await;
    drop(svc);

    let (logs, _guard) = admission_tests::capture_logs();
    let svc = service(dir.path(), false, digest("/ok"));
    tokio::time::timeout(Duration::from_secs(6), async {
        while logs.lines("already ran deploy 2").is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let lines = logs.lines("already ran deploy 2");
    assert_eq!(lines.len(), 1);
    assert!(lines[0].contains("actor restore _jobs/digest"), "{lines:?}");
    let why = svc.job_command(1, "digest", "show", &[]).await.unwrap_err();
    assert!(why.contains("actor restore _jobs/digest"), "{why}");
    // A sweep of the overdue alarm must not restart the retry loop.
    let at = run["job"]["wake_ms"].as_u64().unwrap();
    let address = ActorAddress::new("default", CLASS, "digest").unwrap();
    svc.inner.alarms.sweep(address, at, Duration::ZERO);
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(logs.lines("alarm: actor not ready").len(), 1);
    follow(&svc, next());
    svc.inner.alarms.deployed(2);
    assert_eq!(result(&svc, "digest").await["run"], run["job"]["active"]);
    svc.shutdown(Duration::from_secs(3)).await;
}

#[tokio::test]
async fn a_guest_cannot_reach_a_scheduler_or_supply_its_definition() {
    let dir = tempfile::tempdir().unwrap();
    let svc = service(dir.path(), true, digest("/ok"));
    {
        let classes = read(&svc.inner.classes);
        assert_eq!(classes[CLASS].rules.of(CLASS), crate::Access::Internal);
        assert_eq!(classes[CLASS].writes, crate::apps::Writes::Strict);
    }
    for caller in [
        Caller::Front,
        Caller::Actor(
            ActorAddress::new("default", "worker", "main").unwrap(),
            None,
            None,
        ),
    ] {
        let result = call(
            &svc,
            caller,
            CLASS,
            "digest",
            &format!("{}1/apply", jobs::CONTROL),
            vec![],
        )
        .await;
        assert!(matches!(result, Err(CallError::Failed(_))), "{result:?}");
    }
    assert!(
        call(&svc, Caller::Command, CLASS, "bad name", "/", vec![])
            .await
            .is_err()
    );
    assert!(svc.inner.mailboxes.addresses().is_empty());
    svc.set_deploy_behind(true);
    assert!(svc.job_command(1, "digest", "apply", &[]).await.is_err());
    svc.set_deploy_behind(false);
    assert!(svc.job_command(2, "digest", "apply", &[]).await.is_err());
    assert!(
        svc.job_command(1, "digest", "apply", b"other")
            .await
            .is_err()
    );
    apply(&svc).await;
    assert!(svc.job_command(1, "digest", "list", &[]).await.is_err());
    svc.shutdown(Duration::from_secs(3)).await;
}

fn job(path: &str) -> Job {
    Job {
        cron: "0 0 1 1 *".into(),
        timezone: "UTC".into(),
        class: "worker".into(),
        actor: "main".into(),
        path: path.into(),
        attempts: 1,
        timeout_seconds: 1,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_manual_start_survives_restart_and_uses_the_alarm() {
    let dir = tempfile::tempdir().unwrap();
    let svc = service(dir.path(), true, digest("/large"));
    apply(&svc).await;
    ask(&svc, "digest", "pause", b"").await;
    assert_eq!(list(&svc).await["jobs"][0]["paused"], true);
    ask(&svc, "digest", "resume", b"").await;
    let run = ask(&svc, "digest", "run", b"request").await["job"]["active"].clone();
    assert_eq!(
        ask(&svc, "digest", "run", b"request").await["duplicate"],
        true
    );
    svc.shutdown(Duration::from_secs(3)).await;
    drop(svc);
    let svc = service(dir.path(), false, digest("/large"));
    let last = result(&svc, "digest").await;
    assert_eq!(last["kind"], "success");
    assert_eq!(last["run"], run);
    assert_eq!(run.as_object().unwrap().len(), 5);
    assert_eq!(run["job"], "digest");
    assert_eq!(run["manual"], true);
    assert_eq!(run["attempt"], 1);
    assert_eq!(run["run_id"].as_str().unwrap().len(), 64);
    let calls = call(&svc, Caller::Command, "worker", "main", "/calls", vec![])
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Vec<Json>>(&calls.body).unwrap(),
        [run]
    );
    assert_eq!(
        ask(&svc, "digest", "run", b"request").await["duplicate"],
        true
    );
    svc.shutdown(Duration::from_secs(3)).await;
}

async fn result(svc: &ActorService, name: &str) -> Json {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let show = ask(svc, name, "show", b"").await;
            let last = &show["job"]["last"];
            if !last.is_null() {
                return last.clone();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn records_failure_kinds_and_enforces_the_shorter_deadline() {
    for (path, kind) in [
        ("/fail", "status"),
        ("/never", "timeout"),
        ("/trap", "trap"),
        ("/cut", "cut_off"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = ActorConfig::new(dir.path());
        config.wall_per_event = Duration::from_secs(4);
        let svc = configured(config, digest(path));
        apply(&svc).await;
        ask(&svc, "digest", "run", b"id").await;
        let last = result(&svc, "digest").await;
        assert_eq!(last["kind"], kind, "{last}");
        if kind == "timeout" {
            let wait = last["finished_ms"].as_u64().unwrap() - last["started_ms"].as_u64().unwrap();
            assert!((1000..3000).contains(&wait), "{wait}");
        }
        assert!(!last.to_string().contains("private"));
        svc.shutdown(Duration::from_secs(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_job_does_not_hold_up_another_actor_or_hide_it_from_list() {
    let dir = tempfile::tempdir().unwrap();
    let mut slow = job("/never");
    slow.timeout_seconds = 25;
    let mut quick = job("/ok");
    quick.actor = "other".into();
    let jobs = BTreeMap::from([("first".into(), slow), ("second".into(), quick)]);
    let svc = service(dir.path(), false, version(1, jobs));
    apply(&svc).await;
    ask(&svc, "first", "run", b"slow").await;
    wait_for_target(&svc).await;
    let due = now_ms();
    ask(&svc, "second", "run", b"fast").await;
    let second = result(&svc, "second").await;
    assert_eq!(second["kind"], "success");
    assert!(second["started_ms"].as_u64().unwrap() - due < 3000);
    let (listed, paused) = tokio::join!(list(&svc), svc.job_command(1, "first", "pause", b""));
    assert_eq!(listed["jobs"][0]["name"], "first");
    assert_eq!(listed["jobs"][0]["last"]["kind"], "timeout");
    assert_eq!(paused.unwrap()["job"]["paused"], true);
    assert_eq!(listed["jobs"][1]["last"], second);
    let first = result(&svc, "first").await;
    assert_eq!(first["kind"], "timeout");
    let end = first["finished_ms"].as_u64().unwrap();
    assert!(end - first["started_ms"].as_u64().unwrap() >= 24_000);
    assert!(second["finished_ms"].as_u64().unwrap() < end);
    svc.shutdown(Duration::from_secs(6)).await;
}

async fn wait_for_target(svc: &ActorService) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !svc
            .inner
            .mailboxes
            .addresses()
            .iter()
            .any(|a| a.class() == "worker")
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

/// The target runs a call: its first statement is in its database. Its mailbox is there earlier,
/// while the call can still be refused, and a refused one was never sent.
async fn wait_for_call(dir: &std::path::Path) {
    let file = dir.join("state/default/default/actors/worker/main.db");
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY;
            let calls = rusqlite::Connection::open_with_flags(&file, flags)
                .and_then(|db| db.query_row("SELECT count(*) FROM calls", [], |row| row.get(0)));
            if calls.is_ok_and(|calls: i64| calls > 0) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_the_shared_target_serializes_two_jobs() {
    let dir = tempfile::tempdir().unwrap();
    let mut first = job("/wait");
    first.timeout_seconds = 5;
    let mut second = first.clone();
    second.cron = "0 0 1 7 *".into();
    let jobs = BTreeMap::from([("first".into(), first), ("second".into(), second)]);
    let svc = service(dir.path(), false, version(1, jobs));
    apply(&svc).await;
    let before = list(&svc).await;
    let a = ask(&svc, "first", "run", b"id").await;
    wait_for_target(&svc).await;
    let b = ask(&svc, "second", "run", b"id").await;
    let x = result(&svc, "first").await;
    let y = result(&svc, "second").await;
    assert_eq!(x["kind"], "success");
    assert_eq!(y["kind"], "success");
    assert_eq!(x["run"], a["job"]["active"]);
    assert_eq!(y["run"], b["job"]["active"]);
    assert_ne!(x["run"]["run_id"], y["run"]["run_id"]);
    assert!(y["started_ms"].as_u64().unwrap() < x["finished_ms"].as_u64().unwrap());
    assert!(y["finished_ms"].as_u64().unwrap() >= x["started_ms"].as_u64().unwrap() + 1400);
    let after = list(&svc).await;
    assert_ne!(after["jobs"][0]["wake_ms"], after["jobs"][1]["wake_ms"]);
    for i in 0..2 {
        assert_eq!(before["jobs"][i]["wake_ms"], after["jobs"][i]["wake_ms"]);
    }
    let calls = call(&svc, Caller::Command, "worker", "main", "/calls", vec![])
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Vec<Json>>(&calls.body).unwrap(),
        [a["job"]["active"].clone(), b["job"]["active"].clone()]
    );
    svc.shutdown(Duration::from_secs(3)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removal_during_dispatch_and_rollback_keep_the_answer_and_pause() {
    let dir = tempfile::tempdir().unwrap();
    let mut target = job("/wait");
    target.timeout_seconds = 5;
    let jobs = BTreeMap::from([("digest".into(), target)]);
    let svc = service(dir.path(), true, version(1, jobs.clone()));
    apply(&svc).await;
    let accepted = ask(&svc, "digest", "run", b"id").await;
    ask(&svc, "digest", "pause", b"").await;
    svc.shutdown(Duration::from_secs(3)).await;
    drop(svc);
    let svc = service(dir.path(), false, version(1, jobs.clone()));
    wait_for_call(dir.path()).await;
    follow(&svc, version(2, BTreeMap::new()));
    assert_eq!(list(&svc).await["jobs"], serde_json::json!([]));
    // A message behind the alarm is a barrier for the old call.
    assert!(
        svc.job_command(2, "digest", "show", b"")
            .await
            .unwrap_err()
            .contains("missing job")
    );
    follow(&svc, version(3, jobs));
    apply(&svc).await;
    let show = ask(&svc, "digest", "show", b"").await;
    let row = &show["job"];
    assert_eq!(row["revision"], 3);
    assert_eq!(row["paused"], true);
    assert!(row["wake_ms"].is_null());
    assert_eq!(row["last"]["kind"], "success");
    assert_eq!(row["last"]["run"], accepted["job"]["active"]);
    assert!(svc.job_command(1, "digest", "resume", b"").await.is_err());
    svc.shutdown(Duration::from_secs(3)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_month_offline_starts_one_scheduled_run_and_retries_the_same_id() {
    let dir = tempfile::tempdir().unwrap();
    let mut job = job("/fail");
    job.attempts = 2;
    // Pick a daily hour well away from now so the spread has passed.
    let day = 86_400_000;
    let now = now_ms();
    let hour = (now / 3_600_000 + 12) % 24;
    job.cron = format!("0 {hour} * * *");
    let latest = now - (now + day - hour * 3_600_000) % day;
    let jobs = BTreeMap::from([("digest".into(), job)]);
    let svc = service(dir.path(), true, version(1, jobs.clone()));
    apply(&svc).await;
    svc.shutdown(Duration::from_secs(3)).await;
    drop(svc);
    // Date the row and its alarm back on the stopped node. Leave the
    // real timer, component clock and target unchanged.
    {
        let storage = Storage::new(
            StorageConfig::new(dir.path()),
            crate::state_dir(&crate::StateRoot::new("", "default", "default")),
        );
        let mut db = storage.open(CLASS, "digest").unwrap();
        let old = latest - 30 * day;
        let wake = old + 1000 * u64::from(jobs::spread("default", "default", "digest", old as i64));
        db.exec("BEGIN", &[]).unwrap();
        db.exec(
            &format!("UPDATE scheduler SET next_ms={old},wake_ms={wake}"),
            &[],
        )
        .unwrap();
        db.set_alarm(wake).unwrap();
        db.exec("COMMIT", &[]).unwrap();
    }
    let svc = service(dir.path(), false, version(1, jobs));
    let show = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let show = ask(&svc, "digest", "show", b"").await;
            if show["job"]["last"]["run"]["attempt"] == 2 {
                return show;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .unwrap();
    let row = &show["job"];
    assert_eq!(row["missed"], 30);
    assert_eq!(row["next_ms"], latest + day);
    assert_eq!(row["last"]["status"], 500);
    assert!(row["active"].is_null());
    let calls = call(&svc, Caller::Command, "worker", "main", "/calls", vec![])
        .await
        .unwrap();
    let calls: Vec<Json> = serde_json::from_slice(&calls.body).unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0]["attempt"], 1);
    assert_eq!(calls[0]["manual"], false);
    assert_eq!(calls[0]["scheduled_ms"], latest);
    assert_eq!(calls[0]["run_id"], calls[1]["run_id"]);
    assert_eq!(calls[1], row["last"]["run"]);
    svc.shutdown(Duration::from_secs(3)).await;
}

#[tokio::test]
async fn repeat_a_partial_apply_after_restart_and_list_a_full_version() {
    let dir = tempfile::tempdir().unwrap();
    let jobs: BTreeMap<_, _> = (0..jobs::MAX_JOBS)
        .map(|i| (format!("job-{i:03}"), job("/ok")))
        .collect();
    let svc = service(dir.path(), true, version(1, jobs.clone()));
    for name in jobs.keys().take(jobs::MAX_JOBS / 2) {
        ask(&svc, name, "apply", b"").await;
    }
    ask(&svc, "job-000", "pause", b"").await;
    let run = ask(&svc, "job-001", "run", b"k").await;
    svc.shutdown(Duration::from_secs(3)).await;
    drop(svc);
    let svc = service(dir.path(), true, version(1, jobs.clone()));
    apply(&svc).await;
    let previous = svc.inner.job_version().unwrap();
    follow(&svc, version(2, jobs));
    let failed = svc.apply_jobs(&previous).await;
    assert_eq!(failed.len(), jobs::MAX_JOBS);
    apply(&svc).await;
    let rows = list(&svc).await;
    assert_eq!(rows["sequence"], 2);
    let rows = rows["jobs"].as_array().unwrap();
    assert_eq!(rows.len(), jobs::MAX_JOBS);
    let odd: Vec<_> = rows.iter().filter(|row| row["revision"] != 1).collect();
    assert!(odd.is_empty(), "{odd:?}");
    assert_eq!(rows[0]["paused"], true);
    assert_eq!(rows[1]["active"], run["job"]["active"]);
    svc.shutdown(Duration::from_secs(3)).await;
}

async fn check_identical_readd(restart_without_observing_removal: bool) {
    let dir = tempfile::tempdir().unwrap();
    let definitions = BTreeMap::from([("digest".into(), job("/ok"))]);
    let first = version(1, definitions.clone());
    let mut removed = version(2, BTreeMap::new());
    removed
        .manifest
        .assign_job_continuity(Some(&first.manifest), 2);
    let mut readded = version(3, definitions);
    readded
        .manifest
        .assign_job_continuity(Some(&removed.manifest), 3);
    assert_eq!(readded.manifest.job_continuity["digest"], 3);
    let mut svc = service(dir.path(), true, first);
    apply(&svc).await;
    let accepted = ask(&svc, "digest", "run", b"before-removal").await;
    assert!(!accepted["job"]["active"].is_null());
    ask(&svc, "digest", "pause", b"").await;

    if restart_without_observing_removal {
        // The service misses the intermediate empty deployment entirely.
        // Its durable row is still seq 1 when it starts on seq 3.
        svc.shutdown(Duration::from_secs(3)).await;
        drop(svc);
        svc = service(dir.path(), true, readded);
    } else {
        follow(&svc, removed);
        apply(&svc).await;
        // No show/apply command names the absent actor, and no alarm runs.
        follow(&svc, readded);
    }
    apply(&svc).await;
    let shown = ask(&svc, "digest", "show", b"").await;
    assert_eq!(shown["sequence"], 3);
    assert_eq!(shown["job"]["paused"], true);
    assert_eq!(
        ask(&svc, "digest", "run", b"before-removal").await["duplicate"],
        true
    );
    assert!(
        shown["job"]["active"].is_null(),
        "removed work survived (restart={restart_without_observing_removal}): {shown}"
    );
    assert_eq!(shown["job"]["revision"], 3);
    svc.shutdown(Duration::from_secs(3)).await;
}

#[tokio::test]
async fn removal_and_identical_readd_drop_pending_work_without_an_absence_command() {
    check_identical_readd(false).await;
}

#[tokio::test]
async fn skipped_removal_and_identical_readd_drop_pending_work_after_restart() {
    check_identical_readd(true).await;
}

#[path = "scheduler_admission_tests.rs"]
mod admission;

#[path = "scheduler_examples_tests.rs"]
mod scheduler_examples;

#[path = "scheduler_cluster_tests.rs"]
mod clustered;

#[path = "scheduler_startup_wiring_tests.rs"]
mod startup_wiring;

fn scheduler_storage(dir: &std::path::Path) -> Storage {
    Storage::new(
        StorageConfig::new(dir),
        crate::state_dir(&crate::StateRoot::new("", "default", "default")),
    )
}

#[tokio::test]
async fn unreadable_scheduler_retries_and_reports_the_same_reason_once() {
    for (change, reason) in [
        ("form=2", "form 2"),
        ("encoding=3", "digest encoding 3"),
        ("seq=2", "sequence 2"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let svc = service(dir.path(), true, digest("/ok"));
        ask(&svc, "digest", "run", b"pending").await;
        svc.shutdown(Duration::from_secs(3)).await;
        drop(svc);
        let storage = scheduler_storage(dir.path());
        storage
            .open(CLASS, "digest")
            .unwrap()
            .exec(&format!("UPDATE scheduler SET {change}"), &[])
            .unwrap();
        let (logs, _guard) = admission_tests::capture_logs();
        let mut config = ActorConfig::new(dir.path());
        config.alarm_retry_initial = Duration::from_millis(100);
        config.alarm_retry_max = config.alarm_retry_initial;
        let svc = configured_reconciliation(config, digest("/ok"), true);
        let why = svc.job_command(1, "digest", "show", b"").await.unwrap_err();
        assert!(why.contains(reason) && why.contains("upgrade"), "{why}");
        let listed = list(&svc).await;
        assert_eq!(listed["jobs"][0]["unavailable"], true);
        assert_eq!(listed["jobs"][0]["reason"], why);
        tokio::time::sleep(Duration::from_millis(1300)).await;
        svc.shutdown(Duration::from_secs(3)).await;
        drop(svc);
        let mut db = storage.open(CLASS, "digest").unwrap();
        assert!(db.alarm().unwrap().is_some());
        assert!(
            db.meta(ALARM_FAILURES_KEY)
                .unwrap()
                .unwrap()
                .parse::<u32>()
                .unwrap()
                >= 2
        );
        assert_eq!(logs.lines(&why).len(), 1);
    }
}

#[tokio::test]
async fn no_alarms_keeps_due_work_and_refuses_a_manual_run() {
    let dir = tempfile::tempdir().unwrap();
    let jobs = || {
        version(
            1,
            BTreeMap::from([("digest".into(), job("/ok")), ("daily".into(), job("/ok"))]),
        )
    };
    let svc = service(dir.path(), true, jobs());
    apply(&svc).await;
    // A backup can contain a manual request that was already accepted.
    let pending = ask(&svc, "digest", "run", b"pending").await;
    svc.shutdown(Duration::from_secs(3)).await;
    drop(svc);
    let storage = scheduler_storage(dir.path());
    {
        let mut db = storage.open(CLASS, "daily").unwrap();
        let wake = 1000 * u64::from(jobs::spread("default", "default", "daily", 0));
        db.exec(
            &format!("UPDATE scheduler SET next_ms=0,wake_ms={wake}"),
            &[],
        )
        .unwrap();
        db.set_alarm(wake).unwrap();
    }
    let svc = service(dir.path(), true, jobs());
    apply(&svc).await;
    let run = svc
        .operate_jobs(
            1,
            scheduler::Operation::Run {
                name: "daily",
                request_id: "new",
            },
        )
        .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let calls = call(&svc, Caller::Command, "worker", "main", "/calls", vec![])
        .await
        .unwrap();
    assert_eq!(calls.body, b"[]");
    assert_eq!(
        ask(&svc, "digest", "show", b"").await["job"]["active"],
        pending["job"]["active"]
    );
    assert!(run.unwrap_err().contains("--no-alarms"));
    assert!(ask(&svc, "daily", "show", b"").await["job"]["active"].is_null());
    svc.shutdown(Duration::from_secs(3)).await;
    drop(svc);
    for name in ["daily", "digest"] {
        assert!(
            storage
                .open(CLASS, name)
                .unwrap()
                .alarm()
                .unwrap()
                .is_some()
        );
    }
}

#[tokio::test]
async fn renamed_copy_explains_delete_then_deploy_and_starts_fresh() {
    let dir = tempfile::tempdir().unwrap();
    let svc = service(dir.path(), true, digest("/ok"));
    ask(&svc, "digest", "pause", b"").await;
    svc.shutdown(Duration::from_secs(3)).await;
    drop(svc);
    let copy = Storage::new(
        StorageConfig::new(dir.path()),
        crate::state_dir(&crate::StateRoot::new("", "default", "copy")),
    );
    copy.prepare_dir(CLASS, "digest").unwrap();
    std::fs::copy(
        scheduler_storage(dir.path()).db_path(CLASS, "digest"),
        copy.db_path(CLASS, "digest"),
    )
    .unwrap();
    let mut config = ActorConfig::new(dir.path());
    config.app = "copy".into();
    config.no_alarms = true;
    let svc = configured(config, digest("/ok"));
    let why = svc.job_command(1, "digest", "show", b"").await.unwrap_err();
    assert_eq!(list(&svc).await["jobs"][0]["reason"], why);
    assert!(
        why.contains("actor delete _jobs/digest") && why.contains("then deploy"),
        "{why}"
    );
    let address = ActorAddress::new("default", CLASS, "digest").unwrap();
    let deleted = svc
        .inner
        .mailboxes
        .submit_wait(&address, Duration::from_secs(5), |state| {
            Box::pin(state.operator_delete(
                now_ms(),
                wasmkeep_cluster::control::new_request_id(),
                String::new(),
            ))
        })
        .await
        .unwrap();
    assert!(matches!(deleted, deletes::Deleted::Done), "{deleted:?}");
    follow(
        &svc,
        version(2, BTreeMap::from([("digest".into(), job("/ok"))])),
    );
    apply(&svc).await;
    let fresh = ask(&svc, "digest", "show", b"").await;
    assert_eq!(fresh["job"]["paused"], false);
    assert_eq!(fresh["job"]["revision"], 2);
    assert!(fresh["job"]["wake_ms"].is_number());
    svc.shutdown(Duration::from_secs(3)).await;
}
