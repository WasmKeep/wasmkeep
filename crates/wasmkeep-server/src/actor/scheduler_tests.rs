//! The real component, linked only here. Calls go through the same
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

fn configured(mut config: ActorConfig, version: Version) -> ActorService {
    let runtime = crate::test_runtime();
    let bytes = guests::build_guest("components/scheduler", "wasmkeep_scheduler");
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
    Version { seq, manifest }
}

fn digest(path: &str) -> Version {
    version(1, BTreeMap::from([("digest".into(), job(path))]))
}

fn follow(svc: &ActorService, version: Version) {
    let mut current = svc.inner.scheduler.as_ref().unwrap().write().unwrap();
    svc.set_deploy_seq(version.seq);
    *current = Arc::new(version);
}

async fn ask(svc: &ActorService, name: &str, op: &str, body: &[u8]) -> Json {
    svc.job_command(svc.deploy_seq(), name, op, body)
        .await
        .unwrap()
}

async fn apply(svc: &ActorService) {
    let current = svc.inner.job_version().unwrap();
    let failed = svc.apply_jobs(&current).await;
    assert!(failed.is_empty(), "{failed:?}");
}

async fn list(svc: &ActorService) -> Json {
    let current = svc.inner.job_version().unwrap();
    svc.list_jobs(&current).await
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
    let run = ask(&svc, "digest", "run", b"request").await["active"].clone();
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
    let listed = list(&svc).await;
    assert_eq!(listed["jobs"][0]["name"], "first");
    assert_eq!(listed["jobs"][0]["unavailable"], true);
    assert_eq!(listed["jobs"][1]["last"], second);
    tokio::time::sleep(Duration::from_secs(17)).await;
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
    assert_eq!(x["run"], a["active"]);
    assert_eq!(y["run"], b["active"]);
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
        [a["active"].clone(), b["active"].clone()]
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
    wait_for_target(&svc).await;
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
    assert_eq!(row["last"]["run"], accepted["active"]);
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
    assert!(rows.iter().all(|row| row["revision"] == 1));
    assert_eq!(rows[0]["paused"], true);
    assert_eq!(rows[1]["active"], run["active"]);
    svc.shutdown(Duration::from_secs(3)).await;
}
