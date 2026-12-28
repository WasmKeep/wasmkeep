//! The real component, linked only here. Calls go through the same
//! mailboxes, SQLite host, timer and Wasmtime as an application.
#![allow(clippy::unwrap_used, clippy::panic)]

use super::*;
use crate::guests;
use serde_json::Value as Json;
use std::collections::BTreeMap;
use wasmkeep_sdk::jobs::{self, Job, SCHEDULER_CLASS as CLASS};

fn service(dir: &std::path::Path, no_alarms: bool) -> ActorService {
    let mut config = ActorConfig::new(dir);
    config.no_alarms = no_alarms;
    configured(config)
}

fn configured(mut config: ActorConfig) -> ActorService {
    let runtime = crate::test_runtime();
    let bytes = guests::build_guest("components/scheduler", "wasmkeep_scheduler");
    let scheduler = (guests::compile(&runtime, &bytes), bytes);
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

async fn ask(service: &ActorService, op: &str, body: &[u8]) -> Json {
    let r = call(
        service,
        Caller::Command,
        CLASS,
        "main",
        &format!("{}{op}", jobs::CONTROL),
        body.to_vec(),
    )
    .await
    .unwrap();
    assert_eq!(r.status, 200, "{op}: {}", String::from_utf8_lossy(&r.body));
    serde_json::from_slice(&r.body).unwrap()
}

#[tokio::test]
async fn a_guest_cannot_reach_the_platform_mailbox_or_create_a_second_one() {
    let dir = tempfile::tempdir().unwrap();
    let svc = service(dir.path(), true);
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
            "main",
            &format!("{}list", jobs::CONTROL),
            vec![],
        )
        .await;
        assert!(matches!(result, Err(CallError::Failed(_))), "{result:?}");
    }
    assert!(
        call(&svc, Caller::Command, CLASS, "second", "/", vec![])
            .await
            .is_err()
    );
    assert!(svc.inner.mailboxes.addresses().is_empty());
    svc.shutdown(Duration::from_secs(3)).await;
}

fn job(path: &str) -> Job {
    Job {
        cron: "0 3 * * *".into(),
        timezone: "UTC".into(),
        class: "worker".into(),
        actor: "main".into(),
        path: path.into(),
        attempts: 1,
        timeout_seconds: 1,
    }
}

fn deploy(path: &str) -> Vec<u8> {
    let job = job(path);
    jobs::apply_body(
        "default",
        1,
        &BTreeMap::from([("digest".into(), job)]),
        &BTreeMap::new(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_manual_start_survives_restart_and_uses_the_alarm() {
    let dir = tempfile::tempdir().unwrap();
    let svc = service(dir.path(), true);
    ask(&svc, "apply", &deploy("/large")).await;
    ask(&svc, "pause/digest", b"").await;
    assert_eq!(ask(&svc, "list", b"").await["jobs"][0]["paused"], true);
    ask(&svc, "resume/digest", b"").await;
    let run = ask(&svc, "run/digest", b"request").await["active"].clone();
    assert_eq!(ask(&svc, "run/digest", b"request").await["duplicate"], true);
    svc.shutdown(Duration::from_secs(3)).await;
    drop(svc);
    let svc = service(dir.path(), false);
    let last = result(&svc).await;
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
    assert_eq!(ask(&svc, "run/digest", b"request").await["duplicate"], true);
    svc.shutdown(Duration::from_secs(3)).await;
}

async fn result(svc: &ActorService) -> Json {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let show = ask(svc, "show/digest", b"").await;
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
        let svc = configured(config);
        ask(&svc, "apply", &deploy(path)).await;
        ask(&svc, "run/digest", b"id").await;
        let last = result(&svc).await;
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
async fn the_next_due_job_starts_before_the_hung_target_stops() {
    let dir = tempfile::tempdir().unwrap();
    let svc = service(dir.path(), true);
    let mut quick = job("/ok");
    quick.actor = "other".into();
    let jobs = BTreeMap::from([("first".into(), job("/never")), ("second".into(), quick)]);
    let body = jobs::apply_body("default", 1, &jobs, &BTreeMap::new());
    ask(&svc, "apply", &body).await;
    for name in jobs.keys() {
        ask(&svc, &format!("run/{name}"), b"request").await;
        ask(&svc, &format!("pause/{name}"), b"").await;
    }
    svc.shutdown(Duration::from_secs(3)).await;
    drop(svc);

    // Both runs are waiting. The first target stays in its own mailbox
    // until the host cuts it off. The scheduler can move on after 1 s.
    let mut config = ActorConfig::new(dir.path());
    config.wall_per_event = Duration::from_secs(5);
    let svc = configured(config);
    let rows = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let rows = ask(&svc, "list", b"").await;
            if !rows["jobs"][1]["last"].is_null() {
                return rows["jobs"].clone();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let first = &rows[0]["last"];
    let second = &rows[1]["last"];
    assert_eq!(first["kind"], "timeout");
    assert_eq!(second["kind"], "success");
    let started = second["started_ms"].as_u64().unwrap();
    assert!(started >= first["finished_ms"].as_u64().unwrap());
    assert!(started - first["started_ms"].as_u64().unwrap() < 5000);
    for row in rows.as_array().unwrap() {
        assert!(row["active"].is_null() && row["wake_ms"].is_null());
    }
    svc.shutdown(Duration::from_secs(6)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_month_offline_starts_one_scheduled_run_and_retries_the_same_id() {
    let dir = tempfile::tempdir().unwrap();
    let svc = service(dir.path(), true);
    let mut job = job("/fail");
    job.attempts = 2;
    // Pick a daily hour well away from now so the spread has passed.
    let day = 86_400_000;
    let now = now_ms();
    let hour = (now / 3_600_000 + 12) % 24;
    job.cron = format!("0 {hour} * * *");
    let latest = now - (now + day - hour * 3_600_000) % day;
    let body = jobs::apply_body(
        "default",
        1,
        &BTreeMap::from([("digest".into(), job)]),
        &BTreeMap::new(),
    );
    ask(&svc, "apply", &body).await;
    svc.shutdown(Duration::from_secs(3)).await;
    drop(svc);
    // Date the row and its alarm back on the stopped node. Leave the
    // real timer, component clock and target unchanged.
    {
        let storage = Storage::new(
            StorageConfig::new(dir.path()),
            crate::state_dir(&crate::StateRoot::new("", "default", "default")),
        );
        let mut db = storage.open(CLASS, "main").unwrap();
        let old = latest - 30 * day;
        let wake = old + 1000 * u64::from(jobs::spread("default", "default", "digest", old as i64));
        db.exec("BEGIN", &[]).unwrap();
        db.exec(
            &format!("UPDATE jobs SET next_ms={old},wake_ms={wake}"),
            &[],
        )
        .unwrap();
        db.set_alarm(wake).unwrap();
        db.exec("COMMIT", &[]).unwrap();
    }
    let svc = service(dir.path(), false);
    let show = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let show = ask(&svc, "show/digest", b"").await;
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
async fn the_largest_job_table_fits_the_default_runtime() {
    let dir = tempfile::tempdir().unwrap();
    let svc = service(dir.path(), true);
    let jobs = (0..jobs::MAX_JOBS)
        .map(|i| (format!("job-{i}"), job("/ok")))
        .collect();
    for seq in [1, 2] {
        ask(
            &svc,
            "apply",
            &jobs::apply_body("default", seq, &jobs, &BTreeMap::new()),
        )
        .await;
        let list = ask(&svc, "list", b"").await;
        assert_eq!(list["sequence"], seq);
        assert_eq!(list["jobs"].as_array().unwrap().len(), jobs::MAX_JOBS);
        assert_eq!(list["jobs"][0]["revision"], 1);
    }
    svc.shutdown(Duration::from_secs(3)).await;
}
