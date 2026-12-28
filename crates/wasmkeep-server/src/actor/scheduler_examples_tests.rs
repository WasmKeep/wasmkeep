//! One contract for all scheduled report targets. Included under scheduler_tests.
//! Typed internal calls carry the installed sequence through real host admission;
//! no external HTTP header is used to impersonate the scheduler.
use super::*;
use std::path::{Path, PathBuf};

#[allow(
    clippy::duplicate_mod,
    reason = "isolated conformance tests reuse the existing integration-test skip reporter"
)]
#[path = "../../tests/support/skips.rs"]
mod skips;

fn example_service(data: &Path, target: &[u8]) -> ActorService {
    let runtime = crate::test_runtime();
    let mut config = ActorConfig::new(data);
    config.tenant = "acme".into();
    config.app = "scheduled-demo".into();
    config.no_alarms = true;
    config.access.set("reports", crate::Access::Internal);
    let mut manifest = crate::apps::Manifest::parse(&format!(
        "wasmkeep-manifest 2\nclass reports {}\naccess reports internal\n",
        "a".repeat(64)
    ))
    .unwrap();
    let definition = Job {
        cron: "0 3 * * *".into(),
        timezone: "UTC".into(),
        class: "reports".into(),
        actor: "main".into(),
        path: "/daily".into(),
        attempts: 12,
        timeout_seconds: 25,
    };
    // "other" is legitimate platform work, but this handler permits nightly only.
    manifest.jobs = BTreeMap::from([
        ("nightly".into(), definition.clone()),
        ("other".into(), definition),
    ]);
    manifest.assign_job_continuity(None, 1);
    let scheduler = guests::build_guest("components/scheduler", "wasmkeep_scheduler");
    ActorService::with_scheduler(
        runtime.clone(),
        config,
        vec![(
            "reports".into(),
            guests::compile(&runtime, target),
            target.to_vec(),
        )],
        Some((
            guests::compile(&runtime, &scheduler),
            scheduler,
            Version { seq: 7, manifest },
        )),
        false,
    )
    .unwrap()
}

async fn deliver(service: &ActorService, row: &Json) -> Result<CallResponse, CallError> {
    let caller = match row["caller"].as_str().unwrap() {
        "command" => Caller::Command,
        address => {
            let parts: Vec<_> = address.split('/').collect();
            Caller::Actor(
                ActorAddress::new(parts[0], parts[1], parts[2]).unwrap(),
                None,
                None,
            )
        }
    };
    let body = match &row["payload"] {
        Json::String(raw) => raw.as_bytes().to_vec(),
        payload => serde_json::to_vec(payload).unwrap(),
    };
    let target = ActorAddress::new("acme", "reports", "main").unwrap();
    let mut request = super::super::routing::build_request(
        &caller,
        &target,
        CallRequest {
            method: "POST".into(),
            path: "/daily".into(),
            body,
            headers: vec![],
        },
    )?;
    if let Caller::Actor(address, ..) = &caller
        && address.class() == CLASS
    {
        // Trusted test input: validate the installed definition before adding
        // the host-only context. Target admission still runs at every boundary.
        let version = service.inner.job_version().unwrap();
        let job = version.manifest.jobs.get(address.name()).unwrap();
        assert_eq!(job.class, target.class());
        assert_eq!(job.actor, target.name());
        assert_eq!(job.path, "/daily");
        request
            .extensions_mut()
            .insert(crate::cluster::JobDispatch {
                sequence: version.seq,
                name: address.name().into(),
            });
    }
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let event = tokio::spawn(service.inner.mailboxes.submit_wait(
        &target,
        Duration::from_secs(25),
        move |state| Box::pin(state.owned_request(request, sender, Arc::from([]), false, false)),
    ));
    // Production scheduling intentionally discards response bodies. This
    // test-only collection verifies the example's saved answer without changing
    // that production policy or bypassing the target's normal admission.
    let result = match receiver.await {
        Ok(Outcome::Served(response)) => {
            super::super::routing::collect_response(response, &BodyBudget::one(), false).await
        }
        _ => Err(CallError::Failed("example target did not answer".into())),
    };
    event.await.unwrap().unwrap();
    result
}

async fn contract(wasm: Vec<u8>) {
    let rows: Vec<Json> = serde_json::from_str(include_str!(
        "../../../../examples/scheduled-job/conformance.json"
    ))
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut service = example_service(dir.path(), &wasm);
    for row in rows {
        if row["restart"] == true {
            service.shutdown(Duration::from_secs(10)).await;
            drop(service);
            service = example_service(dir.path(), &wasm);
        }
        let result = deliver(&service, &row).await;
        let expected = row["status"].as_u64().unwrap() as u16;
        match result {
            Ok(response) => {
                assert_eq!(response.status, expected, "{}", row["name"]);
                assert_eq!(
                    response.body,
                    row["reply"].as_str().unwrap().as_bytes(),
                    "{}",
                    row["name"]
                );
            }
            Err(error) => panic!("{}: {error:?}", row["name"]),
        }
        let file = dir
            .path()
            .join("state/acme/scheduled-demo/actors/reports/main.db");
        let db =
            rusqlite::Connection::open_with_flags(file, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap();
        let count: i64 = db
            .query_row("SELECT count(*) FROM reports", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, row["effects"].as_i64().unwrap(), "{}", row["name"]);
    }
    service.shutdown(Duration::from_secs(10)).await;
}

fn built(example: &str, file: &str) -> Option<Vec<u8>> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples")
        .join(example)
        .join(file);
    skips::built(&path)
}

#[tokio::test]
async fn rust_scheduled_report_contract() {
    contract(guests::build_guest(
        "../../examples/scheduled-job",
        "scheduled_job",
    ))
    .await;
}
#[tokio::test]
async fn typescript_scheduled_report_contract() {
    if let Some(wasm) = built("ts-scheduled-job", "scheduled-job.wasm") {
        contract(wasm).await;
    }
}
#[tokio::test]
async fn tinygo_scheduled_report_contract() {
    if let Some(wasm) = built("go-scheduled-job", "scheduled-job.wasm") {
        contract(wasm).await;
    }
}
#[tokio::test]
async fn go_standard_scheduled_report_contract() {
    if let Some(wasm) = built("go-scheduled-job", "scheduled-job-std.wasm") {
        contract(wasm).await;
    }
}
#[tokio::test]
async fn python_scheduled_report_contract() {
    if let Some(wasm) = built("py-scheduled-job", "scheduled-job.wasm") {
        contract(wasm).await;
    }
}
#[tokio::test]
async fn c_scheduled_report_contract() {
    if let Some(wasm) = built("c-scheduled-job", "scheduled-job.wasm") {
        contract(wasm).await;
    }
}
#[tokio::test]
async fn zig_scheduled_report_contract() {
    if let Some(wasm) = built("zig-scheduled-job", "scheduled-job.wasm") {
        contract(wasm).await;
    }
}

#[tokio::test]
async fn typescript_starlingmonkey_scheduled_report_contract() {
    if let Some(wasm) = built("ts-scheduled-job", "scheduled-job-starlingmonkey.wasm") {
        contract(wasm).await;
    }
}
