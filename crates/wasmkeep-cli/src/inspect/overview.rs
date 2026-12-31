//! Compose a bucket view. No heartbeat address is a request target.
use super::*;
use crate::status::{self, Report};
use chrono::{DateTime, Utc};
use std::collections::BTreeMap;
use wasmkeep_cluster::{
    node_lease::NodeState,
    sealed_state::{FilesUse, Use},
};
use wasmkeep_server::{
    apps::{Manifest, jobs::SCHEDULER_CLASS},
    state_keys::StateKeys,
};

type Permit = Arc<tokio::sync::OwnedSemaphorePermit>;

pub(super) async fn read(state: &State, permit: Permit) -> anyhow::Result<Value> {
    let horizon = wasmkeep_server::heartbeat_horizon_ms(
        wasmkeep_server::DEFAULT_HEARTBEAT,
        &wasmkeep_cluster::lease::LeaseConfig::default_safe(),
    );
    let mut report = status::read_bounded(
        state.store.clone(),
        &state.prefix,
        if state.manage.is_some() {
            ""
        } else {
            &state.bucket
        },
        status::now_ms(),
        horizon,
        MAX_LIST_OBJECTS,
    )
    .await?;
    report.wasmkeep = wasmkeep_cluster::upgrade::this_minor().ok();
    let at = DateTime::<Utc>::from_timestamp_millis(report.read_at_ms.try_into()?)
        .context("invalid time")?;
    let selected = format!("{}/{}", state.app.0, state.app.1);
    // Usage and changes outlive a deployment. Only add the name supplied
    // on the command line, never a path from a heartbeat.
    if !report.apps.iter().any(|app| app.name == selected) {
        report.apps.push(status::App {
            name: selected.clone(),
            current: Ok(None),
            front: None,
            manifest_format: None,
            gated: Vec::new(),
            pool_totals: Vec::new(),
            listed_ms: None,
            jobs: None,
            certificates: Ok(Vec::new()),
        });
    }
    if state.manage.is_some() {
        for app in &mut report.apps {
            if app.current.is_err() {
                app.current = Err("Cannot read current".into());
            }
        }
    }
    let mut view = report.to_json();
    if let Some(manager) = &state.manage {
        view["progress"] = json!(manager.progress(&report.nodes));
    }
    view["selected"] = json!(selected);
    cards(&report, &mut view);
    let apps = view["apps"].as_array_mut().context("missing apps")?;
    for (app, row) in report.apps.iter().zip(apps.iter_mut()) {
        detail(state, &report, app, row, at, &permit).await;
    }
    apps.sort_by_key(|a| a["app"] != selected);
    changes(state, None, at, &mut view).await;
    Ok(view)
}

// A process can have both live and silent nodes. Never infer a shared
// process from an address or collapse all missing names into one card.
fn cards(report: &Report, view: &mut Value) {
    let mut groups = BTreeMap::new();
    let mut notices = Vec::new();
    let Some(Value::Array(nodes)) = view.as_object_mut().and_then(|v| v.remove("nodes")) else {
        return;
    };
    for (node, mut row) in report.nodes.iter().zip(nodes) {
        let info = &node.info;
        let id = &info.id;
        let age = status::age(node.age_ms);
        let condition = if !node.live {
            match info.lease {
                Some(NodeState::Fenced) => {
                    notices.push(format!(
                        "{id} was fenced. Check its log before restarting it."
                    ));
                    "Fenced"
                }
                Some(NodeState::Released) => "Released",
                _ => {
                    notices.push(format!(
                        "{id} has been silent for {age}. Check the process and its bucket access."
                    ));
                    "Silent"
                }
            }
        } else if node.stuck() {
            "Stuck"
        } else if info
            .sealed_state
            .as_ref()
            .is_some_and(|s| s.refused.is_some())
        {
            "Refused"
        } else {
            "Live"
        };
        row["condition"] = json!(condition);
        row["age"] = json!(age);
        row["witness"] = json!(info.witness_store.map(wasmkeep_cluster::witness::beat::hex));
        let key = (info.process.is_none(), info.process.as_ref().unwrap_or(id));
        groups.entry(key).or_insert_with(Vec::new).push(row);
    }
    let mut cards = Vec::new();
    for ((unnamed, name), mut nodes) in groups {
        nodes.sort_by_key(|n| n["condition"] == "Live");
        cards.push(json!({"name":name,"unnamed":unnamed,"nodes":nodes}));
    }
    cards.sort_by_key(|c| c["nodes"][0]["condition"] == "Live");
    view["cards"] = json!(cards);
    view["notices"] = json!(notices);
}

async fn changes(state: &State, app: Option<(&str, &str)>, at: DateTime<Utc>, row: &mut Value) {
    match wasmkeep_cli::changes::recent(&state.store, &state.prefix, app, at).await {
        Ok(mut records) => {
            if app.is_some() && !row["version"].is_null() {
                let matched = records.iter().find(|r| {
                    matches!(
                        r["operation"].as_str(),
                        Some("deploy" | "rollback" | "recreate" | "replace-lost-version")
                    ) && matches!(r["outcome"].as_str(), Some("ok" | "switched-then-failed"))
                        && r["version_to"] == row["version"]
                        && r["sequence_to"] == row["seq"]
                });
                if let Some(change) = matched {
                    row["deployment"] = json!({
                        "operator":change["operator"],"version_from":change["version_from"],
                        "outcome_time":change["outcome_time"]
                    });
                }
            }
            records.truncate(10);
            row["changes"] = json!(records);
        }
        Err(_) if state.manage.is_some() => row["changes_error"] = json!("Cannot read changes."),
        Err(e) => row["changes_error"] = json!(e.to_string()),
    }
}

async fn detail(
    state: &State,
    report: &Report,
    app: &status::App,
    row: &mut Value,
    at: DateTime<Utc>,
    permit: &Permit,
) {
    let Some((tenant, name)) = app.name.split_once('/') else {
        return;
    };
    let keys = StateKeys::new(state.store.clone(), &state.prefix, tenant, name);
    let (usage, encryption, ()) = tokio::join!(
        crate::app_usage::today(&state.store, &state.prefix, &app.name, &report.nodes, at),
        keys.current(),
        changes(state, Some((tenant, name)), at, row)
    );
    if let Ok(Some(current)) = &app.current {
        row["listed_ms"] = json!(app.listed_ms);
        row["seq"] = json!(current.seq.to_string());
    }
    match usage {
        Ok(value) => row["usage"] = value,
        Err(_) => {
            row["usage_error"] =
                json!("Cannot read usage. Check LIST and GET or the 256 record limit.")
        }
    }
    match encryption {
        Ok(line) => {
            row["encryption"] = json!(match line.map(|c| c.used) {
                None | Some(Use::Unused) => "Plain",
                Some(Use::Sealed) => "Converting",
                Some(Use::SealedOnly) => "Encrypted",
            });
            row["files"] = json!(match line.and_then(|c| c.files) {
                None => "Plain",
                Some(f) if f.used == FilesUse::SealedOnly => "Encrypted",
                Some(_) => "Converting",
            });
        }
        Err(_) => row["encryption_error"] = json!("Cannot read state keys. Check LIST and GET."),
    }
    let (Some(manifest), Ok(Some(current))) = (&app.jobs, &app.current) else {
        return;
    };
    let root = StateRoot::new(&state.prefix, tenant, name);
    let secrets = if (tenant, name) == (state.app.0.as_str(), state.app.1.as_str()) {
        state.keys.clone()
    } else {
        Vec::new()
    };
    let opener = history::Opener::new(&state.store, &root, secrets);
    let mut jobs = Vec::new();
    for (id, job) in &manifest.jobs {
        let mut item = json!({"name":id,"cron":job.cron,"zone":job.timezone});
        match job_state(
            &state.store,
            &root,
            &opener,
            id,
            manifest.clone(),
            current.seq,
            permit.clone(),
        )
        .await
        {
            Ok(saved) => item["saved"] = saved,
            Err(_) => {
                item["error"] = json!(
                    "No verified result for this deploy. Check history access and the secrets key."
                )
            }
        }
        jobs.push(item);
    }
    row["jobs"] = json!(jobs);
}

/// Read the platform actor on a private copy. A jobs show request would
/// write to the bucket. Do not attach an older scheduler to a new deploy.
async fn job_state(
    store: &Arc<dyn ObjectStore>,
    root: &StateRoot,
    opener: &history::Opener,
    id: &str,
    manifest: Arc<Manifest>,
    seq: u64,
    permit: Permit,
) -> anyhow::Result<Value> {
    let prefix = root.bucket_key(Family::History, &format!("{SCHEDULER_CLASS}/{id}"));
    let objects = history::list_objects_bounded(store, &prefix, MAX_LIST_OBJECTS).await?;
    ensure!(!objects.is_empty(), "No saved scheduler");
    let dir = wasmkeep_cli::private_tempdir()?;
    let path = dir.path().join("job.db");
    let gate = &history::standing::Gate::of(store, root).await;
    let most = 16 << 20;
    let (export, _) = history::export_from_listing(
        store,
        opener,
        SCHEDULER_CLASS,
        id,
        gate,
        objects,
        &path,
        most,
    )
    .await?;
    let app = root.app().to_owned();
    let name = id.to_owned();
    tokio::task::spawn_blocking(move || {
        let (_permit, _dir) = (permit, dir);
        wasmkeep_cli::backup::scheduler_state(&path, &export.verification, &app)?
            .check(&name, &manifest, seq)?;
        let result = query(
            &path,
            "SELECT seq, paused, next_ms, last_kind, last_status, last_finished_ms, last_failed
             FROM scheduler WHERE id=1",
        )?;
        let r = &result["rows"][0];
        ensure!(
            r[0].as_str().and_then(|v| v.parse::<u64>().ok()) == Some(seq),
            "Different scheduler sequence"
        );
        Ok(json!({
            "paused": r[1]=="1", "next": r[2], "kind": r[3], "status": r[4],
            "finished": r[5], "failed": r[6]=="1"
        }))
    })
    .await?
}
