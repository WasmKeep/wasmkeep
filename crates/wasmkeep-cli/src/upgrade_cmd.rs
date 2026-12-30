//! `wasmkeep cluster upgrade status|finalize`: the upgrade of WasmKeep
//! itself, one node at a time ([ADR 0043], section 4).
//!
//! `status` reads each app's upgrade floor and its nodes' versions and
//! names one state, then the apps too old for this version, dormant ones
//! included: the check to run before its nodes start. `finalize` is the operator's "the upgrade is done":
//! refused while a live node of the app is older (or, with no node of the
//! app live, unless every lease of the app is stopped and names this
//! version or a later one), it raises the floor to this `wasmkeep`'s
//! minor version, then lists the nodes again after one start check. From
//! then on no node of an older version starts, and the formats the new
//! version introduced may be written.
//!
//! [ADR 0043]: ../../../docs/adr/0043-rolling-upgrades.md

use std::fmt::Write as _;
use std::time::Duration;

use clap::{Args, Subcommand};
use serde_json::{Value, json};
use wasmkeep_cluster::app_changed;
use wasmkeep_cluster::app_format::floor::{self, Minor};
use wasmkeep_cluster::generation_floor as gf;
use wasmkeep_cluster::object_store::ObjectStoreBucket;
use wasmkeep_cluster::upgrade::{self, AppUpgrade, Finalize, State};

#[derive(Debug, Subcommand)]
pub(crate) enum UpgradeCommand {
    /// Show the upgrade of WasmKeep itself, per app, read from the bucket
    /// alone: each registered node with its version, the app's upgrade
    /// floor (the lowest version allowed to serve it), one state (`one
    /// version`, `mixed`, `finalize pending`, `no live node`, `node below
    /// the floor`, `refused`) and the nodes that block a finalize. Then
    /// check every app with state or a deploy, dormant ones included, for
    /// unreadable floors and floors below 0.19 with state or registered nodes. Exits with 0
    /// for `one version`, 3 while an upgrade is under way (`mixed`, `finalize
    /// pending`) or no node is live, 1 for a state that needs attention or an
    /// unreadable floor, and 1 when an app is too old: run it before upgrading
    /// the nodes.
    Status(StatusArgs),
    /// End an upgrade: raise each app's upgrade floor to this `wasmkeep`'s
    /// minor version, so that no node of an older version starts again
    /// (there is no way back). Refused, naming them, while a live node of
    /// the app runs an older version. With no node of the app live (every
    /// node stopped for the upgrade), accepted when every registered lease
    /// of the app is released or fenced and names this version or a later
    /// one. After the write it waits one start check (about 25 s) and
    /// lists the nodes again: an older node that is live then is an error
    /// (exit code 1) and must be stopped. From then on no node of an older
    /// version starts, and going back is not supported. Without --app,
    /// every app is raised that can be, each refused app is named with
    /// its reason, and the exit code is 1 if any was refused. Without
    /// --yes it prints what it would do and exits with 2.
    Finalize(FinalizeArgs),
}

#[derive(Debug, Args)]
pub(crate) struct StatusArgs {
    /// Bucket shared by the cluster: s3://BUCKET[/PREFIX] (credentials from
    /// the AWS_* environment variables; read access is enough).
    #[arg(long)]
    bucket: String,

    /// One app, TENANT/APP, instead of every app with registered nodes
    /// (including checks for old or unreadable floors on dormant apps).
    #[arg(long, value_parser = crate::parse_app)]
    app: Option<(String, String)>,

    /// Print JSON instead of text, for scripts.
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
pub(crate) struct FinalizeArgs {
    #[command(flatten)]
    record: crate::RecordArgs,
    /// Bucket shared by the cluster: s3://BUCKET[/PREFIX] (credentials from
    /// the AWS_* environment variables).
    #[arg(long)]
    bucket: String,

    /// One app, TENANT/APP, instead of every app with registered nodes.
    #[arg(long, value_parser = crate::parse_app)]
    app: Option<(String, String)>,

    /// Write the floor; without it, print what would be done and exit
    /// with 2.
    #[arg(long)]
    yes: bool,
}

fn horizon_ms() -> u64 {
    wasmkeep_server::heartbeat_horizon_ms(
        wasmkeep_server::DEFAULT_HEARTBEAT,
        &wasmkeep_server::LeaseConfig::default_safe(),
    )
}

fn named(app: &Option<(String, String)>) -> Option<String> {
    app.as_ref().map(|(tenant, app)| format!("{tenant}/{app}"))
}

/// `wasmkeep cluster upgrade`: runs the command and exits with its code.
pub(crate) fn run(command: UpgradeCommand) -> anyhow::Result<()> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let this = upgrade::this_minor().map_err(anyhow::Error::msg)?;
    let mut report = None;
    let (out, code) = match command {
        UpgradeCommand::Status(args) => {
            let (store, prefix) = crate::open_bucket_unchecked(&args.bucket)?;
            let bucket = ObjectStoreBucket::new(store, prefix).with_read_concurrency(
                const {
                    std::num::NonZeroUsize::new(crate::status::STATUS_READS_AT_ONCE)
                        .expect("status concurrency is nonzero")
                },
            );
            let Status { apps, old, errors } = rt
                .block_on(read_status(&bucket, named(&args.app).as_deref()))
                .map_err(|e| anyhow::anyhow!("reading the cluster: {e}"))?;
            let code = if old.is_empty() && errors.is_empty() {
                status_exit(&apps, this)
            } else {
                1
            };
            let out = if args.json {
                let mut json = status_json(&apps, this);
                json["too_old"] = old
                    .iter()
                    .map(|(app, why)| json!({ "app": app, "detail": why }))
                    .collect();
                if !errors.is_empty() {
                    json["errors"] = errors
                        .iter()
                        .map(|(app, why)| json!({ "app": app, "detail": why }))
                        .collect();
                }
                json["exit_code"] = json!(code);
                format!("{json:#}\n")
            } else {
                let mut out = status_text(&args.bucket, &apps, this) + &too_old_text(&old);
                for (app, why) in errors {
                    let _ = writeln!(out, "error: {app}: {why}");
                }
                out
            };
            (out, code)
        }
        UpgradeCommand::Finalize(args) => {
            let (store, prefix) = crate::open_bucket(&args.bucket)?;
            let bucket = ObjectStoreBucket::new(store.clone(), prefix.clone());
            let wait = Duration::from_millis(upgrade::finalize_wait_ms(
                &wasmkeep_server::LeaseConfig::default_safe(),
                horizon_ms(),
            ));
            let result = rt.block_on(finalize(
                &bucket,
                named(&args.app).as_deref(),
                this,
                args.yes,
                wait,
                &mut |line| println!("{line}"),
                |apps| {
                    let from = apps.first()?.floor_in_force().filter(|floor| {
                        apps.iter().all(|app| app.floor_in_force() == Some(*floor))
                    });
                    let scope = args.app.as_ref().map(|(t, a)| (t.as_str(), a.as_str()));
                    Some(args.record.recording().change(
                        &store,
                        &prefix,
                        scope,
                        crate::Operation::ClusterUpgradeFinalize(from, this, apps.len()),
                    ))
                },
            ));
            match result {
                Ok(done) => {
                    report = Some(args.record);
                    done
                }
                Err(e) => return args.record.report(Err(e)),
            }
        }
    };
    print!("{out}");
    if let Some(record) = report {
        record.report(Ok(()))?;
    }
    if code != 0 {
        use std::io::Write as _;
        let _ = std::io::stdout().flush();
        wasmkeep_cli::server_log::exit(i32::from(code));
    }
    Ok(())
}

/// The exit code of `upgrade status` over `apps`: the worst of their
/// states (1 over 3 over 0), 1 also where no node of this version starts
/// ([`start_warning`]); 3 with no app at all.
pub(crate) fn status_exit(apps: &[AppUpgrade], this: Minor) -> u8 {
    let codes = || apps.iter().map(|a| a.state.exit_code());
    if codes().any(|c| c == 1) || apps.iter().any(|a| start_warning(a, this).is_some()) {
        1
    } else if apps.is_empty() || codes().any(|c| c == 3) {
        3
    } else {
        0
    }
}

#[derive(Default)]
struct Status {
    apps: Vec<AppUpgrade>,
    old: Vec<(String, String)>,
    errors: Vec<(String, String)>,
}

/// Use the same floor read for status and the age check, including dormant
/// apps in the check for old or unreadable floors. A failed read of one app must not hide the others.
async fn read_status(bucket: &ObjectStoreBucket, only: Option<&str>) -> anyhow::Result<Status> {
    use futures_util::StreamExt as _;
    let now = crate::status::now_ms();
    let nodes = wasmkeep_cluster::membership::all_heartbeats(bucket).await?;
    let mut names = match only {
        Some(app) => vec![app.to_owned()],
        None => {
            let mut names = gf::apps_in_bucket(bucket).await?;
            names.extend(upgrade::apps_of(&nodes));
            names
        }
    };
    names.sort();
    names.dedup();
    let read = async |app: String| {
        let status = upgrade::status_of(bucket, &app, &nodes, now, horizon_ms()).await;
        let status = match status {
            Ok(status) => status,
            Err(e) => return Err((app, format!("cannot read the upgrade floor: {e}"))),
        };
        let mut old = None;
        if let Ok(found) = status.floor {
            let (tenant, name) = app.split_once('/').unwrap_or((&app, ""));
            match upgrade::too_old(bucket, tenant, name, found).await {
                Ok(age) => old = age.too_old,
                Err(e) => return Err((app, format!("cannot check the upgrade floor: {e}"))),
            }
        }
        Ok((status, old))
    };
    let mut results = futures_util::stream::iter(names)
        .map(read)
        .buffered(crate::status::STATUS_READS_AT_ONCE);
    let mut out = Status::default();
    while let Some(result) = results.next().await {
        match result {
            Ok((status, old)) => {
                if let Some(why) = old {
                    out.old.push((status.app.clone(), why));
                }
                if only.is_some() || !status.nodes.is_empty() || status.floor.is_err() {
                    out.apps.push(status);
                }
            }
            Err(error) => out.errors.push(error),
        }
    }
    Ok(out)
}

/// The apps below the oldest floor, as text: nothing without one.
pub(crate) fn too_old_text(old: &[(String, String)]) -> String {
    let mut out = String::new();
    if !old.is_empty() {
        let oldest = floor::OLDEST;
        let _ = writeln!(out, "Too old for this version, which starts from {oldest}:");
    }
    for (app, why) in old {
        let _ = writeln!(out, "  {app}: {why}");
    }
    out
}

/// That a node of this version is refused by the app's floor, as its start says it
/// ([`upgrade::starts_over`]), and what to do first: for who asks before the first
/// node. Nothing where one of this version serves the app: the state says `finalize`
/// then. Nor where one starts in its own place ([`in_its_place`]), which [`start_note`] says.
/// An app from before the oldest floor is named by [`too_old_text`].
pub(crate) fn start_warning(app: &AppUpgrade, this: Minor) -> Option<String> {
    let found = app.floor.ok()?;
    if let Err(why) = floor::allows(found, this) {
        return Some(format!("no node of {this} starts for {}: {why}", app.app));
    }
    let serves = app.nodes.iter().any(|n| n.live && n.minor == Some(this));
    if floor::in_force(found) < floor::OLDEST || serves || in_its_place(app, this).is_some() {
        return None;
    }
    let why = upgrade::starts_over(found, this, !app.nodes.is_empty(), &app.nodes)
        .err()
        .or_else(|| {
            reader_warning(app, this)
                .map(|_| "stop the live nodes outside its version range first".to_owned())
        })?;
    Some(format!("no node of {this} starts for {}: {why}", app.app))
}

/// The one node whose lease does not say that it stopped, and that starts on
/// this version under its own id. A start leaves its own lease out: that one is judged by the
/// check of the node id.
fn in_its_place(app: &AppUpgrade, this: Minor) -> Option<&upgrade::NodeVersion> {
    let found = app.floor.ok()?;
    // Leaving out a stale lease cannot change the floor or the live versions.
    if reader_warning(app, this).is_some() {
        return None;
    }
    let starts =
        |others: &[upgrade::NodeVersion]| upgrade::starts_over(found, this, true, others).is_ok();
    if starts(&app.nodes) {
        return None;
    }
    app.nodes
        .iter()
        .filter(|n| !n.live && !n.stopped())
        .find(|own| {
            let others: Vec<_> = app
                .nodes
                .iter()
                .filter(|n| n.id != own.id)
                .cloned()
                .collect();
            starts(&others)
        })
}

/// That a node of this version starts over the app's floor although it is more than one minor
/// version below, every node of another version having stopped, or that only one starts, in its
/// own place. For who asks before the first node, with the way on.
fn start_note(app: &AppUpgrade, this: Minor) -> Option<String> {
    let found = app.floor.ok()?;
    let floor = floor::in_force(found);
    if floor < floor::OLDEST || app.nodes.iter().any(|n| n.live && n.minor == Some(this)) {
        return None;
    }
    if let Some(own) = in_its_place(app, this) {
        return Some(format!(
            "node `{0}` ({1}) starts for {2} on {this} in its own place, and no other node before \
             it does: its lease does not say that it stopped. If it does not come back, make sure \
             that it has ended, run `wasmkeep cluster fence {0}` and wait 15 s",
            own.id, own.version, app.app
        ));
    }
    if app.nodes.iter().any(|n| n.live) {
        return None;
    }
    (upgrade::far_below(found, this) && start_warning(app, this).is_none()).then(|| {
        format!(
            "every node is stopped, so nodes of {this} start for {} over its floor of {floor}: \
             install {this} on every node, start them all, then run `wasmkeep cluster upgrade \
             finalize` once. The first one raises the floor to {}, and no older node starts after \
             that",
            app.app,
            upgrade::lowest_floor_of(this)
        )
    })
}

/// A read-only command warns and goes on when a live node is outside
/// this `wasmkeep`'s range, or the floor is above it (ADR 0043, section
/// 5); a command that writes refuses. `cluster upgrade status`, `cluster
/// status` and `actor where` print it.
pub(crate) fn reader_warning(app: &AppUpgrade, this: Minor) -> Option<String> {
    let outside: Vec<String> = app
        .nodes
        .iter()
        .filter(|n| n.live && n.minor.is_none_or(|v| !upgrade::beside(this, v)))
        .map(|n| format!("{} ({})", n.id, n.version))
        .collect();
    if app.floor.is_ok_and(|f| f.is_some_and(|f| f > this)) {
        return Some(format!(
            "this `wasmkeep` ({this}) is older than the cluster: {}'s floor is {}; commands \
             that write are refused",
            app.app,
            app.floor_text()
        ));
    }
    (!outside.is_empty()).then(|| {
        format!(
            "this `wasmkeep` ({this}) runs only beside the version before and the one after, \
             and {} has live nodes outside that: {}; commands that write are refused",
            app.app,
            outside.join(", ")
        )
    })
}

/// A node's LIVE cell: `yes`, or `no` with what its lease says. A lease
/// that is stale but neither released nor fenced is not proof of a stop.
fn live_text(node: &upgrade::NodeVersion) -> &'static str {
    use wasmkeep_cluster::node_lease::NodeState;
    match (node.live, node.lease) {
        (true, _) => "yes",
        (false, Some(NodeState::Released)) => "no (released)",
        (false, Some(NodeState::Fenced)) => "no (fenced)",
        (false, Some(NodeState::Live)) => "no (stale, not fenced)",
        (false, None) => "no",
    }
}

pub(crate) fn status_text(bucket: &str, apps: &[AppUpgrade], this: Minor) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "Upgrade of {bucket} (this wasmkeep: {this})\n");
    if apps.is_empty() {
        out.push_str("No app has a registered node under this prefix.\n");
    }
    for app in apps {
        let _ = writeln!(out, "{}", app.app);
        let _ = writeln!(out, "  floor: {}", app.floor_text());
        let _ = writeln!(out, "  state: {}", app.state.as_str());
        let _ = writeln!(out, "  {}", app.detail);
        if !app.blocks.is_empty() {
            let _ = writeln!(out, "  blocks a finalize: {}", app.blocks.join(", "));
        }
        if !app.nodes.is_empty() {
            let rows: Vec<[String; 3]> = app
                .nodes
                .iter()
                .map(|n| {
                    [
                        format!("  {}", n.id),
                        n.version.clone(),
                        live_text(n).to_owned(),
                    ]
                })
                .collect();
            crate::status::table(&mut out, ["  NODE", "VERSION", "LIVE"], &rows);
        }
        let warnings = [start_warning(app, this), reader_warning(app, this)];
        for warning in warnings.into_iter().flatten() {
            let _ = writeln!(out, "  warning: {warning}");
        }
        if let Some(note) = start_note(app, this) {
            let _ = writeln!(out, "  {note}");
        }
        out.push('\n');
    }
    out
}

/// One app's upgrade as JSON: what `upgrade status --json` lists, and
/// `cluster status --json` under `upgrade`.
pub(crate) fn app_json(app: &AppUpgrade) -> Value {
    json!({
        "app": app.app,
        // The record: null without one.
        "floor": app.floor.ok().flatten().map(|f| f.to_string()),
        // The floor in force (0.8 without a record); null if unreadable.
        "floor_in_force": app.floor_in_force().map(|f| f.to_string()),
        "floor_unreadable_bytes": app.floor.err(),
        "state": app.state.as_str(),
        "finalize_pending": app.state == State::FinalizePending,
        "detail": app.detail,
        "blocks": app.blocks,
        "nodes": app
            .nodes
            .iter()
            .map(|n| json!({
                "id": n.id,
                "version": n.version,
                "minor": n.minor.map(|m| m.to_string()),
                "live": n.live,
                // Only `released` and `fenced` prove a stop.
                "lease": n.lease.map(wasmkeep_cluster::node_lease::NodeState::as_str),
            }))
            .collect::<Vec<_>>(),
    })
}

pub(crate) fn status_json(apps: &[AppUpgrade], this: Minor) -> Value {
    json!({
        "wasmkeep": this.to_string(),
        "apps": apps.iter().map(app_json).collect::<Vec<_>>(),
        "warnings": apps
            .iter()
            .flat_map(|a| [start_warning(a, this), reader_warning(a, this)])
            .flatten()
            .collect::<Vec<_>>(),
        "notes": apps.iter().filter_map(|a| start_note(a, this)).collect::<Vec<_>>(),
        "exit_code": status_exit(apps, this),
    })
}

/// An app's nodes read its change marker each period: a finalize writes
/// it, so it exists before any other writer's (a node then reads
/// one key, never a missing one). `false` if the write failed, said.
async fn write_marker(
    bucket: &ObjectStoreBucket,
    tenant: &str,
    app: &str,
    say: &mut (dyn FnMut(String) + Send),
) -> bool {
    use wasmkeep_cluster::control::Keys as _;
    let body = app_changed::body(&wasmkeep_cluster::control::new_request_id());
    match bucket
        .put_body(&app_changed::key("", tenant, app), body)
        .await
    {
        Ok(_) => true,
        Err(e) => {
            say(format!(
                "error: {tenant}/{app}: the floor is written; only the write of the app's change \
                 marker failed ({e}). Its nodes still see every change within a minute; run \
                 finalize again to write it"
            ));
            false
        }
    }
}

/// `finalize` over every app with registered nodes, or `only`: what it
/// prints once done, and its exit code. `target` is the version that
/// finalizes; `wait` the start check between the write and the second
/// listing; `say` prints a line at once (the wait is long).
///
/// # Errors
/// The bucket did not answer.
pub(crate) async fn finalize(
    bucket: &ObjectStoreBucket,
    only: Option<&str>,
    target: Minor,
    yes: bool,
    wait: Duration,
    say: &mut (dyn FnMut(String) + Send),
    record: impl FnOnce(&[AppUpgrade]) -> Option<std::sync::Arc<wasmkeep_cli::changes::Change>>,
) -> anyhow::Result<(String, u8)> {
    let horizon = horizon_ms();
    // Which nodes are live decides what is raised: by the bucket's clock.
    let clock = crate::status::BucketClock::read(bucket).await?;
    let now = || clock.now_ms();
    let apps = upgrade::read_statuses(bucket, only, now(), horizon)
        .await
        .map_err(|e| anyhow::anyhow!("reading the cluster: {e}"))?;
    anyhow::ensure!(
        !apps.is_empty(),
        "no app has a registered node under this prefix: there is nothing to finalize"
    );
    let mut out = String::new();
    if !yes {
        // Apps marked as encrypted, whose floor is, or would be, one that numbers the mark.
        let mut numbered = Vec::new();
        for app in &apps {
            let (tenant, name) = app.app.split_once('/').unwrap_or((&app.app, ""));
            let plan = upgrade::finalize_plan(bucket, tenant, name, target, now(), horizon).await;
            if plan.is_ok() && target >= floor::COUNTED && marked(bucket, tenant, name).await? {
                numbered.push(app.app.as_str());
            }
            let line = match plan {
                Ok(Finalize::Already(floor)) => {
                    format!("{}: already finalized at {floor}", app.app)
                }
                Ok(Finalize::Raise(..)) => format!(
                    "{}: would raise the upgrade floor from {} to {target}; no node older \
                         than {target} could start after it, and going back would not be \
                         supported",
                    app.app,
                    app.floor_text()
                ),
                Err(refused) => format!("{}: would be refused: {refused}", app.app),
            };
            let _ = writeln!(out, "{line}");
        }
        if !numbered.is_empty() {
            let _ = writeln!(
                out,
                "Encrypted: {}. From a floor of {} the app's floor record numbers its line \
                 `state-sealed`, which a `wasmkeep backup` older than {} does not read: it \
                 completes no run from then on, for any app it covers. Upgrade the machines \
                 that make backups first",
                numbered.join(", "),
                floor::COUNTED,
                floor::COUNTED
            );
        }
        out.push_str("Nothing written. Pass --yes to finalize.\n");
        return Ok((out, 2));
    }
    let change = record(&apps);
    if let Some(change) = &change {
        change.begin().await?;
    }
    let result = async {
        let mut failed = false;
        let mut refused = Vec::new();
        let mut written = Vec::new();
        let mut settled = Vec::new();
        for app in &apps {
            let (tenant, name) = app.app.split_once('/').unwrap_or((&app.app, ""));
            match upgrade::finalize_write(bucket, tenant, name, target, now(), horizon).await {
                Ok(Finalize::Already(floor)) => {
                    say(format!("{}: already finalized at {floor}", app.app));
                    failed |= !write_marker(bucket, tenant, name, say).await;
                    settled.push((tenant, name, app, false));
                }
                Ok(Finalize::Raise(from, to)) => {
                    say(format!(
                        "{}: upgrade floor raised from {} to {to}. No node older than {to} starts \
                         from now, and going back is not supported",
                        app.app,
                        from.map_or_else(|| app.floor_text(), |f| f.to_string())
                    ));
                    failed |= !write_marker(bucket, tenant, name, say).await;
                    written.push((tenant, name, app, true));
                }
                Err(why) => {
                    failed = true;
                    refused.push(app.app.as_str());
                    say(format!("error: {}: {why}", app.app));
                }
            }
        }
        // The second listing (ADR 0043, section 4, step 5): never skipped.
        if !written.is_empty() {
            say(format!(
                "Waiting {} s (one start check) before listing the nodes again...",
                wait.as_secs()
            ));
            tokio::time::sleep(wait).await;
        }
        for (tenant, name, app, wrote) in written.into_iter().chain(settled) {
            let seen = upgrade::finalize_confirm(bucket, tenant, name, target, now(), horizon)
                .await
                .map_err(|e| anyhow::anyhow!("listing the nodes of {} again: {e}", app.app))?;
            let list = |nodes: &[upgrade::NodeVersion]| {
                nodes
                    .iter()
                    .map(|n| format!("{} ({})", n.id, n.version))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            if !seen.late.is_empty() {
                failed = true;
                let _ = writeln!(
                    out,
                    "error: {}: nodes older than the floor {target} are live, or stale without a \
                     release or a fence: {}. Each started while the floor was written, or keeps \
                     checking a floor it cannot read: stop it, or run `wasmkeep cluster fence` on \
                     it. The floor stays, and formats that need {target} stay refused while it is \
                     live",
                    app.app,
                    list(&seen.late)
                );
            }
            if !seen.unread.is_empty() {
                failed = true;
                let _ = writeln!(
                    out,
                    "error: {}: objects under `nodes/` do not decode at the listing after the \
                     write: {}. Each may be a node of this app, of a version this `wasmkeep` cannot \
                     read, which the floor cannot be shown to stop. The floor stays; find what \
                     writes each object, stop it, and delete the object from the bucket by hand",
                    app.app,
                    seen.unread.join(", ")
                );
            }
            if wrote && seen.late.is_empty() && seen.unread.is_empty() {
                let _ = writeln!(out, "{}: finalized at {target}", app.app);
            }
            if !seen.stopped_older.is_empty() {
                let _ = writeln!(
                    out,
                    "{}: stopped nodes still name an older version: {}. Such a node stops at its \
                     next start; install {target} there, or remove its lease with `wasmkeep \
                     cluster forget`",
                    app.app,
                    list(&seen.stopped_older)
                );
            }
        }
        if only.is_none() && !refused.is_empty() && apps.len() > 1 {
            let _ = writeln!(
                out,
                "{} of {} apps refused, nothing written for them: {}. Each `error:` line above says \
                 why and what to do; finalize one again with `--app TENANT/APP`",
                refused.len(),
                apps.len(),
                refused.join(", ")
            );
        }
        Ok((out, u8::from(failed)))
    }.await;
    if let Some(change) = change {
        change.finish_checked(&result, |(_, code)| *code == 0).await;
    }
    result
}

/// Whether the app's floor record says that its state is encrypted. One that
/// cannot be read says nothing: the plan refuses that app.
async fn marked(bucket: &ObjectStoreBucket, tenant: &str, app: &str) -> anyhow::Result<bool> {
    use wasmkeep_cluster::lease::Bucket as _;
    let key = floor::relative_key(tenant, app);
    let read = bucket
        .get(&key)
        .await
        .map_err(|e| anyhow::anyhow!("reading the upgrade floor of {tenant}/{app}: {e}"))?;
    let record = floor::decode_record(read.as_ref().map(|(body, _)| body.as_slice()));
    Ok(matches!(record, Ok(Some(record)) if record.sealed))
}

#[cfg(test)]
mod tests;
