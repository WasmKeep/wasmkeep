//! Deleting an app (`wasmkeep app delete`,
//! [ADR 0028](../../../../docs/adr/0028-actors-that-end.md), section 5):
//! the tombstone first, then, once no live node of the app is left, every
//! key under its two prefixes but the tombstone, until a listing finds
//! none.

use std::sync::Arc;
use std::time::Duration;

use object_store::ObjectStore;

use super::DeployError;

/// Removal rounds at most, each a listing and its deletes.
const ROUNDS: usize = 10;

/// How long after a look at the app's tombstone its deletes are still sent:
/// half of what `deploy --recreate` waits after the change marker that the
/// look began with ([`LATE_WRITES`]). Counted on a clock that goes on while
/// the machine sleeps.
const ROUND: Duration = Duration::from_secs(20);

/// What `wasmkeep app delete` was asked.
#[derive(Debug, Clone)]
pub struct DeleteApp {
    /// Resume the tombstone identified by this ID.
    pub resume: Option<String>,
    /// How long to wait for the app's live nodes to stop.
    pub wait: Duration,
    /// Remove the data even though nodes still look live (after `cluster
    /// fence`), and even beside nodes that ignore a tombstone.
    pub force: bool,
    /// Who asks, written in the tombstone.
    pub who: String,
    /// How long after the app's nodes last wrote (and after the tombstone)
    /// a listing must come back empty before the app is reported deleted:
    /// a write a node sent before it stopped can land that late
    /// ([`LATE_WRITES`]).
    pub late: Duration,
}

/// [`DeleteApp::late`] for `wasmkeep app delete`, and the bound `backup
/// restore` waits after a node lease's last stored write: a bucket client's
/// request timeout (30 s) plus a lease's ttl with the defaults. An
/// assumption, not enforced for every request a node sends. Those of an actor's
/// history (segments, snapshots, their deletes) are given up at the lease's end
/// (`LeaseView::while_valid`): only what has left the process by then may still
/// land. Other writes are bounded only by the client, whose default retries
/// (`object_store`, not configured by `wasmkeep serve`) may resend a write
/// answered 5xx, 429 or 408 up to 3 minutes later.
pub const LATE_WRITES: Duration = Duration::from_secs(40);

macro_rules! ensure {
    ($cond:expr, $($fmt:tt)+) => {
        if !$cond {
            return Err(DeployError::Refused(format!($($fmt)+)));
        }
    };
}

macro_rules! bail {
    ($($fmt:tt)+) => {
        return Err(DeployError::Refused(format!($($fmt)+)))
    };
}

/// The delete, on `store` under `prefix`; progress lines go to `say`. The
/// last line, on success.
///
/// # Errors
/// Refused (nothing written, or the tombstone written and nothing removed),
/// or the bucket.
#[allow(clippy::too_many_arguments)]
pub async fn delete_app(
    store: Arc<dyn ObjectStore>,
    prefix: &str,
    tenant: &str,
    name: &str,
    args: &DeleteApp,
    say: &mut (dyn FnMut(String) + Send),
    poll: Duration,
    settle: Duration,
) -> Result<String, DeployError> {
    let once = Arc::clone(&store);
    delete_app_through(store, once, prefix, tenant, name, args, say, poll, settle).await
}

/// [`delete_app`], the deletes of the app's keys sent through `once`: a
/// client of the same bucket that sends no request twice. One that repeats
/// a delete for minutes could send it into an app that was created again
/// meanwhile.
///
/// # Errors
/// As [`delete_app`].
#[allow(clippy::too_many_arguments)]
pub async fn delete_app_through(
    store: Arc<dyn ObjectStore>,
    once: Arc<dyn ObjectStore>,
    prefix: &str,
    tenant: &str,
    name: &str,
    args: &DeleteApp,
    say: &mut (dyn FnMut(String) + Send),
    poll: Duration,
    settle: Duration,
) -> Result<String, DeployError> {
    ensure!(
        !(tenant == "default" && name == "default"),
        "default/default is the implicit app of classes given on the command line: its nodes \
         do not follow deploys and would not see a tombstone. Stop them, then remove its \
         prefixes (state/default/default/) yourself"
    );
    let app = super::AppRef::new(Arc::clone(&store), prefix, tenant, name);
    if let Some(id) = &args.resume {
        let root = wasmkeep_cluster::state_root::StateRoot::new("", tenant, name);
        wasmkeep_cluster::control::checked_delete_key(&root, "app", "app", id)
            .map_err(super::bucket)?;
        say(format!("Operation ID: {id}"));
        let tombstone = app.tombstone().await?;
        ensure!(
            tombstone
                .as_deref()
                .is_some_and(|body| tombstone_id(body) == Some(id.as_str())),
            "operation {id} is unknown or its app incarnation changed; nothing removed"
        );
    }
    app.check_not_restoring().await?;
    let shown = app.name();
    let existed = app.tombstone().await?;
    // Asked before the tombstone, and again on a run that resumes: not a build
    // older than the app's upgrade floor, nor beside a live node more than one
    // minor version away, which would keep serving the app, and writing, while
    // its data is removed.
    if let Err(why) = may_delete(&store, prefix, tenant, name).await?
        && !args.force
    {
        return Err(DeployError::Refused(format!(
            "{shown}: {why}{}",
            if existed.is_none() {
                " (nothing was written)"
            } else {
                ""
            }
        )));
    }
    let mut since_ms = now();
    if existed.is_none() {
        ensure!(
            args.resume.is_none(),
            "delete tombstone disappeared; nothing filed"
        );
        // A first page of listing, not the whole app: the tombstone goes
        // out at once, and its `at` is when it was written.
        ensure!(
            app.has_keys().await?,
            "no such app: nothing of {shown} is in the bucket"
        );
        since_ms = now();
        let body = format!(
            "{TOMBSTONE_HEADER}\nby {}\nat {}\nid {}\n",
            args.who,
            since_ms,
            wasmkeep_cluster::control::new_request_id()
        );
        if app.write_tombstone(&body).await? {
            say(format!(
                "{shown}: tombstone written; deploys now refuse the app and its nodes stop \
                 serving it within a few seconds"
            ));
        }
    } else {
        // The run before may have stopped right after the tombstone,
        // before its change marker: written again.
        app.announce_change().await?;
        say(format!(
            "{shown}: already deleted (its tombstone is there); finishing"
        ));
    }
    let tombstone = app
        .tombstone()
        .await?
        .ok_or_else(|| DeployError::Refused("delete tombstone disappeared".into()))?;
    if let Some(expected) = existed.as_ref() {
        ensure!(
            &tombstone == expected,
            "app incarnation changed; delete stopped"
        );
    }
    let id = tombstone_id(&tombstone)
        .ok_or_else(|| DeployError::Refused("delete tombstone has no operation ID".into()))?;
    if let Some(expected) = &args.resume {
        ensure!(expected == id, "delete operation changed; nothing removed");
    }
    say(format!("Operation ID: {id}"));
    // Then the data, once no live node of the app is left. The wait counts
    // from the change marker's write, made above after the tombstone:
    // nodes read the tombstone when the marker changed.
    let started = tokio::time::Instant::now();
    let wait = args.wait;
    loop {
        let live = live_ids(&store, prefix, tenant, name).await?;
        if live.is_empty() {
            break;
        }
        if args.force {
            say(format!(
                "warning: nodes of {shown} still look live ({}); removing its data anyway \
                 (--force)",
                live.join(", ")
            ));
            break;
        }
        if started.elapsed() >= wait {
            bail!(
                "{shown}: nodes still live after {}s ({}): the tombstone is written and \
                 nothing was removed. Run the command again once they stopped (or after \
                 `wasmkeep cluster fence`, with --force)",
                args.wait.as_secs(),
                live.join(", ")
            );
        }
        tokio::time::sleep(poll).await;
    }
    // Every node lease of the app still marked live (a node paused, or cut
    // off from the bucket, past its horizon) is fenced: it can never renew,
    // so it never acts again on what is removed below.
    since_ms = since_ms.max(fence_app_nodes(&store, prefix, tenant, name, say).await?);
    let mut removed = 0;
    let mut rounds = 0;
    loop {
        ensure!(
            app.tombstone().await?.as_deref() == Some(tombstone.as_str()),
            "app incarnation changed; delete stopped"
        );
        let keys = app.app_keys().await?;
        if keys.is_empty() {
            // A write sent before a node stopped can land until its
            // client gives it up: nothing is declared gone before then.
            let quiet_at =
                since_ms.saturating_add(u64::try_from(args.late.as_millis()).unwrap_or(u64::MAX));
            let now = now();
            if now >= quiet_at {
                let late = late_listings(&store, &app, &shown, id).await;
                return Ok(format!(
                    "Deleted {shown}: {removed} object(s) removed. The tombstone stays; \
                     `wasmkeep deploy --recreate` uses the name again. The secrets key, if \
                     it had one, is a file of yours: destroy it only if no other app uses \
                     it and you will restore no backup of this one.\n{late}"
                ));
            }
            tokio::time::sleep(Duration::from_millis(quiet_at - now)).await;
            continue;
        }
        rounds += 1;
        ensure!(
            rounds <= ROUNDS,
            "{shown}: objects keep appearing under its prefixes; run the command again"
        );
        let steady = wasmkeep_cluster::lease::steady_ms;
        delete_listed(&app, once.as_ref(), &keys, &tombstone, settle, &steady).await?;
        removed += keys.len();
        tokio::time::sleep(settle).await;
        // A node started while the command waited: it stops on the
        // tombstone; whatever it wrote goes in the next round.
        if !args.force {
            if let Err(why) = may_delete(&store, prefix, tenant, name).await? {
                return Err(DeployError::Refused(format!(
                    "{shown}: {why}. It started during the delete: stop it, then run the command \
                     again"
                )));
            }
            while !live_ids(&store, prefix, tenant, name).await?.is_empty() {
                tokio::time::sleep(poll).await;
                ensure!(
                    started.elapsed() < wait + Duration::from_secs(60),
                    "{shown}: a node of the app started during the delete and is still live: \
                     run the command again"
                );
            }
            since_ms = since_ms.max(fence_app_nodes(&store, prefix, tenant, name, say).await?);
        }
    }
}

/// Deletes `keys`, as listed under a tombstone that read `tombstone`, in
/// rounds that a `deploy --recreate` cannot fall into. Each round writes the
/// app's change marker anew, which `--recreate` waits [`LATE_WRITES`] after
/// and looks at once more before it takes the tombstone away; then reads the
/// tombstone; then sends deletes for [`ROUND`] from before the marker's
/// write, by `steady`, a clock that counts the time a machine sleeps. So a
/// command that stood still, for a minute or a night, sends nothing into an
/// app that was created again meanwhile.
///
/// What is left: a command that stands still between its look at the clock
/// and the one request after it, a request that reaches the bucket much
/// later than it was sent, and a `--recreate` of a version that does not
/// wait for the marker, within [`ROUND`] of a look.
pub(super) async fn delete_listed(
    app: &super::AppRef,
    once: &dyn ObjectStore,
    keys: &[String],
    tombstone: &str,
    settle: Duration,
    steady: &(dyn Fn() -> u64 + Sync),
) -> Result<(), DeployError> {
    let round = u64::try_from(ROUND.as_millis()).unwrap_or(u64::MAX);
    let (mut rest, mut idle) = (keys, 0);
    while !rest.is_empty() {
        let began = steady();
        app.announce_change().await?;
        // A `--recreate` between its last look at the marker and its delete
        // of the tombstone gets this long to end.
        tokio::time::sleep(settle.min(ROUND / 4)).await;
        ensure!(
            app.tombstone().await?.as_deref() == Some(tombstone),
            "app incarnation changed; delete stopped"
        );
        let left = || {
            let gone = steady().saturating_sub(began);
            (gone < round).then(|| Duration::from_millis(round - gone))
        };
        let done = app.delete_keys_within(rest, once, &left).await?;
        rest = &rest[done..];
        idle = if done == 0 { idle + 1 } else { 0 };
        ensure!(
            idle < 3,
            "{}: no delete was answered within {} s of a look at the app, three times (a slow \
             bucket, or this machine stood still): what is left stays. Run the command again",
            app.name(),
            ROUND.as_secs()
        );
    }
    Ok(())
}

/// When the listings that remove late uploads are due (ADR 0030, section 5,
/// decision 1): one hour and 25 hours after the tombstone, by its
/// last-modified time, and now by the date of an object written now: both
/// the bucket's clock. An upload through a link issued before the delete
/// may land that late. Each run of the command removes what is there; this
/// says which listings are still to come.
pub(super) async fn late_listings(
    store: &Arc<dyn ObjectStore>,
    app: &super::AppRef,
    shown: &str,
    id: &str,
) -> String {
    use object_store::ObjectStoreExt as _;
    const HOUR: u64 = 60 * 60 * 1_000;
    let Ok(meta) = store.head(&app.path(super::TOMBSTONE)).await else {
        return String::new();
    };
    let at = u64::try_from(meta.last_modified.timestamp_millis()).unwrap_or(0);
    let resume = format!("wasmkeep app delete --app {shown} --bucket ... --resume {id}");
    let now_ms = match app.bucket_now().await {
        Ok(now) => now,
        // Never by this machine's clock instead: one that is ahead would say
        // that nothing is left to wait for.
        Err(why) => {
            return format!(
                "Files: uploads through links issued before the delete may still land. The \
                 bucket's clock was not read ({why}), so this cannot say how long: run \
                 `{resume}` one hour after the delete, and again 25 hours after it."
            );
        }
    };
    let left = |due: u64| (due.saturating_sub(now_ms)).div_ceil(60_000);
    let (first, last) = (at + HOUR, at + 25 * HOUR);
    if now_ms < first {
        format!(
            "Files: uploads through links issued before the delete may still land. Run              `{resume}` in {} min and again in {} min to remove them.",
            left(first),
            left(last)
        )
    } else if now_ms < last {
        format!(
            "Files: the first late listing ran; run `{resume}` once more in {} min.",
            left(last)
        )
    } else {
        "Files: both late listings ran; nothing is left to wait for.".to_owned()
    }
}

fn now() -> u64 {
    u64::try_from(crate::alarm::now_ms_i64()).unwrap_or(0)
}

/// Fences every node lease of `tenant/app` still written live (ADR 0020,
/// as `cluster fence` does), and returns the latest time any of the app's
/// nodes wrote its heartbeat (ms, its clock), or 0.
/// # Errors
/// Returns an error if listing or fencing a node fails.
pub async fn fence_app_nodes(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    tenant: &str,
    name: &str,
    say: &mut (dyn FnMut(String) + Send),
) -> Result<u64, DeployError> {
    use wasmkeep_cluster::membership::NODES_PREFIX;
    use wasmkeep_cluster::node_lease::{
        FenceCreate, NodeState, OPERATOR_FENCE_BOUND_MS, OperatorFence, give_up_after,
        operator_fence,
    };
    struct Wall;
    impl wasmkeep_cluster::lease::Clock for Wall {
        fn now_ms(&self) -> u64 {
            now()
        }

        fn steady_ms(&self) -> u64 {
            wasmkeep_cluster::lease::steady_ms()
        }
    }
    let prefix = if prefix.is_empty() || prefix.ends_with('/') {
        prefix.to_owned()
    } else {
        format!("{prefix}/")
    };
    let bucket = wasmkeep_cluster::object_store::ObjectStoreBucket::new(Arc::clone(store), prefix);
    let served = format!("{tenant}/{name}");
    let nodes = wasmkeep_cluster::membership::all_heartbeats(&bucket)
        .await
        .map_err(super::bucket)?;
    let mut last = 0;
    for node in nodes.into_iter().filter(|n| n.app == served) {
        last = last.max(node.written_at_ms);
        if node.lease != Some(NodeState::Live) {
            continue;
        }
        let key = format!("{NODES_PREFIX}{}", node.id);
        // A create bounded, as for `cluster fence`, by the wall clock too
        // (ADR 0020, amendment of 2026-11-30 (4)).
        let create = FenceCreate::bounded(OPERATOR_FENCE_BOUND_MS, |ms| {
            give_up_after(ms, Wall, |step| {
                tokio::time::sleep(std::time::Duration::from_millis(step))
            })
        });
        if let OperatorFence::Fenced { written_at_ms, .. } =
            operator_fence(&bucket, &Wall, &key, create)
                .await
                .map_err(super::bucket)?
        {
            last = last.max(written_at_ms);
            say(format!(
                "fenced node {} (its lease was still written live)",
                node.id
            ));
        }
    }
    Ok(last)
}

/// The first line of an app's tombstone, as `app delete` writes it. A
/// tombstone is one by its presence: readers take its `at` and `id`
/// lines and nothing else, so lines may be added (ADR 0043, section 2).
pub(crate) const TOMBSTONE_HEADER: &str = "wasmkeep-app-deleted 1";

/// The operation id a tombstone carries: its `id` line, whatever the
/// other lines say.
pub(crate) fn tombstone_id(body: &str) -> Option<&str> {
    body.lines().find_map(|line| line.strip_prefix("id "))
}

/// Whether this build may delete the app now (ADR 0043, sections 3 and 5): not
/// under a floor above its version, nor beside a live node outside its range,
/// which may not know a tombstone. `--force` passes it: a delete is how an app
/// with a broken floor is removed.
async fn may_delete(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    tenant: &str,
    name: &str,
) -> Result<Result<(), String>, DeployError> {
    let readers = super::Readers::read(Arc::clone(store), prefix, tenant, name).await?;
    Ok(wasmkeep_cluster::upgrade::this_minor().and_then(|this| readers.remover(this)))
}

async fn live_ids(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    tenant: &str,
    name: &str,
) -> Result<Vec<String>, DeployError> {
    Ok(
        super::readers::live_nodes_now(Arc::clone(store), prefix, tenant, name)
            .await?
            .into_iter()
            .map(|n| n.id)
            .collect(),
    )
}
