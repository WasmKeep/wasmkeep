//! Whole-app restore. The journal is the start fence; its phase and generation
//! floors survive failures. The separate exclusive lock is released by CAS;
//! after a killed CLI the operator waits for pending requests and clears it.
//! Neither wait is fixed: the quiet wait counts from the bucket's stamps of
//! the app's node leases (`restore_fence::quiet_wait_ms`); the lock is held
//! only while a request of this command may still land (`restore_fence::release_at_ms`).
use super::rekey::{Plan, Settled, Target};
use super::*;
use object_store::ObjectStoreExt;
use std::time::Duration;
use wasmkeep_cluster::node_lease::{OwnerRecord, decode_marker};
use wasmkeep_server::apps;
fn now_ms() -> anyhow::Result<u64> {
    Ok(u64::try_from(super::now_ms()?)?)
}

pub(super) async fn same_or_create(
    store: &Store,
    path: &str,
    bytes: Vec<u8>,
) -> anyhow::Result<()> {
    if let Some((found, e)) = create(store, path, bytes.clone()).await? {
        ensure!(found == bytes, "restore conflict at {path}: {e}");
    }
    Ok(())
}

/// Creates `path`, or gives back what is there already, with the refusal: a
/// write of this one that landed unanswered, or another object.
pub(super) async fn create(
    store: &Store,
    path: &str,
    bytes: Vec<u8>,
) -> anyhow::Result<Option<(Vec<u8>, object_store::Error)>> {
    let path = Key::parse(path)?;
    let options = PutOptions {
        mode: PutMode::Create,
        ..Default::default()
    };
    match store.put_opts(&path, bytes.into(), options).await {
        Ok(_) => Ok(None),
        Err(e) => match history::get(store, &path, None, STORED_MAX).await {
            // Not written: why, never that it is missing.
            Err(history::Error::Missing(_)) => {
                Err(anyhow::Error::from(e).context(format!("writing {path}")))
            }
            found => Ok(Some((found?.to_vec(), e))),
        },
    }
}

/// Rewrites the app's change marker (`apps/<t>/<a>/changed`) after this
/// restore wrote its fence and `restored`: nodes
/// read those keys when the marker changed (or once a minute). Written
/// while the fence stands, so a failure fails the restore with its fence
/// kept for a retry.
async fn announce(store: &Store, tp: &str, app: &(String, String)) -> anyhow::Result<()> {
    apps::announce_change(store.as_ref(), tp, &app.0, &app.1)
        .await
        .context("writing the app's change marker")
}

/// The same after the fence is removed: the restore (or its `--abort`) is
/// done, and a rerun would start another one. A failure is a warning:
/// nodes still see the change within a minute (their full read). `looks_again`: they are asked to
/// look for files in the clear, which the restore may have brought.
async fn announce_done(store: &Store, tp: &str, app: &(String, String), looks_again: bool) {
    let announced = if looks_again {
        apps::ask_to_look_again(store.as_ref(), tp, &app.0, &app.1)
            .await
            .context("writing the app's change marker")
    } else {
        announce(store, tp, app).await
    };
    if let Err(e) = announced {
        eprintln!(
            "warning: {e:#}. The fence is removed and this command is done: do not run it again. Nodes see the change within a minute instead of a period."
        );
    }
}

/// The app's `restored` marker once the restore `id` into an empty root was aborted.
fn aborted(id: &str) -> String {
    format!("aborted-{id}")
}

// Conditional replacements prevent a timed-out request from landing late
// and regressing the journal phase (or a newer restore's disk marker).
async fn replace_conditional(store: &Store, path: &str, bytes: Vec<u8>) -> anyhow::Result<()> {
    let path = Key::parse(path)?;
    let mode = match store.get(&path).await {
        Ok(current) => PutMode::Update(object_store::UpdateVersion {
            e_tag: current.meta.e_tag,
            version: current.meta.version,
        }),
        Err(object_store::Error::NotFound { .. }) => PutMode::Create,
        Err(e) => return Err(e.into()),
    };
    store
        .put_opts(
            &path,
            bytes.into(),
            PutOptions {
                mode,
                ..Default::default()
            },
        )
        .await?;
    Ok(())
}

pub(super) async fn acquire_lock(
    store: &Store,
    path: &str,
    binding: &Value,
) -> anyhow::Result<(object_store::UpdateVersion, String)> {
    use apps::restore_lock;
    let path = Key::parse(path)?;
    let mut end = restore_lock::Watch::default();
    let mut said = false;
    let mode = loop {
        match store.get(&path).await {
            Ok(current) => {
                let version = object_store::UpdateVersion {
                    e_tag: current.meta.e_tag.clone(),
                    version: current.meta.version.clone(),
                };
                let bytes = current.bytes().await?;
                if bytes.starts_with(b"unlocked ") {
                    break PutMode::Update(version);
                }
                match end.is_over(&bytes) {
                    Some(true) => break PutMode::Update(version),
                    Some(false) => {
                        if !std::mem::replace(&mut said, true) {
                            eprintln!(
                                "`wasmkeep state seal` or `rotate-key --finish` of the app is at work, or was cut off: waiting for a minute at most"
                            );
                        }
                        tokio::time::sleep(restore_lock::LOOK_EVERY).await;
                    }
                    None => bail!(
                        "operation already locked at {path}; stop the old CLI and wait 40 seconds before clearing only this lock"
                    ),
                }
            }
            Err(object_store::Error::NotFound { .. }) => break PutMode::Create,
            Err(e) => return Err(e.into()),
        }
    };
    let nonce = wasmkeep_cluster::control::new_request_id();
    let body = encode_bounded(&json!({"holder":nonce,"binding":binding}), META_MAX - 1)?;
    let result = store
        .put_opts(
            &path,
            body.into(),
            PutOptions {
                mode,
                ..Default::default()
            },
        )
        .await?;
    Ok((
        object_store::UpdateVersion {
            e_tag: result.e_tag,
            version: result.version,
        },
        nonce,
    ))
}

/// An endpoint for people: [`endpoint_identity`] has names for a whole AWS
/// partition.
fn shown_endpoint(endpoint: &str) -> &str {
    match endpoint {
        "aws" => "AWS",
        "aws-cn" => "AWS China",
        other => other,
    }
}

/// Refuses to go on with a restore from another archive than the one it was
/// begun with: `--from` alone may name a bucket at two endpoints, and the
/// undo run is in one of them.
fn same_archive(journal: &Value, endpoint: Option<&str>) -> anyhow::Result<()> {
    let shown = shown_endpoint;
    match (journal["binding"]["from_endpoint"].as_str(), endpoint) {
        (Some(begun), now) => ensure!(
            now == Some(begun),
            "this restore was begun with --from-env, its archive at {0}: pass --from-env with the settings of {0}; nothing changed",
            shown(begun)
        ),
        (None, Some(_)) => bail!(
            "this restore was begun without --from-env, its archive opened with the AWS_* environment: rerun without --from-env, in that environment; nothing changed"
        ),
        (None, None) => {}
    }
    Ok(())
}

async fn save_journal(store: &Store, path: &str, journal: &Value) -> anyhow::Result<()> {
    replace_conditional(store, path, encode_bounded(journal, META_MAX - 1)?).await
}

/// "Now" by the bucket's clock, or a moment before: the date of the lock that this command
/// has just written, and the time since. Which nodes run is told by it, as every command that
/// writes tells it (ADR 0028, amendment of 2026-12-29): by the clock of a machine that is
/// ahead, a node that runs has stopped.
struct BucketClock {
    stored_ms: u64,
    /// When it was read, by a clock that goes on while the machine sleeps.
    read_ms: u64,
}

impl BucketClock {
    /// `lock` is the lock's key, once it is held.
    async fn of(store: &Store, lock: &str) -> anyhow::Result<Self> {
        let stored_ms = stored_ms(store, lock).await?;
        ensure!(
            stored_ms > 0,
            "the bucket gave no usable date for {lock}, just written: this command tells by it which nodes run, and does not go by this machine's clock instead"
        );
        Ok(Self {
            stored_ms,
            read_ms: wasmkeep_cluster::lease::steady_ms(),
        })
    }

    fn now_ms(&self) -> u64 {
        let since = wasmkeep_cluster::lease::steady_ms().saturating_sub(self.read_ms);
        self.stored_ms.saturating_add(since)
    }
}

/// Refuses while a node of the app runs, at `now_ms`, or the app is deleted.
async fn nodes(args: &Restore, store: &Store, prefix: &str, now_ms: u64) -> anyhow::Result<()> {
    let (tenant, app) = &args.app;
    ensure!(
        apps::live_nodes(Arc::clone(store), prefix, tenant, app, now_ms)
            .await?
            .is_empty(),
        "live nodes still serve {tenant}/{app}; stop them before restoring"
    );
    ensure!(
        optional(store, &key(prefix, &format!("apps/{tenant}/{app}/deleted")))
            .await?
            .is_none(),
        "app has a tombstone; restore refused"
    );
    Ok(())
}

/// Refuses a restore whose served version holds a component built for
/// WASI 0.3 (`wasi3`, its classes, `_front` for the front) while a
/// registered node of the app, offline ones included, does not announce
/// `wasi3` (ADR 0048, amendment of 2026-12-05, section 6), as a deploy is
/// refused while a live node lacks it (#547). No node of the app is live
/// during a restore ([`nodes`]): those registered are the ones that start
/// on what it writes, and one without the opt-in could not link the
/// version. There is no `--force`, as for the deploy.
async fn wasi3_nodes(
    args: &Restore,
    store: &Store,
    prefix: &str,
    wasi3: &[String],
) -> anyhow::Result<()> {
    if wasi3.is_empty() {
        return Ok(());
    }
    let (tenant, app) = &args.app;
    let bucket = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
        Arc::clone(store),
        if prefix.is_empty() {
            String::new()
        } else {
            format!("{prefix}/")
        },
    );
    let registered = wasmkeep_cluster::membership::all_heartbeats(&bucket).await?;
    let served = format!("{tenant}/{app}");
    let lacking = wasmkeep_cluster::upgrade::without(
        &["wasi3"],
        registered.iter().filter(|n| n.app == served),
    );
    if lacking.is_empty() {
        return Ok(());
    }
    let what = if wasi3 == ["_front"] {
        "the front targets".to_owned()
    } else {
        format!(
            "class{} {} target{}",
            if wasi3.len() == 1 { "" } else { "es" },
            wasi3.join(", "),
            if wasi3.len() == 1 { "s" } else { "" }
        )
    };
    anyhow::bail!(
        "registered nodes of {served} do not run WASI 0.3 components ({}), which {what} in \
         the backup's deployed version: start each of them once with --experimental-wasi-0-3 \
         (0.14 or later) and stop it again, or forget a node that is gone (`wasmkeep cluster \
         forget`), then restore (this check has no --force)",
        lacking.join(", ")
    )
}

/// The node lease objects a restore's quiet wait looks at, from one listing
/// of `nodes/` made after the restore fence landed.
#[derive(Debug, PartialEq, Eq)]
struct AppNodes {
    /// The listing proves that no node of the app can act on it unseen
    /// (`restore_fence::quiet_wait_ms`). Fails closed: an object under
    /// `nodes/` that does not decode or names no app, or a node of the app
    /// without a node lease or the `restore` capability, makes it incomplete.
    complete: bool,
    /// The newest `Last-Modified` (the bucket's clock) among the app's node
    /// objects and any object whose app is unknown.
    newest_ms: Option<u64>,
    /// Those objects, each with its version and stamp: a node that writes
    /// its lease again changes them.
    seen: BTreeMap<String, (Option<String>, i64)>,
}

async fn app_nodes(store: &Store, prefix: &str, served: &str) -> anyhow::Result<AppNodes> {
    use wasmkeep_cluster::membership::{NODES_PREFIX, NodeInfo, serves};
    let root = key(prefix, NODES_PREFIX);
    let mut nodes = AppNodes {
        complete: true,
        newest_ms: None,
        seen: BTreeMap::new(),
    };
    for (id, meta) in list_bounded(store, &root).await? {
        let body = read(store, meta.location.as_ref(), META_MAX).await?;
        let node = NodeInfo::decode(&body).filter(|node| node.id == id);
        // The mark of a `cluster forget` under way: no node, of no app.
        // Read as an unknown one it would force the long quiet wait.
        if wasmkeep_cluster::node_lease::forgotten(&body).is_some() {
            continue;
        }
        let relevant = match &node {
            // Its app is unknown: it may be this one.
            None => {
                nodes.complete = false;
                true
            }
            Some(node) if node.app.is_empty() => {
                nodes.complete = false;
                true
            }
            Some(node) if serves(node, served) => {
                nodes.complete &= node.lease.is_some();
                true
            }
            Some(_) => false,
        };
        if relevant {
            let stored = meta.last_modified.timestamp_millis();
            let stored_ms = u64::try_from(stored).unwrap_or(0);
            nodes.newest_ms = Some(nodes.newest_ms.map_or(stored_ms, |n| n.max(stored_ms)));
            nodes.seen.insert(id, (meta.e_tag.clone(), stored));
        }
    }
    Ok(nodes)
}

/// The `Last-Modified` of `path`, in ms on the bucket's clock.
async fn stored_ms(store: &Store, path: &str) -> anyhow::Result<u64> {
    let meta = store.head(&Key::parse(path)?).await?;
    Ok(u64::try_from(meta.last_modified.timestamp_millis()).unwrap_or(0))
}

fn actor_name<'a>(prefix: &'a str, root: &str) -> anyhow::Result<&'a str> {
    let name = prefix
        .strip_prefix(root)
        .context("actor outside selected app")?
        .trim_end_matches('/');
    let parts: Vec<_> = name.split('/').collect();
    ensure!(
        parts.len() == 2
            && parts
                .iter()
                .all(|p| !p.is_empty() && *p != "." && *p != ".."),
        "invalid actor address"
    );
    ensure!(
        Key::parse(name)?.as_ref() == name,
        "noncanonical actor address"
    );
    Ok(name)
}

// History/owner keys were already escaped once by object_store. Preserve
// their exact bytes on write; decode that layer only to recover an address.
pub(crate) fn object_segment(encoded: &str) -> anyhow::Result<String> {
    let bytes = encoded.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex =
                std::str::from_utf8(bytes.get(i + 1..i + 3).context("invalid object escape")?)?;
            out.push(u8::from_str_radix(hex, 16)?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    let decoded = String::from_utf8(out)?;
    ensure!(
        Key::from(decoded.as_str()).as_ref() == encoded,
        "noncanonical object segment"
    );
    Ok(decoded)
}

/// An actor of the run that this restore writes, and its address; `None` for
/// one that failed to back up or is of another app.
fn app_actor(actor: Value, source_root: &str) -> anyhow::Result<Option<(String, Value)>> {
    let prefix = text(&actor, "prefix")?;
    if actor["status"] == "failed" || !prefix.starts_with(source_root) {
        return Ok(None);
    }
    Ok(Some((actor_name(prefix, source_root)?.to_owned(), actor)))
}

/// The ownership record of an actor that a restore brought back, in an app that goes by its
/// records: nobody has it, and it ends where the run does. The hold that says so is one that
/// never was, of the generation that the app's generation floor has: above every hold of
/// before the restore, so that what one of those may still upload is left out, and just below
/// the first after it, for which the history is settled.
fn restored_record(actor: &Value, floor: u64) -> anyhow::Result<Vec<u8>> {
    use wasmkeep_cluster::recorded_head::{Completeness, Position, RecordedHead};
    let record = OwnerRecord {
        holder: None,
        generation: floor,
        recorded: Some(RecordedHead {
            head: Position::Known {
                generation: number(actor, "generation")?,
                txid: number(actor, "txid")?,
                checksum: number(actor, "checksum")?,
            },
            set_at: floor,
            completeness: Completeness::Complete,
            ..RecordedHead::UNKNOWN
        }),
    };
    let body = record.encode();
    ensure!(
        OwnerRecord::decode(&body).as_ref() == Some(&record),
        "an ownership record that no node would read"
    );
    Ok(body)
}

/// One key under the app's state root, with what it holds if it is a record
/// of generations: the app's floor, an ownership record or a marker.
async fn record(
    target: &Store,
    state: &str,
    rel: String,
    lanes: &Lanes,
) -> anyhow::Result<(String, Option<Vec<u8>>)> {
    if rel != wasmkeep_cluster::generation_floor::NAME
        && !rel.starts_with("owners/")
        && !rel.starts_with("leases/")
    {
        return Ok((rel, None));
    }
    let path = Key::parse(key(state, &rel))?;
    let body = lanes
        .carry(0, async || {
            Ok(history::get(target, &path, None, META_MAX).await?)
        })
        .await?;
    Ok((rel, Some(body.to_vec())))
}

/// The files' namespaces the restored databases name.
fn blob_namespaces(run: &Run, source_root: &str) -> anyhow::Result<BTreeSet<String>> {
    let mut namespaces = BTreeSet::new();
    for path in &run.actors {
        if let Some((_, actor)) = app_actor(disk_actor(path)?, source_root)?
            && let Some(namespace) = actor["blob_namespace"].as_str()
        {
            namespaces.insert(namespace.to_owned());
        }
    }
    Ok(namespaces)
}

pub(super) fn plan_of(actor: &Value) -> anyhow::Result<Vec<&str>> {
    array(actor, "plan")?
        .iter()
        .map(|item| item.as_str().context("invalid plan"))
        .collect()
}

/// The address and the original name of an actor that has an alarm.
#[allow(clippy::too_many_arguments)]
async fn alarm_of(
    reading: &Reading,
    archive: &Store,
    ap: &str,
    path: &std::path::Path,
    source_root: &str,
    tenant: &str,
    lanes: &Lanes,
) -> anyhow::Result<Option<(String, (String, String))>> {
    let (actor, _held) = lanes.actor(path).await?;
    let Some((address, actor)) = app_actor(actor, source_root)? else {
        return Ok(None);
    };
    if actor["alarm"].is_null() {
        return Ok(None);
    }
    u64::try_from(actor["alarm"].as_i64().context("invalid alarm")?).context("negative alarm")?;
    let original = alarm_address(reading, archive, ap, &actor, &address, tenant, lanes).await?;
    Ok(Some((address, original)))
}

async fn alarm_address(
    reading: &Reading,
    archive: &Store,
    ap: &str,
    actor: &Value,
    address: &str,
    tenant: &str,
    lanes: &Lanes,
) -> anyhow::Result<(String, String)> {
    let (class, name) = address.split_once('/').context("invalid actor address")?;
    if let (Some(class), Some(name)) = (
        Some(object_segment(class)?),
        wasmkeep_storage::decode_segment(&object_segment(name)?),
    ) {
        return Ok((class, name));
    }
    // Long names are shortened in history keys. The host's address row in
    // the verified database retains the original, including any slashes.
    let of = text(actor, "prefix")?;
    let plan = plan_of(actor)?;
    let _room = lanes
        .room(lanes::archived_bytes(actor, plan.iter().copied()))
        .await?;
    let tmp = lanes.tempdir()?;
    let local: Store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(
        tmp.path(),
    )?);
    lanes
        .each(plan, |tail| {
            let local = &local;
            async move {
                let object = &actor["objects"][tail];
                let bytes = lanes
                    .carry(number(object, "size")?, async || {
                        reading.ltx(archive, ap, of, tail, object).await
                    })
                    .await?;
                put(local, tail, bytes, false).await
            }
        })
        .await?;
    let _databases = lanes
        .databases(lanes::largest_database(tmp.path())?)
        .await?;
    let db = tmp.path().join("address.db");
    history::replay(&local, "", &db, MAX).await?;
    let original = wasmkeep_storage::readonly::backup_address(&db)?
        .context("hashed actor lacks original address")?;
    let mut parts = original.splitn(3, '/');
    ensure!(
        parts.next() == Some(tenant),
        "alarm address tenant mismatch"
    );
    let original_class = parts.next().context("missing class")?;
    let original_name = parts.next().context("missing name")?;
    ensure!(
        Key::from(original_class).as_ref() == class
            && Key::from(wasmkeep_storage::encode_segment(original_name)).as_ref() == name,
        "alarm address differs from history key"
    );
    Ok((original_class.into(), original_name.into()))
}

async fn verify_undo(
    archive: &Store,
    ap: &str,
    id: &str,
    force: bool,
    keys: &reading::Keys<'_>,
    lanes: &Lanes,
) -> anyhow::Result<(Run, Reading)> {
    let run = load_in(archive, ap, id, lanes).await?;
    let missing = array(&run.complete, "failed")?
        .iter()
        .map(|f| text(f, "actor"))
        .collect::<anyhow::Result<Vec<_>>>()?;
    if !missing.is_empty() {
        let warning = format!("partial undo: actors not covered: {}", missing.join(", "));
        ensure!(
            force,
            "{warning}; use --force to proceed: an undo does not bring them back, and a restore of \
             this run leaves the app without them"
        );
        eprintln!(
            "WARNING: {warning}; an undo does not bring them back, and a restore of this run leaves the app without them (--force)"
        );
    }
    verify_run(archive, ap, id, run, force, keys, lanes).await
}

/// Verifies a loaded run in full, but the content of its files, and gives it
/// back with what reads its history.
async fn verify_run(
    archive: &Store,
    ap: &str,
    id: &str,
    run: Run,
    partial: bool,
    keys: &reading::Keys<'_>,
    lanes: &Lanes,
) -> anyhow::Result<(Run, Reading)> {
    let (_, sp) = crate::parse_bucket(text(&run.complete, "source")?)?;
    let reading = Reading::of_run(keys, sp, &run.apps, lanes.scratch()).await;
    let mut reading = reading.map_err(|e| reading::of_the_run(id, e))?;
    reading.restoring = keys.only.map(|only| only.app.to_owned());
    let bodies = keys.only.map_or(files::Bodies::Unread, |only| {
        files::Bodies::Restore(only.app)
    });
    let run = verify_read(
        &reading,
        archive,
        ap,
        id,
        run,
        None,
        bodies,
        Check::Restore { partial },
        lanes,
    )
    .await?;
    Ok((run, reading))
}

fn state_root(tp: &str, name: &str) -> String {
    format!("{}/", key(tp, &format!("state/{name}")))
}

/// The `restored` marker an abort of a restore in place gives the app back:
/// the one it had, or none; `None` to leave the one there. The app's files
/// are kept under an epoch that comes from this marker: with the cancelled
/// restore's own, the app would start without a single one, and its hourly
/// pass would delete them all as another epoch's. Refused if what to put back
/// is not known and files would be lost.
async fn marker_before(
    target: &Store,
    base: &str,
    name: &str,
    state: &str,
    journal: &Value,
) -> anyhow::Result<Option<Option<String>>> {
    let recreated = optional(target, &key(base, "recreated")).await?;
    let none = wasmkeep_server::blobs::epoch(recreated.as_deref(), None);
    match journal.get("restored_before") {
        Some(before) => Ok(Some(before.as_str().map(str::to_owned))),
        // A journal of before 0.18 has the epoch alone, which says if there
        // was no marker, and else not which.
        None if journal["files_epoch"] == none => Ok(Some(None)),
        None => {
            let files = list_bounded(target, &format!("{state}blobs/")).await?;
            ensure!(
                files.is_empty(),
                "this restore was begun by a wasmkeep older than 0.18, which did not record what an abort must put back: aborted, {name} would lose its {} files. Finish the restore, then undo it with its before_restore run; nothing changed",
                files.len()
            );
            Ok(None)
        }
    }
}

/// Waits until no write of this command that got no answer can still land.
async fn wait_settled(settle: &wasmkeep_server::settle::Settle, late_ms: u64, why: &str) {
    let now = settle.now_ms();
    let release =
        wasmkeep_cluster::restore_fence::release_at_ms(now, settle.unsettled_ms(), late_ms);
    if release > now {
        eprintln!(
            "{why} {} s in case it lands late.",
            (release - now).div_ceil(1000)
        );
        tokio::time::sleep(Duration::from_millis(release - now)).await;
    }
}

/// Deletes everything under the app's state root, several objects at once,
/// and lists again until nothing is left.
///
/// First what certifies a history (ADR 0068), the ownership records and what the last restore
/// said, and only once that is gone the rest: whoever asks for no fence and reads meanwhile
/// is not told that half a history is whole. Nothing here reads either again: what is needed
/// of them is in the journal.
async fn clear_state(target: &Store, state: &str, lanes: &Lanes) -> anyhow::Result<()> {
    for _ in 0..10 {
        let mut keys = list_bounded(target, state).await?;
        if keys.is_empty() {
            break;
        }
        lanes.step("removing the app's state", 0, keys.len() as u64);
        let certifies =
            |tail: &str, _: &mut ObjectMeta| tail.starts_with("owners/") || tail == "restored-to";
        let first: Vec<_> = keys
            .extract_if(.., |tail, meta| certifies(tail, meta))
            .map(|(_, meta)| meta)
            .collect();
        delete_all(target, first.into_iter(), lanes).await?;
        delete_all(target, keys.into_values(), lanes).await?;
    }
    ensure!(
        list_bounded(target, state).await?.is_empty(),
        "state keeps appearing; fence retained"
    );
    Ok(())
}

/// Why the ownership record of the restored actor `name` was not written, if another is there,
/// and how to go on; `undo`: the run that a restore in place is undone with.
fn not_its_record(name: &str, undo: Option<&str>) -> String {
    let way_out = match undo {
        Some(undo) => format!(
            "restore the undo run over it, --run {undo} --in-place --deploy backup, then restore \
             the backup again"
        ),
        None => "end it with --abort, then restore again".to_owned(),
    };
    format!(
        "writing the ownership record of {name}. If there is one that this restore did not write, \
         a write of an earlier node landed late, and to resume meets it again: {way_out}"
    )
}

/// Whether an object under the app's root is of the certificates that nodes order for its
/// hostnames. No backup holds them and no restore writes them: they are the live app's, and
/// stay whatever becomes of a restore.
fn of_certificates(tail: &str) -> bool {
    tail.starts_with("tls/")
}

/// Deletes the app's deploy and secrets, never a marker of its lifecycle nor its certificates.
async fn clear_deploy(target: &Store, base: &str, lanes: &Lanes) -> anyhow::Result<()> {
    let mut held = list_bounded(target, &format!("{base}/")).await?;
    held.retain(|tail, _| {
        !of_certificates(tail)
            && ![
                "restoring",
                "restored",
                "restore-lock",
                "recreated",
                "deleted",
                "changed",
            ]
            .contains(&tail.as_str())
    });
    lanes.step("removing the app's deploy", 0, held.len() as u64);
    delete_all(target, held.into_values(), lanes).await
}

async fn delete_all(
    target: &Store,
    objects: impl Iterator<Item = ObjectMeta>,
    lanes: &Lanes,
) -> anyhow::Result<()> {
    lanes
        .each(objects, |meta| async move {
            lanes
                .carry(0, async || Ok(target.delete(&meta.location).await?))
                .await?;
            lanes.did(0, 1);
            Ok(())
        })
        .await
}

/// The plan's objects that may be written in any order, then those that make
/// the actor readable, in theirs: the boundary segment and the snapshot at
/// the plan's base, or its first segment. The planner follows a head back to
/// that base, so until it is there it finds a missing segment: a copy that
/// stopped never reads as an older state of the actor, nor as no actor.
pub(super) fn base_last(plan: Vec<&str>) -> anyhow::Result<(Vec<&str>, Vec<&str>)> {
    let planned = plan_restore(&Listing::from_keys(plan.iter().copied()))?;
    let base = planned
        .snapshot
        .or(planned.segments.first().copied())
        .context("empty plan")?;
    let (mut last, any): (Vec<_>, Vec<_>) = plan.into_iter().partition(|tail| {
        let one = Listing::from_keys([*tail]);
        one.snapshots.contains(&base) || one.segments.iter().any(|s| s.id == base)
    });
    last.sort_by_key(|tail| tail.starts_with("snapshot/"));
    Ok((any, last))
}

/// Writes one actor's head plan, never the rest of an `--history all` archive.
async fn copy_history(
    reading: &Reading,
    archive: &Store,
    ap: &str,
    actor: &Value,
    settled: &Settled<'_>,
    prefix: &str,
    lanes: &Lanes,
) -> anyhow::Result<()> {
    let of = text(actor, "prefix")?;
    let copy = async |tail: &str| -> anyhow::Result<()> {
        let object = &actor["objects"][tail];
        lanes
            .carry(number(object, "size")?, async || {
                let bytes = blob(archive, ap, object).await?;
                let path = key(prefix, tail);
                settled
                    .write(reading, (of, tail), object, bytes, &path)
                    .await
            })
            .await?;
        lanes.did(0, 1);
        Ok(())
    };
    let (any, last) = base_last(plan_of(actor)?)?;
    lanes.each(any, &copy).await?;
    for tail in last {
        copy(tail).await?;
    }
    lanes.did(1, 0);
    Ok(())
}

/// The alarm index entries of one actor, from its verified database: the one it
/// names, and always one of this restore's own at the committed time. The first
/// is a key some node wrote before, and may still have a DELETE under way for
/// (a node of 0.18 or before sends one again for minutes): gone, nothing would
/// wake the actor for its alarm. The second costs one PUT, and one wake-up once
/// the alarm fired.
async fn write_alarms(
    actor: &Value,
    original: Option<&(String, String)>,
    nonce: &str,
    target: &Store,
    state: &str,
    lanes: &Lanes,
) -> anyhow::Result<()> {
    let Some(at) = actor["alarm"].as_i64() else {
        return Ok(());
    };
    let at = u64::try_from(at).context("negative alarm")?;
    let indexed = actor["alarm_indexed"]
        .as_str()
        .and_then(wasmkeep_cluster::alarm_index::parse_meta);
    let (class, decoded) = original.context("missing alarm address")?;
    let mut entries = Vec::new();
    if let Some(entry) = indexed {
        entries.push(entry);
    }
    entries.push(
        wasmkeep_cluster::alarm_index::Entry::owned(at, 0, nonce).context("invalid alarm nonce")?,
    );
    for entry in entries {
        let tail = wasmkeep_cluster::alarm_index::key_tail(class, decoded, &entry);
        let path = key(state, &format!("alarms/{tail}"));
        lanes
            .carry(0, async || same_or_create(target, &path, Vec::new()).await)
            .await?;
    }
    Ok(())
}

/// Lists, plans and replays one restored actor from the target, and compares
/// its head and its database with the manifest.
async fn verify_restored(
    name: &str,
    actor: &Value,
    target: &Store,
    opener: &history::Opener,
    state: &str,
    lanes: &Lanes,
) -> anyhow::Result<Option<bool>> {
    let _room = lanes
        .room(lanes::archived_bytes(actor, plan_of(actor)?))
        .await?;
    let prefix = format!("{}/", key(state, &format!("actors/{name}")));
    let at = &reading::Address::of(&prefix)?;
    let listing = lanes
        .carry(0, async || list_bounded(target, &prefix).await)
        .await?;
    let plan = plan_restore(&Listing::from_keys(listing.keys().map(String::as_str)))?;
    ensure!(
        plan.head().generation == number(actor, "generation")?
            && plan.head().txid == number(actor, "txid")?,
        "restored actor {name} has an unexpected head"
    );
    let tmp = lanes.tempdir()?;
    let local: Store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(
        tmp.path(),
    )?);
    let tails = history::copy_keys(
        &Listing::from_keys(listing.keys().map(String::as_str)),
        &plan,
    )?;
    lanes
        .each(tails, |tail| {
            let (local, listing, prefix) = (&local, &listing, &prefix);
            async move {
                let size = listing.get(&tail).map_or(0, |meta| meta.size);
                let path = key(prefix, &tail);
                let bytes = lanes
                    .carry(size, async || {
                        let path = Key::parse(&path)?;
                        let bytes = history::get(target, &path, None, STORED_MAX).await?;
                        let (of, live) = (at.object(&tail), history::Place::Live);
                        Ok(opener.open_read(of, bytes, OBJECT_MAX, live).await?)
                    })
                    .await?;
                put(local, &tail, bytes.to_vec(), false).await?;
                lanes.did(0, 1);
                Ok(())
            }
        })
        .await?;
    let _databases = lanes
        .databases(lanes::largest_database(tmp.path())?)
        .await?;
    let result = history::replay(&local, "", &tmp.path().join("verify.db"), MAX).await?;
    ensure!(
        result.position == plan.head() && result.raw_checksum == number(actor, "checksum")?,
        "restored actor {name} checksum differs"
    );
    lanes.did(1, 0);
    let database = tmp.path().join("verify.db");
    // Only for what is said at the end: the actor is whole, so the restore goes on.
    let keeps = tokio::task::spawn_blocking(move || keeps_a_map(&database)).await;
    Ok(keeps.ok().and_then(Result::ok))
}

/// Whether the actor is the keeper of a sharded map: by its own table, as an SDK of
/// any language makes it, and never by its name or its class.
fn keeps_a_map(database: &std::path::Path) -> anyhow::Result<bool> {
    let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY;
    let db = rusqlite::Connection::open_with_flags(database, flags)?;
    let there = "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'wasmkeep_shard_keeper')";
    if !db.query_row(there, [], |row| row.get::<_, bool>(0))? {
        return Ok(false);
    }
    let set_up = "SELECT EXISTS(SELECT 1 FROM wasmkeep_shard_keeper)";
    Ok(db.query_row(set_up, [], |row| row.get(0))?)
}

/// The keepers of sharded maps among the restored actors, and the actors of which that
/// could not be told: `CLASS/NAME`, as in the bucket's keys.
#[derive(Debug, Default)]
struct Keepers {
    /// With the highest number of a shard of the map, which its repair is told.
    found: BTreeMap<String, Option<u64>>,
    unread: BTreeSet<String>,
}

/// The highest `n` of the actors `KEEPER.<n>`, written without a leading zero.
fn highest_shard(actors: &BTreeSet<String>, keeper: &str) -> Option<u64> {
    let numbers = actors.iter().filter_map(|actor| {
        let written = actor.strip_prefix(keeper)?.strip_prefix('.')?;
        let number: u64 = written.parse().ok()?;
        (number.to_string() == written).then_some(number)
    });
    numbers.max()
}

/// What the operator is told of the restored sharded maps.
fn maps_say(keepers: &Keepers) -> Vec<String> {
    let named = |actor: &String| {
        let name = actor.split_once('/').and_then(|(class, name)| {
            let name = wasmkeep_storage::decode_segment(&object_segment(name).ok()?)?;
            Some(format!("{class}/{name}"))
        });
        // One too long for a key: a digest stands there.
        name.unwrap_or_else(|| format!("{actor} (a digest of its name)"))
    };
    let unread = keepers.unread.iter().map(|actor| {
        let actor = named(actor);
        format!("Could not tell for {actor} whether it is the keeper of a sharded map.")
    });
    let mut says: Vec<String> = unread.collect();
    if keepers.found.is_empty() {
        return says;
    }
    says.push(
        "Sharded maps in it. A map built with the Rust classes of 0.19 or later serves nothing \
         until it is repaired. One in TypeScript, or of an older SDK, serves at once and \
         protects nothing by itself:"
            .to_owned(),
    );
    says.extend(keepers.found.iter().map(|(keeper, highest)| {
        let highest = highest.map_or_else(
            || "no shard".to_owned(),
            |n| format!("highest shard number {n}"),
        );
        format!("  {}, {highest}", named(keeper))
    }));
    says.push(
        "Hold them before you start a node, then check and repair each: \
         https://docs.wasmkeep.dev/operate/backup-and-restore.html#a-sharded-key-value-store-hold-then-check"
            .to_owned(),
    );
    says
}

/// Reads every restored actor back. The keepers of sharded maps among them.
async fn verify_target(
    run: &Run,
    source_root: &str,
    target: &Store,
    opener: &history::Opener,
    state: &str,
    by_record: bool,
    lanes: &Lanes,
) -> anyhow::Result<Keepers> {
    let keepers = std::sync::Mutex::new(Keepers::default());
    let found = &keepers;
    let mut expected = BTreeSet::new();
    for path in &run.actors {
        if let Some((name, _)) = app_actor(disk_actor(path)?, source_root)? {
            expected.insert(name);
        }
    }
    lanes
        .each(&run.actors, |path| async move {
            let (actor, _held) = lanes.actor(path).await?;
            let Some((name, actor)) = app_actor(actor, source_root)? else {
                return Ok(());
            };
            let keeps = verify_restored(&name, &actor, target, opener, state, lanes).await?;
            let mut keepers = found.lock().unwrap_or_else(|p| p.into_inner());
            match keeps {
                Some(true) => drop(keepers.found.insert(name, None)),
                Some(false) => {}
                None => drop(keepers.unread.insert(name)),
            }
            Ok(())
        })
        .await?;
    let root = format!("{}/", key(state, "actors"));
    let mut groups = actor_groups(target, &root);
    while let Some((prefix, _)) = groups.try_next().await? {
        ensure!(
            expected.contains(actor_name(&prefix, &root)?),
            "unexpected restored actor: {prefix}"
        );
    }
    if by_record {
        let owners = list_bounded(target, &format!("{}/", key(state, "owners"))).await?;
        ensure!(
            owners.keys().eq(&expected),
            "the ownership records are not those of the restored actors"
        );
    }
    let mut keepers = keepers.into_inner().unwrap_or_else(|p| p.into_inner());
    for (keeper, highest) in &mut keepers.found {
        *highest = highest_shard(&expected, keeper);
    }
    Ok(keepers)
}

/// Check both before and under the lock. An abort may have left lifecycle keys.
async fn check_root(args: &Restore, target: &Store, base: &str, state: &str) -> anyhow::Result<()> {
    if !args.in_place && !list_bounded(target, state).await?.is_empty() {
        ensure!(
            !args.trial,
            "a trial needs an empty app root. Use a fresh prefix"
        );
        bail!("non-empty app root requires --in-place");
    }
    if args.trial {
        ensure!(
            list_bounded(target, &format!("{base}/"))
                .await?
                .keys()
                .all(|k| {
                    of_certificates(k)
                        || matches!(k.as_str(), "restore-lock" | "changed" | "restored")
                }),
            "a trial needs an empty app root"
        );
    } else if let Some(bytes) = optional(target, &key(base, "current")).await? {
        let current = apps::Current::parse(&bytes).context("invalid target current")?;
        ensure!(
            current.trial.is_none(),
            "cannot restore over a trial. Use a fresh prefix"
        );
    }
    Ok(())
}

/// A restore into an empty place that brings its own deploy finds none there: it would write
/// over it, and an abort, which removes the deploy that was copied, would remove both.
async fn check_no_deploy(
    args: &Restore,
    choice: DeployChoice,
    target: &Store,
    base: &str,
) -> anyhow::Result<()> {
    if args.in_place || choice == DeployChoice::Keep {
        return Ok(());
    }
    // Both ways need a deploy there: with secrets alone, one has to be made first.
    for (tail, what, first) in [
        ("current", "a deploy", "Give"),
        (
            "secrets/current",
            "secrets",
            "Deploy the app there first. Then give",
        ),
    ] {
        ensure!(
            optional(target, &key(base, tail)).await?.is_none(),
            "{}/{} has {what} there already, which this restore would replace. {first} --deploy keep \
             to keep its code and secrets, or --in-place --deploy backup, which makes a backup of \
             them first, or choose another prefix",
            args.app.0,
            args.app.1
        );
    }
    Ok(())
}

/// A restore in place begins with a backup of what it replaces, and none is made of an app
/// without a deploy. Asked before the app is held: it would stay so until `--abort`.
async fn check_undo_can_be_made(
    args: &Restore,
    target: &Store,
    base: &str,
    state: &str,
    begun: bool,
) -> anyhow::Result<()> {
    if optional(target, &key(base, "current")).await?.is_some() {
        return Ok(());
    }
    let bare = optional(target, &key(base, "secrets/current"))
        .await?
        .is_none()
        && list_bounded(target, state).await?.is_empty();
    let first = if bare {
        "Leave out --in-place: nothing of the app is there to replace"
    } else {
        "Deploy the app there first"
    };
    let now = if begun {
        "This restore has begun and replaced nothing: end it with --abort before that"
    } else {
        "Nothing was changed"
    };
    bail!(
        "{}/{} has no deploy in {}, so the backup of what this restore would replace cannot be \
         made. {first}. {now}",
        args.app.0,
        args.app.1,
        args.bucket
    );
}

/// What a restore says of the secrets that came with the run's app, if none of the keys `given`
/// is the one that they are sealed under: whether the nodes hold that one is not known here.
pub(super) async fn secrets_note(
    archive: &Store,
    ap: &str,
    source_app: &str,
    app: &Value,
    given: &[wasmkeep_server::secrets::SecretsKey],
) -> anyhow::Result<Option<String>> {
    let objects = array(app, "objects")?;
    let find = |tail: &str| {
        let at = format!("{source_app}secrets/{tail}");
        objects.iter().find(|object| object["key"] == at)
    };
    let Some(pointer) = find("current") else {
        return Ok(None);
    };
    let version = blob(archive, ap, pointer).await?;
    let version = std::str::from_utf8(&version)?.trim_end();
    let sealed = blob(
        archive,
        ap,
        find(version).context("missing sealed secrets")?,
    );
    let under = wasmkeep_server::secrets::sealed_with(&sealed.await?)?;
    if given.iter().any(|key| key.id() == under) {
        return Ok(None);
    }
    Ok(Some(format!(
        "The secrets of {} came with the backup, sealed under secrets key {under}: its nodes need \
         that key in --secrets-key. If you no longer have it, set the secrets again with \
         `wasmkeep secrets reset`.",
        text(app, "app")?
    )))
}

/// Names are sealed too. Open only the active set, at its original place.
async fn missing_in_trial(
    args: &Restore,
    archive: &Store,
    ap: &str,
    sp: &str,
    app: &Value,
    opens: &[wasmkeep_server::secrets::SecretsKey],
    manifest: &apps::Manifest,
) -> anyhow::Result<Option<String>> {
    use wasmkeep_server::secrets::{self, CONNECTION_SCOPE, FRONT_SCOPE};
    let (tenant, name) = &args.app;
    let base = key(sp, &format!("apps/{tenant}/{name}/secrets"));
    let objects = array(app, "objects")?;
    let find = |tail: &str| objects.iter().find(|o| o["key"] == key(&base, tail));
    let mut connections: BTreeSet<_> = manifest.connections.keys().cloned().collect();
    let mut sealed_by = None;
    if let Some(pointer) = find("current") {
        let bytes = blob(archive, ap, pointer).await?;
        let version = std::str::from_utf8(&bytes)?
            .strip_suffix('\n')
            .context("invalid secrets pointer")?;
        let seq = secrets::parse_object_name(version).context("invalid secrets pointer")?;
        let body = blob(
            archive,
            ap,
            find(version).context("missing sealed secrets")?,
        )
        .await?;
        let place = secrets::Place::new(sp, tenant, name);
        let set = secrets::open(opens, &place, seq, &body).context(
            "trial needs the source key to list secret names. Give --from-secrets-key SOURCE --secrets-key TARGET",
        )?;
        sealed_by = Some(secrets::sealed_with(&body)?);
        for (scope, names) in set.names() {
            if scope == CONNECTION_SCOPE {
                connections.extend(names);
                continue;
            }
            let flag = if scope == FRONT_SCOPE {
                "--front".to_owned()
            } else {
                format!("--class {scope}")
            };
            for secret in names {
                println!(
                    "Missing secret. Give a trial value on stdin to wasmkeep secrets set --app {tenant}/{name} --bucket {} --key FILE {flag} {secret}",
                    args.bucket
                );
            }
        }
    }
    for binding in connections {
        println!(
            "Missing connection. Give a trial URL on stdin to wasmkeep secrets set --app {tenant}/{name} --bucket {} --key FILE --connection {binding}. Calls stay blocked.",
            args.bucket
        );
    }
    Ok(sealed_by)
}

pub(super) async fn execute(
    args: &Restore,
    archive: &Store,
    ap: &str,
    target: &Store,
    tp: &str,
    late: Duration,
) -> anyhow::Result<()> {
    execute_settled(
        args,
        archive,
        ap,
        None,
        target,
        tp,
        late,
        wasmkeep_server::settle::Settle::new(),
    )
    .await
}

/// [`execute`], recording this command's writes in `settle`, which the
/// caller may also feed from the target's HTTP client
/// (`wasmkeep_server::settle::observe`): every attempt, retries included.
/// `archive_endpoint`: where `--from-env` opened the archive, `None` without
/// the flag.
#[allow(clippy::too_many_arguments)]
pub(super) async fn execute_settled(
    args: &Restore,
    archive: &Store,
    ap: &str,
    archive_endpoint: Option<&str>,
    target: &Store,
    tp: &str,
    late: Duration,
    settle: Arc<wasmkeep_server::settle::Settle>,
) -> anyhow::Result<()> {
    execute_recorded(
        None,
        args,
        archive,
        ap,
        archive_endpoint,
        target,
        tp,
        late,
        settle,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn execute_recorded(
    change: Option<&crate::changes::Change>,
    args: &Restore,
    archive: &Store,
    ap: &str,
    archive_endpoint: Option<&str>,
    target: &Store,
    tp: &str,
    late: Duration,
    settle: Arc<wasmkeep_server::settle::Settle>,
) -> anyhow::Result<()> {
    let lanes = Lanes::many(Arc::clone(&settle)).with_scratch()?;
    lanes
        .watched(execute_in(
            change,
            args,
            archive,
            ap,
            archive_endpoint,
            target,
            tp,
            late,
            settle,
            &lanes,
        ))
        .await
}

#[allow(clippy::too_many_arguments)]
async fn execute_in(
    change: Option<&crate::changes::Change>,
    args: &Restore,
    archive: &Store,
    ap: &str,
    archive_endpoint: Option<&str>,
    target: &Store,
    tp: &str,
    late: Duration,
    settle: Arc<wasmkeep_server::settle::Settle>,
    lanes: &Lanes,
) -> anyhow::Result<()> {
    let target = &wasmkeep_server::settle::tracked(Arc::clone(target), Arc::clone(&settle));
    let archive = &wasmkeep_server::settle::tracked(Arc::clone(archive), Arc::clone(&settle));
    let late_ms = u64::try_from(late.as_millis())?;
    let name = format!("{}/{}", args.app.0, args.app.1);
    ensure!(
        name != "default/default",
        "implicit app does not follow restore fences"
    );
    if let Some(id) = &args.resume {
        let root = wasmkeep_cluster::state_root::StateRoot::new("", &args.app.0, &args.app.1);
        wasmkeep_cluster::control::checked_restore_key(&root, "app", "app", id)?;
        println!("Operation ID: {id}");
    }
    let base = key(tp, &format!("apps/{name}"));
    let fence = key(&base, "restoring");
    // Pin the selected run across retries even when the undo backup moves latest.
    let existing = optional(target, &fence).await?;
    let mut journal: Value = match existing.as_deref() {
        Some(bytes) => serde_json::from_slice(bytes).context("invalid restore journal")?,
        None => Value::Null,
    };
    if let Some(id) = &args.resume {
        if existing.is_none()
            && optional(target, &key(&base, "restored")).await?.as_deref() == Some(id.as_bytes())
        {
            if let Some(change) = change {
                change.begin().await?;
            }
            println!("Restore {id} done: {name}");
            return Ok(());
        }
        ensure!(
            existing.is_some()
                || optional(target, &key(&base, "restored")).await?.as_deref()
                    != Some(aborted(id).as_bytes()),
            "operation {id} was aborted: {name} was not restored; nothing changed"
        );
        ensure!(
            journal["undoes"].as_str() != Some(id),
            "operation {id} is being undone, by operation {}; nothing changed",
            journal["nonce"].as_str().unwrap_or("unknown")
        );
        ensure!(
            journal["nonce"].as_str() == Some(id),
            "operation {id} is unknown or no longer active: it never began, or it was undone, or {name} was restored again since; nothing changed"
        );
    }
    if let Some(id) = journal["nonce"].as_str() {
        println!("Operation ID: {id}");
    }
    if args.abort {
        // Over, by its restore or by an earlier abort, or never begun.
        ensure!(
            existing.is_some(),
            "no restore of {name} is in progress in {}: nothing to abort, and nothing changed",
            args.bucket
        );
        // Trust the persisted mode, never the invocation's --in-place flag.
        let empty_root = journal["binding"]["in_place"] == false;
        // Of a restore in prepare nothing is there yet: a deploy that is, was there before.
        let wrote = journal["phase"] != "prepare";
        ensure!(
            journal["phase"] == "prepare"
                || (empty_root
                    && ["clear", "copy", "abort"]
                        .iter()
                        .any(|phase| journal["phase"] == *phase)),
            "--abort for in-place restores is only safe in prepare; clear/copy must restore the pinned before_restore run with --in-place --deploy backup"
        );
        if !empty_root {
            // Refused before the lock and its wait, if it is.
            marker_before(target, &base, &name, &state_root(tp, &name), &journal).await?;
        }
        nodes(args, target, tp, now_ms()?).await?;
        if let Some(change) = change {
            change
                .begin_with_details(journal["run"].as_str(), None)
                .await?;
        }
        let lock = key(&base, "restore-lock");
        let (version, nonce) = acquire_lock(target, &lock, &journal["binding"]).await?;
        let result = async {
            let clock = BucketClock::of(target, &lock).await?;
            ensure!(
                optional(target, &fence).await? == existing,
                "restore changed while acquiring lock"
            );
            tokio::time::sleep(late).await;
            nodes(args, target, tp, clock.now_ms()).await?;
            if empty_root {
                if wrote {
                    // Persist cancellation before deleting anything: a failed cleanup
                    // must be retried with --abort, never resumed as a partial copy.
                    journal["phase"] = json!("abort");
                    save_journal(target, &fence, &journal).await?;
                    let state = format!("{}/", key(tp, &format!("state/{name}")));
                    clear_state(target, &state, lanes).await?;
                    if journal["binding"]["deploy"] == "Backup" {
                        clear_deploy(target, &base, lanes).await?;
                    }
                }
                nodes(args, target, tp, clock.now_ms()).await?;
                // The marker stays another one than the app had before, so no node goes on with
                // what it keeps of the app. It is not this restore's either: that one is done
                // for whoever finds its own.
                if let Some(id) = journal["nonce"].as_str() {
                    let path = key(&base, "restored");
                    replace_conditional(target, &path, aborted(id).into_bytes()).await?;
                }
            }
            if !empty_root {
                let path = key(&base, "restored");
                match marker_before(target, &base, &name, &state_root(tp, &name), &journal).await? {
                    Some(Some(before)) => {
                        replace_conditional(target, &path, before.into_bytes()).await?;
                    }
                    Some(None) => target.delete(&Key::from(path)).await?,
                    None => {}
                }
            }
            // Once the fence is gone a node may start in the emptied root: no
            // deletion of this command may land after it, on a key written
            // again since.
            wait_settled(
                &settle,
                late_ms,
                "A write of this abort got no answer: removing the restore's fence in",
            )
            .await;
            target.delete(&Key::from(fence.as_str())).await?;
            announce_done(target, tp, &args.app, false).await;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        tokio::time::sleep(late).await;
        let unlocked = target
            .put_opts(
                &Key::from(lock),
                format!("unlocked {nonce}").into_bytes().into(),
                PutOptions {
                    mode: PutMode::Update(version),
                    ..Default::default()
                },
            )
            .await;
        result?;
        unlocked?;
        // The keys it brought stay: they are needed by what they open, wherever
        // that is, and an app does not go back to plain history.
        let kept = Target::new(target, tp, &args.app, Vec::new()).keys;
        if let Ok(wasmkeep_server::state_keys::Glance::Stands(now)) = kept.glance().await
            && now.used > wasmkeep_server::state_keys::Use::Unused
        {
            println!("{name} is encrypted in this bucket, and stays so: its data keys are kept.");
        }
        println!(
            "Aborted restore for {name}; {}",
            if empty_root && !wrote {
                "nothing had been copied yet, and nothing was removed"
            } else if empty_root {
                "app state root emptied"
            } else {
                "original bucket state retained"
            }
        );
        return Ok(());
    }
    ensure!(
        journal["phase"] != "abort",
        "cleanup in progress; rerun --abort"
    );
    ensure!(
        !args.trial || (!args.in_place && args.deploy != Some(DeployChoice::Keep)),
        "a trial needs an empty app root and --deploy backup"
    );
    let secrets = args.secrets.load()?;
    let into = Target::new(target, tp, &args.app, secrets.clone());
    let unchanged = |e: anyhow::Error| match &existing {
        None => anyhow::anyhow!("{e:#}. Nothing was changed"),
        Some(_) => anyhow::anyhow!(
            "{e:#}. An earlier run of this restore still holds {name}: go on with it, or see the \
             recovery of its phase, {}",
            journal["phase"]
        ),
    };
    // Before a lock, a fence or a marker is written. While an undo backup is
    // still to be made, that can be made too.
    let undo_to_come = args.in_place
        && (existing.is_none()
            || (journal["phase"] == "prepare" && journal["before_restore"].is_null()));
    let stands = if undo_to_come {
        into.refuse_lost_keys().await
    } else {
        into.stands().await
    };
    if let Some(why) = stands.map_err(unchanged)?.unread {
        eprintln!("Warning: {why}");
    }
    let mut opens = secrets.clone();
    for given in crate::load_secrets_keys(&args.from_secrets)? {
        if opens.iter().all(|key| !key.is_same(&given)) {
            opens.push(given);
        }
    }
    let run_keys = reading::Keys {
        secrets: &opens,
        digests_only: false,
        only: Some(reading::Only {
            app: &name,
            live: &into.keys,
        }),
    };
    // Before the archive is asked or given anything, its pin included.
    if existing.is_some() {
        same_archive(&journal, archive_endpoint)?;
    }
    let id = match (&args.run, journal.get("run").and_then(Value::as_str)) {
        (Some(id), _) => id.clone(),
        (None, Some(id)) => id.to_owned(),
        (None, None) => latest_to_restore(archive, ap)
            .await?
            .context("no latest run")?,
    };
    prune::pin(archive, ap, &id).await?;
    // Full verification is mandatory even on resume, before any target write.
    let root_key = key(ap, &format!("runs/{id}/root"));
    let root = read(archive, &root_key, META_MAX).await?;
    // Also once its restore is done: nothing else has what that one replaced.
    let partial_undo = journal["before_restore"].as_str() == Some(id.as_str())
        || prune::is_undo(archive, ap, &id).await?;
    // The run restored below is the one verified here, not read again.
    let (run, reading) = if partial_undo {
        verify_undo(archive, ap, &id, args.force, &run_keys, lanes).await?
    } else {
        let run = load_in(archive, ap, &id, lanes).await?;
        verify_run(archive, ap, &id, run, false, &run_keys, lanes).await?
    };
    ensure!(
        read(archive, &root_key, META_MAX).await? == root,
        "run changed during verification"
    );
    let app = run
        .apps
        .iter()
        .find(|a| a["app"] == name)
        .context("app absent from run")?;
    let (_, sp) = crate::parse_bucket(text(&run.complete, "source")?)?;
    let source_root = format!("{}/", key(sp, &format!("state/{name}/actors")));
    // An undo is never refused for that, and a restore that began was accepted then.
    let undo = partial_undo || run.complete[super::standing::UNDO] == true;
    let (mut named, mut behind, mut of) = (Vec::new(), Vec::new(), 0);
    let by_the_listing = super::standing::by_the_listing(&run.complete, app)?;
    if run.complete["format"] == super::RUN_FORMAT_BY_RECORD || by_the_listing.is_some() {
        for path in &run.actors {
            let Some((_, actor)) = app_actor(disk_actor(path)?, &source_root)? else {
                continue;
            };
            of += 1;
            if by_the_listing.is_some() || super::standing::provisional(&actor).is_some() {
                named.push(super::standing::named(&actor)?);
            }
            behind.extend(super::standing::behind(&actor)?);
        }
    }
    ensure!(
        named.is_empty() || existing.is_some() || undo || args.accept_provisional,
        "{}. Nothing was changed",
        super::standing::refusal(&id, &named, of, by_the_listing.as_deref())
    );
    if let Some(note) = super::standing::restored_behind(&id, &behind, of) {
        eprintln!("Warning: {note}");
    }
    let state = format!("{}/", key(tp, &format!("state/{name}")));
    let choice = args.deploy.unwrap_or(if args.in_place {
        DeployChoice::Keep
    } else {
        DeployChoice::Backup
    });
    if choice == DeployChoice::Keep {
        ensure!(
            optional(target, &key(&base, "current")).await?.is_some(),
            "--deploy keep needs an existing deploy"
        );
    }
    // A verified app record may contain extra content-addressed objects.
    // Only deploy payloads and secrets are allowed to become target metadata;
    // in particular, a trailing slash must not normalize into a fence key.
    let source_app = format!("{}/", key(sp, &format!("apps/{name}")));
    if app.get("files").is_none() {
        let imports = imports_blobs(archive, ap, app, &source_app, target, &base, choice).await?;
        if let Some(warning) = missing_files_warning(imports, app) {
            eprintln!("{warning}");
        }
    }
    for object in array(app, "objects")? {
        let tail = text(object, "key")?
            .strip_prefix(&source_app)
            .context("app object outside app")?;
        ensure!(
            Key::parse(tail)?.as_ref() == tail,
            "noncanonical app object"
        );
        if tail == "current" && choice == DeployChoice::Keep {
            let bytes = blob(archive, ap, object).await?;
            let current = apps::Current::parse(&bytes).context("invalid current in backup")?;
            ensure!(current.trial.is_none(), "a backup of a trial needs --trial");
        }
        let parts: Vec<_> = tail.split('/').collect();
        ensure!(
            tail == "current"
                || (parts.len() == 3
                    && parts[0] == "_assets"
                    && (parts[1] == "index" || parts[1] == "content")
                    && wasmkeep_server::assets::valid_digest(parts[2]))
                || (parts.len() == 2
                    && (parts[0] == "secrets"
                        || parts[1] == "manifest"
                        || parts[1].ends_with(".wasm")
                        || parts[1].ends_with(".config"))),
            "unexpected app object: {tail}"
        );
    }
    let mut alarm_addresses = BTreeMap::new();
    let mut address_bytes = 0;
    lanes.step("reading the actors' alarms", 0, 0);
    let mut alarms = futures_util::stream::iter(&run.actors)
        .map(|path| {
            alarm_of(
                &reading,
                archive,
                ap,
                path,
                &source_root,
                &args.app.0,
                lanes,
            )
        })
        .buffered(lanes.width());
    while let Some(found) = alarms.try_next().await? {
        let Some((address, original)) = found else {
            continue;
        };
        charge(
            &mut address_bytes,
            (address.len() + original.0.len() + original.1.len() + 256) as u64,
            INDEX_MAX,
            "restore alarm addresses",
        )?;
        alarm_addresses.insert(address, original);
    }
    drop(alarms);
    // ADR 0043, section 3, "A restore": the floor the restore leaves in the
    // target, and every manifest it will write through the same gate as a
    // deploy, before anything is written.
    let mut required_floor = archived_floor(app)?;
    if args.trial {
        let this = wasmkeep_cluster::upgrade::this_minor().map_err(anyhow::Error::msg)?;
        required_floor = required_floor.max(Some(this));
    }
    let mut manifests = Vec::new();
    let mut manifest_versions = Vec::new();
    // The backup's components built for WASI 0.3, as (version, class), and
    // the version its `current` names: what the restored app serves.
    let mut wasi3 = Vec::new();
    let required = reading
        .job_sequence
        .load(std::sync::atomic::Ordering::Relaxed);
    let mut archived_seq = 0;
    let mut served_version = None;
    if choice == DeployChoice::Backup {
        let mut judged = Vec::new();
        for object in array(app, "objects")? {
            let tail = text(object, "key")?
                .strip_prefix(&source_app)
                .context("app object outside app")?;
            if tail == "current" || tail.ends_with("/manifest") || tail.ends_with(".wasm") {
                judged.push((tail, object));
            }
        }
        let near = judged.iter().map(|(_, object)| *object);
        let (near, _) = lanes::Near::of(lanes, archive, ap, near).await?;
        for (tail, object) in judged {
            let bytes = blob(&near, ap, object).await?;
            if tail == "current" {
                let current = apps::Current::parse(&bytes).context("invalid current in backup")?;
                ensure!(
                    current.trial.is_none() || args.trial,
                    "a backup of a trial needs --trial"
                );
                archived_seq = current.seq;
                served_version = Some(current.version);
            } else if tail.split('/').count() == 2 && tail.ends_with("/manifest") {
                manifest_versions.push(tail.trim_end_matches("/manifest").to_owned());
                manifests.push(
                    apps::Manifest::decode(&bytes)
                        .map_err(anyhow::Error::msg)
                        .with_context(|| format!("invalid manifest {tail} in backup"))?,
                );
            } else if let Some((_, file)) = tail.split_once('/')
                && !file.contains('/')
                && let Some(class) = file.strip_suffix(".wasm")
            {
                // Every component the restore brings back, as a deploy
                // judges what it keeps (ADR 0052, section 9): one that
                // imports a `wasmkeep:*` interface this build does not
                // link is refused before anything is written.
                let who = if class == "_front" {
                    "the front".to_owned()
                } else {
                    format!("class {class}")
                };
                if let Some(why) = apps::unlinked(&who, &bytes) {
                    anyhow::bail!("{}/{}: {why} (version {tail})", args.app.0, args.app.1);
                }
                if wasmkeep_runtime::wasi_0_3_name(&bytes).is_some()
                    && let Some((version, _)) = tail.split_once('/')
                {
                    wasi3.push((version.to_owned(), class.to_owned()));
                }
            }
        }
        check_scheduler_sequence(required, archived_seq)?;
        // The mark is in the deploy: without one, a later deploy would be an ordinary one.
        ensure!(
            !args.trial || served_version.is_some(),
            "a trial needs a backup with a deploy"
        );
        if let Some(served) = &served_version {
            let index = manifest_versions
                .iter()
                .position(|version| version == served)
                .context("current manifest is missing from backup")?;
            reading.check_schedulers(&manifests[index], archived_seq)?;
            if args.trial {
                let sealed_by =
                    missing_in_trial(args, archive, ap, sp, app, &opens, &manifests[index]).await?;
                let mut live: BTreeSet<_> = sealed_by.into_iter().collect();
                if let Some(held) = reading.held(&name) {
                    for item in held.keys.list().await?.into_values() {
                        live.extend(item.under);
                    }
                }
                if secrets.iter().any(|key| live.contains(key.id())) {
                    eprintln!(
                        "Warning: this trial uses a live secrets key. Use a separate target key."
                    );
                }
            }
        }
    }
    let wasi3: Vec<String> = wasi3
        .into_iter()
        .filter(|(version, _)| served_version.as_deref() == Some(version.as_str()))
        .map(|(_, class)| class)
        .collect();
    let gated = apps::AppRef::new(Arc::clone(target), tp, &args.app.0, &args.app.1);
    let gated = match args.writer {
        Some(minor) => gated.as_version(minor),
        None => gated,
    };
    // An app that is encrypted had the recorded-head format where the run was made: it is
    // not encrypted without. Where it is new, it gets it from this restore.
    let heads_at = {
        let root = wasmkeep_cluster::state_root::StateRoot::new(tp, &args.app.0, &args.app.1);
        wasmkeep_cluster::app_format::key_of(&root)
    };
    let format = (!args.in_place && reading.held(&name).is_some()).then_some(&heads_at);
    let gated = match format {
        Some(_) => gated.that_will_record_heads(),
        None => gated,
    };
    if let Some(at) = format {
        let there = optional(target, at).await?;
        wasmkeep_cluster::app_format::decode(there.as_deref())
            .map_err(|e| unchanged(anyhow::anyhow!("{name}: its recorded-head setting: {e}")))?;
    }
    let undoing = existing.is_some()
        && journal["before_restore"].as_str() == Some(id.as_str())
        && journal["run"] != id;
    let mut binding = json!({"run":id,"root":digest(&root),"from":args.from,"bucket":args.bucket,
        "app":name,"in_place":args.in_place,"deploy":format!("{choice:?}")});
    if args.trial {
        binding["trial"] = json!(true);
    }
    // Only with `--from-env`: a journal without it stays one that older
    // versions resume; they refuse this one, which they could not go on with.
    if let Some(endpoint) = archive_endpoint {
        binding["from_endpoint"] = json!(endpoint);
    }
    // Before the lock nothing is written, so the bucket's clock is not known: this look and
    // the check below go by this machine's, and both are repeated once it is.
    nodes(args, target, tp, now_ms()?).await?;
    wasi3_nodes(args, target, tp, &wasi3).await?;
    let floor_note = |check: &apps::RestoreCheck| -> Option<String> {
        let floor = check.raise?;
        let mut kept_out = check.shut_out.clone();
        kept_out.extend(check.left_behind.clone());
        (!kept_out.is_empty()).then(|| format!(
            "these nodes run a version older than {floor} and cannot serve {name}: {}. Start it on {floor} or later",
            kept_out.join(", ")))
    };
    // Its undo backup is made and its journal holds the generations: what is under
    // the state root is this restore's, whatever version began it.
    let begun = |journal: &Value| journal["phase"] == "clear" || journal["phase"] == "copy";
    let checked = gated
        .check_restore(required_floor, &manifests, begun(&journal), now_ms()?)
        .await;
    let checked = if existing.is_some() && !begun(&journal) {
        checked.context(
            "this restore was begun and has replaced nothing yet: --abort calls it off, and the \
             app is then as it was",
        )?
    } else {
        checked?
    };
    let check_kept = async |journal: &Value| -> anyhow::Result<()> {
        if choice == DeployChoice::Keep {
            let current = gated
                .current()
                .await?
                .context("--deploy keep needs an existing deploy")?;
            check_scheduler_sequence(required, current.seq)?;
            let kept = async {
                let manifest = gated.runnable_manifest(&current.version).await?;
                reading.check_schedulers(&manifest, current.seq)?;
                Ok::<_, anyhow::Error>(manifest)
            }
            .await;
            if begun(journal) && journal["binding"]["in_place"] == true {
                kept.with_context(|| format!(
                    "The kept deploy cannot run during {}. Keep nodes stopped. Resume with a build that can run it. To undo, restore the pinned before_restore run with --run {} --in-place --deploy backup using a build that supports that backup",
                    journal["phase"].as_str().unwrap_or_default(),
                    journal["before_restore"].as_str().unwrap_or("BEFORE_RESTORE_RUN_ID")
                ))?;
            } else {
                kept?;
            }
        }
        Ok(())
    };
    check_kept(&journal).await?;
    if let (Some(floor), Some(note)) = (checked.raise, floor_note(&checked)) {
        eprintln!("WARNING: this restore sets the upgrade floor of {name} to {floor}; {note}.");
    }
    // Another bucket, or one of that name somewhere else.
    let place = |bucket, endpoint: Option<&str>| {
        let (bucket, prefix) = crate::parse_bucket(bucket)?;
        let at = endpoint.map_or_else(String::new, |at| format!(" at {}", shown_endpoint(at)));
        anyhow::Ok(format!(
            "s3://{}{at}",
            key(bucket, prefix).trim_end_matches('/')
        ))
    };
    let made_at = run.complete[reading::SOURCE_ENDPOINT].as_str();
    let places = [
        place(text(&run.complete, "source")?, made_at)?,
        place(&args.bucket, args.endpoint.as_deref())?,
    ];
    let actors = run.actors.iter().filter_map(|path| {
        let of_the_app = disk_actor(path).and_then(|actor| app_actor(actor, &source_root));
        of_the_app
            .map(|of_it| of_it.map(|(_, actor)| actor))
            .transpose()
    });
    let from = files::Archive {
        store: archive,
        prefix: ap,
        lanes,
    };
    let plan = Plan::new(&into, &reading, &id, places, actors, &run.files, from)?;
    let adoption = plan.check().await.map_err(unchanged)?;
    plan.gate(&gated, checked.raise, now_ms()?)
        .await
        .map_err(unchanged)?;
    for note in plan.notes(adoption.as_ref()) {
        eprintln!("{note}");
    }
    if existing.is_some() {
        ensure!(
            journal["binding"] == binding
                || (undoing
                    && args.in_place
                    && choice == DeployChoice::Backup
                    && ["from", "from_endpoint", "bucket", "app"]
                        .iter()
                        .all(|k| journal["binding"][k] == binding[k])),
            "another restore is fenced here; resume its exact options"
        );
    } else {
        check_root(args, target, &base, &state).await?;
        check_no_deploy(args, choice, target, &base).await?;
    }
    if undo_to_come {
        check_undo_can_be_made(args, target, &base, &state, existing.is_some()).await?;
    }
    // In place, the files too, while nothing has been removed and, unless a
    // restore was begun, nothing written: what a stop here leaves is what was
    // there. After the clear they are checked only as they are copied.
    let known = if args.in_place
        && !args.skip_file_bodies
        && (existing.is_none() || journal["phase"] == "prepare")
    {
        let wanted = blob_namespaces(&run, &source_root)?;
        Some(
            files::check_first(
                archive,
                ap,
                app,
                &reading,
                wanted,
                existing.is_some(),
                lanes,
            )
            .await?,
        )
    } else {
        None
    };
    let lock = key(&base, "restore-lock");
    // Everything that refuses was asked: this is the first write to the target.
    if let Some(change) = change {
        change.begin_with_details(Some(&id), None).await?;
    }
    let (lock_version, lock_nonce) = acquire_lock(target, &lock, &binding).await?;
    let result = async {
        let clock = BucketClock::of(target, &lock).await?;
        nodes(args, target, tp, clock.now_ms()).await?;
        gated.check_restore(required_floor, &manifests, begun(&journal), clock.now_ms()).await?;
        ensure!(optional(target, &fence).await? == existing, "restore changed while acquiring lock; retry");
        if existing.is_none() {
            check_root(args, target, &base, &state).await?;
            check_no_deploy(args, choice, target, &base).await?;
            if args.in_place {
                check_undo_can_be_made(args, target, &base, &state, false).await?;
            }
        }
        if undoing {
            ensure!(journal["phase"] == "clear" || journal["phase"] == "copy", "use --abort to cancel prepare");
            journal["binding"] = binding.clone();
            journal["run"] = json!(id);
            journal["phase"] = json!("clear");
            journal["undoing"] = json!(true);
            // An operation of its own: else who asks for the one that it undoes is told that
            // it was done. Once per undo, since a retry finds its run in the journal.
            journal["undoes"] = journal["nonce"].take();
            journal["nonce"] = json!(wasmkeep_cluster::control::new_request_id());
            save_journal(target, &fence, &journal).await?;
        }
        if existing.is_none() {
            // The epoch before this operation's `restored`: the undo run
            // copies the files there.
            // Its marker too, which an abort puts back.
            let before = optional(target, &key(&base, "restored")).await?;
            let before = before.map(String::from_utf8).transpose().context("invalid restored marker")?;
            journal = json!({"run":id,"binding":binding,"phase":"prepare","restored_before":before,
                "nonce":wasmkeep_cluster::control::new_request_id(),"started_ms":now_ms()?,
                "files_epoch":files::epoch_of(target, &base).await?});
            json_put(target, &fence, &journal, false).await?;
        }
        println!("Operation ID: {}", text(&journal, "nonce")?);
        // A distinct marker for every operation, stable across that operation's
        // retries. It is written before any state is removed or copied.
        replace_conditional(target, &key(&base, "restored"), text(&journal, "nonce")?.as_bytes().to_vec()).await?;
        // The fence and `restored` are written: then the marker. The quiet
        // wait below does not count on it (it waits on the node leases).
        announce(target, tp, &args.app).await?;
        nodes(args, target, tp, clock.now_ms()).await?;
        // The quiet wait (ADR 0033): until no write an old holder of the app
        // sent can still land. Every time is a bucket stamp, never a node's
        // clock against this one's. Expired live leases are fenced first, so
        // the listing after it carries the fence's stamp.
        apps::fence_app_nodes(target, tp, &args.app.0, &args.app.1, &mut |_| {}).await?;
        let fence_stored = stored_ms(target, &fence).await?;
        let mut listed = app_nodes(target, tp, &name).await?;
        let mut settled = false;
        for _ in 0..wasmkeep_cluster::restore_fence::QUIET_ROUNDS {
            let bucket_now = clock.now_ms();
            let wait = wasmkeep_cluster::restore_fence::quiet_wait_ms(
                listed.complete && !args.force, listed.newest_ms, fence_stored, bucket_now, late_ms);
            if wait > 0 {
                println!("Waiting {} s for writes of the app's earlier nodes that may still land.", wait.div_ceil(1000));
                tokio::time::sleep(Duration::from_millis(wait)).await;
            }
            // A node that wrote its lease since is still acting: wait again
            // from that write.
            let again = app_nodes(target, tp, &name).await?;
            if again.seen == listed.seen {
                settled = true;
                break;
            }
            listed = again;
        }
        ensure!(settled, "a node of {name} still writes its node lease ({}); stop it before restoring",
            listed.seen.keys().cloned().collect::<Vec<_>>().join(", "));
        nodes(args, target, tp, clock.now_ms()).await?;

        if journal["phase"] == "prepare" {
            // The app may have been encrypted since the first look, up to the end
            // of the wait: refused here it can still be let go, and the undo
            // backup is made with what opens it now.
            let stands = if args.in_place && journal["before_restore"].is_null() {
                into.refuse_lost_keys().await?
            } else {
                into.stands().await?
            };
            let mut undone_with = files::Needs::default();
            if args.in_place {
                // It must open with what the app's nodes hold, and nothing else.
                let undo_keys = reading::Keys { secrets: &secrets, ..run_keys };
                if journal["before_restore"].is_null() {
                    let create_args = Create { bucket: args.bucket.clone(), to: args.from.clone(),
                        app: Some(args.app.clone()), all: false, history: History::Head,
                        require_continuous: Some(true), history_retention_secs: 3600, cache: None, to_env: None,
                        // The app is not encrypted, and the key opens nothing of it.
                        secrets: if stands.unread.is_some() { crate::SecretsKeyArgs::default() } else { args.secrets.clone() },
                        endpoint: args.endpoint.clone() };
                    let fence_bytes = read(target, &fence, META_MAX).await?;
                    lanes.step("backing up the state it replaces", 0, 0);
                    let undo = create_run(&create_args, target, tp, archive, ap, Creation::Undo(&fence_bytes), known.as_ref(), lanes).await?;
                    undone_with = verify_undo(archive, ap, &undo, args.force, &undo_keys, lanes).await?.0.files;
                    journal["before_restore"] = json!(undo);
                    if known.is_some() { journal["undo_files"] = json!("read"); }
                    // Persist before publishing the undo label: a retry must
                    // never replace the label with a different run.
                    save_journal(target, &fence, &journal).await?;
                } else {
                    let (undo, _) = verify_undo(archive, ap, text(&journal, "before_restore")?, args.force, &undo_keys, lanes).await?;
                    // Made without reading what it carried over (an older
                    // `wasmkeep`, or the flag): read now.
                    if let Some(known) = &known && journal["undo_files"] != "read" {
                        files::check_undo(archive, ap, &undo, &name, known, lanes).await?;
                        journal["undo_files"] = json!("read");
                        save_journal(target, &fence, &journal).await?;
                    }
                    undone_with = undo.files;
                }
                let undo = text(&journal, "before_restore")?;
                same_or_create(archive, &key(ap, &format!("before-restore/{}", text(&journal, "nonce")?)),
                    undo.as_bytes().to_vec()).await?;
            }
            let mut seeds = BTreeMap::<String, u64>::new();
            // The target's own generation floor (ADR 0045, section 3): kept
            // in the journal beside `seeds`, never in it (a resume by an
            // older `wasmkeep` writes one marker per name there).
            let mut kept_floor = None;
            if args.in_place {
                let listed = list_bounded(target, &state).await?;
                lanes.step("reading the generations it replaces", 0, 0);
                // The records read ahead, taken in the listing's order.
                let mut listed = futures_util::stream::iter(listed.into_keys())
                    .map(|rel| record(target, &state, rel, lanes))
                    .buffered(lanes.width());
                while let Some((rel, body)) = listed.try_next().await? {
                    if rel == wasmkeep_cluster::generation_floor::NAME {
                        let body = body.context("generation floor not read")?;
                        let found = wasmkeep_cluster::generation_floor::decode(Some(&body))
                            .map_err(|e| anyhow::anyhow!("{}: {e}; it has no repair command: rewrite it by hand", key(&state, &rel)))?;
                        kept_floor = Some(found.generation);
                    } else if let Some(tail) = rel.strip_prefix("actors/") {
                        let mut parts = tail.splitn(3, '/');
                        let class = parts.next().context("invalid history class")?;
                        let actor = parts.next().context("invalid history actor")?;
                        let history = parts.next().context("invalid history object")?;
                        let listing = Listing::from_keys([history]);
                        let generation = listing.snapshots.iter().map(|s| s.generation)
                            .chain(listing.segments.iter().map(|s| s.id.generation)).max()
                            .context("unrecognized history key; cannot preserve its generation")?;
                        seeds.entry(format!("{class}/{actor}")).and_modify(|v| *v = (*v).max(generation)).or_insert(generation);
                    } else if let Some(actor) = rel.strip_prefix("owners/").or_else(|| rel.strip_prefix("leases/")) {
                        actor_name(actor, "")?;
                        let body = body.context("record not read")?;
                        let generation = if rel.starts_with("owners/") && let Some(mark) = wasmkeep_cluster::removal::Mark::decode(&body) {
                            // A removal's mark (ADR 0054): its generation
                            // is collected as a record's is, so no actor of
                            // the restored app reuses one it had.
                            Some(mark.generation)
                        } else if rel.starts_with("owners/") {
                            let record = OwnerRecord::decode(&body);
                            // The restore replaces the app's state, records
                            // included: a witness or a tail (ADR 0046) is
                            // discarded on purpose, with the writes it
                            // pointed at, which the backup does not hold.
                            if let Some(r) = record.as_ref().filter(|r| r.carries()) {
                                eprintln!(
                                    "WARNING: {actor}'s ownership record points at a witness ({}); the restore discards it, and any acknowledged writes the bucket did not hold yet.",
                                    r.witness().map(|w| w.node).or(r.tail().map(|t| t.node)).map(|n| n.to_string()).unwrap_or_default()
                                );
                            }
                            record.map(|r| r.generation)
                        } else {
                            // A marker only: a per-actor lease from before
                            // node leases (version 1) is no longer decoded
                            // (0.15). It is left only in an app whose
                            // markers were never cleaned.
                            decode_marker(&body)
                        }.with_context(|| format!("{}: neither an ownership record nor a per-actor marker this version reads; if it is a per-actor lease from before node leases, run `wasmkeep cluster markers clean` with a `wasmkeep` of 0.14 first, then resume this restore with `--resume {}` and the same options, or cancel it with `--abort`. Nothing of the app's state was cleared", key(&state, &rel), journal["nonce"].as_str().unwrap_or("<operation id>")))?;
                        seeds.entry(actor.into()).and_modify(|v| *v = (*v).max(generation)).or_insert(generation);
                    }
                }
            }
            for path in &run.actors {
                let actor = disk_actor(path)?;
        if actor["status"] == "failed" { continue; }
                let prefix = text(&actor, "prefix")?;
                if !prefix.starts_with(&source_root) { continue; }
                let name = actor_name(prefix, &source_root)?;
                let plan = array(&actor, "plan")?;
                let listing = Listing::from_keys(plan.iter().filter_map(Value::as_str));
                let generation = listing.snapshots.iter().map(|s| s.generation)
                    .chain(listing.segments.iter().map(|s| s.id.generation)).max().context("empty plan")?;
                seeds.entry(name.into()).and_modify(|v| *v = (*v).max(generation)).or_insert(generation);
            }
            if args.in_place {
                for value in seeds.values_mut() { *value = value.checked_add(1).context("generation exhausted")?; }
            }
            journal["seeds"] = json!(seeds);
            if let Some(generation) = kept_floor {
                journal["generation_floor"] = json!(generation);
            }
            // Once more, while nothing is replaced: the undo backup takes its time.
            if let Some(adoption) = plan.check().await?
                && let Some(why) = undone_with.not_after(adoption.before.and_then(|line| line.files), adoption.after.files)
            {
                let undo = text(&journal, "before_restore")?;
                bail!("this restore could not be undone: {name} is as the backup says once it is restored over it, so {why}. Its undo backup {undo} would be refused. Nothing of the app was removed: end this restore with --abort, and restore the backup into another prefix");
            }
        }
        // A deploy could have landed before the fence. Check again while
        // an in-place restore can still be aborted. Check on resume too.
        check_kept(&journal).await?;
        if journal["phase"] == "prepare" {
            let free = check_no_deploy(args, choice, target, &base).await;
            free.context("this restore has begun: end it with --abort, which removes nothing yet, before you change its options")?;
            journal["phase"] = json!(if args.in_place { "clear" } else { "copy" });
            save_journal(target, &fence, &journal).await?;
        }
        // The floor, after the undo backup and before anything of the app's
        // state or deploy is removed or written: raised only. On every run,
        // a resume in clear or copy included: the nodes are listed again
        // after it, then the gate runs on the floor the target now has.
        // `--abort` leaves the floor.
        let checked = gated.check_restore(required_floor, &manifests, begun(&journal), clock.now_ms()).await?;
        gated.settle_restored_floor(checked.raise, clock.now_ms()).await?;
        if let Some(floor) = checked.raise {
            println!("Upgrade floor of {name} set to {floor}: no node of an older version starts for it.{}",
                floor_note(&checked).map(|note| format!(" So {note}.")).unwrap_or_default());
            ensure!(gated.check_restore(required_floor, &manifests, begun(&journal), clock.now_ms()).await?.raise.is_none(),
                "the upgrade floor of {name} changed while it was written; run the restore again");
        }
        // The data keys of a run that is encrypted: before the state it
        // replaces is removed, so that a bucket that refuses them has lost
        // nothing, and before its history. On every run, a resume included.
        plan.gate(&gated, None, clock.now_ms()).await?;
        let settled = plan.settle().await?;
        // Here no node is live, and nothing that one sent may still land. Also on a resume,
        // which finds it written or writes it.
        // Any other app gets it too, once the floor lets it go by its ownership records:
        // this restore writes those (ADR 0068, section 7).
        if (format.is_some() || gated.may_go_by_records().await?)
            && apps::enable_recorded_head(target, &heads_at).await?
        {
            let why = if format.is_some() { ": an encrypted app needs it" } else { "" };
            println!("{name} records heads here from now on, for good (`wasmkeep app format`){why}.");
        }
        if journal["phase"] == "clear" {
            nodes(args, target, tp, clock.now_ms()).await?;
            if journal["undoing"] == true {
                clear_deploy(target, &base, lanes).await?;
            }
            clear_state(target, &state, lanes).await?;
            // A deletion that got no answer may land late, on what is written
            // next under the same key.
            wait_settled(&settle, late_ms, "Deletions of this restore got no answer: waiting").await;
            journal["phase"] = json!("copy");
            save_journal(target, &fence, &journal).await?;
        }
        ensure!(journal["phase"] == "copy", "unknown restore phase");
        nodes(args, target, tp, clock.now_ms()).await?;
        // History first: every actor's, whole, before anything below.
        let (mut actors, mut objects) = (0, 0);
        for path in &run.actors {
            if let Some((_, actor)) = app_actor(disk_actor(path)?, &source_root)? {
                actors += 1;
                objects += array(&actor, "plan")?.len() as u64;
            }
        }
        lanes.step("copying the actors' histories", actors, objects);
        lanes.each(&run.actors, |path| {
            let (source_root, state) = (&source_root, &state);
            let (reading, settled) = (&reading, &settled);
            async move {
                let (actor, _held) = lanes.actor(path).await?;
                let Some((name, actor)) = app_actor(actor, source_root)? else { return Ok(()); };
                copy_history(reading, archive, ap, &actor, settled, &key(state, &format!("actors/{name}")), lanes).await
            }
        }).await?;
        // Then all generation floors, including actors absent from the run:
        // one object for the app (ADR 0045, section 3).
        let seeds = journal["seeds"].as_object().context("missing seeds")?;
        let mut collected = 0u64;
        for seed in seeds.values() {
            collected = collected.max(seed.as_u64().context("invalid seed")?);
        }
        // In place every seed carries its one already; into another
        // prefix it is added here. The target's own floor was read
        // as collected.
        if !args.in_place {
            collected = collected.checked_add(1).context("generation exhausted")?;
        }
        if !journal["generation_floor"].is_null() {
            let kept = journal["generation_floor"].as_u64().context("invalid generation floor in the journal")?;
            collected = collected.max(kept.checked_add(1).context("generation exhausted")?);
        }
        use wasmkeep_cluster::generation_floor::{self as gf, GenerationFloor, Markers};
        // Read again on every run, a resume included.
        let markers = if list_bounded(target, &format!("{state}leases/")).await?.is_empty() {
            Markers::None
        } else {
            Markers::Kept
        };
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(Arc::clone(target), tp);
        let root = wasmkeep_cluster::state_root::StateRoot::new("", &args.app.0, &args.app.1);
        let floor_key = gf::key(&root);
        gf::raise(&keys, &floor_key, GenerationFloor { generation: collected, markers })
            .await
            .map_err(|e| anyhow::anyhow!("{name}: {e}"))?;
        // After the floor, below which no holder starts from here on: what was
        // brought back, so that each actor counts this restore (ADR 0058). On
        // every run: a resume in clear removed it with the app's state.
        let restored = wasmkeep_cluster::restored_to::RestoredTo {
            generation: collected.saturating_sub(1),
            at_ms: clock.now_ms(),
            id: text(&journal, "nonce")?.to_owned(),
        };
        wasmkeep_cluster::restored_to::write(&keys, &wasmkeep_cluster::restored_to::key(&root), &restored)
            .await
            .map_err(|e| anyhow::anyhow!("{name}: what was restored: {e}"))?;
        // Then who has each actor: nobody, since this restore (ADR 0068). On every run too:
        // what a resume finds is what it writes, by the generations in the journal.
        let of_the_app = wasmkeep_cluster::state_root::StateRoot::new(tp, &args.app.0, &args.app.1);
        let by_record = history::standing::will_go_by_records(target, &of_the_app)
            .await
            .map_err(|why| anyhow::anyhow!("{name}: whether it goes by its ownership records: {why}"))?;
        if by_record {
            lanes.step("writing the actors' ownership records", actors, 0);
            let way_out = journal["before_restore"].as_str();
            lanes.each(&run.actors, |path| {
                let (source_root, state) = (&source_root, &state);
                async move {
                    let (actor, _held) = lanes.actor(path).await?;
                    let Some((name, actor)) = app_actor(actor, source_root)? else { return Ok(()); };
                    let path = key(state, &format!("owners/{name}"));
                    let record = restored_record(&actor, collected)?;
                    lanes.carry(0, async || same_or_create(target, &path, record.clone()).await).await
                        .with_context(|| not_its_record(&name, way_out))?;
                    lanes.did(1, 0);
                    Ok(())
                }
            }).await?;
        }
        // Then the alarm index derived from the verified committed databases.
        lanes.step("writing the actors' alarms", actors, 0);
        let nonce = text(&journal, "nonce")?;
        lanes.each(&run.actors, |path| {
            let (source_root, state, alarm_addresses) = (&source_root, &state, &alarm_addresses);
            async move {
                let (actor, _held) = lanes.actor(path).await?;
                let Some((name, actor)) = app_actor(actor, source_root)? else { return Ok(()); };
                write_alarms(&actor, alarm_addresses.get(&name), nonce, target, state, lanes).await?;
                lanes.did(1, 0);
                Ok(())
            }
        }).await?;
        // Then the files of the incarnation each restored database names,
        // and the front's, under the epoch `restored` just gave the app.
        let namespaces = blob_namespaces(&run, &source_root)?;
        let files = files::restore_app(archive, ap, app, &reading, namespaces, target, &base, &state, lanes).await?;
        if files > 0 { println!("Restored {files} files of {name}; each written after its actor's row, so a file may be newer than the rows that name it."); }
        nodes(args, target, tp, clock.now_ms()).await?;
        if choice == DeployChoice::Backup {
            // A collection of the app (`wasmkeep deploy`, `assets collect`)
            // sends no delete once the fence is there, and one it sent before
            // lands within `late` (#563): no version is written before then,
            // so none written here can be removed by it. The version rules
            // plan only while the app has a `current`, the asset pass (#576)
            // while it has anything under `_assets/`: into an app root with
            // neither (a restore into a new name), there is nothing to wait
            // for. A zero `late` says no request lands late: nothing to wait for.
            let collectable = late_ms > 0
                && (args.in_place || journal["undoing"] == true
                    || optional(target, &key(&base, "current")).await?.is_some()
                    || target.list(Some(&Key::parse(key(&base, "_assets"))?))
                        .try_next().await?.is_some());
            let bucket_now = clock.now_ms();
            let quiet_at = fence_stored
                .saturating_add(wasmkeep_cluster::restore_fence::STAMP_RESOLUTION_MS)
                .saturating_add(late_ms);
            if collectable && quiet_at > bucket_now {
                println!("Waiting {} s for deletes of a collection of the app that may still land.",
                    (quiet_at - bucket_now).div_ceil(1000));
                tokio::time::sleep(Duration::from_millis(quiet_at - bucket_now)).await;
            }
            let source_app = format!("{}/", key(sp, &format!("apps/{name}")));
            // Versions and sealed payloads, every one of them, before either
            // current pointer.
            // Filter once, including the repair pass after publication.
            let mut objects = Vec::new();
            for object in array(app, "objects")? {
                let tail = text(object, "key")?.strip_prefix(&source_app).context("app object outside app")?;
                if !args.trial || !tail.starts_with("secrets/") {
                    objects.push(object);
                }
            }
            let mut payloads = Vec::new();
            let mut pointers = Vec::new();
            for &object in &objects {
                let tail = text(object, "key")?.strip_prefix(&source_app).context("app object outside app")?;
                ensure!(tail != "deleted" && tail != "restoring" && tail != "restored"
                    && tail != "restore-lock" && tail != "recreated" && !of_certificates(tail), "invalid app metadata");
                if tail == "current" || tail == "secrets/current" { pointers.push((tail, object)); }
                else { payloads.push((tail, object)); }
            }
            lanes.step("copying the deploy", 0, objects.len() as u64);
            lanes.each(payloads, |(tail, object)| {
                let base = &base;
                async move {
                    lanes.carry(number(object, "size")?, async || {
                        let bytes = blob(archive, ap, object).await?;
                        same_or_create(target, &key(base, tail), bytes).await
                    }).await?;
                    lanes.did(0, 1);
                    Ok(())
                }
            }).await?;
            for (tail, object) in pointers {
                let bytes = blob(archive, ap, object).await?;
                if args.trial {
                    ensure!(tail == "current", "unexpected trial pointer");
                    let mut current = apps::Current::parse(&bytes).context("invalid current")?;
                    current.trial = Some(Box::new(apps::Trial {
                        run: id.clone(),
                        started_ms: number(&journal, "started_ms")?,
                    }));
                    // One conditional write makes both the deploy and its restrictions visible.
                    same_or_create(target, &key(&base, tail), current.format().into_bytes()).await?;
                } else {
                    put(target, &key(&base, tail), bytes, true).await?;
                }
            }
            // Then every object `current` now names, as every writer of
            // `current` checks (#563): one gone since is written again.
            let held = list_bounded(target, &format!("{base}/")).await?;
            for &object in &objects {
                let tail = text(object, "key")?.strip_prefix(&source_app).context("app object outside app")?;
                if tail == "current" || tail == "secrets/current" || held.contains_key(tail) { continue; }
                eprintln!("{name}: {tail} was gone after the restore wrote `current`; writing it again");
                same_or_create(target, &key(&base, tail), blob(archive, ap, object).await?).await?;
            }
            if args.trial {
                ensure!(list_bounded(target, &format!("{base}/secrets/")).await?.is_empty(), "unexpected secrets in the trial root");
            } else if !objects.iter().any(|object| object["key"] == key(&source_app, "secrets/current")) {
                let current = key(&base, "secrets/current");
                if optional(target, &current).await?.is_some() {
                    target.delete(&Key::from(current)).await?;
                }
            }
            if !args.trial && sp != tp {
                println!("Sealed secrets are bound to their prefix: run wasmkeep secrets reset for {name}.");
            } else if !args.trial {
                // It was copied as it is: what this says of it is no reason to fail here.
                match secrets_note(archive, ap, &source_app, app, &secrets).await {
                    Ok(note) => note.iter().for_each(|note| println!("{note}")),
                    Err(e) => eprintln!("Warning: which secrets key the secrets of {name} need is not known: {e:#}"),
                }
            }
        }
        nodes(args, target, tp, clock.now_ms()).await?;
        lanes.step("checking the restored actors", actors, objects);
        let keepers =
            verify_target(&run, &source_root, target, &settled.opener, &state, by_record, lanes).await?;
        // How the app stands, once all of it was read back and before a node may.
        let says = settled.finish(args.in_place, journal["before_restore"].as_str()).await?;
        // Once the fence is gone a node may write: nothing of this restore
        // may land after it, on a file or a pointer written since.
        wait_settled(&settle, late_ms, "A write of this restore got no answer: opening the app in").await;
        // Last: any failure above leaves the fence and journal for a retry.
        target.delete(&Key::from(fence.as_str())).await?;
        // `current` and `secrets/current` were written above, and the fence
        // is gone: then the marker, so nodes serve the app within a period.
        announce_done(target, tp, &args.app, settled.files_are_converted()).await;
        if args.trial {
            println!("{name} is a trial of {id}. Outbound calls, alarms and schedules are off.");
        } else {
            println!("Restored {name} from {id}; each actor at its own moment. Due alarms may fire again; no ownership or intents restored.");
        }
        for line in says { println!("{line}"); }
        for line in maps_say(&keepers) { println!("{line}"); }
        println!("Start: wasmkeep serve --app {name} --bucket {}", args.bucket);
        Ok(())
    }.await;
    // A timed-out write/delete of this command may still land. Keep the
    // exclusive lock across its deadline, including after removing the start
    // fence, so a late fence deletion cannot open the next restore. A command
    // whose every write was answered has nothing left in flight.
    wait_settled(
        &settle,
        late_ms,
        "A write of this restore got no answer: holding the restore lock",
    )
    .await;
    let unlock = target
        .put_opts(
            &Key::parse(lock)?,
            format!("unlocked {lock_nonce}").into_bytes().into(),
            PutOptions {
                mode: PutMode::Update(lock_version),
                ..Default::default()
            },
        )
        .await;
    // Nothing of the state is replaced yet, and no node serves the app.
    if journal["phase"] == "prepare" {
        result.map_err(|e| {
            anyhow::anyhow!(
                "{e:#}. The restore still holds {name}: no node serves it. Its state was not \
                 replaced; go on with the same command, or let the app go with --abort"
            )
        })?;
    } else {
        result?;
    }
    unlock?;
    Ok(())
}

pub(super) fn missing_files_warning(imports_blobs: bool, app: &Value) -> Option<&'static str> {
    (imports_blobs && app.get("files").is_none()).then_some(
        "warning: app version imports blobs but this backup run has no file manifest; files cannot be restored",
    )
}

pub(super) async fn imports_blobs(
    archive: &Store,
    ap: &str,
    app: &Value,
    source_app: &str,
    target: &Store,
    base: &str,
    choice: DeployChoice,
) -> anyhow::Result<bool> {
    use wasmkeep_server::apps::{Current, Manifest, StorageImports};
    let objects: BTreeMap<_, _> = array(app, "objects")?
        .iter()
        .map(|o| Ok((text(o, "key")?, o)))
        .collect::<anyhow::Result<_>>()?;
    let get = async |tail: &str| -> anyhow::Result<Vec<u8>> {
        if choice == DeployChoice::Keep {
            read(target, &key(base, tail), MAX).await
        } else {
            blob(
                archive,
                ap,
                objects
                    .get(key(source_app, tail).as_str())
                    .context("deploy object missing")?,
            )
            .await
        }
    };
    let current = Current::parse(&get("current").await?).context("invalid current")?;
    let manifest = Manifest::decode(&get(&format!("{}/manifest", current.version)).await?)
        .map_err(anyhow::Error::msg)?;
    // Reads components of either world, and only compiles to read imports:
    // one instance slot, as the deploy path's throwaway engine (#574).
    let runtime = wasmkeep_runtime::Runtime::new(&wasmkeep_runtime::RuntimeConfig {
        experimental_wasi_0_3: true,
        max_instances: 1,
        ..wasmkeep_runtime::RuntimeConfig::default()
    })?;
    for class in manifest
        .classes
        .keys()
        .map(String::as_str)
        .chain(manifest.front.as_ref().map(|_| "_front"))
    {
        let bytes = get(&format!("{}/{class}.wasm", current.version)).await?;
        let component = wasmtime::component::Component::new(runtime.engine(), &bytes)
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        if StorageImports::of(&runtime, &component).blobs {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a `state seal --finish` that was cut off left is waited out, and nobody has to take
    /// it away. Any other holder is refused at once.
    #[tokio::test(start_paused = true)]
    async fn an_end_that_was_cut_off_holds_no_restore_up_for_long() {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let binding = json!({"run":"r"});
        let left = json!({"binding":{"operation":"state-finish"},"holder":"0123456789abcdef"});
        json_put(&store, "lock", &left, false).await.unwrap();
        let began = tokio::time::Instant::now();
        let (_, nonce) = acquire_lock(&store, "lock", &binding).await.unwrap();
        let took = began.elapsed().as_secs();
        assert!((60..90).contains(&took), "{took}");
        let now = optional(&store, "lock").await.unwrap().unwrap();
        assert!(String::from_utf8(now).unwrap().contains(&nonce));
        assert!(acquire_lock(&store, "lock", &binding).await.is_err());
        assert_eq!(began.elapsed().as_secs(), took);
    }

    /// The time since the lock was read is told by a clock that counts the machine's sleep,
    /// which `Instant` does not: by that one the bucket's dates would run ahead of "now".
    #[tokio::test(start_paused = true)]
    async fn the_buckets_clock_goes_on_while_the_machine_sleeps() {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        acquire_lock(&store, "lock", &json!({})).await.unwrap();
        let clock = BucketClock::of(&store, "lock").await.unwrap();
        // The test's `Instant` alone.
        tokio::time::advance(Duration::from_secs(3_600)).await;
        let ahead = clock.now_ms() - stored_ms(&store, "lock").await.unwrap();
        assert!(ahead < 60_000, "{ahead}");
    }

    #[tokio::test]
    async fn restore_late_unlock_cannot_release_the_next_holder() {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let binding = json!({"run":"same-run"});
        let (old_version, old_nonce) = acquire_lock(&store, "lock", &binding).await.unwrap();
        let unlock = format!("unlocked {old_nonce}").into_bytes();
        store
            .put_opts(
                &Key::from("lock"),
                unlock.clone().into(),
                PutOptions {
                    mode: PutMode::Update(old_version.clone()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let (_, new_nonce) = acquire_lock(&store, "lock", &binding).await.unwrap();
        assert_ne!(new_nonce, old_nonce);
        assert!(
            store
                .put_opts(
                    &Key::from("lock"),
                    unlock.into(),
                    PutOptions {
                        mode: PutMode::Update(old_version),
                        ..Default::default()
                    }
                )
                .await
                .is_err()
        );
        assert!(acquire_lock(&store, "lock", &binding).await.is_err());
    }

    #[tokio::test]
    async fn restore_late_journal_write_cannot_regress_phase() {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        json_put(&store, "restoring", &json!({"phase":"prepare"}), false)
            .await
            .unwrap();
        let current = store.get(&Key::from("restoring")).await.unwrap();
        let pending = object_store::UpdateVersion {
            e_tag: current.meta.e_tag,
            version: current.meta.version,
        };
        save_journal(&store, "restoring", &json!({"phase":"copy"}))
            .await
            .unwrap();
        assert!(
            store
                .put_opts(
                    &Key::from("restoring"),
                    b"clear".to_vec().into(),
                    PutOptions {
                        mode: PutMode::Update(pending),
                        ..Default::default()
                    }
                )
                .await
                .is_err()
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&read(&store, "restoring", META_MAX).await.unwrap())
                .unwrap()["phase"],
            "copy"
        );
    }
}

#[cfg(test)]
mod map_tests {
    use super::*;

    /// A map is named by the actor that has a row in the keeper's table, and nothing
    /// else is: not one of its shards, nor an actor that is only called like one.
    #[test]
    fn a_restored_map_is_known_by_its_keepers_table() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.db");
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute_batch("CREATE TABLE wasmkeep_shard_meta (id INTEGER); INSERT INTO wasmkeep_shard_meta VALUES (1)").unwrap();
        assert!(!keeps_a_map(&path).unwrap());
        db.execute_batch("CREATE TABLE wasmkeep_shard_keeper (id INTEGER)")
            .unwrap();
        assert!(!keeps_a_map(&path).unwrap(), "never set up");
        db.execute_batch("INSERT INTO wasmkeep_shard_keeper VALUES (1)")
            .unwrap();
        assert!(keeps_a_map(&path).unwrap());

        // What cannot be read is named, and the restore goes on.
        std::fs::write(dir.path().join("no.db"), b"no database").unwrap();
        assert!(keeps_a_map(&dir.path().join("no.db")).is_err());
        let unread = Keepers {
            unread: ["kv/odd".to_owned()].into(),
            ..Keepers::default()
        };
        let says = maps_say(&unread);
        assert!(says.len() == 1 && says[0].contains("kv/odd"), "{says:?}");

        assert_eq!(maps_say(&Keepers::default()), [""; 0]);
        let segment = |name| wasmkeep_storage::encode_segment(name);
        let two = [segment("users"), segment("Lang/ß")]
            .map(|name| Key::from(format!("kv/{name}")).to_string());
        let says = maps_say(&Keepers {
            found: two.into_iter().map(|name| (name, Some(3))).collect(),
            ..Keepers::default()
        });
        assert_eq!(says.len(), 4, "{says:?}");
        for name in ["kv/users", "kv/Lang/ß"] {
            let line = format!("  {name}, highest shard number 3");
            assert!(says.contains(&line), "{says:?}");
        }
        let actors = [
            "kv/users",
            "kv/users.0",
            "kv/users.10",
            "kv/users.9",
            "kv/users.011",
            "kv/users2.77",
        ];
        let actors = actors.map(str::to_owned).into();
        assert_eq!(highest_shard(&actors, "kv/users"), Some(10));
        assert_eq!(highest_shard(&actors, "kv/orders"), None);
    }
}
