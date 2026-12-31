//! Destination-only retention. Permanent markers close the create/prune ABA
//! window; a separate CAS lock prevents overlapping deletion passes.
use super::*;
use object_store::ObjectStoreExt;

const DAY_MS: u128 = 24 * 60 * 60 * 1000;

/// Completed markers stay forever: a create spanning an entire prune must
/// still observe that the archive changed, even after the pruner exited.
pub(super) async fn markers(store: &Store, prefix: &str) -> anyhow::Result<BTreeSet<String>> {
    let markers = list_bounded(store, &format!("{}/", key(prefix, "prunes"))).await?;
    for id in markers.keys() {
        safe_id(id)?;
        ensure!(
            optional(store, &key(prefix, &format!("prune-done/{id}")))
                .await?
                .as_deref()
                == Some(id.as_bytes()),
            "destination has active prune markers; retry after prune recovery"
        );
    }
    Ok(markers.into_keys().collect())
}

/// Pins are deliberately permanent, including after an interrupted restore.
/// This handshake happens before reading the run or changing the target.
/// A racing prune either lists this pin or makes the handshake fail.
pub(super) async fn pin(store: &Store, prefix: &str, id: &str) -> anyhow::Result<()> {
    safe_id(id)?;
    let before = markers(store, prefix).await?;
    let path = key(prefix, &format!("restoring/{id}"));
    match optional(store, &path).await? {
        Some(bytes) => ensure!(bytes == id.as_bytes(), "invalid restore pin"),
        None => restore::same_or_create(store, &path, id.as_bytes().to_vec()).await?,
    }
    ensure!(
        before == markers(store, prefix).await?,
        "prune raced restore pin; retry"
    );
    Ok(())
}

pub(super) async fn execute(
    store: &Store,
    prefix: &str,
    keep: usize,
    now: u128,
) -> anyhow::Result<()> {
    prune(store, prefix, Keep::Runs(keep), now).await
}

enum Keep<'a> {
    Runs(usize),
    Days { days: u32, verified: &'a str },
}

pub(super) async fn scheduled(
    store: &Store,
    prefix: &str,
    days: u32,
    verified: &str,
) -> anyhow::Result<()> {
    prune(store, prefix, Keep::Days { days, verified }, now_ms()?).await
}

/// Whether an object under a run has the name of one that a backup, or its verification, writes
/// there. That a backup wrote it is for [`wrote`] to say.
fn of_a_run(tail: &str) -> bool {
    // As `{:08}` writes one.
    let numbered = |n: &str| n.len() >= 8 && n.bytes().all(|c| c.is_ascii_digit());
    match *tail.split('/').collect::<Vec<_>>() {
        ["started" | "complete" | "root" | "verified"] => true,
        ["actors", n] => numbered(n),
        ["app", _, _] => true,
        ["files", _, _, n] => numbered(n),
        _ => false,
    }
}

/// Whether a backup began run `id`: its `started`, or its `complete`, names it, as every version
/// writes them. `started` is the first object of a run, and the last that a prune removes.
async fn wrote(
    store: &Store,
    runs: &BTreeMap<String, ObjectMeta>,
    id: &str,
) -> anyhow::Result<bool> {
    for of in ["started", "complete"] {
        if let Some(meta) = runs.get(&format!("{id}/{of}")) {
            let bytes = read(store, meta.location.as_ref(), META_MAX).await?;
            if serde_json::from_slice::<Value>(&bytes).is_ok_and(|of| of["run"] == id) {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// The objects under `runs/` and `data/`. Refused if one is there that no archive holds: a prefix
/// may be the parent of others, and what lies there is somebody's own.
async fn listed(store: &Store, prefix: &str) -> anyhow::Result<[BTreeMap<String, ObjectMeta>; 2]> {
    let runs = list_bounded(store, &format!("{}/", key(prefix, "runs"))).await?;
    let data = list_bounded(store, &format!("{}/", key(prefix, "data"))).await?;
    let of_run = |path: &String| {
        path.split_once('/')
            .is_some_and(|(id, tail)| safe_id(id).is_ok() && of_a_run(tail))
    };
    let other = runs.iter().find(|(path, _)| !of_run(path));
    let other = other.or_else(|| data.iter().find(|(path, _)| !is_digest(path)));
    if let Some((_, meta)) = other {
        bail!(
            "{} is not of a backup archive: is --from the prefix that `backup create --to` was \
             given? Nothing was removed",
            meta.location
        );
    }
    Ok([runs, data])
}

/// Refuses a prefix that is no archive, before the first write: `latest`, or the start of a run,
/// tells one. Anybody may have a folder that is called `data`.
async fn is_archive(store: &Store, prefix: &str) -> anyhow::Result<()> {
    ensure!(
        holds_a_run(store, prefix).await?,
        "no backup archive here ({}): it has no `latest` and no run. Is --from the prefix that \
         `backup create --to` was given? Nothing was removed",
        if prefix.is_empty() {
            "the bucket's root"
        } else {
            prefix
        }
    );
    listed(store, prefix).await.map(drop)
}

async fn holds_a_run(store: &Store, prefix: &str) -> anyhow::Result<bool> {
    if latest(store, prefix).await?.is_some() {
        return Ok(true);
    }
    let runs = list_bounded(store, &format!("{}/", key(prefix, "runs"))).await?;
    for path in runs.keys() {
        if let Some(id) = path.strip_suffix("/started")
            && wrote(store, &runs, id).await?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn prune(store: &Store, prefix: &str, keep: Keep<'_>, now: u128) -> anyhow::Result<()> {
    is_archive(store, prefix).await?;
    let lock = key(prefix, "prune-lock");
    let (version, nonce) = restore::acquire_lock(store, &lock, &json!({"operation":"prune"}))
        .await
        .context(
            "prune locked: stop the old pruner and wait 40 seconds before clearing only prune-lock",
        )?;
    let result: anyhow::Result<()> = async {
        // Publish before listing any runs/pins. An unsuccessful pass also leaves
        // its marker: creates that overlap it must refuse publication.
        json_put(
            store,
            &key(prefix, &format!("prunes/{nonce}")),
            &json!({"started_ms":now}),
            false,
        )
        .await?;
        // Compare bucket timestamps with the bucket clock. A runner whose
        // clock jumped ahead must not age out recent runs.
        let now = match keep {
            Keep::Runs(_) => now,
            Keep::Days { .. } => {
                let marker = Key::parse(key(prefix, &format!("prunes/{nonce}")))?;
                u128::try_from(store.head(&marker).await?.last_modified.timestamp_millis())?
            }
        };
        collect(store, prefix, keep, now).await?;
        Ok(())
    }
    .await;
    // Drain potentially late deletes before allowing another pass or a create.
    #[cfg(not(test))]
    tokio::time::sleep(wasmkeep_server::apps::LATE_WRITES).await;
    // After draining I/O even a refused/failed pass is safe to close. Permanent
    // markers still make every overlapping create fail its final comparison.
    let finish: anyhow::Result<()> = async {
        // A retry recomputes reachability, never replays a stale deletion plan.
        // Complete all prior interrupted markers while still holding the lock.
        for id in list_bounded(store, &format!("{}/", key(prefix, "prunes")))
            .await?
            .keys()
        {
            safe_id(id)?;
            restore::same_or_create(
                store,
                &key(prefix, &format!("prune-done/{id}")),
                id.as_bytes().to_vec(),
            )
            .await?;
        }
        Ok(())
    }
    .await;
    let unlock = store
        .put_opts(
            &Key::parse(lock)?,
            format!("unlocked {nonce}").into_bytes().into(),
            PutOptions {
                mode: PutMode::Update(version),
                ..Default::default()
            },
        )
        .await;
    result?;
    unlock?;
    finish?;
    Ok(())
}

pub(super) async fn pins(store: &Store, prefix: &str) -> anyhow::Result<BTreeSet<String>> {
    let mut protected = BTreeSet::new();
    for family in ["before-restore", "restoring"] {
        for meta in list_bounded(store, &format!("{}/", key(prefix, family)))
            .await?
            .values()
        {
            let bytes = read(store, meta.location.as_ref(), META_MAX).await?;
            let id = std::str::from_utf8(&bytes)?.trim();
            safe_id(id)?;
            protected.insert(id.to_owned());
        }
    }
    Ok(protected)
}

/// Whether run `id` is the undo run of a restore: a restore names it so, and a run of format 4
/// says it too.
pub(super) async fn is_undo(store: &Store, prefix: &str, id: &str) -> anyhow::Result<bool> {
    safe_id(id)?;
    let complete = optional(store, &key(prefix, &format!("runs/{id}/complete"))).await?;
    let says = |bytes: Vec<u8>| {
        serde_json::from_slice::<Value>(&bytes).is_ok_and(|run| run[standing::UNDO] == true)
    };
    if complete.is_some_and(says) {
        return Ok(true);
    }
    let labels = format!("{}/", key(prefix, "before-restore"));
    for meta in list_bounded(store, &labels).await?.values() {
        let named = read(store, meta.location.as_ref(), META_MAX).await?;
        if named.trim_ascii() == id.as_bytes() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The newest `n` of the complete runs, and the newest `n` of those in which no actor failed: a
/// run with failed ones is no backup that a restore takes.
async fn newest(
    store: &Store,
    root: &str,
    complete: &BTreeSet<String>,
    n: usize,
) -> anyhow::Result<BTreeSet<String>> {
    let mut kept: BTreeSet<_> = complete.iter().rev().take(n).cloned().collect();
    let mut whole = 0;
    for id in complete.iter().rev() {
        if whole == n {
            break;
        }
        let bytes = read(store, &key(root, &format!("{id}/complete")), META_MAX).await?;
        let run = serde_json::from_slice::<Value>(&bytes).unwrap_or_default();
        if run["failed"].as_array().is_some_and(Vec::is_empty) {
            whole += 1;
            kept.insert(id.clone());
        }
    }
    Ok(kept)
}

async fn collect(store: &Store, prefix: &str, keep: Keep<'_>, now: u128) -> anyhow::Result<()> {
    let root = format!("{}/", key(prefix, "runs"));
    let listed = list_bounded(store, &root).await?;
    let mut runs = BTreeSet::new();
    let mut complete = BTreeSet::new();
    let mut protected = BTreeSet::new();
    if let Some(id) = latest(store, prefix).await? {
        protected.insert(id);
    }
    protected.extend(pins(store, prefix).await?);
    let mut others = BTreeSet::new();
    for path in listed.keys() {
        let (id, _) = path.split_once('/').context("invalid run key")?;
        safe_id(id)?;
        if runs.contains(id) || others.contains(id) {
            continue;
        }
        let of = if wrote(store, &listed, id).await? {
            &mut runs
        } else {
            &mut others
        };
        of.insert(id.to_owned());
    }
    // Before anything is counted: a folder that is somebody's own is no run to keep or to wait for.
    for id in &others {
        println!(
            "{root}{id}/ is left alone: no `started` or `complete` in it says that a backup wrote it"
        );
    }
    for (path, meta) in &listed {
        let (id, tail) = path.split_once('/').context("invalid run key")?;
        if others.contains(id) {
            continue;
        }
        if tail == "complete" {
            complete.insert(id.to_owned());
        }
        if tail == "started" {
            let stamp = u128::try_from(meta.last_modified.timestamp_millis())
                .context("invalid started time")?;
            if now.saturating_sub(stamp) <= DAY_MS {
                ensure!(
                    listed.contains_key(&format!("{id}/complete")),
                    "backup create in progress: {id}"
                );
                protected.insert(id.to_owned());
            }
        }
    }
    match keep {
        Keep::Runs(n) => protected.extend(newest(store, &root, &complete, n).await?),
        Keep::Days { days, verified } => {
            ensure!(complete.contains(verified), "verified run is missing");
            protected.insert(verified.to_owned());
            for id in &runs {
                let started = listed
                    .get(&format!("{id}/started"))
                    .context("missing run start")?;
                let stamp = u128::try_from(started.last_modified.timestamp_millis())?;
                if now.saturating_sub(stamp) <= u128::from(days) * DAY_MS || !complete.contains(id)
                {
                    protected.insert(id.clone());
                } else if !protected.contains(id) {
                    // Only manual prune may remove a partial run.
                    let run = load(store, prefix, id).await?;
                    if !array(&run.complete, "failed")?.is_empty() {
                        protected.insert(id.clone());
                    }
                }
            }
        }
    }
    // A missing protected run may be a failed pin handshake. Its remaining
    // fragments are retained conservatively; it is never made restorable.
    let mut hashes = BTreeSet::new();
    let mut used = 0;
    for id in complete.intersection(&protected) {
        let run = load(store, prefix, id).await?;
        for path in &run.actors {
            let actor = disk_actor(path)?;
            if let Some(objects) = actor["objects"].as_object() {
                for object in objects.values() {
                    retain(&mut hashes, &mut used, object)?;
                }
            } else {
                ensure!(actor["status"] == "failed", "missing actor objects");
            }
        }
        for app in &run.apps {
            for object in array(app, "objects")? {
                retain(&mut hashes, &mut used, object)?;
            }
            for entry in files::entries(store, prefix, app).await? {
                retain(&mut hashes, &mut used, &entry)?;
            }
        }
    }
    // Finish every read/validation before deleting anything. Data listing is
    // bounded too; never partially collect after a truncated listing. Whatever
    // is not of an archive may have come since the first look.
    let [_, data] = self::listed(store, prefix).await?;
    for id in runs.difference(&protected) {
        for tail in ["complete", "verified"] {
            remove(store, &key(&root, &format!("{id}/{tail}"))).await?;
        }
        let start = format!("{id}/");
        for path in listed.keys().filter(|p| {
            p.starts_with(&start)
                && !p.ends_with("/started")
                && !p.ends_with("/complete")
                && !p.ends_with("/verified")
        }) {
            remove(store, &key(&root, path)).await?;
        }
        remove(store, &key(&root, &format!("{id}/started"))).await?;
    }
    for (hash, meta) in data {
        let stamp =
            u128::try_from(meta.last_modified.timestamp_millis()).context("invalid data time")?;
        if !hashes.contains(&hash) && now.saturating_sub(stamp) > DAY_MS {
            remove(store, meta.location.as_ref()).await?;
        }
    }
    Ok(())
}

/// As [`digest`] writes one.
fn is_digest(name: &str) -> bool {
    name.len() == 64 && name.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
}

fn retain(hashes: &mut BTreeSet<String>, used: &mut u64, object: &Value) -> anyhow::Result<()> {
    let hash = text(object, "sha256")?;
    ensure!(is_digest(hash), "invalid content hash");
    if hashes.insert(hash.to_owned()) {
        charge(used, 128, INDEX_MAX, "prune references")?;
    }
    Ok(())
}

async fn remove(store: &Store, path: &str) -> anyhow::Result<()> {
    match store.delete(&Key::parse(path)?).await {
        Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
        Err(e) => Err(e.into()),
    }
}
