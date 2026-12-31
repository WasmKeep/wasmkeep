//! Inventory by address. No replay to disk, pin, probe or actor call.
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use futures_util::TryStreamExt;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt, path::Path as Key};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::Arc,
};
use wasmkeep_cluster::{
    alarm_index, control, expiry, membership,
    node_lease::OwnerRecord,
    object_store::ObjectStoreBucket,
    removal,
    replication::{self, Listing},
    state_root::{Family, StateRoot},
};
use wasmkeep_runtime::ActorAddress;
use wasmkeep_server::{
    blobs, file_inventory,
    history::{self, standing},
};
use wasmkeep_storage::{ActorFiles, Storage, StorageConfig, encode_segment, files, ltx, readonly};

type Store = Arc<dyn ObjectStore>;

#[derive(Debug, clap::Args)]
pub struct Args {
    /// Actor address, including any later use of the name.
    #[arg(value_name = "CLASS/NAME")]
    pub actor: String,
    /// App that owns the actor.
    #[arg(long, value_parser = crate::parse_app, value_name = "TENANT/APP")]
    pub app: (String, String),
    /// Live bucket, read with LIST, HEAD and GET.
    #[arg(long)]
    bucket: String,
    /// Online backup archive, as for actor restore.
    #[arg(
        long = "from",
        visible_alias = "archive",
        value_name = "s3://BUCKET/PREFIX"
    )]
    archive: Option<String>,
    /// Parquet output and the state directory it names.
    #[arg(long = "out", visible_alias = "feed", value_name = "DIR")]
    feed: Option<PathBuf>,
    /// Local data directory, to check on each node.
    #[arg(long, value_name = "DIR")]
    data_dir: Option<PathBuf>,
    /// Print JSON for scripts.
    #[arg(long)]
    json: bool,
}

const SCOPE: &str = "in all that was looked at";
const OUTSIDE: &str = "Not checked: bucket versions, unfinished multipart uploads, incomplete or unreferenced backup data, logs, traces, exports and other machines.";
const DISK: &str = "Run with --data-dir on each node, including retired nodes.";

#[derive(Default, Debug)]
pub(crate) struct Found {
    count: u64,
    bytes: u64,
    oldest: Option<i64>,
    newest: Option<i64>,
    by: Option<i64>,
    pub(crate) detail: Value,
    pub(crate) note: String,
    unknown: bool,
}
fn date(ms: Option<i64>) -> String {
    ms.and_then(DateTime::<Utc>::from_timestamp_millis)
        .map_or_else(|| "unknown".into(), |t| t.to_rfc3339())
}
fn label(verdict: &str, by: Option<i64>) -> String {
    match by {
        Some(t) => format!("expected gone by {}", date(Some(t))),
        None => verdict.replace('_', " "),
    }
}
impl Found {
    pub(crate) fn unknown(why: &str) -> Self {
        Self {
            unknown: true,
            note: why.into(),
            ..Self::default()
        }
    }
    pub(crate) fn add(&mut self, bytes: u64, ms: i64) {
        self.count += 1;
        self.bytes += bytes;
        self.oldest = Some(self.oldest.map_or(ms, |t| t.min(ms)));
        self.newest = self.newest.max(Some(ms));
    }
    pub(crate) fn object(&mut self, m: &ObjectMeta) {
        self.add(m.size, m.last_modified.timestamp_millis());
    }
    pub(crate) fn file(&mut self, path: &Path) -> Result<()> {
        let m = match fs::symlink_metadata(path) {
            // A node that runs removed it since it was listed.
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
            m => m?,
        };
        ensure!(m.is_file(), "expected a regular file at {}", path.display());
        self.add(
            m.len(),
            DateTime::<Utc>::from(m.modified()?).timestamp_millis(),
        );
        Ok(())
    }
    fn verdict(&self) -> &'static str {
        if self.unknown {
            "not_known"
        } else if self.count == 0 {
            "gone"
        } else if self.by.is_some() {
            "expected_gone_by"
        } else {
            "there"
        }
    }

    fn json(&self) -> Value {
        json!({
            "verdict": self.verdict(), "count": (!self.unknown).then_some(self.count),
            "bytes": (!self.unknown).then_some(self.bytes), "oldest_ms": self.oldest,
            "newest_ms": self.newest, "expected_gone_by_ms": self.by,
            "note": self.note, "detail": self.detail
        })
    }
}

#[derive(Default, Debug)]
pub struct Report {
    app: String,
    actor: String,
    kinds: BTreeMap<&'static str, Found>,
    nodes: Vec<String>,
    failed: bool,
}
impl Report {
    fn record(&mut self, kind: &'static str, result: Result<Found>, action: &str) {
        let found = result.unwrap_or_else(|e| {
            self.failed = true;
            Found::unknown(&format!("{e:#}. {action}"))
        });
        self.kinds.insert(kind, found);
    }
    fn overall(&self) -> (&str, Option<i64>) {
        self.kinds
            .values()
            .max_by_key(|f| (f.verdict() == "there", f.unknown, f.by))
            .map_or(("not_known", None), |f| (f.verdict(), f.by))
    }
    fn remaining(&self) -> Vec<&str> {
        self.kinds
            .iter()
            .filter_map(|(k, f)| (f.verdict() != "gone").then_some(*k))
            .collect()
    }
    pub fn json(&self) -> Value {
        let (overall, by) = self.overall();
        let kinds: BTreeMap<_, _> = self.kinds.iter().map(|(k, f)| (k, f.json())).collect();
        json!({
            "actor": self.actor, "app": self.app, "kinds": kinds, "overall": overall,
            "expected_gone_by_ms": by, "scope": SCOPE, "remaining": self.remaining(),
            "nodes": self.nodes, "disk": DISK, "outside": OUTSIDE, "failed": self.failed
        })
    }
    fn print(&self) {
        for (kind, f) in &self.kinds {
            print!("{}: {}", kind.replace('_', " "), label(f.verdict(), f.by));
            if f.count > 0 {
                print!(
                    " ({} items, {} bytes, newest {}, oldest {})",
                    f.count,
                    f.bytes,
                    date(f.newest),
                    date(f.oldest)
                );
            }
            println!(" {}", f.note);
        }
        let (overall, by) = self.overall();
        let remaining = self.remaining();
        println!(
            "{DISK} Known nodes: {:?}\nOverall: {} {}\n{OUTSIDE}",
            self.nodes,
            label(overall, by),
            if overall == "gone" {
                SCOPE.into()
            } else {
                remaining.join(", ")
            }
        );
    }
}

impl Args {
    pub async fn run(&self, actor: ActorAddress) -> Result<()> {
        ensure!(
            wasmkeep_runtime::is_identifier(&self.app.1),
            "invalid app name"
        );
        let (store, prefix) = crate::open_bucket_unchecked(&self.bucket)?;
        let root = StateRoot::new(&prefix, &self.app.0, &self.app.1);
        let archive = self
            .archive
            .as_deref()
            .map(crate::backup::open_actor_archive)
            .transpose()?;
        let report = inspect(
            &store,
            &root,
            &actor,
            archive.as_ref().map(|a| (&a.store, a.prefix.as_str())),
            self.feed.as_deref().map(|out| (self.bucket.as_str(), out)),
            self.data_dir.as_deref(),
        )
        .await;
        if self.json {
            println!("{:#}", report.json());
        } else {
            println!("{} of {}", report.actor, report.app);
            report.print();
        }
        ensure!(!report.failed, "some reads failed");
        Ok(())
    }
}

/// Read the same stores as the command, including in a cluster test. `feed`: the live
/// bucket's URL and the output of a feed of it.
pub async fn inspect(
    store: &Store,
    root: &StateRoot,
    actor: &ActorAddress,
    archive: Option<(&Store, &str)>,
    feed: Option<(&str, &Path)>,
    data: Option<&Path>,
) -> Report {
    let mut report = Report {
        app: format!("{}/{}", root.tenant(), root.app()),
        actor: format!("{}/{}", actor.class(), actor.name()),
        ..Report::default()
    };
    let retry = "Check bucket read access and retry.";
    let keys = ObjectStoreBucket::new(store.clone(), root.prefix());
    match membership::all_heartbeats(&keys).await {
        Ok(nodes) => report.nodes = nodes.into_iter().map(|n| n.id).collect(),
        Err(e) => report.record("node_list", Err(anyhow::anyhow!("{e}")), retry),
    }
    let (class, name) = (actor.class(), actor.name());
    let tail = history::actor_tail(class, name);
    let owner = standing::owner_of(root, &tail);
    for (kind, key) in [
        ("ownership", owner.clone()),
        (
            "old_lease",
            Key::from(root.bucket_key(Family::Leases, &tail)),
        ),
    ] {
        report.record(kind, one(store, &key).await, retry);
    }
    let folder = root.whole(&wasmkeep_server::history_folder(root, class, name));
    let gate = standing::Gate::of(store, root).await;
    // Whether the newest of the history is a delete, nothing stored after it.
    let mut emptied = false;
    let looked = standing::look(store, &owner, &gate, || {
        history::list_objects(store, &folder)
    })
    .await;
    match looked {
        Ok(look) => {
            let mut f = Found::default();
            let list = Listing::from_keys(look.listed().map(|(key, _)| key.as_str()));
            for (_, m) in look.listed() {
                f.object(m);
            }
            let (segments, snapshots) = (list.segments.len(), list.snapshots.len());
            let other = f.count as usize - segments - snapshots;
            f.detail = json!({"segments":segments,"snapshots":snapshots,"other":other});
            f.note = format!(
                "{segments} segments, {snapshots} snapshots, {other} other. Includes abandoned branches."
            );
            let marker = history_details(store, root, actor, &look, &mut f).await;
            emptied = marker
                .as_ref()
                .is_ok_and(|m| m.detail["at_head"] == json!(true));
            report.record("history", Ok(f), retry);
            report.record("delete_marker", marker, "Check actor history --deep.");
        }
        Err(e) => {
            report.record("history", Err(e.into()), retry);
            report.record(
                "delete_marker",
                Ok(Found::unknown("Retry the history listing.")),
                retry,
            );
        }
    }
    let ended = root.whole(&removal::ended_actor(root, class, &encode_segment(name)));
    report.record(
        "ended_index",
        ended_index(store, &Key::from(ended), &owner, emptied).await,
        retry,
    );
    for (kind, family, ttl) in [
        ("deletes", Family::Deletes, control::DELETE_TTL_MS),
        ("restores", Family::Restores, control::RESTORE_TTL_MS),
        ("moves", Family::Moves, control::MOVE_TTL_MS),
    ] {
        let rel = control::request_folder(root, family, class, name);
        report.record(kind, requests(store, root, &rel, ttl).await, retry);
    }
    let alarms = Key::from(root.bucket_base(Family::Alarms));
    report.record(
        "alarms",
        under(store, &alarms, |key| {
            alarm_index::parse_listed(key).is_some_and(|a| a.class == class && a.name == name)
        })
        .await,
        retry,
    );
    let files = blobs::actor_folder(class, name);
    let sweep = blobs::sweep_folder(&root.whole(&root.bucket()));
    report.record(
        "file_sweeps",
        under(store, &Key::from(format!("{sweep}{files}")), |_| true).await,
        retry,
    );
    report.record("files", attachments(store, root, &files).await, retry);
    report.record(
        "changes",
        crate::changes::copies(store, root, actor).await,
        "Check app changes.",
    );
    report.record(
        "archive",
        match archive {
            Some((s, p)) => crate::backup::copies(s, p, root.app(), actor).await,
            None => Ok(Found::unknown("Give --from ARCHIVE.")),
        },
        "Check --from and archive read access.",
    );
    report.record(
        "feed",
        match feed {
            Some((bucket, dir)) => crate::feed::copies(dir, bucket, root, actor),
            None => Ok(Found::unknown("Give --out DIR.")),
        },
        "Check the feed output and state paths and retry between polls.",
    );
    for kind in ["disk", "witness"] {
        report.record(
            kind,
            match data {
                None => Ok(Found::unknown("Give --data-dir DIR.")),
                Some(dir) => local(dir, root, actor, kind == "witness"),
            },
            "Check --data-dir and file permissions.",
        );
    }
    report
}

/// The entries of the actor's ends, and whether the last is still true. One stays for a
/// while when the actor is used again; what its record at `owner` says is read after them.
/// A newer hold alone is no use: a node takes a deleted actor again to clear late files. So
/// where the newest of the history is the delete (`emptied`), that is what is told.
async fn ended_index(store: &Store, folder: &Key, owner: &Key, emptied: bool) -> Result<Found> {
    let mut last = None;
    let mut f = under(store, folder, |generation| {
        let entry = format!("-/{generation}");
        let entry = removal::parse_entry(&entry);
        last = last.max(entry.map(|(_, generation)| generation));
        true
    })
    .await?;
    if f.count == 0 {
        return Ok(f);
    }
    // `None`: the bucket does not say.
    let used_since = match store.get(owner).await {
        // Removed once it had ended, and nobody began again.
        Err(object_store::Error::NotFound { .. }) => Some(false),
        Err(e) => return Err(e.into()),
        Ok(record) => {
            let body = record.bytes().await?;
            let record = OwnerRecord::decode(&body);
            match (record, last) {
                _ if removal::Mark::decode(&body).is_some() => Some(false),
                (Some(r), Some(last)) if r.holder.is_some() || r.generation > last => Some(true),
                (Some(r), Some(last)) if r.generation == last => Some(false),
                _ => None,
            }
        }
    };
    f.note = match used_since {
        Some(false) => {
            "Deleted, or nothing was ever stored. By default a node removes what is left in the \
             live bucket a day after the last write."
        }
        Some(true) if emptied => {
            "Deleted. A node has held the actor since, as it does to clear late files; when its \
             history was read, nothing was stored after the delete. By default a node removes \
             what is left in the live bucket a day after the last write."
        }
        Some(true) => {
            "An entry of an earlier end is still there: the actor has been used since. Look at \
             its history and its files."
        }
        None => {
            "The actor ended once. Whether it has been used since is not known: its ownership \
             record does not say."
        }
    }
    .into();
    Ok(f)
}

async fn one(store: &Store, key: &Key) -> Result<Found> {
    let mut f = Found::default();
    match store.head(key).await {
        Ok(m) => f.object(&m),
        Err(object_store::Error::NotFound { .. }) => (),
        Err(e) => return Err(e.into()),
    }
    Ok(f)
}

async fn under(
    store: &Store,
    folder: &Key,
    mut include: impl FnMut(&str) -> bool,
) -> Result<Found> {
    let mut listed = store.list(Some(folder));
    let mut f = Found::default();
    let prefix = format!("{folder}/");
    while let Some(m) = listed.try_next().await? {
        if include(
            m.location
                .as_ref()
                .strip_prefix(&prefix)
                .context("outside folder")?,
        ) {
            f.object(&m);
        }
    }
    Ok(f)
}
async fn attachments(store: &Store, root: &StateRoot, folder: &str) -> Result<Found> {
    let epochs = history::list_with_delimiter(store, &file_inventory::folder(root)).await?;
    let mut f = Found::default();
    for epoch in epochs.common_prefixes {
        let key = Key::parse(format!("{epoch}/{folder}"))?;
        let mut listed = store.list(Some(&key));
        while let Some(m) = listed.try_next().await? {
            f.object(&m);
        }
    }
    Ok(f)
}

async fn requests(store: &Store, root: &StateRoot, rel: &str, ttl: u64) -> Result<Found> {
    let mut recognized = true;
    let mut staged = 0;
    let mut f = under(store, &Key::from(root.whole(rel)), |tail| {
        let key = format!("{rel}/{tail}");
        let (_, expired) = control::parse(&[(key.clone(), 0)], ttl + 1);
        recognized &= expired.contains(&key);
        if tail.ends_with(".ltx") {
            staged += 1;
        }
        true
    })
    .await?;
    if recognized && let Some(t) = f.newest {
        f.by = Some(t + ttl as i64 + 1);
        f.note = "App nodes remove expired requests, stages and outcomes on control passes.".into();
    }
    f.detail = json!({"staged":staged});
    if staged > 0 {
        f.note += &format!(" {staged} staged databases.");
    }
    Ok(f)
}

// Only read a small snapshot. A reset and an idle compaction look alike in a listing.
async fn history_details(
    store: &Store,
    root: &StateRoot,
    actor: &ActorAddress,
    look: &standing::Looked,
    retained: &mut Found,
) -> Result<Found> {
    let mut f = Found::default();
    if look.listed().next().is_none() {
        return Ok(f);
    }
    let listing = Listing::from_keys(look.objects.keys().map(String::as_str));
    let plan = replication::plan_restore(&listing)?;
    if let Some(&first) = history::ancestry(&listing, plan.head()).first()
        && first.txid == 1
        && let Ok((key, _)) = history::stamp_key(&listing, first)
        && let Some(m) = look.objects.get(&key)
    {
        let since = m.last_modified.timestamp_millis();
        retained.note += &format!(" First write reached the bucket at {}.", date(Some(since)));
        retained.detail["first_write_ms"] = json!(since);
    }
    let deep = "Run actor history --deep to check the head.";
    let Some(id) = plan.snapshot else {
        return Ok(Found::unknown(deep));
    };
    let key = replication::snapshot_key(id);
    let meta = look.objects.get(&key).context("missing snapshot")?;
    const CAP: u64 = 1 << 20;
    if meta.size > CAP {
        return Ok(Found::unknown(
            "Snapshot over 1 MiB. Run actor history --deep.",
        ));
    }
    let opener = history::Opener::new(store, root, vec![]);
    let bytes = match history::read_object(
        store,
        &opener,
        (actor.class(), &encode_segment(actor.name()), &key),
        meta,
        CAP,
    )
    .await
    {
        Err(history::Error::NeedsKey { .. }) => {
            return Ok(Found::unknown(
                "Encrypted. Run actor history --deep with --secrets-key.",
            ));
        }
        result => result?,
    };
    let h = history::checked_header(&bytes, id, true)?;
    if u64::from(h.page_size) * u64::from(h.commit) > CAP {
        return Ok(Found::unknown(
            "Snapshot over 1 MiB. Run actor history --deep.",
        ));
    }
    let image = ltx::decode(&bytes)?
        .pages
        .into_iter()
        .flat_map(|(_, page)| page)
        .collect();
    let label = readonly::snapshot_label(image)?;
    if let Some(reset) = expiry::delete_position(label.as_deref()) {
        f.object(meta);
        f.note = "Delete label in the retained snapshot.".into();
        if expiry::deleted_at_head(label.as_deref(), plan.head()) {
            f.note += " Reset at the listed head.";
            f.detail = json!({"at_head":true});
        } else if let Some(m) = listing
            .segments
            .iter()
            .find(|s| s.parent() == reset && plan.segments.contains(&s.id))
            .and_then(|s| look.objects.get(&replication::segment_key(s)))
        {
            let since = m.last_modified.timestamp_millis();
            f.note += &format!(
                " Later write since {}. This can also be a fence.",
                date(Some(since))
            );
            f.detail = json!({"first_write_after_delete_ms":since});
        }
    } else if id != plan.head() || !look.left_out.is_empty() || listing.snapshots.len() > 1 {
        return Ok(Found::unknown(deep));
    }
    Ok(f)
}

fn walk(dir: &Path, found: &mut Found) -> Result<()> {
    let entries = match fs::read_dir(dir) {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        entries => entries?,
    };
    for entry in entries {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            walk(&entry.path(), found)?;
        } else {
            found.file(&entry.path())?;
        }
    }
    Ok(())
}

fn local(data: &Path, root: &StateRoot, actor: &ActorAddress, witness: bool) -> Result<Found> {
    ensure!(data.is_dir(), "missing data directory");
    // Another folder has nothing of the actor either.
    if !data.join("state").try_exists()? {
        return Ok(Found::unknown("No node data here. Check --data-dir."));
    }
    let mut f = Found::default();
    if witness {
        let app = format!("{}/{}", root.tenant(), root.app());
        for dir in wasmkeep_server::witness_folders(data, &app, actor)? {
            walk(&dir, &mut f)?;
        }
        return Ok(f);
    }
    let storage = Storage::new(StorageConfig::new(data), wasmkeep_server::state_dir(root));
    let db = ActorFiles::new(storage.db_path(actor.class(), actor.name()));
    let mut paths = Vec::new();
    let mut check = |suffix: &str| -> Result<()> {
        let path = db.with(suffix);
        if path.try_exists()? {
            f.file(&path)?;
            paths.push(
                if suffix.is_empty() {
                    "database"
                } else {
                    suffix
                }
                .to_owned(),
            );
        }
        Ok(())
    };
    for suffix in files::DELETE_ORDER {
        if !suffix.starts_with(files::REPLACED) {
            check(suffix)?;
        }
    }
    for (_, copy) in db.copies()? {
        for suffix in ["", files::WAL, files::SHM] {
            check(&format!("{copy}{suffix}"))?;
        }
    }
    for dir in file_inventory::attached_on_disk(data, root, actor)? {
        walk(&dir, &mut f)?;
        paths.push("attached files".into());
    }
    // These have no actor's name.
    let mut left = Found::default();
    for dir in file_inventory::unfinished_on_disk(data, root) {
        walk(&dir, &mut left)?;
    }
    f.unknown = f.count == 0 && left.count > 0;
    f.note = paths.join(", ");
    if left.count > 0 {
        let gap = if f.note.is_empty() { "" } else { ". " };
        f.note += &format!(
            "{gap}{} files of unfinished uploads, restores or deletes can be of any actor. \
             A start of the node clears what a crash left.",
            left.count
        );
    }
    f.detail = json!({"files":paths,"unfinished":left.count});
    Ok(f)
}

#[cfg(test)]
mod tests;
