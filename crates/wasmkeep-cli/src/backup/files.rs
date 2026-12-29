//! Files in backups (ADR 0030, section 5, "Backup and restore of a whole
//! app"): `backup create` copies `state/<t>/<a>/blobs/<epoch>/` as listed
//! into the archive's `data/<sha-256>`, `backup restore` writes back the
//! files of the incarnation each restored database names under the
//! target's new epoch. Assets travel with the deploys (`app_metadata`).
use super::reading::FileKeys;
use super::*;
use bytes::Bytes;
use object_store::{
    Attribute, Attributes, GetOptions, ObjectStoreExt, PutMultipartOptions, PutPayload,
};
use std::sync::atomic::{AtomicU64, Ordering};
use wasmkeep_server::StateRoot;
use wasmkeep_server::sealed::file::{self, FileForm, Opening, SealedFile};
use wasmkeep_server::sealed::{Form, PEEK_LEN};
use wasmkeep_server::state_keys::{FilesUse, OfFiles};

/// A file larger than this is spooled to disk while its digest is
/// computed, then uploaded in parts (decision 4).
const SPOOL_FROM: usize = 16 << 20;
/// File entries per manifest chunk (`runs/<id>/files/<t>/<a>/<n>`).
const PER_CHUNK: usize = 1000;
/// The front's namespace, which comes back whole.
const FRONT: &str = "_front/main/0";
/// Of a file's entry in a run: by its first bytes it is in the clear. Entries from before 0.26 have
/// none. What an encrypted one is under is beside it, as it is of an object of history
/// ([`reading::form_of`]).
const PLAIN: &str = "plain";

/// Whether a file begins as an encrypted one does, whatever form it says after that. An app that
/// takes none may have such a file too.
fn is_marked(first: &[u8]) -> bool {
    !matches!(file::form(first), Ok(FileForm::Plain))
}
/// Of a file's entry in a run: when the file was written (Unix ms), by its bucket. Entries from
/// before 0.26 have none, and older versions pass over it.
const WRITTEN: &str = "written_ms";

/// The namespace of an actor's files that its database names
/// (`<class>/<name id>/<incarnation>`), or `null` when the database will
/// draw a fresh incarnation on its next start (a delete's mark without an
/// incarnation: no file belongs to it).
pub(super) fn actor_namespace(
    prefix: &str,
    db: &std::path::Path,
    replaced: Option<&str>,
) -> anyhow::Result<Value> {
    let mut parts = prefix.trim_end_matches('/').rsplitn(3, '/');
    let name = parts.next().context("invalid actor prefix")?;
    let class = parts.next().context("invalid actor prefix")?;
    ensure!(
        parts.next().is_some_and(|rest| rest.ends_with("/actors")),
        "invalid actor prefix"
    );
    let class = restore::object_segment(class)?;
    let name = match wasmkeep_storage::decode_segment(&restore::object_segment(name)?) {
        Some(name) => name,
        // A long name is shortened in history keys; the address row keeps it.
        None => wasmkeep_storage::readonly::backup_address(db)?
            .and_then(|a| a.splitn(3, '/').nth(2).map(str::to_owned))
            .context("hashed actor lacks its original address")?,
    };
    let incarnation = stored_incarnation(db)?;
    Ok(
        match wasmkeep_cluster::blob_sweep::start(incarnation.as_deref(), replaced)
            .map_err(anyhow::Error::msg)?
        {
            wasmkeep_cluster::blob_sweep::Start::Use(i) => {
                json!(format!("{class}/{}/{i}", digest(name.as_bytes())))
            }
            wasmkeep_cluster::blob_sweep::Start::Draw => Value::Null,
        },
    )
}

fn stored_incarnation(db: &std::path::Path) -> anyhow::Result<Option<String>> {
    use rusqlite::OptionalExtension;
    let conn =
        rusqlite::Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let has_meta: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='_wasmkeep_meta')",
        [],
        |row| row.get(0),
    )?;
    if !has_meta {
        return Ok(None);
    }
    Ok(conn
        .query_row(
            "SELECT value FROM _wasmkeep_meta WHERE key='blob_incarnation'",
            [],
            |row| row.get(0),
        )
        .optional()?)
}

/// The epoch the app's two markers give now.
pub(super) async fn epoch_of(store: &Store, app_base: &str) -> anyhow::Result<String> {
    let recreated = optional(store, &key(app_base, "recreated")).await?;
    let restored = optional(store, &key(app_base, "restored")).await?;
    Ok(wasmkeep_server::blobs::epoch(
        recreated.as_deref(),
        restored.as_deref(),
    ))
}

/// Check all selected apps before the first archive write. The copy lists
/// again after the actors, so it still sees files their rows may name.
pub(super) async fn check_sizes(
    source: &Store,
    prefix: &str,
    tenant: &str,
    app: &str,
    epoch: Option<&str>,
) -> anyhow::Result<()> {
    let epoch = match epoch {
        Some(epoch) => epoch.to_owned(),
        None => epoch_of(source, &key(prefix, &format!("apps/{tenant}/{app}"))).await?,
    };
    let folder = key(prefix, &format!("state/{tenant}/{app}/blobs/{epoch}/"));
    let mut listing = crate::verify::keys_under(source, &folder);
    while let Some((rel, meta)) = listing.try_next().await? {
        if check_rel(&rel).is_ok() {
            fits(meta.location.as_ref(), meta.size)?;
        }
    }
    Ok(())
}

fn fits(name: &str, bytes: u64) -> anyhow::Result<()> {
    ensure!(
        bytes <= wasmkeep_server::blobs::MAX_FILE_CEILING,
        "file {name} is {bytes} bytes. A backup takes at most 5 GiB per file."
    );
    Ok(())
}

/// The file entries of an app record, every chunk checked by its digest.
pub(super) async fn entries(store: &Store, dp: &str, app: &Value) -> anyhow::Result<Vec<Value>> {
    let Some(chunks) = app.get("files") else {
        return Ok(Vec::new());
    };
    let base = format!(
        "{}/",
        key(
            dp,
            &format!("runs/{}/files/{}", text(app, "run")?, text(app, "app")?)
        )
    );
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();
    let mut names = BTreeSet::new();
    for chunk in chunks.as_array().context("invalid manifest files")? {
        let path = text(chunk, "key")?;
        ensure!(
            path.starts_with(&base) && seen.insert(path.to_owned()),
            "invalid/duplicate file chunk"
        );
        let value = checked_json(store, path, text(chunk, "sha256")?).await?;
        for entry in value.as_array().context("file chunk is not an array")? {
            let rel = text(entry, "rel")?;
            check_rel(rel)?;
            ensure!(names.insert(rel.to_owned()), "duplicate file: {rel}");
            text(entry, "sha256")?;
            fits(rel, number(entry, "size")?)?;
            out.push(entry.clone());
        }
    }
    ensure!(
        out.len() as u64 == number(app, "file_count")?,
        "file count mismatch"
    );
    Ok(out)
}

/// `<class>/<name id>/<incarnation>/<key>`, canonical, at least four
/// segments, none empty or a dot segment.
fn check_rel(rel: &str) -> anyhow::Result<()> {
    let parts: Vec<_> = rel.split('/').collect();
    ensure!(
        parts.len() >= 4
            && parts
                .iter()
                .all(|p| !p.is_empty() && *p != "." && *p != "..")
            && Key::parse(rel)?.as_ref() == rel,
        "invalid file key: {rel}"
    );
    Ok(())
}
fn namespace(rel: &str) -> &str {
    rel.match_indices('/')
        .nth(2)
        .map_or(rel, |(end, _)| &rel[..end])
}

fn included(wanted: &BTreeSet<String>, rel: &str) -> bool {
    let ns = namespace(rel);
    ns == FRONT || wanted.contains(ns)
}

/// Copy every file of the app's current epoch into the archive. A file
/// whose size, `ETag` and version match `previous` (the last compatible
/// run's entries, by source key) is carried over without a read; one gone
/// between listing and read is left out.
///
/// `seals`: what the app's line says of its files; of an app that takes no file in the clear, one
/// that is there all the same is not the app's own: it is copied, and said, each time.
///
/// `source_ms`: a time that the clock of the source's bucket had come to before this.
///
/// With `known`, for a restore's undo run, no object of the archive is taken
/// at its name unless this command has read or written it. What is copied is
/// written over any other the archive holds under that digest. What is carried
/// over is read, and copied again if it is damaged: an undo run seldom carries
/// over, since its restore's marker makes the app another incarnation, but
/// does from an earlier one of the same restore, stopped before it was noted.
#[allow(clippy::too_many_arguments)]
pub(super) async fn copy_app(
    source: &Store,
    sp: &str,
    dest: &Store,
    dp: &str,
    run_base: &str,
    tenant: &str,
    app: &str,
    previous: &BTreeMap<String, Value>,
    cache: Option<&std::path::Path>,
    epoch: Option<&str>,
    known: Option<&Known>,
    seals: Seals,
    source_ms: i64,
    lanes: &Lanes,
) -> anyhow::Result<Copied> {
    // A restore's undo run copies the epoch from before that restore wrote
    // `restored` (its journal recorded it); every other run the current one.
    let epoch = match epoch {
        Some(epoch) => epoch.to_owned(),
        None => epoch_of(source, &key(sp, &format!("apps/{tenant}/{app}"))).await?,
    };
    let root = format!(
        "{}/",
        key(sp, &format!("state/{tenant}/{app}/blobs/{epoch}"))
    );
    let listed = list_bounded(source, &root).await?;
    let newest = listed.values().map(|m| m.last_modified.timestamp_millis());
    let source_ms = newest.fold(source_ms, i64::max);
    lanes.step("backing up the files", 0, listed.len() as u64);
    let mut copying = futures_util::stream::iter(listed.into_iter().map(|(rel, meta)| {
        let old = previous.get(meta.location.as_ref()).cloned();
        async move {
            if check_rel(&rel).is_err() {
                return Ok::<_, anyhow::Error>(None);
            }
            fits(meta.location.as_ref(), meta.size)?;
            let old = match old.filter(|old| same(&meta, old)) {
                Some(old) => lanes
                    .carry(0, async || of_now(source, &meta, &old, source_ms).await)
                    .await
                    .with_context(|| format!("backing up the file {rel}"))?,
                None => None,
            };
            if let Some(mut old) = old
                && carried_over(dest, dp, &old, known, lanes).await?
                && (seals == Seals::No || says_form(dest, dp, &mut old, lanes).await?)
            {
                lanes.did(0, 1);
                return Ok(Some(old));
            }
            let copied = lanes
                .carry(held(meta.size), async || {
                    copy_in(source, &meta, dest, dp, cache, known, source_ms).await
                })
                .await
                .with_context(|| format!("backing up the file {rel}"))?;
            lanes.did(0, 1);
            let Some(mut entry) = copied else {
                return Ok(None);
            };
            entry["rel"] = json!(rel);
            entry["source"] = json!(meta.location.as_ref());
            Ok(Some(entry))
        }
    }))
    .buffered(lanes.width().max(8));
    let mut chunk = Vec::new();
    let mut chunks = Vec::new();
    let mut count = 0u64;
    let mut marked = None;
    let mut clear = None;
    let mut plain = true;
    let mut under = FileKeys::new();
    while let Some(entry) = copying.try_next().await? {
        let Some(entry) = entry else { continue };
        note_form(&mut under, &entry)?;
        plain &= entry[PLAIN] == true;
        if seals == Seals::Only && entry[PLAIN] == true {
            eprintln!(
                "WARNING: {tenant}/{app}: the file {} is in the clear, and the app takes encrypted \
                 files only. Its nodes refuse it, so something else wrote it. It is in the backup \
                 as it is.",
                text(&entry, "rel")?
            );
        }
        if entry[PLAIN] == false && marked.is_none() {
            marked = Some(text(&entry, "rel")?.to_owned());
        }
        if entry[PLAIN] == true && clear.is_none() {
            clear = Some(text(&entry, "rel")?.to_owned());
        }
        chunk.push(entry);
        count += 1;
        if chunk.len() == PER_CHUNK {
            chunks.push(flush(dest, run_base, tenant, app, chunks.len(), &mut chunk).await?);
        }
    }
    if !chunk.is_empty() {
        chunks.push(flush(dest, run_base, tenant, app, chunks.len(), &mut chunk).await?);
    }
    Ok(Copied {
        fields: json!({"blob_epoch":epoch,"files":chunks,"file_count":count}),
        marked,
        clear,
        plain,
        under,
        seals,
    })
}

/// What an app's line says of its files before they are copied.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Seals {
    /// None is encrypted.
    No,
    /// Some may be, or the line was not read.
    Some,
    /// It takes no other.
    Only,
}

/// The files of an app in a run.
pub(super) struct Copied {
    /// Those of the app's record.
    pub(super) fields: Value,
    /// One that begins as an encrypted one does.
    pub(super) marked: Option<String>,
    /// One that says that it does not.
    pub(super) clear: Option<String>,
    /// Each file says that it does not.
    pub(super) plain: bool,
    /// The data keys they need, if they are of an app that takes encrypted files.
    pub(super) under: FileKeys,
    /// What the app's line said before. If [`Seals::No`], those of an earlier run were not looked
    /// at, and `under` is not of each file.
    pub(super) seals: Seals,
}

/// Adds what the file of `entry` is encrypted under, if the entry says so.
fn note_form(under: &mut FileKeys, entry: &Value) -> anyhow::Result<()> {
    if let Form::Sealed { number, id } = reading::form_of(entry)? {
        let rel = text(entry, "rel")?;
        let of = under.entry((number, id.to_string()));
        of.or_insert_with(|| rel.to_owned());
    }
    Ok(())
}

/// Has the entry of a file that an earlier run copied say what it is encrypted under: one that does
/// not is from a version before, and the archive's copy is asked once. `false`: that is not there.
async fn says_form(
    dest: &Store,
    dp: &str,
    entry: &mut Value,
    lanes: &Lanes,
) -> anyhow::Result<bool> {
    if entry[PLAIN] == true || reading::form_of(entry)? != Form::Plain {
        return Ok(true);
    }
    let read = lanes
        .carry(PEEK_LEN as u64, async || {
            match reading::first_bytes(dest, dp, entry).await {
                Err(e) if !e.is::<history::Error>() => Ok(None),
                first => first.map(Some),
            }
        })
        .await?;
    let Some(first) = read else {
        return Ok(false);
    };
    entry[PLAIN] = json!(!is_marked(&first));
    if let Some(form) = file::under(&first) {
        reading::say_form(entry, form);
    }
    Ok(true)
}

/// When a file was written, for its entry: the next run need not ask for its content type, if that
/// is still the time. `None` for one so new that it may be written again with the same time, by a
/// clock of whole seconds.
///
/// `source_ms` is of the clock that gave the file its time, and from before the file was looked at:
/// whatever is written there after that gets a later one. No other clock says it, not the archive's
/// and not this machine's.
fn written_ms(meta: &ObjectMeta, source_ms: i64) -> Option<i64> {
    let written = meta.last_modified.timestamp_millis();
    (written < source_ms.saturating_sub(60_000)).then_some(written)
}

/// The entry `old` of a file whose bytes are the same since, with the content type that it has now:
/// a file may have been stored again with another one, and an `ETag` is of its bytes alone in many
/// buckets. `None`: it is not the file that was listed any more.
async fn of_now(
    source: &Store,
    meta: &ObjectMeta,
    old: &Value,
    source_ms: i64,
) -> anyhow::Result<Option<Value>> {
    let mut old = old.clone();
    if old[WRITTEN].as_i64() == Some(meta.last_modified.timestamp_millis()) {
        return Ok(Some(old));
    }
    let options = GetOptions {
        head: true,
        ..Default::default()
    };
    let got = match source.get_opts(&meta.location, options).await {
        Ok(got) => got,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    if got.meta.size != meta.size || got.meta.e_tag != meta.e_tag {
        return Ok(None);
    }
    old["content_type"] = json!(content_type(&got));
    old[WRITTEN] = json!(written_ms(&got.meta, source_ms));
    Ok(Some(old))
}

fn content_type(got: &object_store::GetResult) -> Option<String> {
    let kind = got.attributes.get(&Attribute::ContentType);
    kind.map(|kind| kind.as_ref().to_owned())
}

/// Whether the archive's object of a file unchanged since `old` stands: with
/// `known`, only once it was read. A damaged one is said, and copied again.
async fn carried_over(
    dest: &Store,
    dp: &str,
    old: &Value,
    known: Option<&Known>,
    lanes: &Lanes,
) -> anyhow::Result<bool> {
    let (hash, rel) = (text(old, "sha256")?, text(old, "rel")?);
    let Some(known) = known.filter(|known| !known.has(hash)) else {
        return Ok(true);
    };
    let path = Key::from(key(dp, &format!("data/{hash}")));
    let size = number(old, "size")?;
    match verify_body(dest, &path, hash, size, lanes, None).await {
        Ok(_) => {
            known.add(hash);
            Ok(true)
        }
        Err(e) if e.is::<Damaged>() => {
            eprintln!("{rel}: {e}, from an earlier backup; copying the file again");
            Ok(false)
        }
        Err(e) => Err(e.context(format!("checking the archive's copy of the file {rel}"))),
    }
}

/// What a file on its way holds in memory: all of it, or of a larger one a
/// part on its way and one filling.
fn held(size: u64) -> u64 {
    size.min(2 * SPOOL_FROM as u64)
}

async fn flush(
    dest: &Store,
    run_base: &str,
    tenant: &str,
    app: &str,
    n: usize,
    chunk: &mut Vec<Value>,
) -> anyhow::Result<Value> {
    let path = key(run_base, &format!("files/{tenant}/{app}/{n:08}"));
    let hash = json_put(dest, &path, &json!(chunk), false).await?;
    chunk.clear();
    Ok(json!({"key":path,"sha256":hash}))
}

/// Read one file into the archive. `None` if it is gone. An object the
/// archive has under its digest already is taken for the same; with `known`,
/// only one this command has read is, and any other, which may be damaged, is
/// written over: its name is the digest of what is written, so any run that
/// names it is repaired too.
async fn copy_in(
    source: &Store,
    meta: &ObjectMeta,
    dest: &Store,
    dp: &str,
    cache: Option<&std::path::Path>,
    known: Option<&Known>,
    source_ms: i64,
) -> anyhow::Result<Option<Value>> {
    let got = match source.get_opts(&meta.location, GetOptions::default()).await {
        Ok(got) => got,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    fits(meta.location.as_ref(), got.meta.size)?;
    let content_type = content_type(&got);
    let read_meta = got.meta.clone();
    let mut stream = got.into_stream();
    let mut hasher = Sha256::new();
    let mut size = 0u64;
    let mut memory = Vec::new();
    let mut spool: Option<tempfile::NamedTempFile> = None;
    let mut first = Vec::new();
    while let Some(part) = stream.next().await {
        let part = match part {
            Ok(part) => part,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        hasher.update(&part);
        first.extend_from_slice(&part[..part.len().min(PEEK_LEN - first.len())]);
        size += part.len() as u64;
        fits(meta.location.as_ref(), size)?;
        if spool.is_none() && memory.len() + part.len() > SPOOL_FROM {
            let mut file = match cache {
                Some(dir) => {
                    crate::private_dir_all(dir)?;
                    tempfile::NamedTempFile::new_in(dir)?
                }
                None => tempfile::NamedTempFile::new()?,
            };
            std::io::Write::write_all(&mut file, &memory)?;
            memory = Vec::new();
            spool = Some(file);
        }
        match &mut spool {
            Some(file) => std::io::Write::write_all(file, &part)?,
            None => memory.extend_from_slice(&part),
        }
    }
    let hash = format!("{:x}", hasher.finalize());
    let path = key(dp, &format!("data/{hash}"));
    let replace = known.is_some();
    match spool {
        _ if known.is_some_and(|known| known.has(&hash)) => {}
        None => put(dest, &path, memory, replace).await?,
        Some(file) => upload_spooled(dest, &path, file, replace).await?,
    }
    if let Some(known) = known {
        known.add(&hash);
    }
    let mut entry = json!({
        "sha256": hash,
        "size": size,
        "etag": read_meta.e_tag,
        "version": read_meta.version,
        "content_type": content_type,
        WRITTEN: written_ms(&read_meta, source_ms),
        PLAIN: !is_marked(&first),
    });
    if let Some(form) = file::under(&first) {
        reading::say_form(&mut entry, form);
    }
    Ok(Some(entry))
}

async fn upload_spooled(
    dest: &Store,
    path: &str,
    file: tempfile::NamedTempFile,
    replace: bool,
) -> anyhow::Result<()> {
    let location = Key::from(path);
    if !replace {
        match dest.head(&location).await {
            Ok(_) => return Ok(()),
            Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(e.into()),
        }
    }
    let mut reader = std::io::BufReader::new(file.reopen()?);
    let mut upload = dest
        .put_multipart_opts(&location, PutMultipartOptions::default())
        .await?;
    let result = async {
        loop {
            let mut part = Vec::with_capacity(SPOOL_FROM);
            std::io::Read::read_to_end(
                &mut std::io::Read::take(&mut reader, SPOOL_FROM as u64),
                &mut part,
            )?;
            if part.is_empty() {
                break;
            }
            upload.put_part(PutPayload::from(part)).await?;
        }
        upload.complete().await?;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    if result.is_err() {
        let _ = upload.abort().await;
    }
    result
}

/// Which files' bodies a verification reads.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Bodies<'a> {
    /// The app being restored needs the data keys of its files.
    Restore(&'a str),
    All,
    /// Open sealed files too.
    Deep,
    /// So many of each app's, drawn at random.
    Sample(u64),
    /// None: each file is there with its size, and no more is known.
    Unread,
}

impl Bodies<'_> {
    pub(super) fn selected(sample: Option<u64>, skip: bool, deep: bool) -> Self {
        match sample {
            _ if deep => Self::Deep,
            _ if skip => Self::Unread,
            Some(n) => Self::Sample(n),
            None => Self::All,
        }
    }
}

/// How many files are named of those that are in the way.
const NAMED: usize = 5;

/// What the files that a restore writes need of the target.
#[derive(Debug, Default)]
pub(super) struct Needs {
    /// By the number of the data key that opens them, the name of one.
    pub(super) sealed: BTreeMap<u64, String>,
    /// One that is in the clear, of an app that takes such files.
    pub(super) plain: Option<String>,
    /// One in the clear that begins as an encrypted one does. A node of an app that encrypts its
    /// files would take it for one, and not open it.
    marked: Option<String>,
    /// The entries, of an app that was not encrypted, from before a run said how a file begins.
    unsaid: Vec<Value>,
    /// One of those that begins so, if any does, once the archive was asked.
    looked: tokio::sync::OnceCell<Option<String>>,
    /// Those in the clear of an app that takes none: how many, and the first of them. Its nodes
    /// refuse them here as they did there.
    refused: (u64, Vec<String>),
}

/// The archive of a run, and how it is read.
#[derive(Debug, Clone, Copy)]
pub(super) struct Archive<'a> {
    pub(super) store: &'a Store,
    pub(super) prefix: &'a str,
    pub(super) lanes: &'a Lanes,
}

impl Needs {
    /// One in the clear that begins as an encrypted one does. Only a restore into an app that
    /// encrypts its files has to know: where the run does not say it, the beginning of each file is
    /// read, once.
    pub(super) async fn marked(&self, from: &Archive<'_>) -> anyhow::Result<Option<&str>> {
        if self.marked.is_some() {
            return Ok(self.marked.as_deref());
        }
        let looked = self.looked.get_or_try_init(|| self.look(from)).await?;
        Ok(looked.as_deref())
    }

    async fn look(&self, from: &Archive<'_>) -> anyhow::Result<Option<String>> {
        let lanes = from.lanes;
        // One object may hold several files.
        let objects: BTreeMap<_, _> = self
            .unsaid
            .iter()
            .map(|entry| (entry["sha256"].as_str(), entry))
            .collect();
        let count = objects.len() as u64;
        if count > 0 {
            lanes.step("reading how the backup's files begin", 0, count);
        }
        let found = std::sync::Mutex::new(None);
        lanes
            .each(objects.into_values(), |entry| {
                let found = &found;
                async move {
                    let rel = text(entry, "rel")?;
                    let first = lanes
                        .carry(PEEK_LEN as u64, async || {
                            reading::first_bytes(from.store, from.prefix, entry).await
                        })
                        .await
                        .with_context(|| format!("file {rel}"))?;
                    if is_marked(&first) {
                        let mut found = found.lock().unwrap_or_else(|p| p.into_inner());
                        found.get_or_insert_with(|| rel.to_owned());
                    }
                    lanes.did(0, 1);
                    Ok(())
                }
            })
            .await?;
        Ok(found.into_inner().unwrap_or_else(|p| p.into_inner()))
    }

    /// What whoever restores `app` hears of the files that its nodes refuse, if there are any.
    pub(super) fn says_refused(&self, app: &str) -> Option<String> {
        let (count, named) = &self.refused;
        (*count > 0).then(|| {
            let more = if *count > named.len() as u64 {
                ", ..."
            } else {
                ""
            };
            format!(
                "{count} files of {app} are in the clear in this backup, and the app takes \
                 encrypted files only: its nodes refuse them, as they did where the backup was \
                 made. They are in the bucket as they are. Have the app write them again, or \
                 delete them: {}{more}",
                named.join(", ")
            )
        })
    }
}

impl Needs {
    /// Why an app would not take these again, once its line says `after` of its files, and not
    /// `before`. What it did not take before either is not told.
    pub(super) fn not_after(
        &self,
        before: Option<OfFiles>,
        after: Option<OfFiles>,
    ) -> Option<String> {
        let after = after?;
        if let Some(rel) = &self.plain
            && after.used == FilesUse::SealedOnly
        {
            return Some(format!(
                "it would take encrypted files only from then on, and its file {rel} is in the clear"
            ));
        }
        let taken = before.map_or(0, |before| before.oldest);
        let (number, rel) = self.sealed.range(taken..after.oldest.max(taken)).next()?;
        Some(format!(
            "it would take no file under data key {number} from then on, and its file {rel} is \
             encrypted under it"
        ))
    }
}

/// The files a verification found, and how many it read.
#[derive(Default)]
pub(super) struct Checked {
    pub(super) files: u64,
    pub(super) read: u64,
    pub(super) opened: u64,
    /// The data keys that they need: of each that the run says it of, and of each that was read.
    pub(super) under: FileKeys,
    /// One that begins as an encrypted one does, in a run that says nothing of how its app is
    /// encrypted: whether it is one is not known, and it was not opened.
    pub(super) unknown: Option<String>,
}

/// The field of an app record that says that nothing of the app is encrypted, by what the bucket
/// said at the time. Only a run that may have a file which begins as an encrypted one does says it,
/// and not one from before 0.26, or whose maker could not look.
pub(super) const ENCRYPTED: &str = "encrypted";

/// Every file entry's object is in the archive with its size, and those
/// `bodies` says have the digest the manifest took of them when they were
/// copied. One object may hold several files: it is read once.
pub(super) async fn verify(
    store: &Store,
    dp: &str,
    app: &Value,
    bodies: Bodies<'_>,
    reading: &Reading,
    wanted: Option<&BTreeSet<String>>,
    lanes: &Lanes,
) -> anyhow::Result<(Checked, Needs)> {
    let entries = entries(store, dp, app).await?;
    let known = Known::default();
    let deep = if bodies == Bodies::Deep || wanted.is_some() {
        Deep::new(reading, text(app, "app")?, wanted).await?
    } else {
        None
    };
    let checked = verify_entries(store, dp, &entries, bodies, &known, lanes, deep.as_ref()).await;
    let mut checked = checked?;
    if app[ENCRYPTED] == false || reading::carried(app)?.is_some() {
        checked.unknown = None;
    }
    let needs = match (deep, wanted) {
        (Some(deep), _) => deep.needs.into_inner().unwrap_or_else(|e| e.into_inner()),
        // An app that was not encrypted at all.
        (None, Some(wanted)) => {
            let first = |is: fn(&Value) -> bool| {
                let mut of = entries.iter().filter(|entry| is(entry));
                let rel = of.find_map(|entry| {
                    let rel = entry["rel"].as_str()?;
                    included(wanted, rel).then_some(rel)
                });
                rel.map(str::to_owned)
            };
            Needs {
                plain: first(|_| true),
                marked: first(|entry| entry[PLAIN] == false),
                // As in every archive from before 0.26.
                unsaid: entries
                    .iter()
                    .filter(|entry| entry[PLAIN].is_null())
                    .filter(|entry| {
                        entry["rel"]
                            .as_str()
                            .is_some_and(|rel| included(wanted, rel))
                    })
                    .cloned()
                    .collect(),
                ..Needs::default()
            }
        }
        (None, None) => Needs::default(),
    };
    Ok((checked, needs))
}

/// The objects this command has read, whose content is what their names say:
/// once is enough.
#[derive(Default)]
pub(super) struct Known(std::sync::Mutex<BTreeSet<String>>);
impl Known {
    fn has(&self, hash: &str) -> bool {
        let known = self.0.lock().unwrap_or_else(|p| p.into_inner());
        known.contains(hash)
    }
    fn add(&self, hash: &str) {
        let mut known = self.0.lock().unwrap_or_else(|p| p.into_inner());
        known.insert(hash.to_owned());
    }
}

async fn verify_entries(
    store: &Store,
    dp: &str,
    entries: &[Value],
    bodies: Bodies<'_>,
    known: &Known,
    lanes: &Lanes,
    deep: Option<&Deep<'_>>,
) -> anyhow::Result<Checked> {
    let opened = AtomicU64::new(0);
    let mut objects = BTreeMap::new();
    let mut under = FileKeys::new();
    let mut unknown = None;
    for entry in entries {
        note_form(&mut under, entry)?;
        if unknown.is_none() && entry[PLAIN] == false {
            unknown = Some(text(entry, "rel")?.to_owned());
        }
        let (hash, size) = (text(entry, "sha256")?, number(entry, "size")?);
        ensure!(
            hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid file digest"
        );
        let (first, names) = objects.entry(hash).or_insert_with(|| (size, Vec::new()));
        ensure!(*first == size, "corrupt file object {hash}");
        names.push(text(entry, "rel")?);
    }
    let read = drawn(&objects, bodies)?;
    let found = std::sync::Mutex::new((under, unknown));
    lanes.step("verifying the backup's files", 0, objects.len() as u64);
    lanes.step_bytes(read.iter().map(|hash| objects[hash].0).sum());
    lanes
        .each(&objects, |(hash, (size, names))| {
            let (read, opened, found) = (&read, &opened, &found);
            async move {
                let path = Key::from(key(dp, &format!("data/{hash}")));
                let rel = names[0];
                let named = || match names.len() {
                    1 => format!("file {rel}"),
                    more => format!("file {rel} and {} others of the same content", more - 1),
                };
                if read.contains(hash) {
                    let check = deep.map(|deep| (deep, names.as_slice()));
                    let body = verify_body(store, &path, hash, *size, lanes, check)
                        .await
                        .with_context(named)?;
                    opened.fetch_add(u64::from(body.opened), Ordering::Relaxed);
                    let mut found = found.lock().unwrap_or_else(|p| p.into_inner());
                    if let Some(Form::Sealed { number, id }) = body.under {
                        let of = found.0.entry((number, id.to_string()));
                        of.or_insert_with(|| rel.to_owned());
                    }
                    if body.marked && found.1.is_none() {
                        found.1 = Some(rel.to_owned());
                    }
                    drop(found);
                    known.add(hash);
                } else if let Some(deep) = deep
                    && names.iter().any(|rel| deep.wants(rel))
                {
                    lanes
                        .carry(file::FIRST as u64, async || {
                            deep.header(store, &path, names, *size).await
                        })
                        .await
                        .with_context(named)?;
                } else {
                    let meta = lanes
                        .carry(0, async || Ok(store.head(&path).await?))
                        .await
                        .with_context(|| format!("missing file object {hash}"))
                        .with_context(named)?;
                    ensure!(
                        meta.size == *size,
                        "corrupt file object {hash}: {}",
                        named()
                    );
                }
                lanes.did(0, 1);
                Ok(())
            }
        })
        .await?;
    let (under, unknown) = found.into_inner().unwrap_or_else(|p| p.into_inner());
    Ok(Checked {
        under,
        unknown,
        files: entries.len() as u64,
        read: read.iter().map(|hash| objects[hash].1.len() as u64).sum(),
        opened: opened.into_inner(),
    })
}

/// The objects whose bodies are read: a sample by fresh entropy, as the
/// actors' is.
fn drawn<'a>(
    objects: &BTreeMap<&'a str, (u64, Vec<&str>)>,
    bodies: Bodies<'_>,
) -> anyhow::Result<BTreeSet<&'a str>> {
    let count = match bodies {
        Bodies::All | Bodies::Deep => objects.len(),
        Bodies::Sample(n) => usize::try_from(n).unwrap_or(usize::MAX),
        Bodies::Unread | Bodies::Restore(_) => 0,
    };
    let nonce = crate::private_tempdir()?;
    let mut hashes: Vec<_> = objects.keys().copied().collect();
    hashes.sort_by_cached_key(|h| digest(format!("{}{h}", nonce.path().display()).as_bytes()));
    Ok(hashes.into_iter().take(count).collect())
}

/// Keys carried by the archive. No live bucket is needed.
struct Deep<'a> {
    root: StateRoot,
    held: &'a reading::Held,
    wanted: Option<&'a BTreeSet<String>>,
    /// What the app's line in the run says of its files.
    files: Option<FilesUse>,
    needs: std::sync::Mutex<Needs>,
}

impl<'a> Deep<'a> {
    async fn new(
        reading: &'a Reading,
        name: &str,
        wanted: Option<&'a BTreeSet<String>>,
    ) -> anyhow::Result<Option<Self>> {
        let Some(held) = reading.held(name) else {
            return Ok(None);
        };
        let (tenant, app) = crate::parse_app(name).map_err(anyhow::Error::msg)?;
        let line = held.keys.current().await?;
        Ok(Some(Self {
            root: StateRoot::new("", tenant, app),
            held,
            wanted,
            files: line.and_then(|line| line.files).map(|files| files.used),
            needs: Default::default(),
        }))
    }

    fn wants(&self, rel: &str) -> bool {
        self.wanted.is_none_or(|wanted| included(wanted, rel))
    }

    /// What a file is, as a node of the app sees it: by the app's line first. Where that says
    /// nothing of files each is in the clear, whatever it begins with. Where files are encrypted
    /// one that begins with the mark has to open.
    fn form(&self, first: &[u8], names: &[&str]) -> anyhow::Result<FileForm> {
        let form = match self.files {
            None => FileForm::Plain,
            Some(_) => file::form(first)?,
        };
        if form == FileForm::Plain {
            let mut of = names.iter().filter(|rel| self.wants(rel));
            let mut needs = self.needs.lock().unwrap_or_else(|e| e.into_inner());
            match (self.files, self.wanted) {
                (Some(FilesUse::SealedOnly), None) => bail!(
                    "it is in the clear, and the app takes encrypted files only: something else \
                     wrote it"
                ),
                (Some(FilesUse::SealedOnly), Some(_)) => {
                    let (count, named) = &mut needs.refused;
                    for rel in of {
                        *count += 1;
                        if named.len() < NAMED {
                            named.push((*rel).to_owned());
                        }
                    }
                }
                (None | Some(FilesUse::Sealed), _) => {
                    let rel = of.next().map(|rel| (*rel).to_owned());
                    if is_marked(first) && needs.marked.is_none() {
                        needs.marked.clone_from(&rel);
                    }
                    needs.plain = needs.plain.take().or(rel);
                }
            }
        }
        Ok(form)
    }

    /// A restore reads the header in place of the size request. No new
    /// field is needed in the archive, even for files carried from 0.25.
    async fn header(
        &self,
        store: &Store,
        path: &Key,
        names: &[&str],
        size: u64,
    ) -> anyhow::Result<()> {
        let read = async |end: u64| {
            let options = GetOptions {
                range: Some((0..end).into()),
                ..Default::default()
            };
            let got = store.get_opts(path, options).await?;
            ensure!(
                got.meta.size == size && got.range == (0..end),
                "wrong size for {path}"
            );
            let bytes = got.bytes().await?;
            ensure!(bytes.len() as u64 == end, "short answer for {path}");
            anyhow::Ok(bytes)
        };
        if size == 0 {
            // It has no range to ask for. It is in the clear as any other: an encrypted file has
            // a header at least.
            let meta = store.head(path).await?;
            ensure!(meta.size == 0, "wrong size for {path}");
            self.form(&[], names)?;
            return Ok(());
        }
        let mut first = read(size.min(file::FIRST as u64)).await?;
        if let FileForm::Sealed { number, header } = self.form(&first, names)? {
            if header > first.len() {
                first = read((header as u64).min(size)).await?;
            }
            let wanted: Vec<_> = names
                .iter()
                .copied()
                .filter(|rel| self.wants(rel))
                .collect();
            self.open(&wanted, number, &first, size).await?;
            let mut needs = self.needs.lock().unwrap_or_else(|e| e.into_inner());
            needs
                .sealed
                .entry(number)
                .or_insert_with(|| wanted[0].to_owned());
        }
        Ok(())
    }

    async fn open(
        &self,
        names: &[&str],
        number: u64,
        first: &[u8],
        size: u64,
    ) -> anyhow::Result<SealedFile> {
        let key = self.held.keys.read(&self.held.secrets, number).await?;
        // A digest can stand for several plain files. A sealed file opens
        // under just one name. Check the binding of every entry.
        let mut checked = None;
        for rel in names {
            let name = wasmkeep_server::file_inventory::object_name(&self.root, rel)?;
            checked = Some(
                SealedFile::open([&key], &name, first, size, 0)
                    .with_context(|| format!("file {rel}"))?,
            );
        }
        checked.context("file without a name")
    }
}

/// The same check while verifying a digest and while copying a file.
/// Even the longest header fits in the first part. Never write the opened
/// bytes. Only the object as it came from the archive goes to the target.
#[derive(Default)]
struct Chunks<'a> {
    first: Option<(&'a Deep<'a>, &'a [&'a str])>,
    opening: Option<Opening>,
    sealed: bool,
}

impl Chunks<'_> {
    async fn push(&mut self, mut part: Bytes, size: u64) -> anyhow::Result<()> {
        if let Some((deep, names)) = self.first.take()
            && let FileForm::Sealed { header, number } = deep.form(&part, names)?
        {
            let file = deep.open(names, number, &part, size).await?;
            self.sealed = true;
            if let Some(span) = file.span(0, file.size())? {
                self.opening = Some(file.read(span));
            }
            part = part.slice(header..);
        }
        if let Some(reader) = &mut self.opening {
            reader.push(part);
            while reader.next()?.is_some() {}
        }
        Ok(())
    }

    fn end(self) -> anyhow::Result<bool> {
        if let Some(reader) = self.opening {
            reader.end()?;
        }
        Ok(self.sealed)
    }
}

/// A file's object that is what its name says.
struct Body {
    /// Each chunk of it was opened.
    opened: bool,
    /// What it is encrypted under, by its first bytes.
    under: Option<Form>,
    /// See [`is_marked`].
    marked: bool,
}

/// Reads one file's object and compares its digest, a part of at most
/// [`SPOOL_FROM`] in memory at a time. Each part is a request of its own, so
/// one given up is read again alone, and not the file from its start.
///
/// An object that is not what its name says, or not there, is a [`Damaged`];
/// any other error says nothing of it.
async fn verify_body(
    store: &Store,
    path: &Key,
    hash: &str,
    size: u64,
    lanes: &Lanes,
    deep: Option<(&Deep<'_>, &[&str])>,
) -> anyhow::Result<Body> {
    let mut chunks = Chunks {
        first: deep,
        ..Default::default()
    };
    let reading = || format!("reading file object {hash}");
    let damaged = |why: &str| anyhow::Error::from(Damaged(format!("{why} file object {hash}")));
    if size > SPOOL_FROM as u64 {
        // A range past the end of a shorter object is an error of its own.
        let head = lanes
            .carry(0, async || match store.head(path).await {
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                head => Ok(Some(head.with_context(reading)?.size)),
            })
            .await?;
        match head {
            None => return Err(damaged("missing")),
            Some(held) if held != size => return Err(damaged("corrupt")),
            Some(_) => {}
        }
    }
    let mut hasher = Sha256::new();
    let (mut under, mut marked) = (None, false);
    let mut at = 0;
    loop {
        let end = size.min(at + SPOOL_FROM as u64);
        // A range of an empty object is refused: a file of one part is read
        // without one.
        let range = (size > SPOOL_FROM as u64).then(|| (at..end).into());
        let part = lanes
            .carry(end - at, async || {
                let options = GetOptions {
                    range: range.clone(),
                    ..Default::default()
                };
                let got = match store.get_opts(path, options).await {
                    Err(object_store::Error::NotFound { .. }) => return Err(damaged("missing")),
                    got => got.with_context(reading)?,
                };
                // Before the body: it may be of any size.
                if got.meta.size != size {
                    return Err(damaged("corrupt"));
                }
                got.bytes().await.with_context(reading)
            })
            .await?;
        if part.len() as u64 != end - at {
            return Err(damaged("corrupt"));
        }
        hasher.update(&part);
        if at == 0 {
            under = file::under(&part);
            marked = is_marked(&part);
        }
        chunks.push(part, size).await?;
        lanes.did_bytes(end - at);
        at = end;
        if at == size {
            break;
        }
    }
    let opened = chunks.end()?;
    if format!("{:x}", hasher.finalize()) == hash {
        return Ok(Body {
            opened,
            under,
            marked,
        });
    }
    let why = "its content is not what was backed up";
    Err(Damaged(format!("corrupt file object {hash}: {why}")).into())
}

/// An archived object that is missing, or not what its name says.
#[derive(Debug)]
struct Damaged(String);
impl std::fmt::Display for Damaged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Damaged {}

/// Reads, before a restore in place removes anything, every file it will
/// copy, and refuses the restore if one is not what was backed up. `begun`:
/// an earlier command wrote its fence, which stands.
pub(super) async fn check_first(
    archive: &Store,
    ap: &str,
    app: &Value,
    reading: &Reading,
    wanted: BTreeSet<String>,
    begun: bool,
    lanes: &Lanes,
) -> anyhow::Result<Known> {
    let known = Known::default();
    let entries = wanted_entries(archive, ap, app, &wanted).await?;
    if entries.is_empty() {
        return Ok(known);
    }
    let sizes = entries.iter().filter_map(|entry| entry["size"].as_u64());
    println!(
        "Reading the {} files of the backup, {} MiB, before anything is removed; --skip-file-bodies leaves this out.",
        entries.len(),
        sizes.fold(0, u64::saturating_add).div_ceil(1 << 20)
    );
    let deep = Deep::new(reading, text(app, "app")?, Some(&wanted)).await?;
    verify_entries(archive, ap, &entries, Bodies::All, &known, lanes, deep.as_ref())
        .await
        .context(if begun {
            "a file of the backup cannot be restored; nothing of the app was removed, but this restore was begun: no node of the app starts until it is run again, with the file repaired in the archive, or cancelled with --abort"
        } else {
            "a file of the backup cannot be restored; nothing was removed or written"
        })?;
    Ok(known)
}

/// Reads the files of an undo run that this command did not make, those
/// `known` already has apart.
pub(super) async fn check_undo(
    archive: &Store,
    ap: &str,
    undo: &Run,
    name: &str,
    known: &Known,
    lanes: &Lanes,
) -> anyhow::Result<()> {
    let app = undo.apps.iter().find(|app| app["app"] == name);
    let mut entries = entries(archive, ap, app.context("app absent from the undo run")?).await?;
    entries.retain(|entry| entry["sha256"].as_str().is_none_or(|hash| !known.has(hash)));
    verify_entries(archive, ap, &entries, Bodies::All, known, lanes, None)
        .await
        .context("the backup of the state to replace is damaged; nothing was removed: --abort, then restore again, which makes another")
        .map(drop)
}

/// The files a restore writes: those of the namespaces in `wanted` (each
/// restored actor's), and the front's.
async fn wanted_entries(
    archive: &Store,
    ap: &str,
    app: &Value,
    wanted: &BTreeSet<String>,
) -> anyhow::Result<Vec<Value>> {
    let mut entries = entries(archive, ap, app).await?;
    entries.retain(|entry| {
        entry["rel"]
            .as_str()
            .is_some_and(|rel| included(wanted, rel))
    });
    Ok(entries)
}

/// Write, several at once, the files of the namespaces in `wanted` (each restored actor's,
/// and the front's) under the target's epoch, which its markers give now:
/// `restored` was written by this operation before any copy.
#[allow(clippy::too_many_arguments)]
pub(super) async fn restore_app(
    archive: &Store,
    ap: &str,
    app: &Value,
    reading: &Reading,
    wanted: BTreeSet<String>,
    target: &Store,
    app_base: &str,
    state: &str,
    lanes: &Lanes,
) -> anyhow::Result<u64> {
    let epoch = epoch_of(target, app_base).await?;
    let entries = wanted_entries(archive, ap, app, &wanted).await?;
    let deep = Deep::new(reading, text(app, "app")?, Some(&wanted)).await?;
    let deep = deep.as_ref();
    let written = entries.len() as u64;
    lanes.step("copying the files", 0, written);
    let epoch = &epoch;
    lanes
        .each(&entries, |entry| async move {
            let rel = text(entry, "rel")?;
            let mut attributes = Attributes::new();
            if let Some(ctype) = entry["content_type"].as_str() {
                attributes.insert(Attribute::ContentType, ctype.to_owned().into());
            }
            let hash = text(entry, "sha256")?;
            let from = key(ap, &format!("data/{hash}"));
            let to = Key::parse(key(state, &format!("blobs/{epoch}/{rel}")))?;
            lanes
                .carry(held(number(entry, "size")?), async || {
                    let names = [rel];
                    let chunks = Chunks {
                        first: deep.map(|d| (d, names.as_slice())),
                        ..Default::default()
                    };
                    copy_out(
                        archive,
                        (&from, hash),
                        target,
                        &to,
                        attributes.clone(),
                        chunks,
                        lanes,
                    )
                    .await
                })
                .await
                .with_context(|| format!("restoring file {rel}"))?;
            lanes.did(0, 1);
            Ok(())
        })
        .await?;
    Ok(written)
}

async fn copy_out(
    archive: &Store,
    (from, hash): (&str, &str),
    target: &Store,
    to: &Key,
    attributes: Attributes,
    mut chunks: Chunks<'_>,
    lanes: &Lanes,
) -> anyhow::Result<()> {
    let got = archive
        .get_opts(&Key::from(from), GetOptions::default())
        .await?;
    let mut hasher = Sha256::new();
    let size = got.meta.size;
    fits(to.as_ref(), size)?;
    if size <= SPOOL_FROM as u64 {
        let bytes = got.bytes().await?;
        chunks.push(bytes.clone(), size).await?;
        chunks.end()?;
        hasher.update(&bytes);
        ensure!(
            format!("{:x}", hasher.finalize()) == hash,
            "corrupt backup object {hash}"
        );
        target
            .put_opts(
                to,
                PutPayload::from(bytes),
                PutOptions {
                    attributes,
                    ..Default::default()
                },
            )
            .await?;
        return Ok(());
    }
    let mut stream = got.into_stream();
    let mut upload = target
        .put_multipart_opts(
            to,
            PutMultipartOptions {
                attributes,
                ..Default::default()
            },
        )
        .await?;
    let result = async {
        let mut part = Vec::with_capacity(SPOOL_FROM);
        while let Some(bytes) = stream.next().await {
            let bytes = bytes?;
            hasher.update(&bytes);
            part.extend_from_slice(&bytes);
            if part.len() >= SPOOL_FROM {
                lanes.going()?;
                let bytes = Bytes::from(std::mem::take(&mut part));
                chunks.push(bytes.clone(), size).await?;
                upload.put_part(PutPayload::from(bytes)).await?;
            }
        }
        if !part.is_empty() {
            let bytes = Bytes::from(part);
            chunks.push(bytes.clone(), size).await?;
            upload.put_part(PutPayload::from(bytes)).await?;
        }
        chunks.end()?;
        ensure!(
            format!("{:x}", hasher.finalize()) == hash,
            "corrupt backup object {hash}"
        );
        upload.complete().await?;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    if result.is_err() {
        let _ = upload.abort().await;
    }
    result
}
