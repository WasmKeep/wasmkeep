//! `wasmkeep app files`: what files an app has in the bucket, and what it takes to write
//! each once more. It reads, and changes nothing unless told to ask the bucket. A command of
//! its own: `cluster verify` judges a bucket, and never reads a file.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use futures_util::TryStreamExt as _;
use object_store::{ObjectStore, ObjectStoreExt as _, path::Path};
use serde_json::{Value, json};
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_server::file_inventory::{self, Entry, File, object_name};
use wasmkeep_server::sealed::{
    DataKey, SealedError,
    file::{FileForm, SealedFile},
};
use wasmkeep_server::secrets::SecretsKey;
use wasmkeep_server::state_keys::{FilesUse, StateKeys};

use crate::verify::size;

type Store = Arc<dyn ObjectStore>;

/// A write above this goes to the bucket in parts of [`PART`] bytes.
const LARGE: u64 = 16 << 20;
const PART: u64 = 8 << 20;
/// Beginnings read at once.
const AT_ONCE: u16 = 16;
/// How long the bucket has to say whether it takes a condition.
const ANSWER: Duration = Duration::from_secs(60);
/// Names shown per group in text.
const NAMED: usize = 10;

#[derive(Debug, clap::Args)]
pub struct Args {
    /// The app, TENANT/APP.
    #[arg(long, value_name = "T/A", value_parser = crate::parse_app)]
    app: (String, String),
    /// Bucket shared by the cluster: s3://BUCKET[/PREFIX] (credentials from
    /// the AWS_* environment variables).
    #[arg(long)]
    bucket: String,
    /// Also ask the bucket whether the last request of a write in parts
    /// takes a condition. This writes a small object under `probe/`, and
    /// deletes it.
    #[arg(long)]
    probe: bool,
    /// Read at most this many files at once (1 to 256).
    #[arg(long, default_value_t = AT_ONCE, value_parser = clap::value_parser!(u16).range(1..=256))]
    concurrency: u16,
    #[command(flatten)]
    secrets: crate::SecretsKeyArgs,
    /// Print the result as JSON, including every name.
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Default, PartialEq)]
struct Names {
    count: u64,
    keys: BTreeSet<String>,
}

impl Names {
    fn add(&mut self, key: &str, all: bool) {
        self.count += 1;
        self.keys.insert(key.to_owned());
        if !all && self.keys.len() > NAMED {
            self.keys.pop_last();
        }
    }

    fn show(&self, out: &mut String, what: &str) {
        if self.count == 0 {
            return;
        }
        let _ = writeln!(out, "  {what}: {}", self.count);
        for key in self.keys.iter().take(NAMED) {
            let _ = writeln!(out, "    {key}");
        }
        if self.count > NAMED as u64 {
            let _ = writeln!(
                out,
                "    and {} more (--json lists all)",
                self.count - NAMED as u64
            );
        }
    }
}

#[derive(Debug, Default, PartialEq)]
struct Count {
    files: u64,
    bytes: u64,
}

impl Count {
    fn add(&mut self, bytes: u64) {
        self.files += 1;
        self.bytes += bytes;
    }
}

/// The files of an app's current epoch.
#[derive(Debug, Default, PartialEq)]
struct Inventory {
    files: u64,
    bytes: u64,
    /// Over 16 MiB.
    large: u64,
    large_bytes: u64,
    marked: Names,
    plain: Count,
    sealed: Count,
    by_key: BTreeMap<u64, Count>,
    checked: u64,
    plain_marked: Names,
    too_large: Names,
    later: Names,
    later_bytes: u64,
    missing: Names,
    bad: Names,
    /// In the clear, in an app that takes encrypted files only.
    refused: Names,
    /// Of an earlier epoch, or of no file.
    elsewhere: u64,
    /// Gone between the listing and the read.
    gone: u64,
    /// Requests that write each file once more.
    writes: u64,
}

pub fn run(args: &Args) -> anyhow::Result<()> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let (store, prefix) = crate::open_bucket_unchecked(&args.bucket)?;
    let (tenant, app) = &args.app;
    let secrets = args.secrets.load()?;
    let root = StateRoot::new(&prefix, tenant, app);
    let width = NonZeroUsize::new(usize::from(args.concurrency)).context("zero concurrency")?;
    eprintln!(
        "Listing files. Two reads for the epoch. One range request per current file of at least 7 bytes. Up to 1,024 bytes each, {width} files at once."
    );
    eprintln!(
        "Two or three reads for how the app's files are encrypted, and a listing of its keys."
    );
    if !secrets.is_empty() {
        eprintln!(
            "For each key number checked, including the current one, allow {} more reads.",
            secrets.len() + 1
        );
    }
    if args.probe {
        eprintln!("The probe makes up to 9 more requests. It writes and deletes a small object.");
    }
    let found = rt.block_on(scan(&store, &root, &secrets, width, args.json))?;
    let condition = if args.probe {
        let requests = crate::open_bucket_files(&args.bucket)?;
        let run = wasmkeep_cluster::control::new_request_id();
        let at = Path::from(root.whole(&format!("probe/app-files-{run}")));
        let asked = async { tokio::time::timeout(ANSWER, requests.prove(&at)).await };
        let proven = rt
            .block_on(asked)
            .context("the bucket did not answer within 60 s")?
            .context("asking the bucket about conditions")?;
        Some(proven.completion)
    } else {
        None
    };
    if args.json {
        println!("{:#}", found.json(tenant, app, condition));
    } else {
        print!("{}", found.text(tenant, app, condition));
    }
    Ok(())
}

async fn scan(
    store: &Store,
    root: &StateRoot,
    secrets: &[SecretsKey],
    width: NonZeroUsize,
    all_names: bool,
) -> anyhow::Result<Inventory> {
    let (tenant, app) = (root.tenant(), root.app());
    let marker = async |name: &str| {
        let at = Path::from(root.whole(&format!("apps/{tenant}/{app}/{name}")));
        match store.get(&at).await {
            Ok(r) => Ok(Some(r.bytes().await?)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e),
        }
        .with_context(|| format!("reading {at}"))
    };
    let (recreated, restored) = (marker("recreated").await?, marker("restored").await?);
    let epoch = wasmkeep_server::blobs::epoch(recreated.as_deref(), restored.as_deref());

    let mut keys = Keys::load(store, root, secrets).await?;
    let mut looked = file_inventory::list(store.as_ref(), root, &epoch, width);
    let mut all = Inventory::default();
    while let Some(entry) = looked.try_next().await? {
        let file = match entry {
            Entry::Elsewhere => {
                all.elsewhere += 1;
                continue;
            }
            Entry::Gone => {
                all.gone += 1;
                continue;
            }
            Entry::File(file) => file,
        };
        let rel = format!("{epoch}/{}", file.rel);
        let bytes = file.meta.size;
        all.files += 1;
        all.bytes += bytes;
        if bytes > LARGE {
            all.large += 1;
            all.large_bytes += bytes;
            // The parts, and the requests that begin and end them.
            all.writes += bytes.div_ceil(PART) + 2;
        } else {
            all.writes += 1;
        }
        let form = file.form();
        let marked = !matches!(form, Ok(FileForm::Plain));
        if marked {
            all.marked.add(&rel, all_names);
        }
        if keys.current.is_some() {
            match form {
                Ok(FileForm::Sealed { header, number }) => {
                    all.sealed.add(bytes);
                    all.by_key.entry(number).or_default().add(bytes);
                    match keys
                        .check(root, &file, header, number)
                        .await
                        .with_context(|| format!("checking {rel}"))?
                    {
                        Header::Opened => all.checked += 1,
                        Header::Unknown => {}
                        Header::Missing => all.missing.add(&rel, all_names),
                        Header::Bad => all.bad.add(&rel, all_names),
                    }
                    continue;
                }
                Err(SealedError::LaterForm(_)) => {
                    all.later.add(&rel, all_names);
                    all.later_bytes += bytes;
                    continue;
                }
                _ => {}
            }
        }
        all.plain.add(bytes);
        if marked {
            all.plain_marked.add(&rel, all_names);
        }
        if keys.only {
            all.refused.add(&rel, all_names);
        }
        if file.too_large {
            all.too_large.add(&rel, all_names);
        }
    }
    Ok(all)
}

/// By the app's line, before any file: one that says nothing of files has them in the clear,
/// whatever they begin with.
/// A file cannot choose which numbers to fetch. Only listed copies at or
/// below the current number can be read. History has its own lower bound.
struct Keys<'a> {
    keys: StateKeys,
    secrets: &'a [SecretsKey],
    /// The data key number in use, of an app whose files are encrypted.
    current: Option<u64>,
    /// It takes no file in the clear.
    only: bool,
    listed: Option<BTreeSet<u64>>,
    opened: BTreeMap<u64, DataKey>,
}

enum Header {
    Opened,
    Unknown,
    Missing,
    Bad,
}

impl<'a> Keys<'a> {
    async fn load(
        store: &Store,
        root: &StateRoot,
        secrets: &'a [SecretsKey],
    ) -> anyhow::Result<Self> {
        let keys = StateKeys::new(store.clone(), root.prefix(), root.tenant(), root.app());
        let mut opened = BTreeMap::new();
        let current = if secrets.is_empty() {
            keys.current().await?
        } else {
            keys.read_current(secrets).await?.map(|(line, key)| {
                opened.insert(line.number, key);
                line
            })
        };
        Ok(Self {
            keys,
            secrets,
            current: current
                .filter(|line| line.files.is_some())
                .map(|line| line.number),
            only: current
                .and_then(|line| line.files)
                .is_some_and(|files| files.used == FilesUse::SealedOnly),
            listed: None,
            opened,
        })
    }

    async fn check(
        &mut self,
        root: &StateRoot,
        file: &File,
        header: usize,
        number: u64,
    ) -> anyhow::Result<Header> {
        if self.current.is_none_or(|n| number > n) {
            return Ok(Header::Missing);
        }
        if !self.opened.contains_key(&number) {
            if self.listed.is_none() {
                let keys = self.keys.list().await?;
                self.listed = Some(
                    keys.into_iter()
                        .filter_map(|(n, k)| (!k.under.is_empty()).then_some(n))
                        .collect(),
                );
            }
            if self
                .listed
                .as_ref()
                .is_none_or(|keys| !keys.contains(&number))
            {
                return Ok(Header::Missing);
            }
        }
        if header as u64 > file.meta.size {
            return Ok(Header::Bad);
        }
        if self.secrets.is_empty() || header > file.first.len() {
            return Ok(Header::Unknown);
        }
        let key = match self.opened.entry(number) {
            std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::btree_map::Entry::Vacant(e) => {
                e.insert(self.keys.read(self.secrets, number).await?)
            }
        };
        let name = object_name(root, &file.rel)?;
        Ok(
            match SealedFile::open([&*key], &name, &file.first, file.meta.size, 0) {
                Ok(_) => Header::Opened,
                Err(_) => Header::Bad,
            },
        )
    }
}

impl Inventory {
    fn json(&self, tenant: &str, app: &str, condition: Option<bool>) -> Value {
        let by_key: BTreeMap<_, _> = self
            .by_key
            .iter()
            .map(|(n, c)| (*n, json!({"files":c.files, "bytes":c.bytes})))
            .collect();
        json!({
            "app": format!("{tenant}/{app}"),
            "files": self.files,
            "bytes": self.bytes,
            "large_files": self.large,
            "large_bytes": self.large_bytes,
            "marked_files": self.marked.count,
            "marked_keys": self.marked.keys,
            "plain_files": self.plain.files,
            "plain_bytes": self.plain.bytes,
            "sealed_files": self.sealed.files,
            "sealed_bytes": self.sealed.bytes,
            "by_key": by_key,
            "headers_checked": self.checked,
            "plain_marked_keys": self.plain_marked.keys,
            "too_large_keys": self.too_large.keys,
            "later_files": self.later.count,
            "later_bytes": self.later_bytes,
            "later_keys": self.later.keys,
            "missing_key_files": self.missing.keys,
            "bad_header_keys": self.bad.keys,
            "refused_plain_keys": self.refused.keys,
            "files_elsewhere": self.elsewhere,
            "files_gone": self.gone,
            "rewrite": {
                "reads": self.files,
                "writes": self.writes,
                "bytes_read": self.bytes,
                "bytes_written": self.bytes,
            },
            "complete_if_match": condition,
        })
    }

    fn text(&self, tenant: &str, app: &str, condition: Option<bool>) -> String {
        let mut out = String::new();
        let _ = writeln!(
            out,
            "{tenant}/{app}: {} files, {}",
            self.files,
            size(self.bytes)
        );
        let _ = writeln!(
            out,
            "  over 16 MiB, written in parts: {} ({})",
            self.large,
            size(self.large_bytes)
        );
        let _ = writeln!(
            out,
            "  beginning with the bytes WKSEAL and a zero: {}",
            self.marked.count
        );
        let _ = writeln!(
            out,
            "  plain: {} files, {} bytes",
            self.plain.files, self.plain.bytes
        );
        let _ = writeln!(
            out,
            "  sealed by header: {} files, {} stored bytes",
            self.sealed.files, self.sealed.bytes
        );
        for (number, count) in &self.by_key {
            let _ = writeln!(
                out,
                "    key {number}: {} files, {} bytes",
                count.files, count.bytes
            );
        }
        if self.sealed.files > 0 {
            let _ = writeln!(
                out,
                "  headers opened: {}/{}",
                self.checked, self.sealed.files
            );
            if self.checked < self.sealed.files {
                let _ = writeln!(
                    out,
                    "  Counts include unchecked headers. Use --secrets-key to check those that fit in 1,024 bytes."
                );
            }
        }
        self.plain_marked
            .show(&mut out, "plain files that begin with WKSEAL and a zero");
        self.too_large.show(&mut out, "over 5 GiB once sealed");
        self.later.show(
            &mut out,
            &format!(
                "later form ({} stored bytes). Use a newer wasmkeep",
                self.later_bytes
            ),
        );
        self.missing
            .show(&mut out, "key number absent from the app");
        self.bad.show(&mut out, "header does not open");
        self.refused.show(
            &mut out,
            "in the clear, which this app does not take: its nodes refuse them, and something else \
             wrote them",
        );
        if self.elsewhere > 0 {
            let _ = writeln!(
                out,
                "  not counted, under another epoch or key: {}",
                self.elsewhere
            );
        }
        if self.gone > 0 {
            let _ = writeln!(out, "  not counted, deleted while this ran: {}", self.gone);
        }
        let _ = writeln!(
            out,
            "  to write every file once more: {} read and {} write requests, {} each way",
            self.files,
            self.writes,
            size(self.bytes)
        );
        let _ = writeln!(
            out,
            "  the last request of a write in parts takes a condition: {}",
            match condition {
                Some(true) => "yes",
                Some(false) => "no (docs/build/files.md, \"Writing over a file\")",
                None => "not asked (--probe)",
            }
        );
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sealed_app::{seal_files, seal_line, secrets_key};
    use object_store::memory::InMemory;
    use wasmkeep_server::sealed::{DataKey, DataKeyId, file::seal_file};
    use wasmkeep_server::state_keys::Use;

    async fn inventory(
        store: &Store,
        prefix: &str,
        tenant: &str,
        app: &str,
    ) -> anyhow::Result<Inventory> {
        scan(
            store,
            &StateRoot::new(prefix, tenant, app),
            &[],
            NonZeroUsize::MIN,
            true,
        )
        .await
    }

    async fn put(store: &Store, key: &str, body: Vec<u8>) {
        store.put(&Path::from(key), body.into()).await.unwrap();
    }

    #[tokio::test]
    async fn the_files_of_an_app_are_counted_and_none_is_changed() {
        let store: Store = Arc::new(InMemory::new());
        let epoch = wasmkeep_server::blobs::epoch(None, None);
        let front = format!("p/state/acme/shop/blobs/{epoch}/_front/main/0");
        put(&store, &format!("{front}/empty"), vec![]).await;
        put(&store, &format!("{front}/short"), b"WKSEAL".to_vec()).await;
        put(&store, &format!("{front}/text"), b"WKSEALED, not".to_vec()).await;
        put(
            &store,
            &format!("{front}/marked"),
            b"WKSEAL\0\x07x".to_vec(),
        )
        .await;
        put(&store, &format!("{front}/limit"), vec![1; 16 << 20]).await;
        put(&store, &format!("{front}/large"), vec![1; (16 << 20) + 1]).await;
        // Neither another epoch's files count, nor another app's.
        let old = "p/state/acme/shop/blobs/00112233aabbccdd/_front/main/0/old";
        put(&store, old, b"WKSEAL\0".to_vec()).await;
        let other = format!("p/state/acme/shop2/blobs/{epoch}/_front/main/0/x");
        put(&store, &other, b"x".to_vec()).await;
        let listed = async || {
            let all: Vec<_> = store.list(None).try_collect().await.unwrap();
            let mut all: Vec<_> = all.into_iter().map(|m| (m.location, m.e_tag)).collect();
            all.sort();
            all
        };
        let before = listed().await;

        let found = inventory(&store, "p", "acme", "shop").await.unwrap();
        let large = (16 << 20) + 1;
        assert_eq!(
            found,
            Inventory {
                files: 6,
                bytes: 6 + 13 + 9 + (16 << 20) + large,
                large: 1,
                large_bytes: large,
                marked: Names {
                    count: 1,
                    keys: BTreeSet::from([format!("{epoch}/_front/main/0/marked")])
                },
                plain_marked: Names {
                    count: 1,
                    keys: BTreeSet::from([format!("{epoch}/_front/main/0/marked")])
                },
                plain: Count {
                    files: 6,
                    bytes: 6 + 13 + 9 + (16 << 20) + large
                },
                elsewhere: 1,
                gone: 0,
                // Five of one request; one in three parts, begun and ended.
                writes: 5 + 5,
                ..Default::default()
            }
        );
        assert_eq!(listed().await, before);
        let text = found.text("acme", "shop", None);
        assert!(text.contains("6 read and 10 write requests"), "{text}");
        assert!(text.contains("not asked (--probe)"), "{text}");
        let json = found.json("acme", "shop", Some(true));
        assert_eq!(json["rewrite"]["writes"], 10);
        assert_eq!(json["complete_if_match"], true);
    }

    /// A recreated app has the files of its new life alone.
    #[tokio::test]
    async fn the_current_epoch_is_the_one_the_apps_markers_name() {
        let store: Store = Arc::new(InMemory::new());
        put(&store, "apps/acme/shop/recreated", b"again".to_vec()).await;
        let (first, now) = (
            wasmkeep_server::blobs::epoch(None, None),
            wasmkeep_server::blobs::epoch(Some(b"again"), None),
        );
        assert_ne!(first, now);
        for (epoch, key) in [(&first, "a"), (&first, "b"), (&now, "c")] {
            let at = format!("state/acme/shop/blobs/{epoch}/_front/main/0/{key}");
            put(&store, &at, b"x".to_vec()).await;
        }
        let found = inventory(&store, "", "acme", "shop").await.unwrap();
        assert_eq!((found.files, found.elsewhere), (1, 2));
    }

    #[tokio::test]
    async fn plain_marked_names_are_bounded_only_in_text() {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let epoch = wasmkeep_server::blobs::epoch(None, None);
        for n in 0..12 {
            let path = Path::from(format!(
                "state/t/a/blobs/{epoch}/_front/main/0/marked-{n:02}"
            ));
            store
                .put(&path, b"WKSEAL\0".as_slice().into())
                .await
                .unwrap();
        }
        let found = inventory(&store, "", "t", "a").await.unwrap();
        let json = found.json("t", "a", None);
        assert_eq!(json["marked_keys"].as_array().unwrap().len(), 12);
        assert_eq!(json["plain_files"], 12);
        assert_eq!(json["plain_bytes"], 84);
        assert_eq!(json["plain_marked_keys"], json["marked_keys"]);
        let text = found.text("t", "a", None);
        assert!(
            text.contains("and 2 more") && !text.contains("marked-10"),
            "{text}"
        );
    }

    #[tokio::test]
    async fn the_line_and_the_header_tell_different_things() {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let root = StateRoot::new("p", "t", "a");
        let dir = tempfile::tempdir().unwrap();
        let (secret, _) = secrets_key(dir.path(), "secret");
        let keys = seal_line(&store, &root, &secret, Use::Sealed).await;
        seal_files(&keys, &secret).await;
        let own = std::slice::from_ref(&secret);
        let first = keys.read(own, 0).await.unwrap();
        let second = keys.rotate(own, 0).await.unwrap();
        let missing = DataKey::new(9, DataKeyId::new([9; 16]), &[7; 32]);
        let epoch = wasmkeep_server::blobs::epoch(None, None);
        let front = format!("{epoch}/_front/main/0");
        let put = async |key: &str, bytes: Vec<u8>| {
            let path = Path::parse(format!("p/state/t/a/blobs/{front}/{key}")).unwrap();
            store.put(&path, bytes.into()).await.unwrap();
        };
        for (key, data) in [("a~b/x", &first), ("y", &second), ("z", &missing)] {
            let name = object_name(&root, &format!("_front/main/0/{key}")).unwrap();
            let file = seal_file(data, &name, "text/plain", b"").unwrap();
            put(key, file).await;
        }
        put("later", b"WKSEAL\0\x04".to_vec()).await;
        put("tiny", b"a".to_vec()).await;
        let found = inventory(&store, "p", "t", "a").await.unwrap();
        let json = found.json("t", "a", None);
        assert_eq!(json["plain_files"], 1);
        assert_eq!(json["sealed_files"], 3);
        assert_eq!(json["sealed_bytes"], 462);
        assert_eq!(json["by_key"]["0"], json!({"files":1,"bytes":154}));
        assert_eq!(json["by_key"]["1"], json!({"files":1,"bytes":154}));
        assert_eq!(json["refused_plain_keys"], json!([format!("{front}/tiny")]));
        assert_eq!(json["later_files"], 1);
        assert_eq!(json["later_bytes"], 8);
        assert_eq!(json["later_keys"], json!([format!("{front}/later")]));
        assert_eq!(json["missing_key_files"], json!([format!("{front}/z")]));
        assert_eq!(json["headers_checked"], 0);
        let checked = scan(&store, &root, own, NonZeroUsize::MIN, false)
            .await
            .unwrap();
        assert_eq!(checked.checked, 2);
        assert_eq!(checked.missing, found.missing);
    }

    #[tokio::test]
    async fn a_header_beyond_the_first_kib_is_counted_but_not_checked() {
        let store: Store = Arc::new(InMemory::new());
        let root = StateRoot::new("", "t", "a");
        let dir = tempfile::tempdir().unwrap();
        let (secret, _) = secrets_key(dir.path(), "secret");
        let keys = seal_line(&store, &root, &secret, Use::Sealed).await;
        seal_files(&keys, &secret).await;
        let own = std::slice::from_ref(&secret);
        let data = keys.read(own, 0).await.unwrap();
        let epoch = wasmkeep_server::blobs::epoch(None, None);
        let front = format!("state/t/a/blobs/{epoch}/_front/main/0");
        let name = object_name(&root, "_front/main/0/long").unwrap();
        let long = seal_file(&data, &name, &"a".repeat(1024), b"").unwrap();
        put(&store, &format!("{front}/long"), long).await;
        let wrong = seal_file(&data, &name, "text/plain", b"").unwrap();
        put(&store, &format!("{front}/wrong"), wrong).await;
        let found = scan(&store, &root, own, NonZeroUsize::MIN, true)
            .await
            .unwrap();
        assert_eq!(found.sealed.files, 2);
        assert_eq!(found.checked, 0);
        assert_eq!(
            found.json("t", "a", None)["bad_header_keys"],
            json!([format!("{epoch}/_front/main/0/wrong")])
        );
    }
}
