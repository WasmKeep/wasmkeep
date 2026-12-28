//! `wasmkeep app files`: what files an app has in the bucket, and what it takes to write
//! each once more. It reads, and changes nothing unless told to ask the bucket. A command of
//! its own: `cluster verify` judges a bucket, and never reads a file.

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use futures_util::TryStreamExt as _;
use object_store::{
    GetOptions, GetRange, ObjectMeta, ObjectStore, ObjectStoreExt as _, path::Path,
};
use serde_json::{Value, json};
use wasmkeep_cluster::state_root::StateRoot;

use crate::verify::{file_epoch, keys_under, size};

type Store = Arc<dyn ObjectStore>;

/// What sealed state begins with, whatever its version. An app's own file may too.
const MARK: &[u8] = b"WKSEAL\0";
/// A write above this goes to the bucket in parts of [`PART`] bytes.
const LARGE: u64 = 16 << 20;
const PART: u64 = 8 << 20;
/// Beginnings read at once.
const AT_ONCE: usize = 16;
/// How long the bucket has to say whether it takes a condition.
const ANSWER: Duration = Duration::from_secs(60);
/// Marked files that are named.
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
    /// Print the result as JSON.
    #[arg(long)]
    json: bool,
}

/// The files of an app's current epoch.
#[derive(Debug, Default, PartialEq)]
struct Inventory {
    files: u64,
    bytes: u64,
    /// Over 16 MiB.
    large: u64,
    large_bytes: u64,
    /// Beginning with [`MARK`].
    marked: u64,
    /// The keys of the first of these, below `blobs/`.
    marked_keys: Vec<String>,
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
    let found = rt.block_on(inventory(&store, &prefix, tenant, app))?;
    let condition = if args.probe {
        let requests = crate::open_bucket_files(&args.bucket)?;
        let run = wasmkeep_cluster::control::new_request_id();
        let at = Path::from(whole(&prefix, &format!("probe/app-files-{run}")));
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

fn whole(prefix: &str, key: &str) -> String {
    StateRoot::new(prefix, "t", "a").whole(key)
}

async fn inventory(
    store: &Store,
    prefix: &str,
    tenant: &str,
    app: &str,
) -> anyhow::Result<Inventory> {
    let root = StateRoot::new(prefix, tenant, app);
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

    let folder = root.whole(&format!("{}blobs/", root.bucket()));
    let mut looked = keys_under(store, &folder)
        .map_ok(|(rel, meta)| {
            let current = file_epoch(&rel) == Some(epoch.as_str());
            async move {
                let marked = if current {
                    begins_with_mark(store, &meta).await?
                } else {
                    Some(false)
                };
                anyhow::Ok((rel, meta.size, current, marked))
            }
        })
        .try_buffer_unordered(AT_ONCE);
    let mut all = Inventory::default();
    while let Some((rel, bytes, current, marked)) = looked.try_next().await? {
        if !current {
            all.elsewhere += 1;
            continue;
        }
        let Some(marked) = marked else {
            all.gone += 1;
            continue;
        };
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
        if marked {
            all.marked += 1;
            all.marked_keys.push(rel);
            all.marked_keys.sort();
            all.marked_keys.truncate(NAMED);
        }
    }
    Ok(all)
}

/// Whether the file begins with [`MARK`]: read from its first bytes alone. `None`: it is
/// gone.
async fn begins_with_mark(store: &Store, meta: &ObjectMeta) -> anyhow::Result<Option<bool>> {
    if meta.size < MARK.len() as u64 {
        return Ok(Some(false));
    }
    let options = GetOptions {
        range: Some(GetRange::Bounded(0..MARK.len() as u64)),
        ..GetOptions::default()
    };
    let first = async { store.get_opts(&meta.location, options).await?.bytes().await };
    match first.await {
        Ok(first) => Ok(Some(first == MARK)),
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(e) => Err(e).with_context(|| format!("reading {}", meta.location)),
    }
}

impl Inventory {
    fn json(&self, tenant: &str, app: &str, condition: Option<bool>) -> Value {
        json!({
            "app": format!("{tenant}/{app}"),
            "files": self.files,
            "bytes": self.bytes,
            "large_files": self.large,
            "large_bytes": self.large_bytes,
            "marked_files": self.marked,
            "marked_keys": self.marked_keys,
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
            self.marked
        );
        for key in &self.marked_keys {
            let _ = writeln!(out, "    {key}");
        }
        let more = self.marked - self.marked_keys.len() as u64;
        if more > 0 {
            let _ = writeln!(out, "    and {more} more");
        }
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
                Some(false) => "no (docs/files.md, \"Writing over a file\")",
                None => "not asked (--probe)",
            }
        );
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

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
                marked: 1,
                marked_keys: vec![format!("{epoch}/_front/main/0/marked")],
                elsewhere: 1,
                gone: 0,
                // Five of one request; one in three parts, begun and ended.
                writes: 5 + 5,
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
}
