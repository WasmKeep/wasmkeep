//! Writes an app of ACTORS actors of SEGMENTS segments each, and a deploy, to
//! the bucket the `AWS_*` variables open: what `bench/restore.py` backs up
//! and restores. `restore_fixture BUCKET ACTORS SEGMENTS MIB`: MIB of bytes
//! that do not compress in each actor's first segment. No node ran it.

use std::sync::Arc;

use futures_util::{StreamExt as _, TryStreamExt as _};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _};
use wasmkeep_cluster::replication::{Segment, SegmentId, segment_key};
use wasmkeep_storage::{StateDir, Storage, StorageConfig};

/// One actor's history: a first segment, then one small write a segment.
fn history(segments: u64, mib: u64) -> anyhow::Result<Vec<(String, Vec<u8>)>> {
    let dir = tempfile::tempdir()?;
    let state = StateDir {
        dir: "actors".into(),
        scratch: "scratch".into(),
        tenant: "bench".into(),
    };
    let mut db = Storage::new(StorageConfig::new(dir.path()), state).open("counter", "a")?;
    db.exec("CREATE TABLE counts(n INTEGER)", &[])?;
    db.exec("INSERT INTO counts VALUES(1)", &[])?;
    db.exec("CREATE TABLE padding(bytes BLOB)", &[])?;
    for _ in 0..mib {
        db.exec("INSERT INTO padding VALUES(randomblob(1048576))", &[])?;
    }
    db.start_capture()?;
    let mut objects = Vec::new();
    for txid in 1..=segments {
        let changes = if txid == 1 {
            let whole = db.snapshot()?;
            db.take_changes()?;
            whole
        } else {
            db.exec("UPDATE counts SET n = n + 1", &[])?;
            anyhow::Context::context(db.take_changes()?, "no change captured")?
        };
        let segment = Segment {
            id: SegmentId {
                generation: 1,
                txid,
            },
            parent_generation: u64::from(txid > 1),
        };
        let bytes = changes.to_ltx(txid, txid, i64::try_from(txid)? * 100)?;
        objects.push((segment_key(&segment), bytes));
    }
    Ok(objects)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [bucket, actors, segments, mib] = &args[..] else {
        anyhow::bail!("usage: restore_fixture BUCKET ACTORS SEGMENTS MIB");
    };
    let actors = actors.parse::<u64>()?;
    let objects = history(segments.parse()?, mib.parse()?)?;
    let store: Arc<dyn ObjectStore> = Arc::new(
        object_store::aws::AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .build()?,
    );
    for (tail, body) in [
        ("v1/manifest", "wasmkeep-manifest 1\n"),
        ("current", "v1 1 3\n"),
    ] {
        store
            .put(&Path::from(format!("apps/bench/app/{tail}")), body.into())
            .await?;
    }
    let objects = &objects;
    futures_util::stream::iter((0..actors).flat_map(|n| {
        objects.iter().map(move |(tail, bytes)| {
            // The first keeps the name in its database, which an actor
            // restore checks.
            let name = if n == 0 {
                "a".to_owned()
            } else {
                format!("a{n:06}")
            };
            let path = format!("state/bench/app/actors/counter/{name}/{tail}");
            (Path::from(path), bytes.clone())
        })
    }))
    .map(|(path, bytes)| {
        let store = &store;
        async move { store.put(&path, bytes.into()).await }
    })
    .buffer_unordered(if mib == "0" { 16 } else { 1 })
    .try_for_each(|_| async { Ok(()) })
    .await?;
    Ok(())
}
