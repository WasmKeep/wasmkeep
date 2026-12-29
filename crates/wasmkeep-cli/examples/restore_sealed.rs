//! What it costs to encrypt a backup's objects again as they are restored
//! (ADR 0051, section 7), beside a restore that keeps their bytes: the same
//! run, into an empty copy, and into one that has another data key of the same
//! number. In memory, so that no request hides it, on one thread as the
//! command is. `restore_sealed ACTORS SEGMENTS MIB ROUNDS`, as
//! `restore_fixture` has them; it prints a CSV line per restore on stderr.
//!
//! `restore_sealed step BYTES TIMES ROUNDS` times what is done to one object
//! besides, alone: it is opened, its digest taken, and encrypted again. No
//! restore is in that figure.

use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser as _;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _};
use wasmkeep_cli::backup::{Command, execute_with_stores};
use wasmkeep_cluster::replication::{Segment, SegmentId, segment_key};
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_cluster::upgrade::STATE_SEALING_RELEASE;
use wasmkeep_server::state_keys::{Current, StateKeys, Use};
use wasmkeep_storage::{StateDir, Storage, StorageConfig};

#[path = "../tests/support/sealed_app.rs"]
#[allow(clippy::unwrap_used)] // shared with the tests
mod sealed_app;

#[derive(clap::Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

/// One actor's history: a first segment of `mib` that does not compress, then
/// one small write a segment.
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
        let id = SegmentId {
            generation: 1,
            txid,
        };
        let parent_generation = u64::from(txid > 1);
        let name = segment_key(&Segment {
            id,
            parent_generation,
        });
        let at = i64::try_from(txid)? * 100;
        objects.push((name, changes.to_ltx(txid, txid, at)?));
    }
    Ok(objects)
}

fn empty() -> Arc<dyn ObjectStore> {
    Arc::new(InMemory::new())
}

/// What `Settled::write` does to an object whose number the target has as
/// another key, `times` on one of `bytes`, in each of `rounds`.
fn step(bytes: usize, times: u32, rounds: u32) -> anyhow::Result<()> {
    use sha2::Digest as _;
    use wasmkeep_server::sealed::{Accept, DataKey, DataKeyId, ObjectName, Opened, open, seal};
    let keys = [1, 2].map(|n| DataKey::new(0, DataKeyId::new([n; 16]), &[n; 32]));
    let name = ObjectName::history(&StateRoot::new("", "bench", "app"), "counter", "a", "wal/x");
    // Of a file, only its first bytes are looked at. The rest is as good as
    // random to a cipher and a digest whatever it is.
    let mut file = b"LTX1".to_vec();
    file.resize(bytes, 7);
    let object = seal(&keys[0], &name, file)?;
    eprintln!("what,bytes,times,round,microseconds_each");
    for round in 1..=rounds {
        let mut took = Duration::ZERO;
        for _ in 0..times {
            // The restore has read it: not part of the step.
            let read = object.clone();
            let began = Instant::now();
            let opened = open([&keys[0]], &name, read, u64::MAX >> 1, Accept::SealedOnly)?;
            let (Opened::Plain(ltx) | Opened::Sealed { ltx, .. }) = opened;
            let digest = sha2::Sha256::digest(&ltx);
            let again = seal(&keys[1], &name, ltx)?;
            took += began.elapsed();
            std::hint::black_box((digest, again));
        }
        let each = took.as_secs_f64() * 1e6 / f64::from(times);
        eprintln!("step alone: open + digest + encrypt,{bytes},{times},{round},{each:.3}");
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    let words: Vec<String> = std::env::args().skip(1).collect();
    if let [first, bytes, times, rounds] = &words[..]
        && first == "step"
    {
        return step(bytes.parse()?, times.parse()?, rounds.parse()?);
    }
    let args = std::env::args().skip(1).map(|n| n.parse::<u64>());
    let args = args.collect::<Result<Vec<_>, _>>()?;
    let &[actors, segments, mib, rounds] = &args[..] else {
        anyhow::bail!(
            "usage: restore_sealed ACTORS SEGMENTS MIB ROUNDS, or step BYTES TIMES ROUNDS"
        );
    };
    let (live, archive) = (empty(), empty());
    for (tail, body) in [
        ("v1/manifest", "wasmkeep-manifest 1\n"),
        ("current", "v1 1 3\n"),
    ] {
        let at = Path::from(format!("apps/bench/app/{tail}"));
        live.put(&at, body.into()).await?;
    }
    let mut bytes = 0;
    let objects = history(segments, mib)?;
    for n in 0..actors {
        for (tail, body) in &objects {
            bytes += body.len();
            let at = format!("state/bench/app/actors/counter/a{n:06}/{tail}");
            live.put(&Path::from(at), body.clone().into()).await?;
        }
    }
    let root = StateRoot::new("", "bench", "app");
    let dir = tempfile::tempdir()?;
    let (key, file) = sealed_app::secrets_key(dir.path(), "key");
    let file = file.to_string_lossy().into_owned();
    sealed_app::seal_app(&live, &root, &key, Use::SealedOnly).await;
    let common = ["--app", "bench/app", "--secrets-key", file.as_str()];
    let command = |args: &[&str]| {
        let args = [&["restore_sealed"], args, &common].concat();
        Cli::parse_from(args)
            .command
            .as_version(STATE_SEALING_RELEASE)
    };
    let create = command(&["create", "--bucket", "s3://live", "--to", "s3://archive"]);
    execute_with_stores(&create, &live, "", &archive, "", Duration::ZERO).await?;

    let restore = command(&["restore", "--from", "s3://archive", "--bucket", "s3://copy"]);
    eprintln!("objects,mib,actors,mib_each,round,encrypted_again,seconds");
    for round in 1..=rounds {
        for again in [false, true] {
            let copy = empty();
            if again {
                let keys = StateKeys::new(Arc::clone(&copy), "", "bench", "app");
                let own = std::slice::from_ref(&key);
                keys.first(own).await?;
                let [from, to] = [Use::Unused, Use::Sealed].map(|used| Current {
                    number: 0,
                    oldest: 0,
                    used,
                    files: None,
                    turn: wasmkeep_server::state_keys::Turn::default(),
                });
                keys.advance(own, from, to).await?;
            }
            let began = Instant::now();
            execute_with_stores(&restore, &archive, "", &copy, "", Duration::ZERO).await?;
            let seconds = began.elapsed().as_secs_f64();
            eprintln!(
                "{},{},{actors},{mib},{round},{again},{seconds:.3}",
                actors * segments,
                bytes >> 20
            );
        }
    }
    Ok(())
}
