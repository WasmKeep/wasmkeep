//! `wasmkeep cluster records backfill`: the ended index of the actors
//! that ended before the removal was built
//! ([ADR 0054](../../../docs/adr/0054-ownership-records-that-are-removed.md),
//! section 5). Such an actor has no `ended/` entry, so neither idle expiry
//! nor the removal pass knows it. The command lists the app's `owners/`
//! page by page and, for each record not written for the age, lists the
//! first page of its actor's history: an empty one, or the two objects a
//! delete or a compaction leaves, optionally followed by a possible fence, get
//! an entry at the record's generation (one read of the record for it).
//! It never removes anything: the nodes judge each entry under a hold, and
//! a compacted live actor costs one acquisition and one restore, once,
//! before its entry is cleared. Resumable from the key it prints,
//! idempotent, and refused below the floor 0.15 or beside a live node
//! without `records-removed`. A record whose key segment is shortened
//! with a hash (a long name) is left and counted: an entry needs the name
//! in its body for the pass to address the actor (ADR 0054, amendment
//! 18), and the key does not give it.

use std::fmt::Write as _;
use std::sync::Arc;

use clap::{Args, Subcommand};
use wasmkeep_cluster::app_format::floor::Minor;
use wasmkeep_cluster::control::Keys as _;
use wasmkeep_cluster::lease::Bucket as _;
use wasmkeep_cluster::node_lease::OwnerObject;
use wasmkeep_cluster::object_store::ObjectStoreBucket;
use wasmkeep_cluster::removal;
use wasmkeep_cluster::replication::Listing;
use wasmkeep_cluster::state_root::{Family, StateRoot};
use wasmkeep_cluster::store::Store as _;
use wasmkeep_cluster::upgrade::{self, Blocked};

/// `wasmkeep cluster records`.
#[derive(Debug, Subcommand)]
pub enum RecordsCommand {
    /// Write the ended index (ADR 0054) for the actors of an app that
    /// ended before 0.15: deleted, or woken and never written. For each
    /// ownership record not written for --age-secs whose actor's history
    /// is empty, or a delete's or a compaction's two objects, an entry at
    /// the record's generation. Removes nothing: the nodes judge each
    /// entry under a hold, and remove the record, its history and the
    /// entry of an actor that has ended. Refused while the app's upgrade
    /// floor is below 0.15 or a live node of it does not announce
    /// `records-removed`. Idempotent, and resumable with --after from the
    /// key it prints. Without --yes it prints the counts, writes nothing
    /// and exits with 2.
    Backfill(BackfillArgs),
}

/// `wasmkeep cluster records backfill`.
#[derive(Debug, Args)]
pub struct BackfillArgs {
    /// Bucket shared by the cluster: s3://BUCKET[/PREFIX] (credentials from
    /// the AWS_* environment variables).
    #[arg(long)]
    pub bucket: String,

    /// The app, TENANT/APP.
    #[arg(long, value_parser = crate::parse_app)]
    pub app: (String, String),

    /// Start after this record (`CLASS/NAME`, as printed by an earlier
    /// run).
    #[arg(long, value_name = "CLASS/NAME")]
    pub after: Option<String>,

    /// How long a record must not have been written: the nodes'
    /// `--ended-record-age-secs` (a day by default, two hours at least).
    #[arg(long, value_name = "SECS", default_value_t = 86_400, value_parser = clap::value_parser!(u64).range(7_200..))]
    pub age_secs: u64,

    /// Tests only (the mixed-version check): --age-secs in milliseconds,
    /// below its two-hour least.
    #[arg(long, value_name = "MS", hide = true)]
    pub age_ms_for_tests: Option<u64>,

    /// Write the entries; without it, print the counts and exit with 2.
    #[arg(long)]
    pub yes: bool,
}

/// What a run printed, and its exit code (0 done, 2 counted only).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outcome {
    /// The lines to print.
    pub out: String,
    /// The exit code.
    pub code: u8,
}

/// The machine's clock (ms since the epoch).
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Counts of one run.
#[derive(Debug, Default)]
struct Counts {
    records: u64,
    young: u64,
    hashed: u64,
    held: u64,
    shaped: u64,
    written: u64,
    other: u64,
}

/// Runs the backfill for `tenant/app` under `prefix` of `store`, as a
/// `wasmkeep` of minor version `writer` (this build's when `None`; tests
/// give another), from just after the record `after` (`CLASS/NAME`).
///
/// # Errors
/// Refused (the floor, a live node, this `wasmkeep`'s version), or the
/// bucket did not answer: the key to resume from is in the message.
#[allow(clippy::too_many_arguments)]
pub async fn backfill(
    store: Arc<dyn object_store::ObjectStore>,
    prefix: &str,
    tenant: &str,
    app: &str,
    after: Option<&str>,
    age_ms: u64,
    yes: bool,
    writer: Option<Minor>,
) -> anyhow::Result<Outcome> {
    let name = format!("{tenant}/{app}");
    let this = writer
        .map_or_else(upgrade::this_minor, Ok)
        .map_err(anyhow::Error::msg)?;
    let readers = wasmkeep_server::apps::AppRef::new(Arc::clone(&store), prefix, tenant, app)
        .readers()
        .await?;
    readers
        .writer(this)
        .map_err(|why| anyhow::anyhow!("{name}: {why}"))?;
    match readers.gate(&upgrade::RECORDS_REMOVED) {
        Ok(()) => {}
        Err(Blocked::Floor { floor, .. }) => anyhow::bail!(
            "{name}: its upgrade floor is {floor}, and ended actors' records are removed only \
             once it is {}: nodes below it cannot read the ended index. Run `wasmkeep cluster \
             upgrade finalize` once every node runs {} or later, then this command. Nothing \
             was written",
            removal::SINCE,
            removal::SINCE
        ),
        Err(blocked) => anyhow::bail!("{name}: {blocked}. Nothing was written"),
    }
    let bucket = ObjectStoreBucket::new(store, prefix.to_owned());
    let root = StateRoot::new("", tenant, app);
    let owners = format!("{}/", root.base(Family::Owners));
    let mut from = after.map(|a| format!("{owners}{a}"));
    let mut counts = Counts::default();
    let now = now_ms();
    let mut out = String::new();
    loop {
        let page = bucket
            .list_page(&owners, from.as_deref(), wasmkeep_cluster::store::PAGE)
            .await
            .map_err(|e| {
                anyhow::anyhow!(
                    "{name}: listing the ownership records: {e}; resume with --after {}",
                    resume(&owners, from.as_deref())
                )
            })?;
        for meta in &page.objects {
            let Some((class, record)) = meta
                .key
                .strip_prefix(&owners)
                .and_then(|rest| rest.split_once('/'))
                .filter(|(c, r)| !c.is_empty() && !r.is_empty() && !r.contains('/'))
            else {
                continue;
            };
            counts.records += 1;
            if now.saturating_sub(meta.modified_ms) < age_ms {
                counts.young += 1;
                continue;
            }
            // A long name shortened with a hash: an entry here would have
            // no body to name the actor by (#610), and would replace, at the
            // same key, one its release wrote with the name. Left.
            if wasmkeep_storage::decode_segment(record).is_none() {
                counts.hashed += 1;
                continue;
            }
            let entry = judge(&bucket, &root, class, record, &meta.key)
                .await
                .map_err(|e| {
                    anyhow::anyhow!(
                        "{name}: {e}; resume with --after {}",
                        resume(&owners, from.as_deref())
                    )
                })?;
            match entry {
                Judged::Entry(key) => {
                    counts.shaped += 1;
                    if yes {
                        bucket.put_empty(&key).await.map_err(|e| {
                            anyhow::anyhow!(
                                "{name}: writing {key}: {e}; resume with --after {}",
                                resume(&owners, from.as_deref())
                            )
                        })?;
                        counts.written += 1;
                    }
                }
                Judged::Held => counts.held += 1,
                Judged::Other => counts.other += 1,
            }
        }
        match page.next {
            Some(next) => {
                if yes {
                    let _ = writeln!(
                        out,
                        "{name}: up to {}",
                        next.strip_prefix(&owners).unwrap_or(&next)
                    );
                }
                from = Some(next);
            }
            None => break,
        }
    }
    let _ = writeln!(
        out,
        "{name}: {} ownership records: {} written within the age, {} held or removing, {} with \
         history; {} ended-shaped{}.",
        counts.records,
        counts.young,
        counts.held,
        counts.other,
        counts.shaped,
        if yes {
            format!(", {} entries written", counts.written)
        } else {
            String::new()
        }
    );
    if counts.hashed > 0 {
        let _ = writeln!(
            out,
            "{name}: {} named by a hash, left: a long name's record key does not give the \
             name back, so its entry is written by the node that releases it.",
            counts.hashed
        );
    }
    if !yes {
        let _ = writeln!(
            out,
            "Nothing written: run again with --yes to write their entries."
        );
        return Ok(Outcome { out, code: 2 });
    }
    Ok(Outcome { out, code: 0 })
}

/// The record a run resumes after, as `--after` takes it.
fn resume(owners: &str, from: Option<&str>) -> String {
    from.and_then(|f| f.strip_prefix(owners))
        .unwrap_or("")
        .to_owned()
}

/// What one old record's actor gets.
enum Judged {
    /// An entry, at this key.
    Entry(String),
    /// Held, carrying a pointer, or a removal's mark: left alone.
    Held,
    /// History outside the candidate shapes, unreadable, or gone: left alone.
    Other,
}

/// One old record: the first page of its actor's history, then, for an
/// ended shape, the record itself.
async fn judge(
    bucket: &ObjectStoreBucket,
    root: &StateRoot,
    class: &str,
    record: &str,
    key: &str,
) -> anyhow::Result<Judged> {
    let history = format!(
        "{}/",
        root.key(Family::History, &format!("{class}/{record}"))
    );
    let page = bucket
        .list_page(&history, None, wasmkeep_cluster::store::PAGE)
        .await
        .map_err(|e| anyhow::anyhow!("listing {history}: {e}"))?;
    if !ended_shaped(
        page.next.is_some(),
        page.objects
            .iter()
            .filter_map(|m| m.key.strip_prefix(&history)),
    ) {
        return Ok(Judged::Other);
    }
    let Some((body, _)) = bucket
        .get(key)
        .await
        .map_err(|e| anyhow::anyhow!("reading {key}: {e}"))?
    else {
        return Ok(Judged::Other);
    };
    Ok(match OwnerObject::decode(&body) {
        Some(OwnerObject::Record(r)) if r.holder.is_none() && !r.carries() => {
            Judged::Entry(removal::ended_key(root, class, record, r.generation))
        }
        Some(OwnerObject::Record(_) | OwnerObject::Removed(_)) => Judged::Held,
        None => Judged::Other,
    })
}

/// Whether a history's first page (`more`: it has another) is an ended
/// actor's shape as a listing shows it: empty, or one segment and the
/// snapshot at the same position, with at most one possible fence (only a
/// restore under a hold decides).
fn ended_shaped<'k>(more: bool, keys: impl Iterator<Item = &'k str>) -> bool {
    if more {
        return false;
    }
    let keys: Vec<&str> = keys.collect();
    let listing = Listing::from_keys(keys.iter().copied());
    match (
        keys.len(),
        listing.segments.as_slice(),
        listing.snapshots.as_slice(),
    ) {
        (0, [], []) => true,
        (2, [segment], [snapshot]) => segment.id == *snapshot,
        (3, _, _) => removal::possible_fence(&listing, keys.len()).is_some(),
        _ => false,
    }
}

impl RecordsCommand {
    /// The bucket the command names.
    pub fn bucket(&self) -> &str {
        let Self::Backfill(args) = self;
        &args.bucket
    }
}

/// `wasmkeep cluster records` on the bucket `store` (opened by the
/// caller, with the checks every writing command makes), under `prefix`:
/// runs the command and exits with its code.
///
/// # Errors
/// What [`backfill`] gives.
pub fn run(
    command: RecordsCommand,
    store: Arc<dyn object_store::ObjectStore>,
    prefix: String,
) -> anyhow::Result<()> {
    let RecordsCommand::Backfill(args) = command;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let outcome = rt.block_on(backfill(
        store,
        &prefix,
        &args.app.0,
        &args.app.1,
        args.after.as_deref(),
        args.age_ms_for_tests
            .unwrap_or(args.age_secs.saturating_mul(1_000)),
        args.yes,
        None,
    ))?;
    print!("{}", outcome.out);
    if outcome.code != 0 {
        use std::io::Write as _;
        let _ = std::io::stdout().flush();
        std::process::exit(i32::from(outcome.code));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use object_store::ObjectStoreExt as _;
    use object_store::memory::InMemory;
    use wasmkeep_cluster::replication::{Segment, SegmentId, segment_key, snapshot_key};

    use super::*;

    const FOURTEEN: Minor = Minor {
        major: 0,
        minor: 14,
    };

    async fn put(store: &Arc<dyn object_store::ObjectStore>, key: &str, body: &[u8]) {
        store.put(&key.into(), body.to_vec().into()).await.unwrap();
    }

    async fn keys(store: &Arc<dyn object_store::ObjectStore>, prefix: &str) -> Vec<String> {
        use futures_util::TryStreamExt as _;
        let mut keys: Vec<String> = store
            .list(Some(&prefix.into()))
            .map_ok(|m| m.location.to_string())
            .try_collect()
            .await
            .unwrap();
        keys.sort();
        keys
    }

    #[test]
    fn backfill_includes_a_possible_fence_directly_above_a_snapshot() {
        let at = SegmentId {
            generation: 3,
            txid: 5,
        };
        let seg = segment_key(&Segment {
            id: at,
            parent_generation: 2,
        });
        let snap = snapshot_key(at);
        let other = snapshot_key(SegmentId {
            generation: 3,
            txid: 4,
        });
        assert!(ended_shaped(false, std::iter::empty()));
        assert!(ended_shaped(
            false,
            [seg.as_str(), snap.as_str()].into_iter()
        ));
        let child = |parent_generation| {
            segment_key(&Segment {
                id: SegmentId {
                    generation: 5,
                    txid: 6,
                },
                parent_generation,
            })
        };
        for (parent, expected) in [(3, true), (4, false)] {
            let fence = child(parent);
            let keys = [fence.as_str(), snap.as_str(), seg.as_str()];
            assert_eq!(ended_shaped(false, keys.into_iter()), expected);
            assert!(!ended_shaped(true, keys.into_iter()));
        }
        assert!(!ended_shaped(
            true,
            [seg.as_str(), snap.as_str()].into_iter()
        ));
        assert!(!ended_shaped(
            false,
            [seg.as_str(), other.as_str()].into_iter()
        ));
        assert!(!ended_shaped(false, [seg.as_str()].into_iter()));
        assert!(!ended_shaped(
            false,
            [seg.as_str(), snap.as_str(), "x"].into_iter()
        ));
    }

    /// Refused below the floor 0.15; counted without --yes; then entries
    /// for the deleted and the never-written actors only, resumable.
    #[tokio::test]
    async fn the_backfill_is_gated_counts_then_writes_entries_for_ended_shapes() {
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let floor_key = "formats/acme/shop/floor";
        put(
            &store,
            floor_key,
            &wasmkeep_cluster::app_format::floor::encode(FOURTEEN),
        )
        .await;
        let at = SegmentId {
            generation: 3,
            txid: 5,
        };
        let seg = segment_key(&Segment {
            id: at,
            parent_generation: 2,
        });
        // `deleted`: a delete's two objects, released at 4.
        put(
            &store,
            "state/acme/shop/owners/c/deleted",
            b"wasmkeep-owner 1\n- -\n4\n",
        )
        .await;
        put(
            &store,
            &format!("state/acme/shop/actors/c/deleted/{seg}"),
            b"",
        )
        .await;
        put(
            &store,
            &format!("state/acme/shop/actors/c/deleted/{}", snapshot_key(at)),
            b"",
        )
        .await;
        // `never`: no history at all, released at 2.
        put(
            &store,
            "state/acme/shop/owners/c/never",
            b"wasmkeep-owner 1\n- -\n2\n",
        )
        .await;
        // `live`: more history.
        put(
            &store,
            "state/acme/shop/owners/c/live",
            b"wasmkeep-owner 1\n- -\n9\n",
        )
        .await;
        for txid in 1..4 {
            let key = segment_key(&Segment {
                id: SegmentId {
                    generation: 9,
                    txid,
                },
                parent_generation: 9,
            });
            put(&store, &format!("state/acme/shop/actors/c/live/{key}"), b"").await;
        }
        // `held`: no history, but a holder.
        put(
            &store,
            "state/acme/shop/owners/c/held",
            b"wasmkeep-owner 1\nn1 beef\n7\n",
        )
        .await;
        // A long name shortened with a hash, no history (#610): an entry
        // would have no body to name it by, and one written by its
        // release, at the same key, would lose its body. Left.
        let hashed = wasmkeep_storage::encode_segment(&"h".repeat(240));
        assert!(wasmkeep_storage::decode_segment(&hashed).is_none());
        put(
            &store,
            &format!("state/acme/shop/owners/c/{hashed}"),
            b"wasmkeep-owner 1\n- -\n3\n",
        )
        .await;
        let run = async |yes, after: Option<&str>, age_ms, writer| {
            backfill(
                Arc::clone(&store),
                "",
                "acme",
                "shop",
                after,
                age_ms,
                yes,
                Some(writer),
            )
            .await
        };
        let e = run(true, None, 0, removal::SINCE).await.unwrap_err();
        assert!(format!("{e:#}").contains("upgrade floor is 0.14"), "{e:#}");
        put(
            &store,
            floor_key,
            &wasmkeep_cluster::app_format::floor::encode(removal::SINCE),
        )
        .await;
        // A 0.14 `wasmkeep` may not write under the floor 0.15.
        assert!(run(true, None, 0, FOURTEEN).await.is_err());
        // Young records are left.
        let young = run(true, None, 3_600_000, removal::SINCE).await.unwrap();
        assert!(
            young.out.contains("5 written within the age"),
            "{}",
            young.out
        );
        assert!(keys(&store, "state/acme/shop/ended").await.is_empty());

        let counted = run(false, None, 0, removal::SINCE).await.unwrap();
        assert_eq!(counted.code, 2);
        assert!(counted.out.contains("2 ended-shaped"), "{}", counted.out);
        assert!(keys(&store, "state/acme/shop/ended").await.is_empty());

        let done = run(true, None, 0, removal::SINCE).await.unwrap();
        assert_eq!(done.code, 0, "{}", done.out);
        assert!(done.out.contains("1 held"), "{}", done.out);
        assert!(done.out.contains("1 named by a hash, left"), "{}", done.out);
        assert_eq!(
            keys(&store, "state/acme/shop/ended").await,
            vec![
                "state/acme/shop/ended/c/deleted/00000000000000000004".to_owned(),
                "state/acme/shop/ended/c/never/00000000000000000002".to_owned(),
            ]
        );
        // Resumed after `deleted`: only the records after it.
        let resumed = run(true, Some("c/deleted"), 0, removal::SINCE)
            .await
            .unwrap();
        assert!(
            resumed.out.contains("4 ownership records"),
            "{}",
            resumed.out
        );
        // Idempotent.
        assert_eq!(
            keys(&store, "state/acme/shop/ended").await.len(),
            2,
            "{}",
            resumed.out
        );
    }
}
