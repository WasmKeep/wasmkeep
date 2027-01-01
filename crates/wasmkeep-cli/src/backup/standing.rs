//! How certain the history of an archived actor is (ADR 0068, section 5), in a run of
//! format 4: what `create` writes in the entry of each actor of an app that goes by its
//! ownership records, and what everybody who reads the entry makes of it.
//!
//! - `read_by`: the head and the stamp of the record that the history was read by. With
//!   `--history all` a run holds the objects that were left out too, so an archive is read as
//!   the bucket is: by the decision, never by the names of its objects alone.
//! - `provisional`: why nothing certified it. Without it, it is certified.
//! - `on_witness`: of a certified one, the node that may have acknowledged writes of it which
//!   the bucket lacks, so the run does too. Its history is not in doubt: nothing refuses it.
//! - `record_etag`: the record's own, of a certified one. While the bucket lists the record
//!   with the same, and the history as it was, the next run says the same without a request.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, ensure};
use object_store::{ObjectMeta, path::Path as Key};
use serde_json::{Value, json};
use wasmkeep_cluster::ancestry::{Stamp, leave_out_by};
use wasmkeep_cluster::app_format::floor::Minor;
use wasmkeep_cluster::replication::{Listing, SegmentId, plan_restore, segment_key, snapshot_key};
use wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;
use wasmkeep_server::history::standing::Looked;
use wasmkeep_server::history::{self};

use super::{Run, WRITTEN_BY, archived_floor, number, same, text};

/// The field of an app's record in a run that says that the app goes by its ownership
/// records: `true`, or absent.
pub(super) const BY_RECORD: &str = "history_by_record";
/// The field of a run's `complete` that says that it is the undo of a restore: `true`, or
/// absent. Before 0.32, only in a run of format 4.
pub(super) const UNDO: &str = "undo";
/// The field of a run's `complete` that says how many of its actors are provisional.
pub(super) const COUNT: &str = "provisional";
/// The field of a run's `complete` that says how many of its actors may lack writes that a
/// witness has.
pub(super) const BEHIND: &str = "on_witness";

const READ_BY: &str = "read_by";
const PROVISIONAL: &str = "provisional";
const ON_WITNESS: &str = "on_witness";
const RECORD_ETAG: &str = "record_etag";

/// Whether the run of the app record `app` says so of the app.
pub(super) fn by_record(app: &Value) -> anyhow::Result<bool> {
    match app.get(BY_RECORD) {
        None => Ok(false),
        Some(Value::Bool(true)) => Ok(true),
        Some(_) => anyhow::bail!("invalid {BY_RECORD} in app record"),
    }
}

/// Why every actor of the app `app` is provisional in a run whose `complete` is `complete`,
/// if that is so whatever their entries say: a `wasmkeep` from before the records were read
/// made it, of an app that is finalized above that one. It copied what the listing alone
/// says, which may be what the app left out.
pub(super) fn by_the_listing(complete: &Value, app: &Value) -> anyhow::Result<Option<String>> {
    let Some(floor) = archived_floor(app)?.filter(|floor| *floor >= HISTORY_BY_RECORD_RELEASE)
    else {
        return Ok(None);
    };
    let by = complete[WRITTEN_BY]
        .as_str()
        .and_then(Minor::of_node_version);
    if by_record(app)? || by.is_some_and(|by| by >= HISTORY_BY_RECORD_RELEASE) {
        return Ok(None);
    }
    let by = by.map_or_else(
        || "a `wasmkeep` that does not say its version".to_owned(),
        |by| format!("`wasmkeep` {by}"),
    );
    Ok(Some(format!(
        "{by} made it, which does not read ownership records, and an app finalized at {floor} may \
         go by them: upgrade the `wasmkeep` that makes the backups to {floor} or later"
    )))
}

/// How many actors of `run` are provisional, if anything in it says so: by their entries, or
/// by who made it.
pub(super) fn count(run: &Run) -> anyhow::Result<Option<u64>> {
    let mut count = run.complete[COUNT].as_u64();
    for app in &run.apps {
        if by_the_listing(&run.complete, app)?.is_some() {
            *count.get_or_insert(0) += number(app, "actors")?;
        }
    }
    Ok(count)
}

/// Where the ownership record of the actor whose history is under `prefix` is, both as a
/// listing spells them.
pub(super) fn owner_of(prefix: &str) -> anyhow::Result<Key> {
    let mut parts = prefix.trim_end_matches('/').rsplitn(4, '/');
    let mut next = || parts.next().context("invalid actor prefix");
    let (name, class, actors, app) = (next()?, next()?, next()?, next()?);
    ensure!(actors == "actors", "invalid actor prefix");
    Ok(Key::parse(format!("{app}/owners/{class}/{name}"))?)
}

/// Writes in the entry `actor` what `looked` says of the history that it has, whatever an
/// earlier run said there. Whether anything of that is, or was, in it.
pub(super) fn mark(actor: &mut Value, looked: &Looked) -> anyhow::Result<bool> {
    let end = head(actor)?;
    let entry = actor.as_object_mut().context("invalid actor entry")?;
    let mut said = false;
    for field in [READ_BY, PROVISIONAL, ON_WITNESS, RECORD_ETAG] {
        said |= entry.remove(field).is_some();
    }
    let standing = looked.standing(end);
    if standing.name().is_none() {
        return Ok(said);
    }
    if let Some(Stamp { hold, end }) = looked.stamp() {
        let by = json!({"generation": end.generation, "txid": end.txid, "set_at": hold});
        entry.insert(READ_BY.into(), by);
    }
    if let Some(why) = standing.why() {
        entry.insert(PROVISIONAL.into(), json!(why.to_string()));
    } else {
        if let Some(node) = looked.on_witness(end) {
            entry.insert(ON_WITNESS.into(), json!(node.as_str()));
        }
        if let Some(etag) = &looked.record_etag {
            entry.insert(RECORD_ETAG.into(), json!(etag));
        }
    }
    Ok(true)
}

fn head(actor: &Value) -> anyhow::Result<SegmentId> {
    Ok(SegmentId {
        generation: number(actor, "generation")?,
        txid: number(actor, "txid")?,
    })
}

/// Why the entry says that the actor is provisional, if it does.
pub(super) fn provisional(actor: &Value) -> Option<&str> {
    actor[PROVISIONAL].as_str()
}

/// The node that may have writes which the entry lacks, if it says so.
pub(super) fn on_witness(actor: &Value) -> Option<&str> {
    actor[ON_WITNESS].as_str()
}

/// The actor of an entry and that node, `CLASS/NAME (NODE)`, if the entry says so.
pub(super) fn behind(actor: &Value) -> anyhow::Result<Option<String>> {
    on_witness(actor)
        .map(|node| Ok(format!("{} ({node})", named(actor)?)))
        .transpose()
}

fn read_by(actor: &Value) -> anyhow::Result<Option<Stamp>> {
    let Some(by) = actor.get(READ_BY) else {
        return Ok(None);
    };
    Ok(Some(Stamp {
        hold: number(by, "set_at")?,
        end: head(by)?,
    }))
}

/// The objects of the entry `actor` that are of its history, as when the run was made.
pub(super) fn listing(actor: &Value) -> anyhow::Result<Listing> {
    let objects = actor["objects"].as_object().context("missing objects")?;
    let mut listing = Listing::from_keys(objects.keys().map(String::as_str));
    if let Some(stamp) = read_by(actor)? {
        leave_out_by(&mut listing, stamp);
    }
    Ok(listing)
}

/// Whether an object of the entry `actor`, by its name, is of its history.
pub(super) fn counts(actor: &Value) -> anyhow::Result<impl Fn(&str) -> bool + use<>> {
    let counted: Option<BTreeSet<String>> = match read_by(actor)? {
        None => None,
        Some(_) => {
            let listing = listing(actor)?;
            let segments = listing.segments.iter().map(segment_key);
            let snapshots = listing.snapshots.iter().map(|id| snapshot_key(*id));
            Some(segments.chain(snapshots).collect())
        }
    };
    Ok(move |name: &str| counted.as_ref().is_none_or(|names| names.contains(name)))
}

/// The ETag that the actor's ownership record must still have for the entry `previous`, of
/// the run before, to say what a look would say now that `listed` is what the bucket lists of
/// the history. `None`: only a look tells.
///
/// The record is listed after the history. It never has the same bytes twice, so if it is
/// the same as in the run before, it was the same when the history was listed.
pub(super) fn still_by<'a>(
    previous: &'a Value,
    listed: &BTreeMap<String, ObjectMeta>,
    all: bool,
) -> anyhow::Result<Option<&'a str>> {
    let Some(etag) = previous[RECORD_ETAG].as_str() else {
        return Ok(None);
    };
    if provisional(previous).is_some() || previous.get("blob_namespace").is_none() {
        return Ok(None);
    }
    let objects = previous["objects"].as_object().context("missing objects")?;
    let kept = |name: &String| {
        let (now, then) = (listed.get(name), objects.get(name));
        now.zip(then).is_some_and(|(now, then)| same(now, then))
    };
    if all && !listed.keys().all(kept) {
        return Ok(None);
    }
    let mut listing = Listing::from_keys(listed.keys().map(String::as_str));
    if let Some(stamp) = read_by(previous)? {
        leave_out_by(&mut listing, stamp);
    }
    let Ok(plan) = plan_restore(&listing) else {
        return Ok(None);
    };
    let Ok(keys) = history::copy_keys(&listing, &plan) else {
        return Ok(None);
    };
    let as_then =
        plan.head() == head(previous)? && previous["plan"] == json!(keys) && keys.iter().all(kept);
    Ok(as_then.then_some(etag))
}

/// The first of `named`, a line for each.
fn first(named: &[String]) -> String {
    let mut said = String::new();
    for actor in named.iter().take(10) {
        said.push_str(&format!("\n  {actor}"));
    }
    if named.len() > 10 {
        said.push_str(&format!("\n  and {} more", named.len() - 10));
    }
    said
}

/// What `create` says of the actors `named` that are provisional in the run it made of `of`
/// actors.
pub(super) fn said(named: &[String], of: usize) -> Option<String> {
    (!named.is_empty()).then(|| {
        format!(
            "{} of {of} actors are provisional: their ownership record does not say yet that \
             their history ends where it does. The next write of each settles it, or its next \
             sleep after a wake; a restore of this run asks for --accept-provisional:{}",
            named.len(),
            first(named)
        )
    })
}

/// What `create` says of the actors `named` of `of`, each with its witness, whose last writes
/// may not be in the run it made.
pub(super) fn said_behind(named: &[String], of: usize) -> Option<String> {
    (!named.is_empty()).then(|| {
        format!(
            "{} of {of} actors may lack their last writes: only a witness had them when the \
             actor was let go, and nobody has fetched them since. A call to the actor does, \
             once that node answers; the next run then has them:{}",
            named.len(),
            first(named)
        )
    })
}

/// What a restore of the run `run` says of the actors `named` of `of`, each with its witness,
/// whose last writes may not be in it.
pub(super) fn restored_behind(run: &str, named: &[String], of: usize) -> Option<String> {
    (!named.is_empty()).then(|| {
        format!(
            "{} of the {of} actors in backup {run} may lack their last writes, which only a \
             witness had when the run was made. They are restored without these:{}",
            named.len(),
            first(named)
        )
    })
}

/// The refusal of a restore of the run `run`, of whose `of` actors `named` are provisional;
/// `why`, if it is so of all of them for one reason.
pub(super) fn refusal(run: &str, named: &[String], of: usize, why: Option<&str>) -> String {
    let these = why.map_or_else(|| "these".to_owned(), |why| format!("{why}. These"));
    format!(
        "{} of the {of} actors in backup {run} are provisional: {these} may lack the last writes \
         that a node had told, or hold a branch that the app left out. Restore another run \
         (`wasmkeep backup list`), or this one all the same with --accept-provisional:{}",
        named.len(),
        first(named)
    )
}

/// The actor of an entry, `CLASS/NAME`.
pub(super) fn named(actor: &Value) -> anyhow::Result<String> {
    let prefix = text(actor, "prefix")?;
    let mut parts = prefix.trim_end_matches('/').rsplitn(3, '/');
    let mut next = || parts.next().context("invalid actor prefix");
    let (name, class) = (next()?, next()?);
    let plain = |part: &str| {
        let written = super::object_segment(part).ok()?;
        wasmkeep_storage::decode_segment(&written)
    };
    Ok(match (plain(class), plain(name)) {
        (Some(class), Some(name)) => format!("{class}/{name}"),
        _ => format!("{class}/{name}"),
    })
}
