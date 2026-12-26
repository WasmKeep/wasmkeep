//! The pass that seals an app's old history again ([ADR 0051], section 7): after
//! `state seal`, what is in the clear; after `state rotate-key`, what is under an
//! older data key. It works by itself on every node, until nothing of the app needs
//! either any more, which `--finish` then checks.
//!
//! **It begins** once nothing older can come from any node any more
//! ([`Quiet`]), which each node works out itself. From then on an actor that was
//! found clean stays clean, whoever holds it.
//!
//! **Who does which actor.** Each node those it holds, every
//! [`reseal_every`](crate::SealingConfig::reseal_every); the app's collecting node
//! ([`Cluster::reseals`]) those that nobody holds: it lists the app's history in key
//! order and reads the first bytes of every object ([`Pass::walk`]). The cursor is in
//! memory. After a restart it begins again, which costs requests and nothing else.
//!
//! **What it does to one** ([`ActorState::reseal`]), with the actor held, no guest
//! code run, and only from the history it lists then:
//!
//! - all that is old lies below a snapshot that is not: nothing is written, and its
//!   collection is owed once the old objects are older than the retention window. If
//!   this hold may not delete below that snapshot, since others held the actor in
//!   between, it waits for that moment and writes once more then;
//! - otherwise one line of host metadata, an ordinary segment, and a snapshot at it.
//!   Both are sealed as everything is that the node writes. The idle pass
//!   ([`super::compaction`]) deletes the older objects a retention window later, or this
//!   job at once those that are older already.
//!
//! It can stop after each step, and is run again as it is. A waiting event goes
//! first. An actor that nobody holds is taken only as its record was read, and given
//! back with the idle time it had.
//!
//! **An actor that is woken in between** loses that collection, which this node only
//! remembered. So while the pass runs, whoever lets an actor go looks at its history
//! once more ([`ActorState::owes_a_snapshot`], [`ActorState::collect_resealed_at_rest`]).
//!
//! **Four kinds need more:**
//!
//! - a database larger than an idle snapshot may be gets one that is sent for minutes,
//!   one at a time on a node, off the mailbox ([`SnapshotKind::Large`]). Whatever would
//!   wait for it ends it, and it is made again later;
//! - a long name, which the keys give as a hash, is read in a snapshot of the actor and
//!   checked by encoding it again ([`name_in_a_snapshot`]);
//! - an actor of a class that is not deployed any more gets a class without code for the
//!   job ([`super::classes::Codeless`]);
//! - an actor that was deleted is deleted once more, as it is
//!   ([`ActorState::delete_again`]). One line more would move its head past the delete:
//!   it would count as living, and never be removed (ADR 0054). Its removal counts from
//!   then on.
//!
//! **An actor without an ownership record** ([`unowned`]) is taken as any wake takes it if the
//! last restore of the whole app brought it, which leaves none a record. Otherwise, at or
//! below the app's generation floor, it is what an actor that was removed left (ADR 0054),
//! and this must not bring it back; unless a version before 0.20 restored the app, which only
//! an operator can say ([`wasmkeep_cluster::was_restored`]). A few objects that no database can be made of landed
//! late: nobody can ever read them, and whoever uses that name again could not begin
//! beside them. They are deleted a day later ([`remove_left_over`]).
//!
//! **What it cannot do** is counted as `stuck`: an actor that does not restore, and a removed
//! one with a history that still has a beginning. Such a one
//! is remembered, and not taken again for a day while its history is what it was
//! ([`Resealing::stuck`]): each time costs a rewrite of its record.
//!
//! [`SnapshotKind::Large`]: crate::replica::SnapshotKind::Large
//!
//! [ADR 0051]: ../../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md

use std::collections::{BTreeMap, HashMap, HashSet};

use futures_util::{StreamExt as _, TryStreamExt as _};
use wasmkeep_cluster::lease::Version;
use wasmkeep_cluster::replication::{
    Listing, SegmentId, collectable, holder_collectable, idle_collectable, segment_key,
    snapshot_key,
};
use wasmkeep_cluster::sealed_state::{Pass as Says, Quiet};
use wasmkeep_cluster::state_root::Family;

use super::compaction::Entry as Collection;
use super::*;
use crate::cluster::RECORD_CHANGED;
use crate::cluster::sealing::Goal;
use crate::replica::{Asked, COPIES, CopyRoom, IDLE_SNAPSHOT_MAX_BYTES, PeriodicOutcome};

/// Jobs under way at once, as idle expiry's.
const PARALLEL: usize = 4;
/// Ranged GETs under way at once.
const READS: usize = 32;
/// Actors taken in one turn of the collecting node, and pages listed.
const TAKEN: usize = 1_000;
const PAGES: usize = 50;
/// How often an actor that could not be done is tried again before the next round.
const TRIES: u32 = 3;
/// How long a large database waits for the room of its copy, off the mailbox: longer than
/// an ordinary snapshot has for its upload.
const ROOM_WAIT: Duration = Duration::from_secs(120);
/// The longest a job is waited for.
const JOB_WAIT: Duration = Duration::from_secs(120);
/// The next round, once one found nothing.
const NEXT_DAY: Duration = Duration::from_secs(24 * 60 * 60);
/// Actors that this node remembers as clean.
const CLEAN_MAX: usize = 200_000;
/// Long names that it remembers.
const NAMES_MAX: usize = 10_000;
/// Added to when a collection is due: the bucket's times are whole seconds.
const LATER_MS: u64 = 1_000;

/// What came of one actor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Resealed {
    /// Nothing of it is old.
    Clean,
    /// Written under the key in use: the older objects go a window later.
    Written,
    /// That was done before; the older objects go from then on (this node's clock).
    Collecting(u64),
    /// It was what landed late of a removed actor, and is gone.
    Removed,
    /// Its record changed since it was read, or another node holds it.
    Elsewhere,
    /// In use, or asked for by somebody: later.
    Busy(&'static str),
    /// Its database is large, and the copies of others have the room.
    NoRoom,
    /// The pass cannot do it.
    Stuck(String),
    /// Not this time.
    Failed(String),
}

impl Resealed {
    /// `outcome` of `wasmkeep_resealed_actors_total`.
    fn label(&self) -> &'static str {
        match self {
            Self::Clean => "clean",
            Self::Written => "written",
            Self::Collecting(_) => "collecting",
            Self::Removed => "removed",
            Self::Elsewhere => "elsewhere",
            Self::Busy(_) | Self::NoRoom => "busy",
            Self::Stuck(_) => "stuck",
            Self::Failed(_) => "failed",
        }
    }
}

/// How a job comes by the actor.
#[derive(Debug, Clone)]
pub(super) enum Take {
    /// This node holds it already.
    Held,
    /// As its record was read, which names nobody.
    Listed { version: String, idle_since_ms: u64 },
    /// As an event would: it has no record, or one that names a node which is gone or
    /// where acknowledged writes are to be fetched, or this node keeps it parked.
    Woken { idle_since_ms: Option<u64> },
}

/// Whether an event is queued behind a job.
type Waiting = Arc<dyn Fn() -> bool + Send + Sync>;

/// One object of an actor's history.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Object {
    /// Relative to the actor's folder.
    key: String,
    modified_ms: u64,
    /// The app takes it no more once the pass is over.
    old: bool,
}

/// What an actor's history still needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Owed {
    Nothing,
    /// That what lies below a snapshot goes, the youngest of it from this time.
    Collection(u64),
    /// The same, but whoever asks may not delete below it: written once more when what is
    /// old may go, and not before.
    Later(u64),
    /// To be written again.
    Writing,
}

/// From where what is below may be deleted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum From {
    /// The record names nobody, and the generation of the hold that released it.
    Released(u64),
    /// By the holder: its generation, and the acknowledged head.
    Held { own: u64, head: SegmentId },
}

/// What `objects` need, and whoever is to delete below a snapshot does it as `from`.
fn owed(objects: &[Object], from: From) -> Owed {
    let old: Vec<&Object> = objects.iter().filter(|o| o.old).collect();
    let Some(newest_ms) = old.iter().map(|o| o.modified_ms).max() else {
        return Owed::Nothing;
    };
    let listing = Listing::from_keys(objects.iter().map(|o| o.key.as_str()));
    let below = match from {
        From::Released(generation) => idle_collectable(&listing, generation),
        From::Held { own, head } => holder_collectable(&listing, own, head),
    };
    match below {
        // The snapshot and its segment stay, so neither may be old itself.
        Some((_, gone)) if old.iter().all(|o| gone.contains(&o.key)) => Owed::Collection(newest_ms),
        _ if lies_below_a_good_one(objects, &listing) => Owed::Later(newest_ms),
        _ => Owed::Writing,
    }
}

/// Of an actor's history, each object by its key in the actor's folder, its time and
/// whether the app takes it no more: when the last such one was written, if only the
/// collection is left to do.
pub(crate) fn only_collects(objects: &[(String, u64, bool)]) -> Option<u64> {
    let of = |(key, modified_ms, old): &(String, u64, bool)| Object {
        key: key.clone(),
        modified_ms: *modified_ms,
        old: *old,
    };
    let objects: Vec<Object> = objects.iter().map(of).collect();
    let listing = Listing::from_keys(objects.iter().map(|o| o.key.as_str()));
    let old = objects.iter().filter(|o| o.old).map(|o| o.modified_ms);
    old.max()
        .filter(|_| lies_below_a_good_one(&objects, &listing))
}

/// Whether all that is old lies below one snapshot, of whatever hold, that is not, nor is
/// its segment.
fn lies_below_a_good_one(objects: &[Object], listing: &Listing) -> bool {
    let is_old = |key: &str| objects.iter().any(|o| o.old && o.key == key);
    let good = listing.snapshots.iter().filter(|id| {
        let mut segments = listing.segments.iter().filter(|s| s.id == **id);
        !is_old(&snapshot_key(**id)) && segments.next().is_some_and(|s| !is_old(&segment_key(s)))
    });
    let mut below = good.map(|id| collectable(listing, id.generation, *id));
    below.any(|gone| objects.iter().all(|o| !o.old || gone.contains(&o.key)))
}

/// Whether `key`, relative to an actor's folder, is one of its history: what a reader
/// takes for it. Nothing opens anything else that is there.
pub(crate) fn is_history(key: &str) -> bool {
    let one = Listing::from_keys([key]);
    !(one.segments.is_empty() && one.snapshots.is_empty())
}

/// The history of `address`, each object looked at.
async fn look(
    cluster: &Cluster,
    goal: Goal,
    address: &ActorAddress,
) -> Result<Vec<Object>, String> {
    let prefix = format!("{}/", cluster.history_key(address));
    let limit = Some(cluster.lease_attempt);
    let listed = crate::replica::list_listed(&cluster.store, &prefix, limit)
        .await
        .map_err(|e| e.to_string())?;
    let reads: Vec<_> = listed
        .into_iter()
        .filter(|(key, _)| is_history(key))
        .map(|(key, meta)| async move {
            let old = is_old(cluster, goal, &meta.location, meta.size).await?;
            let modified_ms = u64::try_from(meta.last_modified.timestamp_millis()).unwrap_or(0);
            Ok::<_, String>(old.map(|old| Object {
                key,
                modified_ms,
                old,
            }))
        })
        .collect();
    let looked = futures_util::stream::iter(reads).buffered(READS);
    let looked: Vec<Option<Object>> = looked.try_collect().await?;
    Ok(looked.into_iter().flatten().collect())
}

/// Whether the object at `location` is old; `None`: it is gone.
async fn is_old(
    cluster: &Cluster,
    goal: Goal,
    location: &object_store::path::Path,
    size: u64,
) -> Result<Option<bool>, String> {
    let form = crate::state_keys::form_of(cluster.store.as_ref(), location, size);
    let form = tokio::time::timeout(cluster.lease_attempt, form)
        .await
        .map_err(|_| format!("{location}: no answer"))?
        .map_err(|e| e.to_string())?;
    Ok(form.map(|form| goal.refuses(form.as_ref().map_err(String::as_str))))
}

/// What the history of an actor without an ownership record is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unowned {
    /// Gone.
    Nothing,
    /// An actor's, as the last restore of the whole app brought it, or of one that has not
    /// got its first record yet.
    Takes,
    /// Of an actor that was removed since, or that a restore of the whole app by a version
    /// before 0.20 brought: a database can be made of it. Which of the two, only an operator
    /// knows ([`wasmkeep_cluster::was_restored`]).
    Removed,
    /// Of such a one, objects that landed late: no database can be made of any of them.
    LandedLate,
}

/// See [`Unowned`]. `floor`: the app's generation floor, which every removal raises to its
/// actor's generation before it deletes anything; `restored`: the highest generation that the
/// last restore of the whole app brought, which raised the floor above it.
pub(crate) fn unowned(listing: &Listing, floor: u64, restored: Option<u64>) -> Unowned {
    let highest = listing.highest_generation();
    let first = |s: &wasmkeep_cluster::replication::Segment| s.parent().txid == 0;
    if listing.segments.is_empty() && listing.snapshots.is_empty() {
        Unowned::Nothing
    } else if highest > floor || restored.is_some_and(|restored| highest <= restored) {
        Unowned::Takes
    } else if listing.snapshots.is_empty() && !listing.segments.iter().any(first) {
        Unowned::LandedLate
    } else {
        Unowned::Removed
    }
}

/// Deletes `objects`, all there is of an actor without an ownership record, of which no
/// database can be made and which is below the app's generation floor. No later holder
/// starts at or below that, so none writes one of these keys again. Not before they are as
/// old as an ended actor's record must be to be removed: what they were part of would have
/// landed by then.
async fn remove_left_over(
    cluster: &Cluster,
    address: &ActorAddress,
    objects: &[Object],
) -> Resealed {
    let age = u64::try_from(cluster.ended_record_age().as_millis()).unwrap_or(u64::MAX);
    let newest_ms = objects.iter().map(|o| o.modified_ms).max();
    let due = newest_ms.unwrap_or_default().saturating_add(age);
    let due = due.saturating_add(cluster.lease_config.max_skew_ms());
    if now_ms() <= due {
        return Resealed::Collecting(due);
    }
    let epoch = cluster.lease_epoch();
    let folder = cluster.history_key(address);
    // Once more, right before: another object there may be what these belong to.
    let limit = Some(cluster.lease_attempt);
    let now = crate::replica::list_listed(&cluster.store, &format!("{folder}/"), limit).await;
    let now = match now {
        Ok(now) => now,
        Err(e) => return Resealed::Failed(e.to_string()),
    };
    if !now
        .iter()
        .all(|(key, _)| !is_history(key) || objects.iter().any(|o| o.key == *key))
    {
        return Resealed::Failed("its history changed meanwhile".into());
    }
    for object in objects {
        let at = object_store::path::Path::from(format!("{folder}/{}", object.key));
        if let Err(why) = cluster.delete_object(epoch, &at).await {
            return Resealed::Failed(format!("{at}: {why}"));
        }
    }
    tracing::info!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), objects = objects.len(), "deleted what had landed late of an actor that was removed: nothing could be read from it");
    Resealed::Removed
}

/// When objects last written at `newest_ms` may go, by this node's clock.
fn due_ms(cluster: &Cluster, newest_ms: u64) -> u64 {
    let window = u64::try_from(cluster.history_retention.as_millis()).unwrap_or(u64::MAX);
    newest_ms
        .saturating_add(window)
        .saturating_add(cluster.lease_config.max_skew_ms())
        .saturating_add(LATER_MS)
}

/// Of an actor without an ownership record whose history opens, where nothing says whose it
/// is ([`Unowned::Removed`]): what to do, and first what loses nothing.
const NO_RECORD: &str = "it has no ownership record, and its history opens: a wasmkeep before \
                         0.20 restored the whole app, or this actor was removed. To have it \
                         back, send it a request, or run `wasmkeep state was-restored` for all \
                         such actors at once. Move its folder away only if it was removed";

/// What a node knows of the pass of one app, for its actors too.
#[derive(Debug, Default)]
pub(crate) struct Resealing(std::sync::Mutex<Known>);

#[derive(Debug, Default)]
struct Known {
    /// What it works for, once it began here.
    goal: Option<Goal>,
    /// The actors found clean since.
    clean: HashSet<ActorAddress>,
    stuck: HashMap<ActorAddress, StuckAt>,
}

/// An actor that could not be done.
#[derive(Debug)]
struct StuckAt {
    why: String,
    /// The history it had, where that was read.
    history: Option<u64>,
    at: tokio::time::Instant,
}

/// What tells one state of a history from another: its keys.
fn state_of(objects: &[Object]) -> u64 {
    use std::hash::{DefaultHasher, Hash as _, Hasher as _};
    let mut hasher = DefaultHasher::new();
    for object in objects {
        object.key.hash(&mut hasher);
    }
    hasher.finish()
}

impl Resealing {
    fn known(&self) -> std::sync::MutexGuard<'_, Known> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn set(&self, goal: Option<Goal>) {
        let mut known = self.known();
        if known.goal != goal {
            *known = Known {
                goal,
                ..Known::default()
            };
        }
    }

    fn is_clean(&self, address: &ActorAddress) -> bool {
        self.known().clean.contains(address)
    }

    /// Why `address` is left alone: it could not be done, and its history (where the
    /// caller read it) is what it was then. It is tried again after a day.
    fn stuck(&self, address: &ActorAddress, history: Option<u64>) -> Option<String> {
        let known = self.known();
        let stuck = known.stuck.get(address)?;
        let same = history.is_none() || stuck.history == history;
        (same && stuck.at.elapsed() < NEXT_DAY).then(|| stuck.why.clone())
    }

    /// Remembers what came of `address`, whose history was `history`.
    fn note(&self, goal: Goal, address: &ActorAddress, outcome: &Resealed, history: Option<u64>) {
        let mut known = self.known();
        if known.goal != Some(goal) {
            return;
        }
        let Resealed::Stuck(why) = outcome else {
            known.stuck.remove(address);
            return;
        };
        if known.stuck.len() >= CLEAN_MAX {
            known.stuck.clear();
        }
        let stuck = StuckAt {
            why: why.clone(),
            history,
            at: tokio::time::Instant::now(),
        };
        known.stuck.insert(address.clone(), stuck);
    }

    fn note_clean(&self, goal: Goal, address: &ActorAddress) {
        let mut known = self.known();
        if known.goal != Some(goal) {
            return;
        }
        if known.clean.len() >= CLEAN_MAX {
            known.clean.clear();
        }
        known.clean.insert(address.clone());
    }
}

impl Cluster {
    /// What the pass over old history works for, if it began on this node.
    pub(crate) fn resealing_begun(&self) -> Option<Goal> {
        let goal = self.resealing.known().goal?;
        (self.sealing().goal() == Some(goal)).then_some(goal)
    }
}

impl ActorState {
    /// Seals what is old of the actor's history again, or finds that it need not.
    /// `arms`: this node's timer may have the actor's alarm. `copy`: the room for the copy
    /// of a large database, if it was waited for.
    pub(super) async fn reseal(
        &mut self,
        goal: Goal,
        take: Take,
        arms: bool,
        copy: Option<CopyRoom>,
        waiting: Waiting,
    ) -> Resealed {
        let Some(cluster) = self.cluster.clone() else {
            return Resealed::Stuck("not in a cluster".into());
        };
        let held = self.held.as_ref().is_some_and(Held::is_valid);
        match &take {
            Take::Held if !held => return Resealed::Elsewhere,
            Take::Held => {}
            // Woken since: the round over this node's own actors has it.
            _ if self.held.is_some() || self.live.is_some() => return Resealed::Busy("active"),
            Take::Listed { .. } | Take::Woken { .. } => {
                self.owner_hint = None;
                let listed = match &take {
                    Take::Listed {
                        version,
                        idle_since_ms,
                    } => Some((version.as_str(), *idle_since_ms)),
                    _ => None,
                };
                if let Err(e) = self.ensure_owner_with(listed, false).await {
                    return not_taken(e);
                }
            }
        }
        let done = self.reseal_held(&cluster, goal, arms, copy, &waiting).await;
        // Last, after the restore's verification and the write: neither is a use of
        // the actor.
        let origin = match take {
            Take::Held => None,
            Take::Listed { idle_since_ms, .. } => Some(idle_since_ms),
            Take::Woken { idle_since_ms } => idle_since_ms,
        };
        if let (Some(origin), Some(held)) = (origin, self.held.as_ref()) {
            held.lease().keep_idle_since(origin);
            cluster.note_judged(&self.address);
        }
        done
    }

    async fn reseal_held(
        &mut self,
        cluster: &Arc<Cluster>,
        goal: Goal,
        arms: bool,
        copy: Option<CopyRoom>,
        waiting: &Waiting,
    ) -> Resealed {
        let Some(slot) = self.replica().cloned() else {
            return Resealed::Failed("no replication for the actor".into());
        };
        let (marker, stale, alarm) = match self.delete_marks().await {
            Ok(read) => read,
            Err(e) => return Resealed::Failed(format!("reading the database: {e}")),
        };
        // This node holds the actor now: no other node's timer has its alarm.
        if let Some(at) = alarm.filter(|_| arms) {
            self.alarms.set_if_earlier(self.address.clone(), at);
        }
        if let Some(why) = self.asked_for(cluster) {
            return Resealed::Busy(why);
        }
        let path = self
            .storage
            .db_path(self.address.class(), self.address.name());
        let size = tokio::task::spawn_blocking(move || std::fs::metadata(path)).await;
        let bytes = match size {
            Ok(Ok(meta)) => meta.len(),
            other => return Resealed::Failed(format!("the size of the database: {other:?}")),
        };
        // The room of a large copy before the history is read, and before the write: both
        // would be for nothing.
        let large = bytes > IDLE_SNAPSHOT_MAX_BYTES;
        let copy = copy.filter(|_| large);
        let copy = copy.or_else(|| COPIES.take(bytes).filter(|_| large));
        if large && copy.is_none() {
            return Resealed::NoRoom;
        }
        let objects = match look(cluster, goal, &self.address).await {
            Ok(objects) => objects,
            Err(e) => return Resealed::Failed(e),
        };
        match owed(&objects, held_from(&slot).await) {
            Owed::Nothing => {
                cluster.resealing.note_clean(goal, &self.address);
                return Resealed::Clean;
            }
            Owed::Collection(newest_ms) => {
                let due = due_ms(cluster, newest_ms);
                if now_ms() < due {
                    return Resealed::Collecting(due);
                }
                return self.collect_resealed(cluster, &slot, waiting).await;
            }
            Owed::Later(newest_ms) if now_ms() < due_ms(cluster, newest_ms) => {
                return Resealed::Collecting(due_ms(cluster, newest_ms));
            }
            Owed::Later(_) | Owed::Writing => {}
        }
        let ended = match self.has_ended(&slot, alarm).await {
            Ok(ended) => ended,
            Err(e) => return Resealed::Failed(format!("reading the database: {e}")),
        };
        if waiting() {
            return Resealed::Busy("an event");
        }
        // Right before the write: one that came since goes first, or a conditional one
        // would be compared with a head that nobody but this pass made.
        match cluster.restore_pending(&self.address).await {
            Ok(false) => {}
            Ok(true) => return Resealed::Busy("a restore"),
            Err(e) => return Resealed::Failed(format!("its restore requests: {e}")),
        }
        if ended {
            // What came of the restore of the whole app goes with this, as with any
            // delete. The restore requests from before it had their turn, above.
            return match self.delete_again(stale, marker).await {
                Ok(()) => Resealed::Written,
                Err(e) => Resealed::Failed(format!("recording its delete again: {e}")),
            };
        }
        let written = self.write_again(cluster, goal, &slot, copy, waiting).await;
        // What is older than the window already goes now, under the hold that wrote: a
        // later one that only reads would have the actor written once more.
        let old = objects.iter().filter(|o| o.old);
        let newest_ms = old.map(|o| o.modified_ms).max().unwrap_or_default();
        let past = now_ms() >= due_ms(cluster, newest_ms);
        // A large one is on its way: once it has ended ([`one`]).
        if written != Resealed::Written || large || waiting() || !past {
            return written;
        }
        self.collect_resealed(cluster, &slot, waiting).await
    }

    /// Why the actor is left alone for now: somebody asked for it.
    fn asked_for(&self, cluster: &Cluster) -> Option<&'static str> {
        let this =
            |class: &str, name: &str| class == self.address.class() && name == self.address.name();
        if cluster.deletes().iter().any(|d| this(&d.class, &d.name)) {
            return Some("a delete");
        }
        if cluster.moves().iter().any(|m| this(&m.class, &m.name)) {
            return Some("a move");
        }
        let restores = cluster.restores();
        let restored = restores.iter().any(|r| this(&r.class, &r.name));
        restored.then_some("a restore")
    }

    /// Whether the actor's life ended with a delete, and nothing was written since but
    /// a later hold's fence (ADR 0054). One with an alarm has something to come.
    async fn has_ended(
        &mut self,
        slot: &SharedReplica,
        alarm: Option<u64>,
    ) -> Result<bool, String> {
        use wasmkeep_cluster::expiry::{delete_position, deleted_at_head};
        if alarm.is_some() {
            return Ok(false);
        }
        let head = slot.lock().await.head();
        let replaced = self.restore_meta("replaced").await?;
        if deleted_at_head(replaced.as_deref(), head) {
            return Ok(true);
        }
        if delete_position(replaced.as_deref()).is_none() {
            return Ok(false);
        }
        self.read_database(move |db| {
            db.only_delete_fence(head.generation)
                .map_err(|e| e.to_string())
        })
        .await
    }

    /// Whether nothing of the actor is on its way: where a snapshot can be taken.
    async fn at_barrier(&mut self) -> bool {
        let deadline = self.upload_deadline().await;
        self.flush_to_barrier(Some(deadline)).await == Some(Barrier::Flushed)
    }

    /// One line of host metadata and a snapshot at it.
    async fn write_again(
        &mut self,
        cluster: &Arc<Cluster>,
        goal: Goal,
        slot: &SharedReplica,
        copy: Option<CopyRoom>,
        waiting: &Waiting,
    ) -> Resealed {
        let Some(generation) = self.hold_generation() else {
            return Resealed::Elsewhere;
        };
        if !self.at_barrier().await {
            return Resealed::Failed("its writes are not in the bucket yet".into());
        }
        let line = format!("{} {generation}", goal.number());
        let why = "sealing its old history again";
        if !self.write_host_meta(STATE_KEY_KEY, line, why).await {
            return Resealed::Failed("the write was not acknowledged".into());
        }
        // Whatever becomes of the snapshot: a later one of this hold will do.
        let key = cluster.owner_key(&self.address);
        cluster
            .idle_passes
            .owe_reseal(&key, generation, &self.address);
        if !self.at_barrier().await {
            return Resealed::Failed("the write is not in the bucket yet".into());
        }
        let Ok(permit) = Arc::clone(&cluster.idle_snapshot_slots).try_acquire_owned() else {
            return Resealed::Failed("the node takes as many snapshots as it may".into());
        };
        let batched = self.batched_replica().is_some();
        // Only a large one has a room of its own.
        let large = copy.is_some();
        let asked = if large { Asked::OwedLarge } else { Asked::Owed };
        let started = self.start_head_snapshot(slot, batched, asked, copy).await;
        let Some(job) = started else {
            return Resealed::Failed("the snapshot did not start".into());
        };
        let upload = tokio::spawn(async move {
            let _permit = permit;
            job.run().await
        });
        if large {
            // For minutes: nothing waits for it here, and the next look finds what became
            // of it. An actor that nobody asks for is let go once it has ended.
            return Resealed::Written;
        }
        let outcome = tokio::select! {
            outcome = upload => outcome.unwrap_or(PeriodicOutcome::Failed),
            // It goes on without the actor, and the next look finds what became of it.
            () = until(waiting.as_ref()) => return Resealed::Written,
        };
        slot.lock().await.settle_periodic();
        match outcome {
            PeriodicOutcome::Created | PeriodicOutcome::Existed => Resealed::Written,
            PeriodicOutcome::Failed => Resealed::Failed("the snapshot was not sent".into()),
        }
    }

    /// Deletes what lies below the snapshot that is there and is older than the window.
    async fn collect_resealed(
        &mut self,
        cluster: &Arc<Cluster>,
        slot: &SharedReplica,
        waiting: &Waiting,
    ) -> Resealed {
        let (collector, head) = {
            let replica = slot.lock().await;
            (replica.collector(), replica.head())
        };
        let window = cluster.history_retention;
        match collector.collect_held(head, window, waiting.as_ref()).await {
            // The next look says whether that was all.
            Ok(_) => Resealed::Collecting(now_ms()),
            Err(e) => Resealed::Failed(format!("collecting: {e}")),
        }
    }

    /// While the pass runs, of an actor that is about to be let go after a write:
    /// whether its old history needs a snapshot there.
    pub(super) async fn owes_a_snapshot(&mut self, goal: Goal) -> bool {
        let Some((cluster, slot)) = self.cluster.clone().zip(self.replica().cloned()) else {
            return false;
        };
        if cluster.resealing.is_clean(&self.address) {
            return false;
        }
        let Ok(objects) = look(&cluster, goal, &self.address).await else {
            return false;
        };
        let owed = owed(&objects, held_from(&slot).await);
        if owed == Owed::Nothing {
            cluster.resealing.note_clean(goal, &self.address);
            return false;
        }
        if let Some(generation) = self.hold_generation() {
            let key = cluster.owner_key(&self.address);
            cluster
                .idle_passes
                .owe_reseal(&key, generation, &self.address);
        }
        match owed {
            Owed::Writing => true,
            Owed::Later(newest_ms) => now_ms() >= due_ms(&cluster, newest_ms),
            Owed::Nothing | Owed::Collection(_) => false,
        }
    }

    /// While the pass runs, of an actor that is about to be let go and was only read:
    /// the collection that the pass owed it, which was forgotten as it woke. `None`:
    /// there is none, or it is not due.
    pub(super) async fn collect_resealed_at_rest(
        &mut self,
        goal: Goal,
    ) -> Option<BoxFuture<'static, ()>> {
        let (cluster, slot) = self.cluster.clone().zip(self.replica().cloned())?;
        if cluster.resealing.is_clean(&self.address) {
            return None;
        }
        let objects = look(&cluster, goal, &self.address).await.ok()?;
        let Owed::Collection(newest_ms) = owed(&objects, held_from(&slot).await) else {
            return None;
        };
        if now_ms() < due_ms(&cluster, newest_ms) {
            return None;
        }
        let (collector, head, budget) = {
            let replica = slot.lock().await;
            (replica.collector(), replica.head(), replica.upload_budget())
        };
        let address = self.address.clone();
        Some(Box::pin(async move {
            let collected = collector.collect_held(head, cluster.history_retention, &|| false);
            let collected = tokio::time::timeout(budget, collected).await;
            tracing::debug!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), ?collected, "old history collected as the actor was let go");
        }))
    }
}

async fn held_from(slot: &SharedReplica) -> From {
    let replica = slot.lock().await;
    let (own, head) = (replica.generation(), replica.head());
    From::Held { own, head }
}

/// Why an actor was not taken.
fn not_taken(e: OwnershipError) -> Resealed {
    match e {
        OwnershipError::Refused(why) if why == RECORD_CHANGED => Resealed::Elsewhere,
        OwnershipError::NotOwner { .. } => Resealed::Elsewhere,
        OwnershipError::Elsewhere { .. } => Resealed::Busy("a drain or a move"),
        OwnershipError::Broken(why) => Resealed::Stuck(why),
        OwnershipError::Unavailable(why) | OwnershipError::Refused(why) => Resealed::Failed(why),
    }
}

/// Ends once `says` does, asked ten times a second.
async fn until(says: &(dyn Fn() -> bool + Send + Sync)) {
    while !says() {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// One actor by its folder: the class, and the name as keys spell it.
type Folder = (String, String);

/// Where the collecting node is in the app's history.
#[derive(Debug, Default)]
struct Round {
    /// The last key it looked at.
    after: Option<String>,
    /// The last actor it took.
    last: Option<Folder>,
    /// How many needed something.
    found: usize,
    /// Those to try again, and how often that was done.
    again: Vec<(ActorAddress, u32)>,
    /// What cannot be done, with why, by the actor's folder.
    stuck: BTreeMap<Folder, String>,
    /// All was listed.
    ended: bool,
}

/// The pass of one app on one node, for one goal.
struct Pass {
    goal: Goal,
    quiet: Quiet,
    /// Nothing older comes any more.
    begun: bool,
    /// What the log last said that it waits for.
    waits: Option<String>,
    round: Round,
    /// When the next round begins, once one has ended.
    next: Option<tokio::time::Instant>,
    /// The wait before a round that follows one which got nowhere.
    backoff: Duration,
    /// How many were stuck in the last round.
    stuck: usize,
    /// When this node goes over its own actors, and tries again what failed.
    own: tokio::time::Instant,
    /// Its own actors whose older objects go later, and when (this node's clock).
    later: HashMap<ActorAddress, u64>,
    /// Its own actors that could not be done the last time.
    waiting: usize,
    /// Those that cannot be done.
    stuck_here: usize,
    /// The actors whose names were read in their history, by their folder.
    named: HashMap<Folder, ActorAddress>,
    storage: Storage,
}

impl Pass {
    fn new(cluster: &Cluster, storage: &Storage, goal: Goal) -> Self {
        let config = cluster.sealing().config();
        let late = u64::try_from(config.late.as_millis()).unwrap_or(u64::MAX);
        Self {
            goal,
            quiet: Quiet::new(goal.number(), &cluster.lease_config).with_late_ms(late),
            begun: false,
            waits: None,
            round: Round::default(),
            next: None,
            backoff: config.reseal_every,
            stuck: 0,
            own: tokio::time::Instant::now(),
            later: HashMap::new(),
            waiting: 0,
            stuck_here: 0,
            named: HashMap::new(),
            storage: storage.clone(),
        }
    }

    /// Looks whether something older may still come. An answer that is not whole says
    /// nothing.
    async fn begin(&mut self, cluster: &Cluster) {
        let app = crate::logging::named(cluster.serves());
        let (began, leases) = match cluster.leases_with_times().await {
            Ok(read) => read,
            Err(e) => {
                tracing::debug!(app = %app, error = %e, "sealing old history again: the node leases could not be read");
                return;
            }
        };
        let left = self.quiet.look(began, leases.seen());
        let waits = if !leases.unread.is_empty() {
            Some(format!(
                "{} is no node lease that this version reads: it may be a node of the app",
                leases.unread.join(", ")
            ))
        } else if let Some(one) = left.first() {
            let more = match left.len() - 1 {
                0 => String::new(),
                more => format!(" and {more} more"),
            };
            Some(format!(
                "node {}{more} may still send older objects",
                one.node
            ))
        } else {
            None
        };
        let Some(waits) = waits else {
            self.begun = true;
            cluster.resealing.set(Some(self.goal));
            let silent: Vec<&str> = self.quiet.silent().into_iter().collect();
            tracing::info!(app = %app, data_key = self.goal.number(), ended_without_a_word = ?silent, "sealing the app's old history again");
            return;
        };
        if self.waits.as_ref() != Some(&waits) {
            tracing::info!(app = %app, data_key = self.goal.number(), why = %crate::logging::text(&waits), "sealing old history again waits");
            self.waits = Some(waits);
        }
    }

    /// Goes over the actors that this node holds, or keeps parked.
    async fn own_actors(&mut self, inner: &Arc<ServiceInner>, cluster: &Arc<Cluster>, arms: bool) {
        let parked = cluster.parked().into_iter().map(|(address, _)| address);
        let mut own: HashSet<ActorAddress> = parked.collect();
        let held = |a: &ActorAddress| cluster.holds_here(a);
        own.extend(inner.mailboxes.addresses().into_iter().filter(held));
        own.retain(|address| !cluster.resealing.is_clean(address));
        self.later.retain(|address, _| own.contains(address));
        let all = own.len();
        own.retain(|address| cluster.resealing.stuck(address, None).is_none());
        self.stuck_here = all - own.len();
        let now = now_ms();
        let due: Vec<ActorAddress> = own
            .into_iter()
            .filter(|address| self.later.get(address).is_none_or(|due| *due <= now))
            .collect();
        let goal = self.goal;
        let done: Vec<(ActorAddress, Resealed)> = futures_util::stream::iter(due)
            .map(|address| async move {
                let parked = cluster.is_parked(&address);
                let take = if parked {
                    let idle_since_ms = None;
                    Take::Woken { idle_since_ms }
                } else {
                    Take::Held
                };
                let done = run(inner, goal, &address, take, arms).await;
                if parked {
                    // Parked again, if its sockets are still open.
                    inner.mailboxes.hibernate(&address);
                }
                (address, done)
            })
            .buffer_unordered(PARALLEL)
            .collect()
            .await;
        self.waiting = 0;
        for (address, outcome) in done {
            note(cluster, &address, &outcome);
            cluster.resealing.note(goal, &address, &outcome, None);
            match outcome {
                // Nothing goes later any more: one that never sleeps counted as left for ever.
                Resealed::Clean | Resealed::Removed | Resealed::Elsewhere => {
                    self.later.remove(&address);
                }
                Resealed::Written => {
                    self.later.insert(address, due_ms(cluster, now_ms()));
                }
                Resealed::Collecting(due) => {
                    self.later.insert(address, due);
                }
                Resealed::Busy(_) | Resealed::NoRoom | Resealed::Failed(_) => self.waiting += 1,
                Resealed::Stuck(_) => self.stuck_here += 1,
            }
        }
    }

    /// The collecting node's turn: the app's history from where it was, until enough
    /// actors were taken.
    async fn walk(&mut self, inner: &Arc<ServiceInner>, cluster: &Arc<Cluster>, arms: bool) {
        if let Some(next) = self.next {
            if tokio::time::Instant::now() < next {
                return;
            }
            self.next = None;
            self.round = Round::default();
        }
        let mut taken = 0;
        for _ in 0..PAGES {
            if self.round.ended || self.round.again.len() >= TAKEN || taken >= TAKEN {
                break;
            }
            let read = async {
                let page = cluster.history_page(self.round.after.as_deref()).await?;
                let found = self.old_ones(cluster, &page).await?;
                Ok::<_, String>((page, found))
            };
            let (page, found) = match read.await {
                Ok(read) => read,
                Err(e) => {
                    tracing::debug!(app = %crate::logging::named(cluster.serves()), error = %e, "sealing old history again: reading it failed; tried again");
                    return;
                }
            };
            if let Some(last) = found.last() {
                self.round.last = Some(last.clone());
            }
            self.round.found += found.len();
            taken += found.len();
            let mut actors = Vec::new();
            for (class, record) in found {
                let folder = (class, record);
                match self.address_of(inner, cluster, &folder).await {
                    Ok(address) => actors.push((address, 0)),
                    Err(why) => {
                        crate::metrics::resealed(cluster.sealing().labels(), "stuck");
                        self.round.stuck.insert(folder, why);
                    }
                }
            }
            self.take(inner, cluster, actors, arms).await;
            self.round.ended = page.next.is_none();
            self.round.after = page.next;
        }
        if self.round.ended && self.round.again.is_empty() {
            self.end_round(cluster);
        }
    }

    /// The actors of `page` with anything old, but for the one that was taken last.
    async fn old_ones(
        &self,
        cluster: &Arc<Cluster>,
        page: &wasmkeep_cluster::store::Page,
    ) -> Result<Vec<Folder>, String> {
        let folder = cluster.state_root().key(Family::History, "");
        let goal = self.goal;
        let reads: Vec<_> = page
            .objects
            .iter()
            .filter_map(|object| {
                let (class, rest) = object.key.strip_prefix(&*folder)?.split_once('/')?;
                let (record, key) = rest.split_once('/')?;
                let actor = (class.to_owned(), record.to_owned());
                let again = self.round.last.as_ref() == Some(&actor);
                (is_history(key) && !again).then_some((actor, object))
            })
            .map(|(actor, object)| async move {
                let at = cluster.location(&object.key);
                let old = is_old(cluster, goal, &at, object.size).await?;
                Ok::<_, String>((old == Some(true)).then_some(actor))
            })
            .collect();
        let looked = futures_util::stream::iter(reads).buffered(READS);
        let looked: Vec<Option<Folder>> = looked.try_collect().await?;
        // In key order, so an actor's are side by side.
        let mut found: Vec<Folder> = looked.into_iter().flatten().collect();
        found.dedup();
        Ok(found)
    }

    /// The actor whose folder is `folder`: by its name, or as its history says.
    async fn address_of(
        &mut self,
        inner: &ServiceInner,
        cluster: &Arc<Cluster>,
        folder: &Folder,
    ) -> Result<ActorAddress, String> {
        if let Some(address) = self.named.get(folder) {
            return Ok(address.clone());
        }
        let (class, record) = folder;
        let of = |name: &str| {
            let address = ActorAddress::new(&inner.tenant, class, name);
            address.map_err(|_| "it is not an actor's folder".to_owned())
        };
        if let Some(name) = wasmkeep_storage::decode_segment(record) {
            return of(&name);
        }
        let name = name_in_a_snapshot(cluster, &self.storage, &inner.tenant, folder).await;
        let address = of(&name.map_err(|e| format!("its name could not be read: {e}"))?)?;
        if self.named.len() >= NAMES_MAX {
            self.named.clear();
        }
        self.named.insert(folder.clone(), address.clone());
        Ok(address)
    }

    /// Runs the jobs of `actors`, each with how often it was tried.
    async fn take(
        &mut self,
        inner: &Arc<ServiceInner>,
        cluster: &Arc<Cluster>,
        actors: Vec<(ActorAddress, u32)>,
        arms: bool,
    ) {
        let goal = self.goal;
        let done: Vec<(ActorAddress, u32, Resealed)> = futures_util::stream::iter(actors)
            .map(|(address, tries)| async move {
                let done = one(inner, cluster, goal, &address, arms).await;
                (address, tries, done)
            })
            .buffer_unordered(PARALLEL)
            .collect()
            .await;
        for (address, tries, outcome) in done {
            note(cluster, &address, &outcome);
            let why = match outcome {
                Resealed::Busy(_) | Resealed::NoRoom | Resealed::Failed(_) if tries < TRIES => {
                    self.round.again.push((address, tries + 1));
                    continue;
                }
                Resealed::Stuck(why) | Resealed::Failed(why) => why,
                _ => continue,
            };
            let record = wasmkeep_storage::encode_segment(address.name());
            let folder = (address.class().to_owned(), record);
            self.round.stuck.insert(folder, why);
        }
    }

    /// Tries the actors again that could not be done.
    async fn try_again(&mut self, inner: &Arc<ServiceInner>, cluster: &Arc<Cluster>, arms: bool) {
        let again = std::mem::take(&mut self.round.again);
        if again.is_empty() {
            return;
        }
        self.take(inner, cluster, again, arms).await;
        if self.round.ended && self.round.again.is_empty() {
            self.end_round(cluster);
        }
    }

    fn end_round(&mut self, cluster: &Cluster) {
        let app = crate::logging::named(cluster.serves());
        let every = cluster.sealing().config().reseal_every;
        self.stuck = self.round.stuck.len();
        let wait = if self.round.found == 0 {
            self.backoff = every;
            tracing::info!(app = %app, data_key = self.goal.number(), "all of the app's history is sealed under the data key in use: `--finish` can end it (of `wasmkeep state seal`, or of `state rotate-key`)");
            NEXT_DAY
        } else if self.stuck < self.round.found {
            // Something got on: what it left behind goes a window from now.
            self.backoff = every;
            every.max(Duration::from_millis(due_ms(cluster, 0)))
        } else {
            self.backoff = (self.backoff * 2).min(NEXT_DAY);
            self.backoff
        };
        for ((class, record), why) in self.round.stuck.iter().take(3) {
            tracing::warn!(app = %app, %class, actor = %crate::logging::text(record), why = %crate::logging::text(why), of = self.stuck, "an actor's old history could not be sealed again; it is tried again later");
        }
        tracing::debug!(app = %app, found = self.round.found, stuck = self.stuck, ?wait, "a round over the app's old history ended");
        self.next = Some(tokio::time::Instant::now() + wait);
    }

    /// Begins its next round now, with nothing remembered of the ones before.
    fn look_again(&mut self, cluster: &Cluster) {
        cluster.resealing.set(None);
        cluster.resealing.set(Some(self.goal));
        if self.next.is_some() {
            self.next = Some(tokio::time::Instant::now());
        }
        self.own = tokio::time::Instant::now();
    }

    /// The gauges, as of now.
    fn show(&self, cluster: &Cluster) {
        let labels = cluster.sealing().labels();
        crate::metrics::resealing(labels, true);
        // While a round is on its way, no less than in the one before.
        let stuck = if self.next.is_some() {
            self.stuck
        } else {
            self.stuck.max(self.round.stuck.len())
        };
        let collecting = self.later.len() + cluster.idle_passes.reseals();
        let waiting = self.waiting + self.round.again.len();
        let left = (waiting + collecting) as u64;
        let pass = if !self.begun {
            Says::Waits
        } else if self.next.is_some() && self.round.found == 0 && left == 0 {
            Says::Clean
        } else {
            Says::Runs
        };
        let stuck = stuck + self.stuck_here;
        cluster.sealing().pass_is(Some((pass, left, stuck as u64)));
        for (state, n) in [
            ("waiting", waiting),
            ("collecting", collecting),
            ("stuck", stuck),
        ] {
            crate::metrics::reseal_actors(labels, state, n as u64);
        }
    }
}

/// The name that the database of the actor in `folder` has for itself, read in the
/// smallest snapshot there is: every one has it. It counts if it is one that this folder
/// is made of.
async fn name_in_a_snapshot(
    cluster: &Arc<Cluster>,
    storage: &Storage,
    tenant: &str,
    (class, record): &Folder,
) -> Result<String, String> {
    use object_store::ObjectStoreExt as _;
    let root = cluster.state_root();
    let prefix = format!(
        "{}/",
        root.bucket_key(Family::History, &format!("{class}/{record}"))
    );
    let limit = Some(cluster.lease_attempt);
    let listed = crate::replica::list_listed(&cluster.store, &prefix, limit).await;
    let listed = listed.map_err(|e| e.to_string())?;
    let snapshots = listed.into_iter().filter(|(key, _)| {
        let one = Listing::from_keys([key.as_str()]);
        !one.snapshots.is_empty()
    });
    let smallest = snapshots.min_by_key(|(_, meta)| meta.size);
    let (key, meta) = smallest.ok_or("no snapshot of it is there")?;
    let copy = COPIES
        .take(meta.size)
        .ok_or("no room for a copy of it now")?;
    let took = Duration::from_secs(10 + (meta.size >> 20));
    let read = async { cluster.store.get(&meta.location).await?.bytes().await };
    let body = tokio::time::timeout(took, read)
        .await
        .map_err(|_| format!("{}: no answer", meta.location))?
        .map_err(|e| e.to_string())?;
    let name = || crate::sealed::ObjectName::history(root, class, record, &key);
    let most = storage.config().max_db_bytes;
    let sealing = cluster.sealing();
    let opened = sealing
        .open_stored(name, &meta.location, body, u64::MAX)
        .await;
    let ltx = opened.map_err(|e| format!("{e:?}"))?;
    let scratch = storage.scratch_dir();
    let address = tokio::task::spawn_blocking(move || {
        let _copy = copy;
        let scratch = crate::scratch::Scratch::new(&scratch).map_err(|e| e.to_string())?;
        let path = scratch.path().join("actor.db");
        let mut restorer =
            wasmkeep_storage::wal::Restorer::create(&path, most).map_err(|e| e.to_string())?;
        restorer.apply(&ltx).map_err(|e| e.to_string())?;
        restorer.finish().map_err(|e| e.to_string())?;
        wasmkeep_storage::readonly::backup_address(&path).map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| e.to_string())??;
    let address = address.ok_or("its database has no address")?;
    let name = address
        .strip_prefix(tenant)
        .and_then(|rest| rest.strip_prefix('/')?.strip_prefix(class.as_str()))
        .and_then(|rest| rest.strip_prefix('/'))
        .filter(|name| wasmkeep_storage::encode_segment(name) == *record);
    name.map(str::to_owned)
        .ok_or_else(|| "its database says that it is another actor".into())
}

fn note(cluster: &Cluster, address: &ActorAddress, outcome: &Resealed) {
    crate::metrics::resealed(cluster.sealing().labels(), outcome.label());
    tracing::debug!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), ?outcome, "old history of an actor");
}

/// One actor that the collecting node found: by its record, whether it has anything
/// to do, then the job.
async fn one(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    goal: Goal,
    address: &ActorAddress,
    arms: bool,
) -> Resealed {
    if removal::in_use_here(inner, cluster, address) {
        // One of this node's own.
        return Resealed::Elsewhere;
    }
    // The record, then the history: what a hold wrote that ended before is in it.
    let limit = cluster.lease_attempt;
    let read = tokio::time::timeout(limit, cluster.owner_record_listed(address)).await;
    let record = match read {
        Ok(Ok(record)) => record,
        Ok(Err(e)) => return Resealed::Failed(e),
        Err(_) => return Resealed::Failed("reading its record: no answer".into()),
    };
    let objects = match look(cluster, goal, address).await {
        Ok(objects) => objects,
        Err(e) => return Resealed::Failed(e),
    };
    let history = Some(state_of(&objects));
    if let Some(why) = cluster.resealing.stuck(address, history) {
        return Resealed::Stuck(why);
    }
    let take = match record {
        None => {
            let listing = Listing::from_keys(objects.iter().map(|o| o.key.as_str()));
            let floor = match cluster.reclaim_floor().await {
                Ok((_, floor)) => floor,
                Err(e) => return Resealed::Failed(e),
            };
            let restored = cluster.restored_to.get().map(|to| to.generation);
            match unowned(&listing, floor, restored) {
                Unowned::Nothing => return Resealed::Clean,
                Unowned::LandedLate => return remove_left_over(cluster, address, &objects).await,
                Unowned::Removed => {
                    let said = match cluster.was_restored().await {
                        Ok(said) => said,
                        Err(e) => return Resealed::Failed(e),
                    };
                    let newest_ms = objects.iter().map(|o| o.modified_ms).max();
                    let newest_ms = newest_ms.unwrap_or(u64::MAX);
                    let highest = listing.highest_generation();
                    if !said.is_some_and(|said| said.speaks_of(highest, newest_ms)) {
                        return Resealed::Stuck(NO_RECORD.into());
                    }
                    Take::Woken {
                        idle_since_ms: None,
                    }
                }
                Unowned::Takes => Take::Woken {
                    idle_since_ms: None,
                },
            }
        }
        // A removal under way, or nothing that this version reads.
        Some((_, None)) => return Resealed::Elsewhere,
        Some((listed, Some(record))) => {
            let idle_since_ms = listed.idle_origin_ms();
            if record.holder.is_some() || record.carries() {
                let idle_since_ms = Some(idle_since_ms);
                Take::Woken { idle_since_ms }
            } else {
                match owed(&objects, From::Released(record.generation)) {
                    Owed::Nothing => {
                        cluster.resealing.note_clean(goal, address);
                        return Resealed::Clean;
                    }
                    Owed::Collection(newest_ms) => {
                        let due = due_ms(cluster, newest_ms);
                        let mut entry = Collection::first_pass(
                            cluster.owner_key(address).into(),
                            record.generation,
                            Version(listed.version),
                            idle_since_ms,
                            now_ms(),
                        );
                        entry.due_ms = due;
                        cluster.idle_passes.push_reseal(entry, address);
                        return Resealed::Collecting(due);
                    }
                    Owed::Later(newest_ms) if now_ms() < due_ms(cluster, newest_ms) => {
                        return Resealed::Collecting(due_ms(cluster, newest_ms));
                    }
                    Owed::Later(_) | Owed::Writing => Take::Listed {
                        version: listed.version,
                        idle_since_ms,
                    },
                }
            }
        }
    };
    // Nobody is evicted for it.
    let share = inner.mailboxes.resident_share();
    let room = |used: usize, most: usize| used + removal::ROOM_KEPT <= most;
    if !(room(share.residents, share.cap) && room(share.process, share.limit)) {
        return Resealed::Busy("no room on this node");
    }
    let done = run(inner, goal, address, take, arms).await;
    let sending = cluster.periodic_flights.settled(address);
    match sending.filter(|_| cluster.periodic_flights.is_long(address)) {
        // Let go once its large snapshot has ended, and what is old already gone under
        // the hold that wrote. The node goes on with others.
        Some(sent) => {
            let (inner, address) = (Arc::downgrade(inner), address.clone());
            tokio::spawn(async move {
                sent.await;
                if let Some(inner) = inner.upgrade() {
                    run(&inner, goal, &address, Take::Held, arms).await;
                    inner.mailboxes.hibernate(&address);
                }
            });
        }
        None if done != Resealed::Busy("active") => inner.mailboxes.hibernate(address),
        None => {}
    }
    cluster.resealing.note(goal, address, &done, history);
    done
}

/// The job in the actor's mailbox. One that finds no room for the copy of a large database
/// is run once more when it has it: the mailbox is free meanwhile, and no smaller copy goes
/// before it, or on a slow bucket it would never have its turn.
async fn run(
    inner: &Arc<ServiceInner>,
    goal: Goal,
    address: &ActorAddress,
    take: Take,
    arms: bool,
) -> Resealed {
    let done = job(inner, goal, address, take.clone(), arms, None).await;
    if done != Resealed::NoRoom {
        return done;
    }
    let Some(copy) = COPIES.take_all(ROOM_WAIT).await else {
        return done;
    };
    // The actor is held since the first time, or was let go.
    let held = inner
        .cluster
        .as_ref()
        .is_some_and(|c| c.holds_here(address));
    let take = if held { Take::Held } else { take };
    job(inner, goal, address, take, arms, Some(copy)).await
}

async fn job(
    inner: &Arc<ServiceInner>,
    goal: Goal,
    address: &ActorAddress,
    take: Take,
    arms: bool,
    copy: Option<CopyRoom>,
) -> Resealed {
    let waiting: Waiting = {
        let (weak, address) = (Arc::downgrade(inner), address.clone());
        Arc::new(move || {
            weak.upgrade()
                .is_some_and(|i| i.mailboxes.waiting(&address) > 0)
        })
    };
    // No state is made for an actor whose class is not deployed, but for this.
    let deployed = read(&inner.classes).contains_key(address.class());
    let _codeless = (!deployed).then(|| inner.codeless.admit(address));
    // Nor is its alarm this node's to ring: one that is overdue would be here at once,
    // have this job give way to it each time, and find no class to run.
    let arms = arms && deployed;
    let held = matches!(take, Take::Held);
    let done = if held {
        let job = inner
            .mailboxes
            .submit_if_resident(address, move |state: &mut ActorState| {
                Box::pin(state.reseal(goal, take, arms, copy, waiting))
            });
        tokio::time::timeout(JOB_WAIT, job).await
    } else {
        let job =
            inner
                .mailboxes
                .submit_wait(address, ADMISSION_WAIT, move |state: &mut ActorState| {
                    Box::pin(state.reseal(goal, take, arms, copy, waiting))
                });
        tokio::time::timeout(JOB_WAIT, job).await
    };
    match done {
        Ok(Ok(done)) => done,
        Ok(Err(e)) => Resealed::Failed(e.to_string()),
        Err(_) => Resealed::Failed("the job did not finish in time".into()),
    }
}

/// When the loop itself asks how the app stands: once in each lease epoch, and after a
/// read that had no answer again, less and less often. An app that is not sealed must
/// not cost a read each time the loop turns because the bucket refuses one.
struct Asks {
    /// The epoch it asks in, and whether that was answered.
    epoch: Option<u64>,
    answered: bool,
    next: tokio::time::Instant,
    wait: Duration,
    first: Duration,
    most: Duration,
}

impl Asks {
    fn new(first: Duration, most: Duration) -> Self {
        Self {
            epoch: None,
            answered: false,
            next: tokio::time::Instant::now(),
            wait: first,
            first,
            most,
        }
    }

    fn due(&mut self, epoch: u64) -> bool {
        if self.epoch != Some(epoch) {
            self.epoch = Some(epoch);
            self.answered = false;
            self.wait = self.first;
            return true;
        }
        !self.answered && tokio::time::Instant::now() >= self.next
    }

    fn asked(&mut self, answered: bool) {
        self.answered = answered;
        self.next = tokio::time::Instant::now() + self.wait;
        self.wait = (self.wait * 2).min(self.most);
    }
}

/// Runs this node's part until the service is dropped or stops. While the app has
/// nothing to do, it asks the bucket nothing.
pub(super) async fn resealing_loop(
    service: std::sync::Weak<ServiceInner>,
    cluster: std::sync::Weak<Cluster>,
    storage: Storage,
    arms: bool,
) {
    let Some((reseals, every)) = cluster.upgrade().map(|cluster| {
        let sealing = cluster.sealing();
        if sealing.on() {
            crate::metrics::resealing(sealing.labels(), false);
        }
        let config = sealing.config();
        (config.reseals, config.reseal_every)
    }) else {
        return;
    };
    // Each look at the leases is a read for each node.
    let tick = (every / 20).max(Duration::from_millis(50));
    let mut pass: Option<Pass> = None;
    let mut looks = None;
    let mut asks = Asks::new(tick, every);
    loop {
        tokio::time::sleep(tick).await;
        let (Some(inner), Some(cluster)) = (service.upgrade(), cluster.upgrade()) else {
            return;
        };
        if inner.mailboxes.is_closed() {
            return;
        }
        // A node that follows no deploy, or was asked for no actor yet, has not read how
        // the app stands, and the others wait for what it says: once in each epoch, as
        // before an acquisition.
        if cluster.lease_valid_now() && asks.due(cluster.lease_epoch()) {
            let read = cluster.sealing().gate(cluster.lease_epoch()).await;
            // Refused is an answer too, and followed elsewhere.
            asks.asked(!matches!(read, Err(OwnershipError::Unavailable(_))));
        }
        if !reseals {
            continue;
        }
        let Some(goal) = cluster.sealing().goal() else {
            // Refused for now, it goes on from where it is once the app is served.
            if !cluster.sealing().blocked() && pass.take().is_some() {
                cluster.resealing.set(None);
                cluster.sealing().pass_is(None);
                let labels = cluster.sealing().labels();
                crate::metrics::resealing(labels, false);
                for state in ["waiting", "collecting", "stuck"] {
                    crate::metrics::reseal_actors(labels, state, 0);
                }
            }
            continue;
        };
        let behind = inner
            .deploy_behind
            .load(std::sync::atomic::Ordering::Acquire);
        if behind
            || !cluster.lease_valid_now()
            || cluster.app_refusal().is_some()
            || cluster.draining()
        {
            continue;
        }
        if pass.as_ref().is_none_or(|pass| pass.goal != goal) {
            cluster.resealing.set(None);
            pass = Some(Pass::new(&cluster, &storage, goal));
        }
        let Some(pass) = pass.as_mut() else { continue };
        // A `--finish` found something, or somebody put right what was stuck.
        let asked = inner.app_reads.asked_to_look_again();
        if looks.replace(asked).is_some_and(|before| before != asked) && pass.begun {
            tracing::info!(app = %crate::logging::named(cluster.serves()), "`--finish` asked for another look at the app's old history");
            pass.look_again(&cluster);
        }
        if pass.begun {
            let now = tokio::time::Instant::now();
            let own = now >= pass.own;
            if own {
                pass.own = now + every;
                pass.own_actors(&inner, &cluster, arms).await;
            }
            if cluster.reseals(goal.number()) {
                if own {
                    pass.try_again(&inner, &cluster, arms).await;
                }
                pass.walk(&inner, &cluster, arms).await;
            }
        } else {
            pass.begin(&cluster).await;
        }
        pass.show(&cluster);
    }
}

#[cfg(test)]
mod tests;
