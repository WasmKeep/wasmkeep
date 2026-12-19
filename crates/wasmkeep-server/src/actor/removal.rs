//! The removal of ended actors' records ([ADR 0054], sections 2, 4 and 5),
//! the actor's side: the removal job, which runs in the actor's mailbox
//! and no guest code, and the removal pass that starts it.
//!
//! **The job** ([`ActorState::remove_ended`]): the record acquired only as
//! listed and naming nobody (`Owners::acquire_unchanged`), the actor
//! restored and judged ended ([`ActorState::judge_ended`]: a delete's own
//! database at its head with nothing older left, or an empty history; no
//! alarm; no operator delete or move pending; the record unwritten for
//! `ended_record_age` and the skew bound). Not ended: its entries at or
//! below the hold's generation are deleted and it is released as usual.
//! Ended: the hold is taken out of its cell (this node stops acting as the
//! owner, no upload of it is acknowledged), then steps 3 to 7 of
//! `wasmkeep_cluster::removal::remove`: the generation floor, the mark,
//! the history, the mark's delete, the entries. A removal stopped before
//! its mark releases the hold; one stopped after it leaves the mark for a
//! finisher. The node's local files of the actor go, as after a delete;
//! other nodes' copies go by their own sweep (`reclaim.rs`, amendment 25).
//! Idle expiry runs the same steps inline, under the hold its job already
//! has, when it finds a deleted actor whose record is old enough
//! ([`ActorState::remove_under_hold`]).
//!
//! **The pass** ([`removal_loop`]), on the app's collecting node (the
//! lowest-id live node of 0.15 or later), every expiry period (or
//! `ended_record_age`, if shorter, as in tests), once the gate reads open,
//! and at once after a pass cut short while it removed, until every class
//! wrapped since the last wait (amendment 26):
//! each deployed class's folder of the ended index listed from a cursor of
//! its own kept in memory, at most [`PAGES_PER_PASS`] pages a class, and
//! the actors listed taken in rounds of [`removal::ROUND`], one class after
//! another in turn. Per actor one read of its record (an actor whose record
//! segment is shortened with a hash is named by an entry's body, or left:
//! ADR 0054, amendment 18), unless an earlier read found it written too
//! recently to be due yet. Absent: its entries go. A stale mark: finished.
//! Held, carrying a pointer, or written within `ended_record_age`: left for
//! a later pass. Otherwise due: the round raises the app's generation
//! floor once to the highest generation its removals can hold
//! ([`Cluster::cover_floor`]; none starts if that fails), then starts
//! their jobs, from
//! [`removal::JOBS_MIN`] to [`removal::JOBS_MAX`] at once as many are due
//! and the node has resident room, at most [`MAX_PER_PASS`] a pass, none
//! once the pass period has passed.
//!
//! [ADR 0054]: ../../../../docs/adr/0054-ownership-records-that-are-removed.md

use object_store::ObjectStoreExt as _;

use super::*;
use crate::cluster::RECORD_CHANGED;
use crate::cluster::removing::{Cover, FloorCovered};
use wasmkeep_cluster::expiry::deleted_at_head;
use wasmkeep_cluster::removal::{self, Mark, Removed};
use wasmkeep_cluster::replication::{EMPTY, Listing, SegmentId};

/// Pages of a class's folder of the ended index a pass lists, at most.
pub(crate) const PAGES_PER_PASS: usize = 10;

/// Removals a pass starts, at most.
pub(crate) const MAX_PER_PASS: usize = 1_000;

/// Resident slots the pass leaves free: a round sizes its jobs into the
/// room above them, and a job beyond the first [`removal::JOBS_MIN`]
/// running starts only while they are left.
const ROOM_KEPT: usize = 2;

/// How often a job above the round's first few looks for room again.
const ROOM_WAIT: Duration = Duration::from_millis(50);

/// One job of a round running: counted while it lives.
struct Running<'a>(&'a std::sync::atomic::AtomicUsize);

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// Records the pass remembers as not due yet, at most.
const YOUNG_MAX: usize = 100_000;

/// How long a pass waits for one job.
const REMOVE_WAIT: Duration = Duration::from_secs(60);

/// What a removal job did.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Removal {
    /// The record, the history and the entries are gone, or the mark is
    /// left for a finisher.
    Removed,
    /// Judged not ended (why): its entries cleared, released as usual.
    NotEnded(&'static str),
    /// Not taken: the record changed since it was listed, or names a
    /// holder or a pointer.
    Changed,
    /// Not taken: the actor is in use here (`active`, `socket`).
    Kept(&'static str),
    /// Not done: refused or failed.
    Refused(String),
}

impl ActorState {
    /// The removal job of the actor whose record was listed at `listed`
    /// (its `ETag`), last written at `modified_ms` (the bucket's clock).
    /// `covered`: the floor the pass's round raised before this job
    /// began, if it did ([`Cluster::cover_floor`]).
    pub(super) async fn remove_ended(
        &mut self,
        listed: String,
        modified_ms: u64,
        covered: Option<FloorCovered>,
    ) -> Removal {
        let Some(cluster) = self.cluster.clone() else {
            return Removal::Refused("not in a cluster".into());
        };
        if !cluster.records_removed_gate(false).await {
            return Removal::Refused("the gate of records-removed is closed".into());
        }
        if self.held.is_some() || self.live.is_some() {
            return Removal::Kept("active");
        }
        if cluster.is_parked(&self.address) || self.sockets.reserved_by(&self.address) > 0 {
            return Removal::Kept("socket");
        }
        self.owner_hint = None;
        match self
            .ensure_owner_with(Some((&listed, modified_ms)), false)
            .await
        {
            Ok(()) => {}
            Err(OwnershipError::Refused(why)) if why == RECORD_CHANGED => {
                return Removal::Changed;
            }
            Err(OwnershipError::NotOwner { .. }) => return Removal::Changed,
            Err(
                OwnershipError::Unavailable(e)
                | OwnershipError::Refused(e)
                | OwnershipError::Broken(e),
            ) => return Removal::Refused(e),
            Err(OwnershipError::Elsewhere { .. }) => {
                return Removal::Refused("this node is draining or moving the actor".into());
            }
        }
        let Some(generation) = self.hold_generation() else {
            return Removal::Refused("the actor is not held".into());
        };
        match self.judge_ended(&cluster, modified_ms).await {
            Ok(Ok(history)) => {
                self.remove_covered(&cluster, history, "pass", covered)
                    .await
            }
            Ok(Err("erase")) => self.erase_again().await,
            Ok(Err(why)) => {
                // A hint proved wrong (woken and written since): its
                // entries go, the actor is released as usual. One not old
                // enough yet, or with a request pending, is judged again
                // by a later pass.
                if matches!(why, "written" | "alarm" | "local") {
                    cluster.judged_not_ended(&cluster.owner_key(&self.address), generation);
                    let record = wasmkeep_storage::encode_segment(self.address.name());
                    cluster
                        .clear_ended(self.address.class(), &record, generation)
                        .await;
                }
                Removal::NotEnded(why)
            }
            Err(e) => Removal::Refused(e),
        }
    }

    /// A deleted actor whose history still holds objects older than its
    /// delete's reset, this long after the delete (its second erase was
    /// lost: it is owed in memory only): deleted again under this hold, as
    /// idle expiry deletes such an actor (ADR 0054, amendment 16). The new
    /// delete's reset and snapshot are of this hold's generation, so its
    /// own erase, at once, takes every older object, whatever the class's
    /// idle limit; its release writes a new entry, and a later pass
    /// removes the actor. The old entries stay until then. Not done: the
    /// entries stay, and the next pass judges it again.
    async fn erase_again(&mut self) -> Removal {
        let (marker, stale, alarm) = match self.delete_marks().await {
            Ok(read) => read,
            Err(e) => return Removal::Refused(format!("reading the database: {e}")),
        };
        if alarm.is_some() {
            return Removal::NotEnded("alarm");
        }
        // The operator delete's marker is carried over, as the expiry's
        // delete carries it.
        match self.delete_recorded(stale, marker, true).await {
            Ok(()) => {
                tracing::info!(app = %crate::logging::app(&self.address), actor = %crate::logging::actor(&self.address), "removal: deleted again to erase what its lost second erase left");
                Removal::NotEnded("erase")
            }
            Err(e) => Removal::Refused(format!("deleting again to erase: {e}")),
        }
    }

    /// ADR 0054, section 2, judged under the hold this job has, after its
    /// restore: `Ok(Ok(history))`, the history keys (relative to the
    /// actor's prefix) to delete, if the actor has ended; `Ok(Err(why))`
    /// if it has not.
    pub(super) async fn judge_ended(
        &mut self,
        cluster: &Arc<Cluster>,
        modified_ms: u64,
    ) -> Result<Result<Vec<String>, &'static str>, String> {
        let skew = cluster.lease_config.max_skew_ms();
        let age = u64::try_from(cluster.ended_record_age().as_millis()).unwrap_or(u64::MAX);
        if now_ms() <= modified_ms.saturating_add(age).saturating_add(skew) {
            return Ok(Err("young"));
        }
        let pending =
            |class: &str, name: &str| class == self.address.class() && name == self.address.name();
        if cluster.deletes().iter().any(|d| pending(&d.class, &d.name))
            || cluster.moves().iter().any(|m| pending(&m.class, &m.name))
        {
            return Ok(Err("requested"));
        }
        let head = match self.replica() {
            Some(slot) => slot.lock().await.head(),
            None => return Err("no replication for the actor".into()),
        };
        if head == EMPTY {
            // Nothing in the bucket: ended only if nothing is on this
            // node's disk either. A local database the restore adopted
            // (one from before the node joined a cluster, or whose first
            // snapshot never landed) is the actor's data: not ended, and
            // nothing is opened or created here.
            let path = self
                .storage
                .db_path(self.address.class(), self.address.name());
            let local = tokio::task::spawn_blocking(move || {
                let files = wasmkeep_storage::ActorFiles::new(&path);
                [path.clone(), files.with(wasmkeep_storage::files::WAL)]
                    .iter()
                    .any(|p| std::fs::symlink_metadata(p).is_ok())
            })
            .await
            .map_err(|e| e.to_string())?;
            if local {
                return Ok(Err("local"));
            }
            let history = history_keys(cluster, &self.address).await?;
            return Ok(ended_shape(head, None, history));
        }
        let (_, indexed, alarm) = self
            .delete_marks()
            .await
            .map_err(|e| format!("reading the database: {e}"))?;
        if indexed.is_some() || alarm.is_some() {
            return Ok(Err("alarm"));
        }
        let replaced = self
            .restore_meta("replaced")
            .await
            .map_err(|e| format!("reading the database: {e}"))?;
        let history = history_keys(cluster, &self.address).await?;
        judge_history(head, replaced.as_deref(), history, self.db.as_deref_mut())
    }

    /// Steps 3 to 7 of a removal under the hold this job has (ADR 0054,
    /// section 4), the actor judged ended over `history`, as idle expiry
    /// runs them inline: `by` labels the count (`expiry`). The floor is
    /// raised by the removal itself.
    pub(super) async fn remove_under_hold(
        &mut self,
        cluster: &Arc<Cluster>,
        history: Vec<String>,
        by: &'static str,
    ) -> Removal {
        self.remove_covered(cluster, history, by, None).await
    }

    /// [`Self::remove_under_hold`], `covered` the floor a pass's round
    /// raised before the job began ([`Cluster::cover_floor`]).
    async fn remove_covered(
        &mut self,
        cluster: &Arc<Cluster>,
        history: Vec<String>,
        by: &'static str,
        covered: Option<FloorCovered>,
    ) -> Removal {
        // A whole-app restore or a delete of the app under way, or the app
        // recreated or restored since this node started: nothing is
        // written (the requests are also fenced by the app's gate).
        if let Err(why) = cluster.removal_app_epoch_ok().await {
            return Removal::Refused(why);
        }
        // The database closes before the hold is taken. Both callers come
        // here flushed (#812): each starts with no hold and no instance,
        // acquires and restores a fresh hold, and only reads the database
        // (`delete_marks`, `restore_meta`), so no guest event ran and
        // batched capture was never enabled under this hold: nothing is
        // marked, uncaptured or in flight. A capture token would mean
        // otherwise; refused then, the hold released at its barrier as
        // usual, rather than closed with commits no segment holds.
        if self.live.is_some() || self.held.as_ref().is_some_and(Held::captures) {
            return Removal::Refused("the actor's database is not at its barrier".into());
        }
        self.live = None;
        self.db = None;
        self.cancel_periodic_upload();
        let Some(held) = self.held.take() else {
            return Removal::Refused("the actor is not held".into());
        };
        let Some((hold, epoch)) = held.take_for_removal() else {
            return Removal::Refused("the hold ended".into());
        };
        // A delete's own database is all the local files hold; over an
        // empty history they may hold a database from before the node
        // joined a cluster, never uploaded: kept, and set aside by the
        // next restore (the floor is above 0 from step 3 on).
        let local_is_reset = !history.is_empty();
        let removed = cluster
            .run_removal(&self.address, &hold, epoch, &history, covered)
            .await;
        match removed {
            Err(e) => {
                // Nothing written over the record (or a write without an
                // answer, which the release then finds): released.
                cluster.release_taken(hold);
                Removal::Refused(e.to_string())
            }
            // The mark's condition failed: another node took the actor, or
            // this mark landed unanswered and a retry met it. Released as
            // a dropped hold would be: superseded either way (a mark that
            // landed is finished once stale).
            Ok(Removed::Changed) => {
                cluster.release_taken(hold);
                Removal::Changed
            }
            Ok(outcome @ (Removed::Done | Removed::Unfinished)) => {
                cluster.removal_ended(&hold);
                // The node's own files go, as after a delete: an empty
                // history never adopts them again.
                if local_is_reset && let Err(e) = self.remove_files().await {
                    tracing::warn!(app = %crate::logging::app(&self.address), actor = %crate::logging::actor(&self.address), error = %e, "removing a removed actor's local files failed");
                }
                if outcome == Removed::Done {
                    crate::metrics::record_removed(by);
                    tracing::info!(app = %crate::logging::app(&self.address), actor = %crate::logging::actor(&self.address), generation = hold.generation, "removed an ended actor's record and history");
                } else {
                    tracing::info!(app = %crate::logging::app(&self.address), actor = %crate::logging::actor(&self.address), generation = hold.generation, "a removal stopped after its mark; the mark is finished once stale");
                }
                Removal::Removed
            }
        }
    }
}

/// The keys of `address`'s history, relative to its prefix.
pub(super) async fn history_keys(
    cluster: &Cluster,
    address: &ActorAddress,
) -> Result<Vec<String>, String> {
    let prefix = format!("{}/", cluster.history_key(address));
    let listed = crate::replica::list_listed(&cluster.store, &prefix, Some(cluster.lease_attempt))
        .await
        .map_err(|e| format!("listing the history: {e}"))?;
    Ok(listed.into_iter().map(|(key, _)| key).collect())
}

/// A fence can share its segment with guest writes. Prove both the
/// history and the restored contents before accepting it (#661).
fn judge_history(
    head: SegmentId,
    replaced: Option<&str>,
    history: Vec<String>,
    db: Option<&mut ActorDb>,
) -> Result<Result<Vec<String>, &'static str>, String> {
    if history.len() == 3 {
        let listing = Listing::from_keys(history.iter().map(String::as_str));
        if let Some((reset, child)) = removal::possible_fence(&listing, history.len()) {
            // A label naming the child cannot prove a fenced reset.
            // Do not send this ambiguous shape through erase_again.
            if child == head
                && deleted_at_head(replaced, reset)
                && let Some(db) = db
                && db
                    .only_delete_fence(head.generation)
                    .map_err(|e| e.to_string())?
            {
                return Ok(Ok(history));
            }
            // A label naming the head itself is a delete's own proof, as
            // for every other history: a reset that landed without its
            // snapshot is erased again (ended_shape), not kept for good.
            if !deleted_at_head(replaced, head) {
                return Ok(Err("written"));
            }
        }
    }
    Ok(ended_shape(head, replaced, history))
}

/// Whether a restored actor at `head`, whose database's `replaced` meta is
/// `replaced`, with `history` in the bucket, is empty by construction
/// (ADR 0054, section 2): the history empty and the head the empty
/// database (it never wrote), or a delete's own database at its head and
/// nothing in the history but the reset and the snapshot at it. A
/// compacted idle actor has the same two objects; only its database
/// tells it apart.
pub(super) fn ended_shape(
    head: SegmentId,
    replaced: Option<&str>,
    history: Vec<String>,
) -> Result<Vec<String>, &'static str> {
    if history.is_empty() {
        return if head == EMPTY {
            Ok(history)
        } else {
            Err("written")
        };
    }
    if !deleted_at_head(replaced, head) {
        return Err("written");
    }
    let listing = Listing::from_keys(history.iter().map(String::as_str));
    let compact = history.len() == listing.segments.len() + listing.snapshots.len()
        && listing.segments.iter().all(|s| s.id == head)
        && listing.snapshots.iter().all(|s| *s == head);
    if compact { Ok(history) } else { Err("erase") }
}

/// Every pass period, while this node removes for its app: one pass; and
/// at once after a pass cut short while it removed, so a backlog is
/// worked with no pause (ADR 0054, amendment 26). Runs until the service
/// is dropped or stops.
pub(super) async fn removal_loop(service: std::sync::Weak<ServiceInner>, cluster: Arc<Cluster>) {
    if !cluster.removal_pass {
        return;
    }
    // The expiry's period, or the age if shorter (a test's).
    let every = cluster
        .expiry_every
        .min(cluster.ended_record_age())
        .max(Duration::from_millis(100));
    let mut state = PassState::default();
    let mut wait = true;
    loop {
        if wait {
            state.wrapped.clear();
            tokio::time::sleep(every).await;
        } else {
            tokio::task::yield_now().await;
        }
        wait = true;
        let Some(inner) = service.upgrade() else {
            return;
        };
        if inner.mailboxes.is_closed() {
            return;
        }
        if cluster.app_refusal().is_some()
            || inner
                .deploy_behind
                .load(std::sync::atomic::Ordering::Acquire)
            || !cluster.collects_removals()
            || !cluster.records_removed_gate(true).await
        {
            continue;
        }
        let (removed, cut, wrapped) = removal_pass(&inner, &cluster, &mut state).await;
        wait = removal::waits_after(removed, cut, wrapped);
    }
}

/// What the pass keeps from one pass to the next, in memory only: lost
/// with a restart, which costs a part of a cycle and a read of each record
/// again.
#[derive(Debug, Default)]
struct PassState {
    /// Per class, the key its next listing starts after (`None`: its
    /// folder's start).
    cursors: std::collections::HashMap<String, Option<String>>,
    young: Young,
    /// The classes that wrapped (their end listed, or a listing failed)
    /// since the last wait.
    wrapped: std::collections::HashSet<String>,
}

/// Records the pass read and found written too recently to be due, by
/// class and record segment: the generation of the highest entry listed
/// then, and the time (this node's clock) until which the record cannot
/// be due. Every write of a record makes it younger, so it cannot be due
/// earlier whatever happened to it since; a higher entry is read again.
/// Skipping one only puts its removal off, never brings it forward.
///
/// At most [`YOUNG_MAX`] records: past it, a record not noted is read
/// again each cycle, one GET more. When full, the records due since are
/// dropped once a pass at most, so a full set is not scanned per record.
#[derive(Debug)]
struct Young {
    records: std::collections::HashMap<(String, String), (u64, u64)>,
    cap: usize,
    /// Pruned already in this pass.
    pruned: bool,
}

impl Default for Young {
    fn default() -> Self {
        Self::with_cap(YOUNG_MAX)
    }
}

impl Young {
    fn with_cap(cap: usize) -> Self {
        Self {
            records: std::collections::HashMap::new(),
            cap,
            pruned: false,
        }
    }

    /// A pass begins: a full set may be pruned once more.
    fn new_pass(&mut self) {
        self.pruned = false;
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.records.len()
    }

    /// Whether the record of `class`/`record`, its highest entry at
    /// `generation`, is known not to be due at `now`.
    fn skips(&mut self, class: &str, record: &str, generation: u64, now: u64) -> bool {
        let key = (class.to_owned(), record.to_owned());
        match self.records.get(&key) {
            Some(&(g, until)) if g == generation && now <= until => true,
            Some(_) => {
                self.records.remove(&key);
                false
            }
            None => false,
        }
    }

    /// Notes the record as not due until `until`, while room is left.
    fn note(&mut self, class: String, record: String, generation: u64, until: u64, now: u64) {
        if self.records.len() >= self.cap {
            if self.pruned {
                return;
            }
            self.pruned = true;
            self.records.retain(|_, (_, u)| *u >= now);
            if self.records.len() >= self.cap {
                return;
            }
        }
        self.records.insert((class, record), (generation, until));
    }
}

/// One class's listing in a pass.
#[derive(Debug)]
struct ClassListing {
    class: String,
    /// Where its next page starts after (`None`: its folder's start).
    after: Option<String>,
    pages: usize,
    /// Its folder's end was listed.
    end: bool,
    /// A listing failed: the class waits for the next pass.
    failed: bool,
}

/// An actor a round found due: its record naming nobody, carrying no
/// pointer, old enough, and not in use here.
struct Due {
    address: ActorAddress,
    etag: String,
    modified_ms: u64,
    /// The record's generation: the removal holds the one above it.
    generation: u64,
}

/// What reading one actor's record found.
enum Examined {
    Due(Due),
    /// Written too recently: not due until this time (this node's clock).
    Young(u64),
    /// Nothing to start: absent, a mark, held, in use here, unknown.
    Nothing,
}

/// One pass from `state`'s cursors: how many actors it removed, whether
/// it was cut short (its cap of jobs, its time, or a class's page limit)
/// rather than reaching the end of every class, and whether every class
/// has wrapped since the last wait.
async fn removal_pass(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    state: &mut PassState,
) -> (usize, bool, bool) {
    let started = tokio::time::Instant::now();
    let mut classes: Vec<String> = read(&inner.classes).keys().cloned().collect();
    classes.sort();
    state.cursors.retain(|class, _| classes.contains(class));
    state.wrapped.retain(|class| classes.contains(class));
    state.young.new_pass();
    let mut listings: Vec<ClassListing> = classes
        .into_iter()
        .map(|class| ClassListing {
            after: state.cursors.get(&class).cloned().flatten(),
            class,
            pages: 0,
            end: false,
            failed: false,
        })
        .collect();
    // Per class, its actors listed and not examined yet, each at its
    // highest entry and whether any entry listed has a body, in key order.
    let mut queues: Vec<std::collections::VecDeque<(String, u64, bool)>> =
        listings.iter().map(|_| Default::default()).collect();
    let (mut jobs, mut removed) = (0, 0);
    let cut = loop {
        if jobs >= MAX_PER_PASS || started.elapsed() >= cluster.expiry_every {
            break true;
        }
        for (listing, queue) in listings.iter_mut().zip(queues.iter_mut()) {
            if !queue.is_empty() || listing.end || listing.failed || listing.pages >= PAGES_PER_PASS
            {
                continue;
            }
            match cluster
                .list_ended_class_page(&listing.class, listing.after.as_deref())
                .await
            {
                Ok((entries, next)) => {
                    listing.pages += 1;
                    for (record, generation, body) in entries {
                        match queue.back_mut() {
                            Some(last) if last.0 == record => {
                                last.1 = last.1.max(generation);
                                last.2 |= body;
                            }
                            _ => queue.push_back((record, generation, body)),
                        }
                    }
                    match next {
                        Some(next) => listing.after = Some(next),
                        None => listing.end = true,
                    }
                }
                Err(e) => {
                    tracing::warn!(class = %listing.class, error = %e, "removal pass: listing the ended index failed");
                    listing.failed = true;
                }
            }
        }
        let picked = removal::in_turn(&mut queues, removal::ROUND);
        if picked.is_empty() {
            // Every class at its end, its page limit or a failed listing.
            break listings
                .iter()
                .any(|l| !l.end && !l.failed && l.pages >= PAGES_PER_PASS);
        }
        let mut actors = Vec::with_capacity(picked.len());
        let mut after = Vec::with_capacity(picked.len());
        for (i, (record, generation, body)) in picked {
            let class = listings[i].class.clone();
            after.push((
                class.clone(),
                cluster.ended_entry_key(&class, &record, generation),
            ));
            actors.push((class, record, generation, body));
        }
        let Some((started, done)) = round(inner, cluster, state, actors).await else {
            // The round's raise failed: its actors are examined again by
            // the next pass, after a wait.
            return (removed, false, true);
        };
        // The next pass goes on after the last actor examined.
        for (class, key) in after {
            state.cursors.insert(class, Some(key));
        }
        jobs += started;
        removed += done;
    };
    // A class whose end was listed and examined starts again next pass.
    for (listing, queue) in listings.iter().zip(&queues) {
        if listing.end && queue.is_empty() {
            state.cursors.insert(listing.class.clone(), None);
        }
        if (listing.end && queue.is_empty()) || listing.failed {
            state.wrapped.insert(listing.class.clone());
        }
    }
    let wrapped = listings.iter().all(|l| state.wrapped.contains(&l.class));
    (removed, cut, wrapped)
}

/// One round of the pass over `actors` (class, record segment, highest
/// entry, whether an entry listed has a body): their records read, the
/// generation floor raised once for those due, then their jobs. How many
/// jobs were started, and how many removed their actor; `None` if the
/// raise was refused or failed, and no job started.
async fn round(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    state: &mut PassState,
    actors: Vec<(String, String, u64, bool)>,
) -> Option<(usize, usize)> {
    use futures_util::StreamExt as _;
    let now = now_ms();
    // Stale marks met are finished a few at a time, as jobs run.
    let finishes = tokio::sync::Semaphore::new(removal::JOBS_MIN);
    let finishes = &finishes;
    let actors: Vec<_> = actors
        .into_iter()
        .filter(|(class, record, generation, _)| {
            !state.young.skips(class, record, *generation, now)
        })
        .collect();
    let examined: Vec<((String, String, u64), Examined)> = futures_util::stream::iter(actors)
        .map(|(class, record, generation, body)| async move {
            let found = examine(inner, cluster, finishes, &class, &record, generation, body).await;
            ((class, record, generation), found)
        })
        .buffer_unordered(removal::JOBS_MAX)
        .collect()
        .await;
    let mut due = Vec::new();
    for ((class, record, generation), found) in examined {
        match found {
            Examined::Due(d) => due.push(d),
            Examined::Young(until) => state.young.note(class, record, generation, until, now),
            Examined::Nothing => {}
        }
    }
    let Some(floor) = removal::round_floor(due.iter().map(|d| d.generation)) else {
        return Some((0, 0));
    };
    // Raised before any job of the round starts: a removal whose
    // generation it covers sends no request for the floor.
    let covered = match cluster.cover_floor(floor).await {
        Cover::Covered(covered) => Some(covered),
        Cover::Zero => None,
        Cover::Failed => return None,
    };
    let share = inner.mailboxes.resident_share();
    let room = share
        .cap
        .saturating_sub(share.residents)
        .min(share.limit.saturating_sub(share.process))
        .saturating_sub(ROOM_KEPT);
    let at_once = removal::jobs_for(due.len(), room);
    let running = std::sync::atomic::AtomicUsize::new(0);
    let running = &running;
    futures_util::stream::iter(due)
        .map(|d| start(inner, cluster, d, covered, running))
        .buffer_unordered(at_once)
        .fold((0, 0), |(started, removed), outcome| {
            std::future::ready(match outcome {
                Some(true) => (started + 1, removed + 1),
                Some(false) => (started + 1, removed),
                None => (started, removed),
            })
        })
        .await
        .into()
}

/// One actor of the ended index, by its class and record segment, its
/// highest entry at `generation`, `named` if an entry listed has a body:
/// its record read.
async fn examine(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    finishes: &tokio::sync::Semaphore,
    class: &str,
    record: &str,
    generation: u64,
    named: bool,
) -> Examined {
    if !read(&inner.classes).contains_key(class) {
        return Examined::Nothing;
    }
    // Read by its record segment: no name is needed to find it absent
    // (#702).
    let path = object_store::path::Path::from(format!(
        "{}{}",
        cluster.state_root().prefix(),
        cluster.record_key(class, record)
    ));
    let read = tokio::time::timeout(cluster.lease_attempt, async {
        match cluster.store.get(&path).await {
            Ok(got) => {
                let meta = got.meta.clone();
                got.bytes().await.map(|b| Some((meta, b)))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e),
        }
    })
    .await;
    let (meta, body) = match read {
        Ok(Ok(Some(found))) => found,
        // Removed already (or never written): the entries are left over.
        Ok(Ok(None)) => {
            cluster.clear_ended(class, record, generation).await;
            return Examined::Nothing;
        }
        _ => return Examined::Nothing,
    };
    // A long name shortened with a hash: told back by an entry's body
    // (#610), looked for only if the listing showed one with a body
    // (#702); otherwise left.
    let name = match wasmkeep_storage::decode_segment(record) {
        Some(name) => name,
        None if named => match cluster.name_from_entries(class, record).await {
            Some(name) => name,
            None => return Examined::Nothing,
        },
        None => return Examined::Nothing,
    };
    let Ok(address) = ActorAddress::new(&inner.tenant, class, &name) else {
        return Examined::Nothing;
    };
    if let Some(mark) = Mark::decode(&body) {
        let version = wasmkeep_cluster::lease::Version(format!(
            "{}\n{}",
            meta.e_tag.as_deref().unwrap_or_default(),
            meta.version.as_deref().unwrap_or_default()
        ));
        if mark.stale(now_ms(), &cluster.lease_config) {
            let Ok(_finishing) = finishes.acquire().await else {
                return Examined::Nothing;
            };
            cluster.finish_removal(&address, mark, &version).await;
        }
        return Examined::Nothing;
    }
    let Some(owner) = wasmkeep_cluster::node_lease::OwnerRecord::decode(&body) else {
        return Examined::Nothing;
    };
    let modified_ms = u64::try_from(meta.last_modified.timestamp_millis()).unwrap_or(0);
    let age = u64::try_from(cluster.ended_record_age().as_millis()).unwrap_or(u64::MAX);
    let until = modified_ms
        .saturating_add(age)
        .saturating_add(cluster.lease_config.max_skew_ms());
    if now_ms() <= until {
        return Examined::Young(until);
    }
    if owner.holder.is_some() || owner.carries() || in_use_here(inner, cluster, &address) {
        return Examined::Nothing;
    }
    let Some(etag) = meta.e_tag.clone() else {
        return Examined::Nothing;
    };
    Examined::Due(Due {
        address,
        etag,
        modified_ms,
        generation: owner.generation,
    })
}

/// Whether `address` is in use on this node: a mailbox, a hold, parked,
/// or an open socket.
fn in_use_here(inner: &ServiceInner, cluster: &Cluster, address: &ActorAddress) -> bool {
    inner.mailboxes.contains(address)
        || cluster.holds_here(address)
        || cluster.is_parked(address)
        || inner.sockets.has_open(address)
}

/// The removal job of a due actor, `covered` what its round raised the
/// floor to: `None` if it was not started, otherwise whether it removed
/// the actor.
async fn start(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    due: Due,
    covered: Option<FloorCovered>,
    running: &std::sync::atomic::AtomicUsize,
) -> Option<bool> {
    let Due {
        address,
        etag,
        modified_ms,
        ..
    } = due;
    // Room for it now, as other jobs and requests take theirs: above
    // the round's first few jobs, it waits for room or for fewer to run.
    loop {
        let share = inner.mailboxes.resident_share();
        let room =
            share.residents + ROOM_KEPT <= share.cap && share.process + ROOM_KEPT <= share.limit;
        if room || running.load(std::sync::atomic::Ordering::Acquire) < removal::JOBS_MIN {
            break;
        }
        tokio::time::sleep(ROOM_WAIT).await;
    }
    // Woken here while the round read the others, or while it waited.
    if in_use_here(inner, cluster, &address) {
        return None;
    }
    running.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    let _running = Running(running);
    let job =
        inner
            .mailboxes
            .submit_wait(&address, ADMISSION_WAIT, move |state: &mut ActorState| {
                Box::pin(state.remove_ended(etag, modified_ms, covered))
            });
    let outcome = match tokio::time::timeout(REMOVE_WAIT, job).await {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(e)) => Removal::Refused(e.to_string()),
        Err(_) => Removal::Refused("the removal did not finish in time".into()),
    };
    if let Removal::Refused(why) = &outcome {
        tracing::debug!(app = %crate::logging::app(&address), actor = %crate::logging::actor(&address), %why, "removal: not removed");
    }
    if !matches!(outcome, Removal::Kept("active")) {
        inner.mailboxes.hibernate(&address);
    }
    Some(outcome == Removal::Removed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_young_set_is_pruned_once_a_pass() {
        let mut young = Young::with_cap(2);
        young.new_pass();
        young.note("c".into(), "a".into(), 1, 10, 0);
        young.note("c".into(), "b".into(), 1, 10, 0);
        // Full, both past at 20: pruned, room for one.
        young.note("c".into(), "x".into(), 1, 30, 20);
        assert_eq!(young.len(), 1);
        young.note("c".into(), "y".into(), 1, 30, 20);
        assert_eq!(young.len(), 2);
        // Full again in the same pass, `x` past at 40: not scanned again,
        // the record is read again next cycle.
        young.note("c".into(), "z".into(), 1, 50, 40);
        assert_eq!(young.len(), 2);
        assert!(!young.skips("c", "z", 1, 40));
        // The next pass prunes once more.
        young.new_pass();
        young.note("c".into(), "z".into(), 1, 50, 40);
        assert!(young.skips("c", "z", 1, 40));
    }
    use wasmkeep_cluster::replication::{Segment, segment_key, snapshot_key};

    const RESET: SegmentId = SegmentId {
        generation: 4,
        txid: 9,
    };
    const FENCE: SegmentId = SegmentId {
        generation: 5,
        txid: 10,
    };
    const DELETE: &str = "delete 9 1700000000000 4";

    fn fenced_history() -> Vec<String> {
        vec![
            segment_key(&Segment {
                id: RESET,
                parent_generation: 3,
            }),
            snapshot_key(RESET),
            segment_key(&Segment {
                id: FENCE,
                parent_generation: RESET.generation,
            }),
        ]
    }

    fn assert_kept(
        head: SegmentId,
        label: &str,
        history: Vec<String>,
        change: impl FnOnce(&mut ActorDb),
    ) {
        let tmp = tempfile::tempdir().unwrap();
        let storage = Storage::new(
            StorageConfig::new(tmp.path()),
            wasmkeep_storage::StateDir {
                dir: "actors".into(),
                scratch: "scratch".into(),
                tenant: "t".into(),
            },
        );
        let mut db = storage.open("c", "a").unwrap();
        db.set_meta("owner_fence", "5").unwrap();
        db.set_meta("operator_delete", "1 id").unwrap();
        assert_eq!(
            judge_history(FENCE, Some(DELETE), fenced_history(), Some(&mut db)).unwrap(),
            Ok(fenced_history())
        );
        change(&mut db);
        assert_eq!(
            judge_history(head, Some(label), history, Some(&mut db)).unwrap(),
            Err("written")
        );
    }

    #[test]
    fn removal_keeps_batched_guest_write() {
        assert_kept(FENCE, DELETE, fenced_history(), |db| {
            db.exec("CREATE TABLE guest (n)", &[]).unwrap();
        });
    }

    #[test]
    fn removal_keeps_write_after_wake() {
        // Same generation and fence row, but the restored head is ahead of the listing.
        assert_kept(
            SegmentId {
                generation: 5,
                txid: 11,
            },
            DELETE,
            fenced_history(),
            |_| {},
        );
    }

    #[test]
    fn removal_keeps_two_fences() {
        let second = SegmentId {
            generation: 6,
            txid: 11,
        };
        let mut history = fenced_history();
        history.push(segment_key(&Segment {
            id: second,
            parent_generation: FENCE.generation,
        }));
        assert_kept(second, DELETE, history, |db| {
            db.set_meta("owner_fence", "6").unwrap()
        });
    }

    /// A label naming the child (the head) is no fence: the history goes
    /// to `ended_shape`, which erases again a reset whose snapshot was
    /// lost to a crash, as it did before the fence rule.
    #[test]
    fn a_child_label_is_erased_again_not_kept() {
        let tmp = tempfile::tempdir().unwrap();
        let storage = Storage::new(
            StorageConfig::new(tmp.path()),
            wasmkeep_storage::StateDir {
                dir: "actors".into(),
                scratch: "scratch".into(),
                tenant: "t".into(),
            },
        );
        let mut db = storage.open("c", "a").unwrap();
        db.set_meta("owner_fence", "5").unwrap();
        db.set_meta("operator_delete", "1 id").unwrap();
        assert_eq!(
            judge_history(
                FENCE,
                Some("delete 10 1700000000000 5"),
                fenced_history(),
                Some(&mut db)
            )
            .unwrap(),
            Err("erase")
        );
    }

    #[test]
    fn removal_keeps_fenced_idle_expiry() {
        assert_kept(FENCE, DELETE, fenced_history(), |db| {
            db.delete_meta("operator_delete").unwrap()
        });
    }

    #[test]
    fn only_an_empty_database_by_construction_has_ended() {
        let head = SegmentId {
            generation: 4,
            txid: 9,
        };
        let reset = segment_key(&Segment {
            id: head,
            parent_generation: 3,
        });
        let snap = snapshot_key(head);
        let delete = Some("delete 9 1700000000000 4");
        // Never wrote.
        assert_eq!(ended_shape(EMPTY, None, vec![]), Ok(vec![]));
        // A delete's own database, nothing older left.
        assert_eq!(
            ended_shape(head, delete, vec![reset.clone(), snap.clone()]),
            Ok(vec![reset.clone(), snap.clone()])
        );
        // A compacted idle actor: the same two objects, no delete label.
        assert_eq!(
            ended_shape(head, None, vec![reset.clone(), snap.clone()]),
            Err("written")
        );
        // Written since the delete.
        let later = SegmentId {
            generation: 5,
            txid: 10,
        };
        assert_eq!(
            ended_shape(later, delete, vec![reset.clone(), snap.clone()]),
            Err("written")
        );
        // The erase not finished.
        let older = segment_key(&Segment {
            id: SegmentId {
                generation: 2,
                txid: 3,
            },
            parent_generation: 2,
        });
        assert_eq!(
            ended_shape(head, delete, vec![older, reset, snap]),
            Err("erase")
        );
        // Restored from data that the history no longer holds.
        assert_eq!(ended_shape(head, delete, vec![]), Err("written"));
    }
}
