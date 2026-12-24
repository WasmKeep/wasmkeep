//! The removal of ended actors' records, the node's side ([ADR 0054],
//! sections 3 to 5 and 7): the gate, the fence every request of a removal
//! or a finish is sent under, the finish of a stale mark an acquisition
//! meets, and the ended index's entries written after a release landed.
//! The protocol itself is `wasmkeep_cluster::removal`; the removal job and
//! the pass are the actor's (`actor/removal.rs`).
//!
//! [ADR 0054]: ../../../../docs/adr/0054-ownership-records-that-are-removed.md

use wasmkeep_cluster::node_lease::Hold;
use wasmkeep_cluster::recorded_head::Position;
use wasmkeep_cluster::removal::{self, Keys, Mark, Removed};

use super::*;

/// How long the gate of `records-removed`, as last read, stands.
const GATE_TTL: Duration = Duration::from_secs(60);

/// Entries queued for writing at most; past it a new one is dropped (a
/// hint: its actor is found by the expiry or the backfill instead, unless
/// its name is shortened with a hash, #702).
const ENTRIES_MAX: usize = 100_000;

/// Pages of the ended index idle expiry lists for one window of a class,
/// at most: a window has at most 10,000 records.
const ENDED_PAGES: usize = 30;

/// How often the queued entries are written.
const ENTRIES_EVERY: Duration = Duration::from_secs(1);

/// Writes of one entry that may fail before it is dropped (#718): at
/// least a minute of rounds.
const ENTRY_TRIES: u32 = 60;

/// Writes of an entry with a body (an actor whose record segment is
/// shortened with a hash, #610) that may fail before it is dropped
/// (#702): at least an hour of rounds. Nothing else finds such an actor
/// (idle expiry and the backfill leave hashed records), and an entry
/// written late is a hint, which the removal judges again under its own
/// hold.
const ENTRY_TRIES_NAMED: u32 = 3_600;

/// The app's generation floor as a round of the removal pass raised it,
/// answered, in this node's lease `epoch` (ADR 0054, amendment 26): given
/// to that round's jobs only, never stored, and trusted by each only in
/// the epoch it was raised in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FloorCovered {
    pub(crate) epoch: u64,
    pub(crate) floor: u64,
}

/// What a round's raise of the generation floor came to
/// ([`Cluster::cover_floor`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cover {
    /// At least the round's generation, by an answered read or write.
    Covered(FloorCovered),
    /// The floor is 0: left for the first removal to raise, each job
    /// raising it itself.
    Zero,
    /// Refused or failed (the app's markers, this node's lease, the
    /// bucket): the round starts no job, as each would fail at its own
    /// raise after taking its actor, which writes the record again.
    Failed,
}

/// What this node keeps for the removal of ended actors' records.
#[derive(Debug, Default)]
pub(crate) struct Removals {
    /// The refusal of an app recreated or restored since this node started
    /// was logged (once a node: its runtime's epoch never changes).
    other_epoch_logged: std::sync::atomic::AtomicBool,
    /// The pass's rounds are stalled, their raise refused or failed:
    /// logged when it starts, and when it clears.
    rounds_stalled: std::sync::atomic::AtomicBool,
    /// This runtime's app epoch (ADR 0030, section 2), set once when the
    /// node starts its removal tasks: the pass's raise and a job's removal
    /// are refused once the app was recreated or restored since.
    epoch: std::sync::OnceLock<String>,
    /// The gate as last read: when, and open or not.
    gate: Mutex<Option<(tokio::time::Instant, bool)>>,
    /// The app's upgrade floor was read at 0.15 or later: an empty
    /// history adopts no local database (ADR 0054, section 4). A floor
    /// never goes down, so once read there it stays.
    floor_read: std::sync::atomic::AtomicBool,
    /// Holds whose release, if it lands as it is, leaves an ended-shaped
    /// actor: by record key, the hold's generation and the position its
    /// delete's reset reached (ADR 0054, section 3).
    shaped: Mutex<HashMap<String, (u64, Position)>>,
    /// Holds a removal judged not ended (by record key, their generation):
    /// their release writes no entry, whatever its shape.
    judged: Mutex<HashMap<String, u64>>,
    /// Entries to write, after their release landed: each key, its body
    /// (empty, or the actor's name for a record segment shortened with a
    /// hash, #610) and the writes of it that failed so far.
    queued: Mutex<Vec<(String, Vec<u8>, u32)>>,
    /// Every entry queued (tests).
    #[cfg(test)]
    queued_log: Mutex<Vec<String>>,
    /// Superseded releases whose read back got no answer: by record key,
    /// the hold's generation and how many in a row (#718).
    read_backs: Mutex<HashMap<String, (u64, u32)>>,
    /// The names of the actors this node acquired whose record segment is
    /// shortened with a hash: a listing cannot tell them back, so their
    /// entries carry them (#610). Taken by the release of the hold that
    /// noted it ([`LongNames`]).
    names: Mutex<LongNames>,
    /// Holds that restored a deleted actor (a delete's own database at its
    /// head), or replaced its database (an operator restore): by record
    /// key, their generation. Their release, if they wrote, clears the
    /// actor's entries ([`removal::release_clears`]).
    woke: Mutex<HashMap<String, u64>>,
    /// Entries to clear, after the release of a hold that wrote over an
    /// ended actor landed: the actor's entries folder and the hold's
    /// generation, at or below which they go.
    clears: Mutex<Vec<(String, u64)>>,
}

impl Cluster {
    /// `ended_record_age`: how long a record of an ended actor must stay
    /// unwritten before it is removed.
    pub(crate) fn ended_record_age(&self) -> Duration {
        self.ended_record_age
    }

    /// Whether the removal may write for this app now (ADR 0054, section
    /// 7): its upgrade floor at 0.15 and every live node of it at 0.15 or
    /// later announcing `records-removed`
    /// ([`wasmkeep_cluster::upgrade::records_removed`]). Read at most every
    /// [`GATE_TTL`] unless `again`; a read without an answer is closed.
    pub(crate) async fn records_removed_gate(&self, again: bool) -> bool {
        let cached = *self.removals.gate.lock().unwrap_or_else(|p| p.into_inner());
        if let Some((at, open)) = cached
            && !again
            && at.elapsed() < GATE_TTL
        {
            return open;
        }
        // No answer: what was last read stands (closed if never read),
        // and the next call reads again.
        let Some(open) = self.read_records_removed_gate().await else {
            return cached.is_some_and(|(_, open)| open);
        };
        *self.removals.gate.lock().unwrap_or_else(|p| p.into_inner()) =
            Some((tokio::time::Instant::now(), open));
        open
    }

    async fn read_records_removed_gate(&self) -> Option<bool> {
        let floor = match self.read_floor().await {
            FloorRead::Allowed(floor) => floor,
            FloorRead::Refused(_) => return Some(false),
            FloorRead::NoAnswer(_) => return None,
        };
        if wasmkeep_cluster::app_format::floor::in_force(floor) >= removal::SINCE {
            self.removals
                .floor_read
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
        let listed = tokio::time::timeout(
            self.lease_attempt,
            wasmkeep_cluster::upgrade::list_nodes(&self.control_keys),
        )
        .await
        .ok()?
        .ok()?;
        let now = now_ms();
        let live = listed.nodes.iter().filter(|n| {
            wasmkeep_cluster::membership::serves(n, &self.serves)
                && wasmkeep_cluster::membership::is_live(n, now, self.heartbeat_horizon_ms)
        });
        Some(wasmkeep_cluster::upgrade::records_removed(Ok(floor), live).is_ok())
    }

    /// Whether a removal may have run in this app, so an empty history
    /// adopts no local database (ADR 0054, section 4, "Local files on
    /// other nodes"): the app's upgrade floor at 0.15 or later (read from
    /// the bucket until once found there; it never goes down), and its
    /// generation floor, read now, above 0. A removal raises the
    /// generation floor to its generation before it deletes anything, so
    /// a removed actor's empty history is never seen beside a floor of 0;
    /// an app no removal ever ran in (a new bucket under an existing
    /// node's data) keeps adopting its local databases. `Err`: no answer,
    /// or a floor this node refuses; nothing is adopted or set aside.
    pub(crate) async fn removals_floor(&self) -> Result<bool, String> {
        Ok(self.floors().await?.is_some_and(|(removals, _)| removals))
    }

    /// [`Self::removals_floor`], and the generation floor read now (ADR
    /// 0054, amendment 25): `None` below the upgrade floor of 0.15 (the
    /// generation floor then not read); otherwise whether a removal may
    /// have run (the generation floor above 0), and that floor, which the
    /// reclaim of removed actors' local files keeps.
    pub(crate) async fn reclaim_floor(&self) -> Result<Option<(bool, u64)>, String> {
        self.floors().await
    }

    /// The two floors: `None` below the upgrade floor of 0.15 (the
    /// generation floor then not read).
    async fn floors(&self) -> Result<Option<(bool, u64)>, String> {
        let mut at_since = self
            .removals
            .floor_read
            .load(std::sync::atomic::Ordering::SeqCst);
        if !at_since {
            match self.read_floor().await {
                FloorRead::Allowed(floor) => {
                    at_since =
                        wasmkeep_cluster::app_format::floor::in_force(floor) >= removal::SINCE;
                    if at_since {
                        self.removals
                            .floor_read
                            .store(true, std::sync::atomic::Ordering::SeqCst);
                    } else {
                        return Ok(None);
                    }
                }
                FloorRead::Refused(why) | FloorRead::NoAnswer(why) => return Err(why),
            }
        }
        let key = wasmkeep_cluster::generation_floor::key(&self.root);
        let read = tokio::time::timeout(
            self.lease_attempt,
            wasmkeep_cluster::generation_floor::read(&self.control_keys, &key),
        )
        .await
        .map_err(|_| "reading the generation floor: no answer".to_owned())?
        .map_err(|e| e.to_string())?;
        let generation = read.0.generation;
        Ok(Some((
            !removal::adopts_local(at_since, generation),
            generation,
        )))
    }

    /// Where a removal of `address` reads and writes.
    pub(crate) fn removal_keys(&self, address: &ActorAddress) -> Keys {
        let record = wasmkeep_storage::encode_segment(address.name());
        Keys {
            record: self.owner_key(address).into(),
            floor: wasmkeep_cluster::generation_floor::key(&self.root),
            history: format!(
                "{}/",
                self.root
                    .key(Family::History, &format!("{}/{record}", address.class()))
            ),
            ended: removal::ended_actor(&self.root, address.class(), &record),
        }
    }

    /// The fence of a removal's requests (ADR 0054, section 4): this
    /// node's lease valid in `epoch`, with a lease attempt still left
    /// before its end, and the app not deleted (its tombstone seen).
    /// Asked before each request.
    pub(crate) fn removal_may_send(self: &Arc<Self>, epoch: u64) -> impl Fn() -> bool + use<> {
        let cluster = Arc::clone(self);
        move || {
            let margin = u64::try_from(cluster.lease_attempt.as_millis()).unwrap_or(u64::MAX);
            cluster.validity.valid_in(epoch)
                && cluster
                    .validity
                    .until()
                    .is_some_and(|until| now_ms().saturating_add(margin) < until)
                && cluster.app_refusal().is_none()
        }
    }

    /// The timer a mark's delete is given up at: made now, before the
    /// mark's write or its claim.
    pub(crate) fn removal_give_up(&self) -> tokio::time::Sleep {
        tokio::time::sleep(Duration::from_millis(removal::delete_bound_ms(
            &self.lease_config,
        )))
    }

    /// The bound of each request of a removal, a finish or an entries'
    /// clear: a timer of the lease attempt, made per request (#612). A
    /// finish runs inside an acquisition, under the actor's lock, so a
    /// slow bucket must not hold it longer than an acquisition's own
    /// requests would.
    pub(crate) fn removal_attempt(&self) -> impl Fn() -> tokio::time::Sleep + use<> {
        let attempt = self.lease_attempt;
        move || tokio::time::sleep(attempt)
    }

    /// Finishes the stale mark an acquisition of `address` met (ADR 0054,
    /// section 4, "A mark met by others"), under this node's lease in its
    /// current epoch: `true` if the mark is gone, so the acquisition is
    /// tried again.
    pub(crate) async fn finish_removal(
        self: &Arc<Self>,
        address: &ActorAddress,
        mark: Mark,
        version: &wasmkeep_cluster::lease::Version,
    ) -> bool {
        if !self.records_removed_gate(false).await {
            return false;
        }
        // The app deleted or restoring: nothing is finished now.
        if self.fresh_app_epoch_ok().await.is_err() {
            return false;
        }
        let keys = self.removal_keys(address);
        let may_send = self.removal_may_send(self.validity.epoch());
        let give_up = self.removal_give_up();
        match removal::finish(
            &self.control_keys,
            &SystemClock,
            &self.lease_config,
            &keys,
            mark,
            version,
            may_send,
            give_up,
            self.removal_attempt(),
        )
        .await
        {
            Ok(Removed::Done) => {
                crate::metrics::record_removed("finisher");
                tracing::info!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), generation = mark.generation, "finished a removal another node left");
                true
            }
            Ok(Removed::Changed | Removed::Unfinished) => false,
            Err(e) => {
                tracing::debug!(app = %crate::logging::app(address), actor = %crate::logging::actor(address), error = %e, "finishing a removal failed");
                false
            }
        }
    }

    /// The app's generation floor raised to at least `g` for a round of
    /// the removal pass, before any removal of the round begins (ADR 0054,
    /// amendment 26): under the same fence as a removal's own raise in
    /// step 3 (this node's lease valid in its current epoch with an attempt
    /// to spare, the app's tombstone not seen, a floor never created,
    /// `markers` kept), after the app's markers are read as a removal
    /// reads them before its own, and refused once the app was recreated
    /// or restored since this node started. Only a floor already above 0
    /// is raised ([`removal::raise_floor_above_zero`]).
    pub(crate) async fn cover_floor(self: &Arc<Self>, g: u64) -> Cover {
        if let Err(why) = self.removal_app_epoch_ok().await {
            if why == Self::OTHER_EPOCH {
                if !self
                    .removals
                    .other_epoch_logged
                    .swap(true, std::sync::atomic::Ordering::Relaxed)
                {
                    tracing::warn!(tenant = %self.root.tenant(), app = %self.root.app(), "removal pass: the app was recreated or restored since this node started, so no ended actor is removed here; restart the node to resume removals");
                }
                tracing::debug!(%why, "removal pass: no round now");
            } else {
                self.round_stalled(&why);
            }
            return Cover::Failed;
        }
        let epoch = self.validity.epoch();
        let may_send = self.removal_may_send(epoch);
        if !may_send() {
            self.round_stalled(
                "this node's lease is not valid with a request's time to spare, or the app's tombstone was seen",
            );
            return Cover::Failed;
        }
        let key = wasmkeep_cluster::generation_floor::key(&self.root);
        match removal::raise_floor_above_zero(
            &self.control_keys,
            &key,
            g,
            &may_send,
            &self.removal_attempt(),
        )
        .await
        {
            Ok(true) => {
                self.round_cleared();
                Cover::Covered(FloorCovered { epoch, floor: g })
            }
            Ok(false) => {
                self.round_cleared();
                Cover::Zero
            }
            Err(e) => {
                self.round_stalled(&format!(
                    "raising the generation floor for a round failed: {e}"
                ));
                Cover::Failed
            }
        }
    }

    /// A round's raise was refused or failed: no removal runs until one
    /// answers. At WARN when the stall starts, at debug while it lasts.
    fn round_stalled(&self, why: &str) {
        if self
            .removals
            .rounds_stalled
            .swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            tracing::debug!(%why, "removal pass: no round now");
        } else {
            tracing::warn!(tenant = %self.root.tenant(), app = %self.root.app(), %why, "removal pass: stalled; no ended actor is removed until a round's raise of the generation floor answers");
        }
    }

    /// A round's raise answered: a stall, if any, cleared (at INFO).
    fn round_cleared(&self) {
        if self
            .removals
            .rounds_stalled
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            tracing::info!(tenant = %self.root.tenant(), app = %self.root.app(), "removal pass: resumed, a round's raise of the generation floor answered");
        }
    }

    /// Steps 3 to 7 of a removal (ADR 0054, section 4) of `address`, under
    /// `hold` taken out of its cell in lease `epoch`
    /// ([`LeaseHold::take_for_removal`]), over `history` as its judgment
    /// listed it. `covered`: what the pass's round raised the floor to
    /// ([`Self::cover_floor`]), trusted only in the epoch it was raised in.
    pub(crate) async fn run_removal(
        self: &Arc<Self>,
        address: &ActorAddress,
        hold: &Hold,
        epoch: u64,
        history: &[String],
        covered: Option<FloorCovered>,
    ) -> Result<Removed, removal::RemovalError> {
        let keys = self.removal_keys(address);
        let may_send = self.removal_may_send(epoch);
        let give_up = self.removal_give_up();
        let covered = covered.filter(|c| c.epoch == epoch).map_or(0, |c| c.floor);
        removal::remove(
            &self.control_keys,
            &SystemClock,
            &keys,
            hold.generation,
            &hold.version,
            history,
            covered,
            may_send,
            give_up,
            self.removal_attempt(),
        )
        .await
    }

    /// Lists a page of `class`'s folder of the ended index after `after`
    /// (a key relative to the bucket prefix, or the folder's start): each
    /// entry's record segment, generation and whether it has a body (the
    /// listing's size, #702: only a body names an actor whose record
    /// segment is shortened with a hash), and where the next page starts
    /// (`None`: the folder's end).
    pub(crate) async fn list_ended_class_page(
        &self,
        class: &str,
        after: Option<&str>,
    ) -> Result<(Vec<(String, u64, bool)>, Option<String>), String> {
        use wasmkeep_cluster::store::Store as _;
        let folder = removal::ended_class(&self.root, class);
        let page = tokio::time::timeout(
            self.lease_attempt.saturating_mul(2),
            self.control_keys
                .list_page(&folder, after, wasmkeep_cluster::store::PAGE),
        )
        .await
        .map_err(|_| "listing the ended index: no answer".to_owned())?
        .map_err(|e| e.to_string())?;
        let entries = page
            .objects
            .into_iter()
            .filter_map(|m| {
                let rest = m.key.strip_prefix(&folder)?;
                let (record, generation) = removal::parse_entry(rest)?;
                Some((record.to_owned(), generation, m.size > 0))
            })
            .collect();
        Ok((entries, page.next))
    }

    /// The record segments of `class` with an entry in the ended index
    /// (ADR 0054, section 3) among the records of an expiry's window, the
    /// records after `from` up to `to` (from the class's start, `None`;
    /// to its end, `None`): idle expiry takes none of them. Listed in
    /// pages over the same range of keys (an entry's key is its record's
    /// segment, then `/` and digits, so every entry of a record in the
    /// window sorts after `from` and at or before the bound below), at most
    /// [`ENDED_PAGES`] pages.
    pub(crate) async fn ended_in_window(
        &self,
        class: &str,
        from: Option<&str>,
        to: Option<&str>,
    ) -> Result<std::collections::HashSet<String>, String> {
        use wasmkeep_cluster::store::Store as _;
        let folder = removal::ended_class(&self.root, class);
        // Every key `r/<digits>` of a record `r` at or before `to` sorts
        // at or before `T~`, where `T` is `to` cut before its first byte
        // below `/` (`-`, `.`, `%` sort before it: `a/0…` comes after
        // `a-b/…`).
        let end = to.map(|to| {
            let cut = to.bytes().position(|b| b < b'/').unwrap_or(to.len());
            format!("{folder}{}~", &to[..cut])
        });
        let mut after = from.map(|from| format!("{folder}{from}"));
        let mut found = std::collections::HashSet::new();
        for _ in 0..ENDED_PAGES {
            let page = tokio::time::timeout(
                self.lease_attempt.saturating_mul(2),
                self.control_keys.list_page(
                    &folder,
                    after.as_deref(),
                    wasmkeep_cluster::store::PAGE,
                ),
            )
            .await
            .map_err(|_| "listing the ended index: no answer".to_owned())?
            .map_err(|e| e.to_string())?;
            for meta in &page.objects {
                if end
                    .as_ref()
                    .is_some_and(|end| meta.key.as_str() > end.as_str())
                {
                    return Ok(found);
                }
                if let Some((record, _)) = meta
                    .key
                    .strip_prefix(&folder)
                    .and_then(removal::parse_entry)
                {
                    found.insert(record.to_owned());
                }
            }
            match page.next {
                Some(next) => after = Some(next),
                None => return Ok(found),
            }
        }
        Err(format!(
            "more than {ENDED_PAGES} pages of the ended index for one window of `{class}`"
        ))
    }

    /// The key of the entry of `class`/`record` at `generation`, relative
    /// to the bucket prefix: where a listing of the index goes on after
    /// it.
    pub(crate) fn ended_entry_key(&self, class: &str, record: &str, generation: u64) -> String {
        removal::ended_key(&self.root, class, record, generation)
    }

    /// Deletes `address`'s entries at or below `generation`.
    pub(crate) async fn clear_ended(&self, class: &str, record: &str, generation: u64) {
        let folder = removal::ended_actor(&self.root, class, record);
        let _ = tokio::time::timeout(
            self.lease_attempt.saturating_mul(4),
            removal::delete_entries(
                &self.control_keys,
                &folder,
                generation,
                &self.removal_attempt(),
            ),
        )
        .await;
    }

    /// Notes this runtime's app epoch for the removal pass and the
    /// removals of idle expiry ([`Self::removal_app_epoch_ok`]).
    pub(crate) fn set_removal_epoch(&self, epoch: &str) {
        let _ = self.removals.epoch.set(epoch.to_owned());
    }

    /// Whether the app is neither deleted nor restoring and, once this
    /// runtime's epoch is noted ([`Self::set_removal_epoch`]), still at
    /// it, read now from its markers: a removal rests on the floor and
    /// the records of the app's incarnation this node serves, never on
    /// those of an app recreated or restored since.
    pub(crate) async fn removal_app_epoch_ok(&self) -> Result<(), String> {
        match self.removals.epoch.get() {
            Some(epoch) => self.app_epoch_is(epoch).await,
            None => self.app_markers_open().await,
        }
    }

    /// Whether the app is neither deleted nor restoring, read now from
    /// its markers.
    pub(crate) async fn fresh_app_epoch_ok(&self) -> Result<(), String> {
        self.app_markers_open().await
    }

    /// A delete held at `generation` reset the actor at `reset`: the
    /// release of that hold, if nothing was acknowledged since, leaves an
    /// ended-shaped actor, whose entry it writes (ADR 0054, section 3).
    pub(crate) fn note_ended_shape(&self, key: &str, generation: u64, reset: Position) {
        let mut shaped = self
            .removals
            .shaped
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if shaped.len() >= ENTRIES_MAX && !shaped.contains_key(key) {
            shaped.clear();
        }
        shaped.insert(key.to_owned(), (generation, reset));
    }

    /// A removal's hold of `key` at `generation` judged its actor not
    /// ended (a local database over an empty history, written since): its
    /// release writes no entry, or the next pass would judge it again.
    pub(crate) fn judged_not_ended(&self, key: &str, generation: u64) {
        let mut judged = self
            .removals
            .judged
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if judged.len() >= ENTRIES_MAX && !judged.contains_key(key) {
            judged.clear();
        }
        judged.insert(key.to_owned(), generation);
    }

    /// The hold of `key` at `generation` restored a deleted actor (a
    /// delete's own database at its head), or replaced its database (an
    /// operator restore). If it writes, its release clears the actor's
    /// entries (ADR 0054, section 3, amendment 16).
    pub(crate) fn note_woke_ended(&self, key: &str, generation: u64) {
        let mut woke = self.removals.woke.lock().unwrap_or_else(|p| p.into_inner());
        if woke.len() >= ENTRIES_MAX && !woke.contains_key(key) {
            woke.clear();
        }
        woke.insert(key.to_owned(), generation);
    }

    /// A delete's reset shipped under the hold of `key`: its release
    /// writes the actor's entry, if ended-shaped, and never clears one,
    /// whatever its restore found (ADR 0054, amendment 16).
    pub(crate) fn forget_woke_ended(&self, key: &str) {
        self.removals
            .woke
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(key);
    }

    /// `address` was acquired under the record `key`: if its record
    /// segment is shortened with a hash, its name is kept until the
    /// release, whose entry carries it (#610).
    pub(crate) fn note_acquired_name(&self, key: &str, generation: u64, address: &ActorAddress) {
        let Some((_, record)) = self.class_and_record(key) else {
            return;
        };
        if wasmkeep_storage::decode_segment(record).is_some() {
            return;
        }
        self.removals
            .names
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .note(key, generation, address.name());
    }

    /// The hold of `key` at `generation` ended without a release that
    /// landed (superseded, or ended by a removal): its name, if kept, is
    /// forgotten (#702).
    pub(crate) fn forget_acquired_name(&self, key: &str, generation: u64) {
        let _ = self
            .removals
            .names
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take(key, generation);
    }

    /// The actor's name for the pass, from one of its entries' bodies, if
    /// its record segment is shortened with a hash (#610): the entries of
    /// `class`/`record` read from the highest generation down, the first
    /// whose body names an actor whose record segment is `record`. `None`
    /// if none does (all written by 0.15, or by the backfill, which have
    /// no body): such an actor is left, as before 0.16. Empty entries are
    /// not read (#702).
    pub(crate) async fn name_from_entries(&self, class: &str, record: &str) -> Option<String> {
        use wasmkeep_cluster::control::Keys as _;
        use wasmkeep_cluster::store::Store as _;
        let folder = removal::ended_actor(&self.root, class, record);
        // Every page of the folder, as the whole listing before: a body
        // may follow any number of empty entries.
        let mut keys: Vec<String> = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let page = tokio::time::timeout(
                self.lease_attempt,
                self.control_keys.list_page(
                    &folder,
                    after.as_deref(),
                    wasmkeep_cluster::store::PAGE,
                ),
            )
            .await
            .ok()?
            .ok()?;
            keys.extend(
                page.objects
                    .into_iter()
                    .filter(|m| m.size > 0)
                    .map(|m| m.key)
                    .filter(|key| {
                        key.strip_prefix(&folder)
                            .is_some_and(|g| g.len() == 20 && g.bytes().all(|b| b.is_ascii_digit()))
                    }),
            );
            match page.next {
                Some(next) => after = Some(next),
                None => break,
            }
        }
        // Highest generation first: the newest release wrote it.
        keys.sort_unstable_by(|a, b| b.cmp(a));
        for key in keys {
            let Ok(Ok(Some(body))) =
                tokio::time::timeout(self.lease_attempt, self.control_keys.get_body(&key)).await
            else {
                continue;
            };
            if let Some(name) = removal::entry_name(&body)
                && wasmkeep_storage::encode_segment(name) == record
            {
                return Some(name.to_owned());
            }
        }
        None
    }

    /// A release of `hold` landed: if its actor is ended-shaped (a
    /// delete's own database at its head, or an empty history restored
    /// and nothing written, and no tail kept), its entry is queued. Only
    /// after the release, never before: an entry whose release did not
    /// land would name a generation the record does not.
    pub(crate) fn ended_after_release(&self, hold: &Hold) {
        let name = self
            .removals
            .names
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take(&hold.key, hold.generation);
        // Each note is taken only up to this hold's generation: a later
        // hold's stays for its own release (#724), should this release be
        // handled after that hold noted it (its answer slow, or read back).
        let noted = take_up_to(&self.removals.shaped, &hold.key, hold.generation, |n| n.0);
        let judged = take_up_to(&self.removals.judged, &hold.key, hold.generation, |g| *g);
        let woke = take_up_to(&self.removals.woke, &hold.key, hold.generation, |g| *g)
            == Some(hold.generation);
        let shaped = judged != Some(hold.generation)
            && matches!(hold.head.peers.released_tail(hold.generation), Ok(None))
            && match (noted, hold.head.acknowledged) {
                (Some((generation, reset)), Some(at)) => {
                    generation == hold.generation && same_position(reset, at)
                }
                // A verified restore of an empty history, nothing written.
                (None, Some(Position::Empty)) => true,
                _ => false,
            };
        let Some((class, record)) = self.class_and_record(&hold.key) else {
            return;
        };
        if removal::release_clears(hold, woke, shaped) {
            // Written over an ended actor: the entries an earlier release
            // wrote are no longer true, and would keep idle expiry off it.
            let folder = removal::ended_actor(&self.root, class, record);
            let mut clears = self
                .removals
                .clears
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if clears.len() < ENTRIES_MAX {
                clears.push((folder, hold.generation));
            }
            return;
        }
        if !shaped {
            return;
        }
        let key = removal::ended_key(&self.root, class, record, hold.generation);
        // A short name is told back from the key: the entry stays empty,
        // as 0.15 writes it.
        let body = name.as_deref().map(removal::entry_body).unwrap_or_default();
        let mut queued = self
            .removals
            .queued
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if queued.len() < ENTRIES_MAX {
            #[cfg(test)]
            self.removals
                .queued_log
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(key.clone());
            queued.push((key, body, 0));
        } else if body.is_empty() {
            tracing::warn!(key = %crate::logging::text(&key), "an ended entry was dropped: the queue is full; the actor is found by its expiry or the backfill");
        } else {
            tracing::warn!(key = %crate::logging::text(&key), "an ended entry was dropped: the queue is full. Its actor's name is shortened with a hash, so neither expiry nor the backfill finds it: it keeps its record until it is deleted again");
        }
    }

    /// Every entry this node queued (tests).
    #[cfg(test)]
    pub(crate) fn queued_ended_entries(&self) -> Vec<String> {
        self.removals
            .queued_log
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// The read back of a superseded release of the hold of `key` at
    /// `generation` got no answer: how many in a row now.
    pub(crate) fn read_back_unanswered(&self, key: &str, generation: u64) -> u32 {
        let mut read_backs = self
            .removals
            .read_backs
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if read_backs.len() >= ENTRIES_MAX && !read_backs.contains_key(key) {
            read_backs.clear();
        }
        let tries = read_backs.entry(key.to_owned()).or_insert((generation, 0));
        if tries.0 != generation {
            *tries = (generation, 0);
        }
        tries.1 = tries.1.saturating_add(1);
        tries.1
    }

    /// The read back of a superseded release of `key` answered, or was
    /// given up.
    pub(crate) fn read_back_done(&self, key: &str) {
        self.removals
            .read_backs
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(key);
    }

    /// The class and the record segment of an ownership record's key.
    fn class_and_record<'k>(&self, key: &'k str) -> Option<(&'k str, &'k str)> {
        let folder = format!("{}/", self.root.base(Family::Owners));
        let rest = key.strip_prefix(folder.as_str())?;
        let (class, record) = rest.split_once('/')?;
        (!class.is_empty() && !record.is_empty() && !record.contains('/'))
            .then_some((class, record))
    }

    /// Writes what is queued now, within `limit`, at a clean stop: after
    /// the last releases, before the node lease goes. `false` if it did
    /// not finish.
    pub(crate) async fn flush_ended_entries(&self, limit: Duration) -> bool {
        tokio::time::timeout(limit, self.write_entries())
            .await
            .is_ok()
    }

    /// Writes the queued entries, then the queued clears, once the gate
    /// reads open; a gate read closed drops both (nothing gated is written
    /// before the finalize, and no entry exists before it), and one not
    /// read (no answer) puts both back for the next round. Entries first:
    /// one this node queued for an earlier hold of an actor is then
    /// cleared by a later hold's clear queued here meanwhile. An entry
    /// whose write fails is put back, unless a clear of this round covers
    /// it, up to [`ENTRY_TRIES`] writes ([`ENTRY_TRIES_NAMED`] for one
    /// with a body, which nothing else finds, #702); dropped, it is logged
    /// (#718: idle expiry skips a deleted actor it kept, so only the
    /// backfill would find it then, and nothing finds one with a body).
    async fn write_entries(&self) {
        use wasmkeep_cluster::control::Keys as _;
        let queued = std::mem::take(
            &mut *self
                .removals
                .queued
                .lock()
                .unwrap_or_else(|p| p.into_inner()),
        );
        let clears = std::mem::take(
            &mut *self
                .removals
                .clears
                .lock()
                .unwrap_or_else(|p| p.into_inner()),
        );
        if queued.is_empty() && clears.is_empty() {
            return;
        }
        if !self.records_removed_gate(false).await {
            // Read closed (within its TTL): dropped. Not read: kept.
            let read = self
                .removals
                .gate
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_some_and(|(at, open)| !open && at.elapsed() < GATE_TTL);
            if !read {
                self.put_back(queued, clears);
            }
            return;
        }
        let mut again = Vec::new();
        for (key, body, failed) in queued {
            let written = tokio::time::timeout(self.lease_attempt, async {
                if body.is_empty() {
                    self.control_keys.put_empty(&key).await
                } else {
                    self.control_keys.put_body(&key, body.clone()).await
                }
            })
            .await;
            if matches!(written, Ok(Ok(()))) {
                continue;
            }
            let failed = failed.saturating_add(1);
            let cleared = clears.iter().any(|(folder, generation)| {
                key.strip_prefix(folder.as_str())
                    .and_then(|g| g.parse::<u64>().ok())
                    .is_some_and(|g| g <= *generation)
            });
            if cleared {
                continue;
            }
            let tries = if body.is_empty() {
                ENTRY_TRIES
            } else {
                ENTRY_TRIES_NAMED
            };
            if failed < tries {
                again.push((key, body, failed));
            } else if body.is_empty() {
                tracing::warn!(key = %crate::logging::text(&key), tries = failed, "writing an ended entry failed; dropped, the actor is found by the backfill (or a later expiry visit)");
            } else {
                tracing::warn!(key = %crate::logging::text(&key), tries = failed, "writing an ended entry failed; dropped. Its actor's name is shortened with a hash, so neither expiry nor the backfill finds it: it keeps its record until it is deleted again");
            }
        }
        if !again.is_empty() {
            self.put_back(again, Vec::new());
        }
        for (folder, generation) in clears {
            let cleared = tokio::time::timeout(
                self.lease_attempt.saturating_mul(4),
                removal::delete_entries(
                    &self.control_keys,
                    &folder,
                    generation,
                    &self.removal_attempt(),
                ),
            )
            .await;
            if cleared.is_err() {
                tracing::debug!(folder = %crate::logging::text(&folder), "clearing the entries of an actor written again timed out; the removal pass judges it");
            }
        }
    }
}

impl Cluster {
    /// Puts entries and clears not written back at the head of their
    /// queues, in order, within the bound; past it, logged and dropped.
    fn put_back(&self, entries: Vec<(String, Vec<u8>, u32)>, clears: Vec<(String, u64)>) {
        let mut queued = self
            .removals
            .queued
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let room = ENTRIES_MAX.saturating_sub(queued.len());
        let dropped = entries.len().saturating_sub(room);
        let named = entries
            .iter()
            .skip(room)
            .filter(|(_, body, _)| !body.is_empty())
            .count();
        queued.splice(0..0, entries.into_iter().take(room));
        drop(queued);
        if dropped > named {
            tracing::warn!(
                dropped = dropped - named,
                "ended entries not written were dropped: the queue is full; their actors are found by the backfill"
            );
        }
        if named > 0 {
            tracing::warn!(
                dropped = named,
                "ended entries not written were dropped: the queue is full. Their actors' names are shortened with a hash, so neither expiry nor the backfill finds them: they keep their records until they are deleted again"
            );
        }
        let mut queued = self
            .removals
            .clears
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let room = ENTRIES_MAX.saturating_sub(queued.len());
        queued.splice(0..0, clears.into_iter().take(room));
    }
}

/// Takes `key`'s note from `notes` if the hold it names (`generation_of`)
/// is at or below `generation`: a note of a later hold stays (#724).
fn take_up_to<V>(
    notes: &Mutex<HashMap<String, V>>,
    key: &str,
    generation: u64,
    generation_of: impl Fn(&V) -> u64,
) -> Option<V> {
    let mut notes = notes.lock().unwrap_or_else(|p| p.into_inner());
    match notes.get(key) {
        Some(note) if generation_of(note) <= generation => notes.remove(key),
        _ => None,
    }
}

/// Whether two positions are the same place in a history (the checksum
/// of a known one is not compared: both come from this hold).
fn same_position(a: Position, b: Position) -> bool {
    match (a, b) {
        (
            Position::Known {
                generation: g1,
                txid: t1,
                ..
            },
            Position::Known {
                generation: g2,
                txid: t2,
                ..
            },
        ) => (g1, t1) == (g2, t2),
        (a, b) => a == b,
    }
}

/// Writes the entries queued after releases, every [`ENTRIES_EVERY`],
/// until the cluster is dropped or its node lease task ends.
pub(super) async fn entries_loop(cluster: std::sync::Weak<Cluster>) {
    let Some(c) = cluster.upgrade() else {
        return;
    };
    let mut done = c.lease_done.subscribe();
    drop(c);
    loop {
        tokio::select! {
            () = tokio::time::sleep(ENTRIES_EVERY) => {}
            _ = done.wait_for(|d| *d) => return,
        }
        let Some(c) = cluster.upgrade() else {
            return;
        };
        c.write_entries().await;
    }
}

/// The names of the actors this node holds whose record segment is
/// shortened with a hash (#610), by record key and the generation of the
/// hold that acquired it (#702). A name is taken by the landed release of
/// that very hold, so a release of an earlier hold, retried in the
/// background and landing after a later acquisition, leaves the later
/// one's name. It is forgotten when its hold ends otherwise (superseded,
/// ended by a removal); one left behind (a hold lost some other way) is
/// evicted, oldest first, one at a time once `cap` is reached, never
/// with the names of the holds still live.
#[derive(Debug)]
pub(crate) struct LongNames {
    cap: usize,
    by_key: HashMap<String, (u64, String)>,
    /// Keys in the order they were noted, with their generation; an entry
    /// whose key now holds another generation, or none, is stale.
    order: std::collections::VecDeque<(String, u64)>,
}

impl Default for LongNames {
    fn default() -> Self {
        Self::with_cap(ENTRIES_MAX)
    }
}

impl LongNames {
    fn with_cap(cap: usize) -> Self {
        Self {
            cap: cap.max(1),
            by_key: HashMap::new(),
            order: std::collections::VecDeque::new(),
        }
    }

    /// The hold of `key` at `generation` acquired the actor `name`.
    pub(crate) fn note(&mut self, key: &str, generation: u64, name: &str) {
        if !self.by_key.contains_key(key) {
            while self.by_key.len() >= self.cap {
                let Some((old, g)) = self.order.pop_front() else {
                    break;
                };
                if self.by_key.get(&old).is_some_and(|(at, _)| *at == g) {
                    self.by_key.remove(&old);
                }
            }
        }
        self.by_key
            .insert(key.to_owned(), (generation, name.to_owned()));
        self.order.push_back((key.to_owned(), generation));
        // Stale order entries are dropped once they outnumber the names.
        if self.order.len() > self.cap.saturating_mul(2) {
            let by_key = &self.by_key;
            self.order
                .retain(|(k, g)| by_key.get(k).is_some_and(|(at, _)| at == g));
        }
    }

    /// The name of the hold of `key` at `generation`, taken out; `None`
    /// if none, or if the name kept is another hold's.
    pub(crate) fn take(&mut self, key: &str, generation: u64) -> Option<String> {
        match self.by_key.get(key) {
            Some((at, _)) if *at == generation => self.by_key.remove(key).map(|(_, n)| n),
            _ => None,
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.by_key.len()
    }
}

#[cfg(test)]
mod tests {
    use super::LongNames;
    use super::{Cluster, ClusterConfig, ENTRY_TRIES, StateRoot};
    use object_store::ObjectStore;
    use object_store::path::Path as StorePath;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use wasmkeep_cluster::removal;

    /// A bucket whose writes under `/ended/` fail while `failing` is set.
    #[derive(Debug)]
    struct FailEnded {
        inner: Arc<dyn ObjectStore>,
        failing: AtomicBool,
    }

    impl std::fmt::Display for FailEnded {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FailEnded({})", self.inner)
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for FailEnded {
        async fn put_opts(
            &self,
            location: &StorePath,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            if location.as_ref().contains("/ended/") && self.failing.load(Ordering::SeqCst) {
                return Err(object_store::Error::Generic {
                    store: "test",
                    source: "an ended entry's write failed".into(),
                });
            }
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &StorePath,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &StorePath,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&StorePath>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&StorePath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &StorePath,
            to: &StorePath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// #702: the name of a hashed actor is found past a full page of
    /// empty entries (written by 0.15 or the backfill) before its one
    /// entry with a body.
    #[tokio::test]
    async fn a_name_is_found_past_a_page_of_empty_entries() {
        use wasmkeep_cluster::control::Keys as _;
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let config = ClusterConfig::over_one_client("n1", "http://n1", store);
        let c = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
        let name = format!("long-{}", "n".repeat(220));
        let record = wasmkeep_storage::encode_segment(&name);
        assert!(wasmkeep_storage::decode_segment(&record).is_none());
        let page = u64::try_from(wasmkeep_cluster::store::PAGE).unwrap();
        for generation in 1..=page {
            let key = removal::ended_key(&c.root, "c", &record, generation);
            c.control_keys.put_empty(&key).await.unwrap();
        }
        let key = removal::ended_key(&c.root, "c", &record, page + 1);
        c.control_keys
            .put_body(&key, removal::entry_body(&name))
            .await
            .unwrap();
        assert_eq!(c.name_from_entries("c", &record).await, Some(name));
    }

    /// #702, item 4: an entry with a body (an actor whose record segment
    /// is shortened with a hash) is the only thing that finds its actor:
    /// expiry and the backfill both leave such records. Its write is
    /// tried past the bound of an empty entry's, which expiry or the
    /// backfill still find. Before, both were dropped after
    /// [`ENTRY_TRIES`] failed writes.
    #[tokio::test]
    async fn an_entry_with_a_body_is_tried_past_an_empty_ones_bound() {
        use wasmkeep_cluster::control::Keys as _;
        let store = Arc::new(FailEnded {
            inner: Arc::new(object_store::memory::InMemory::new()),
            failing: AtomicBool::new(true),
        });
        let config = ClusterConfig::over_one_client("n1", "http://n1", Arc::clone(&store) as _);
        let c = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
        *c.removals.gate.lock().unwrap() = Some((tokio::time::Instant::now(), true));
        let named = removal::ended_key(&c.root, "c", "long~0123", 7);
        let empty = removal::ended_key(&c.root, "c", "short", 7);
        c.removals.queued.lock().unwrap().extend([
            (named.clone(), removal::entry_body("long"), 0),
            (empty.clone(), Vec::new(), 0),
        ]);
        for _ in 0..ENTRY_TRIES + 10 {
            c.write_entries().await;
        }
        store.failing.store(false, Ordering::SeqCst);
        c.write_entries().await;
        assert_eq!(
            c.control_keys.get_body(&named).await.unwrap(),
            Some(removal::entry_body("long")),
            "the entry with a body was dropped"
        );
        assert_eq!(c.control_keys.get_body(&empty).await.unwrap(), None);
        assert!(c.removals.queued.lock().unwrap().is_empty());
    }

    /// #702, item 1: a release of hold 5 landing after the actor was
    /// acquired again at 6 (a release retried in the background) leaves
    /// hold 6's name, which its own release then takes.
    #[test]
    fn a_late_release_of_an_earlier_hold_leaves_the_later_name() {
        let mut names = LongNames::default();
        names.note("k", 5, "long");
        names.note("k", 6, "long");
        assert_eq!(names.take("k", 5), None);
        assert_eq!(names.take("k", 6), Some("long".to_owned()));
        assert_eq!(names.take("k", 6), None);
    }

    /// #702, item 2: at the cap, the oldest name goes, one at a time,
    /// never every name of the holds still live; a name forgotten (its
    /// hold superseded, or ended by a removal) frees its place.
    #[test]
    fn at_the_cap_one_name_is_evicted_not_all() {
        let mut names = LongNames::with_cap(3);
        names.note("a", 1, "na");
        names.note("b", 1, "nb");
        names.note("c", 1, "nc");
        names.note("d", 1, "nd");
        assert_eq!(names.len(), 3);
        assert_eq!(names.take("a", 1), None);
        assert_eq!(names.take("b", 1), Some("nb".to_owned()));
        names.note("e", 1, "ne");
        names.note("f", 1, "nf");
        assert_eq!(names.len(), 3);
        assert_eq!(names.take("c", 1), None);
        for (k, n) in [("d", "nd"), ("e", "ne"), ("f", "nf")] {
            assert_eq!(names.take(k, 1), Some(n.to_owned()), "{k}");
        }
        // Re-noted keys do not grow the order without bound.
        for g in 0..100 {
            names.note("x", g, "nx");
        }
        assert!(names.order.len() <= 6, "{}", names.order.len());
    }
}
