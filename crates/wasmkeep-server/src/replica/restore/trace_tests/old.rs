//! The restore's order as it was in this crate, unchanged: what the trace test
//! compares with. The replay and the installation are the ones in use.
#![allow(clippy::too_many_arguments)]

use wasmkeep_cluster::ancestry;
use wasmkeep_cluster::local_heads::{Proof, collected_by_its_holder, linked_back, prove};

use super::super::*;

/// The error as it was, for what of it these functions tell apart.
#[derive(Debug)]
pub(super) enum ReplicaError {
    Late,
    Bucket(String),
    Restore(String),
    Visibility(String),
    MissingLink(String),
    TakenNoMore(String),
    Witness(String),
    Other(crate::replica::ReplicaError),
}

impl From<crate::replica::ReplicaError> for ReplicaError {
    fn from(e: crate::replica::ReplicaError) -> Self {
        use crate::replica::ReplicaError as Now;
        match e {
            Now::Late => Self::Late,
            Now::Bucket(why) => Self::Bucket(why),
            Now::Restore(why) => Self::Restore(why),
            Now::Visibility(why) => Self::Visibility(why),
            Now::TakenNoMore(why) => Self::TakenNoMore(why),
            Now::Witness(why) => Self::Witness(why),
            e => Self::Other(e),
        }
    }
}

impl From<ReplicaError> for crate::replica::ReplicaError {
    fn from(e: ReplicaError) -> Self {
        match e {
            ReplicaError::Late => Self::Late,
            ReplicaError::Bucket(why) => Self::Bucket(why),
            ReplicaError::Restore(why) => Self::Restore(why),
            ReplicaError::Visibility(why) => Self::Visibility(why),
            ReplicaError::MissingLink(why) => Self::Restore(format!("a missing link: {why}")),
            ReplicaError::TakenNoMore(why) => Self::TakenNoMore(why),
            ReplicaError::Witness(why) => Self::Witness(why),
            ReplicaError::Other(e) => e,
        }
    }
}

const DISCOVERY: std::time::Duration = std::time::Duration::from_secs(15);

#[derive(Default)]
struct Without {
    /// All of them that the last listing showed, relative to the actor's folder.
    keys: Vec<String>,
}

impl Without {
    /// Takes them out of `listed`, each object looked at by its first bytes.
    async fn take_out(
        &mut self,
        cluster: &Cluster,
        listed: &mut Vec<(String, object_store::ObjectMeta)>,
    ) -> Result<(), ReplicaError> {
        use futures_util::{StreamExt as _, TryStreamExt as _};
        let sealing = cluster.sealing();
        let looks: Vec<_> = listed
            .iter()
            .map(|(key, meta)| async move {
                let look = sealing.takes_no_more(cluster.store.as_ref(), &meta.location, meta.size);
                match tokio::time::timeout(READ_IDLE, look).await {
                    Ok(Ok(no_more)) => Ok(no_more.then(|| key.clone())),
                    Ok(Err(e)) => Err(ReplicaError::Bucket(e.to_string())),
                    Err(_) => Err(ReplicaError::Bucket(format!("{key}: no answer"))),
                }
            })
            .collect();
        let looked = futures_util::stream::iter(looks).buffered(READ_AHEAD);
        let looked: Vec<Option<String>> = looked.try_collect().await?;
        self.keys = looked.into_iter().flatten().collect();
        listed.retain(|(key, _)| !self.keys.contains(key));
        Ok(())
    }

    /// Why an acknowledged write may be in what `plan` leaves out; `None`: it cannot, once
    /// the plan has proven `floor`.
    fn may_be_needed(&self, plan: &Plan, floor: Option<&Requirement>) -> Option<&'static str> {
        let head = plan.head();
        if head == EMPTY {
            return Some("nothing else of its history is there");
        }
        let needed = wasmkeep_cluster::local_heads::may_be_needed(&self.positions(), head, floor);
        needed.then_some(
            "it is the last of its history, and the node that held the actor last did not record \
             where its acknowledged writes end. If what it holds may be lost, move it away once \
             it is copied: the actor then opens with the rest",
        )
    }

    fn positions(&self) -> Vec<SegmentId> {
        let left = Listing::from_keys(self.keys.iter().map(String::as_str));
        let segments = left.segments.iter().map(|s| s.id);
        segments.chain(left.snapshots.iter().copied()).collect()
    }

    /// Whether the segment at `floor` itself is left out. Not of a snapshot there: the
    /// segment may only not be listed yet.
    fn has(&self, floor: Option<&Requirement>) -> bool {
        let left = Listing::from_keys(self.keys.iter().map(String::as_str));
        floor.is_some_and(|floor| {
            left.segments.iter().any(|s| {
                matches!(floor.head, Position::Known { generation, txid, .. }
                    if (generation, txid) == (s.id.generation, s.id.txid))
            })
        })
    }

    /// Says what became of it.
    fn end(
        self,
        cluster: &Cluster,
        address: &ActorAddress,
        restored: Result<Replica, ReplicaError>,
    ) -> Result<Replica, ReplicaError> {
        let labels = cluster.sealing().labels();
        let (app, actor) = (crate::logging::app(address), crate::logging::actor(address));
        let left_out = &self.keys;
        if left_out.is_empty() {
            // Looked for in vain: something else is wrong.
            return restored;
        }
        let named = |key: &String| format!("{}/{key}", cluster.history_key(address));
        let mut objects: Vec<String> = left_out.iter().take(3).map(named).collect();
        if left_out.len() > objects.len() {
            objects.push(format!("{} more", left_out.len() - objects.len()));
        }
        let objects = objects.join(", ");
        match restored {
            Ok(replica) => {
                crate::metrics::left_out(labels, left_out.len() as u64);
                tracing::warn!(app = %app, actor = %actor, ?left_out, head = ?replica.head, "objects that the app takes no more were left out of an actor's restore: the rest is whole and has every acknowledged write. They stay where they are until a collection removes them; `wasmkeep cluster verify` names them");
                Ok(replica)
            }
            // What is missing may only not be listed yet: later, and no damage.
            Err(ReplicaError::Visibility(why)) => Err(ReplicaError::Visibility(format!(
                "{why}. Left out, since the app takes them no more: {objects}. If this lasts, one \
                 of them is needed: copy each to a safe place; a backup of the app has the actor \
                 as it was before"
            ))),
            Err(
                ReplicaError::Restore(why)
                | ReplicaError::MissingLink(why)
                | ReplicaError::TakenNoMore(why),
            ) => {
                tracing::error!(app = %app, actor = %actor, ?left_out, "an actor stays closed: an object that the app takes no more may hold an acknowledged write");
                Err(ReplicaError::Restore(format!(
                    "the app takes these objects no more, in the clear or under a retired data \
                     key, and one may hold an acknowledged write, so the actor stays closed: \
                     {objects}. Without them: {why}. First copy each to a safe place. A backup of \
                     the app has the actor as it was before"
                )))
            }
            Err(e) => Err(e),
        }
    }
}

#[derive(Debug, Default)]
struct ByRecord {
    /// The gate is open.
    open: bool,
    /// The head it carries, with its stamp; `None` where the gate is shut, or it carries
    /// none.
    recorded: Option<Requirement>,
    /// How many objects the last listing showed that it leaves out.
    left_out: usize,
}

impl ByRecord {
    /// Takes them out of `listed`, before anything else looks at an object.
    fn take_out(&mut self, listed: &mut Vec<(String, object_store::ObjectMeta)>) {
        let keys = |listing: &Listing| {
            let segments = listing.segments.iter().map(segment_key);
            let snapshots = listing.snapshots.iter().map(|id| snapshot_key(*id));
            segments
                .chain(snapshots)
                .collect::<std::collections::HashSet<_>>()
        };
        let mut listing = Listing::from_keys(listed.iter().map(|(key, _)| key.as_str()));
        let mut gone = keys(&listing);
        self.left_out = ancestry::leave_out(&mut listing, self.recorded.as_ref());
        if self.left_out == 0 {
            return;
        }
        for kept in keys(&listing) {
            gone.remove(&kept);
        }
        listed.retain(|(key, _)| !gone.contains(key));
    }

    /// Says what was left out of a restore that ended well.
    fn end(&self, cluster: &Cluster, address: &ActorAddress, head: SegmentId) {
        if self.left_out == 0 {
            return;
        }
        crate::metrics::late_objects(cluster.sealing().labels(), self.left_out as u64);
        tracing::info!(app = %crate::logging::named(cluster.serves()), actor = %crate::logging::actor(address), objects = self.left_out, ?head, "objects of earlier holds were left out of an actor's restore: they are not of the history that its ownership record names. Uploads that landed after their hold had ended, never acknowledged");
    }
}

const RELIST_MS: [u64; 9] = [100, 200, 400, 800, 1_600, 1_600, 1_600, 1_600, 1_600];

/// The listings of one discovery so far.
#[derive(Debug)]
struct Listings {
    /// How many had another one after them.
    attempt: usize,
    /// Whether every one showed a link missing: only all ten that the bound allows, each
    /// so, make it a corruption.
    all_missing: bool,
}

impl Listings {
    /// None: at the begin, and once what the plan is made from changed. What those before
    /// showed was of another plan. The deadline stays.
    const NONE: Self = Self {
        attempt: 0,
        all_missing: true,
    };

    fn saw(&mut self, missing: bool) {
        self.all_missing &= missing;
    }

    /// The pause before the next one (ms); `None`: that was the tenth.
    fn pause(&self) -> Option<u64> {
        RELIST_MS.get(self.attempt).copied()
    }
}

/// What a discovery that used all ten listings reports: a link every one
/// of them showed missing is a corruption (500); otherwise a retryable
/// refusal (503) (ADR 0035, S6).
fn gave_up(why: String, missing_link: bool) -> ReplicaError {
    if missing_link {
        ReplicaError::Restore(format!(
            "{why}, still after the discovery bound: the history is incomplete"
        ))
    } else {
        ReplicaError::Visibility(why)
    }
}

pub(super) async fn restore_activation(
    cluster: &Cluster,
    address: &ActorAddress,
    lease: LeaseView,
    generation: u64,
    db_path: PathBuf,
    max_db_bytes: u64,
) -> Result<Replica, ReplicaError> {
    // ADR 0035, section 3: the floor the hold inherited (an app that
    // writes the recorded-head format) must be proven by the selected
    // chain; a listing that does not show it is listed again, at most
    // ten times within the discovery deadline, then refused.
    let (floor, key) = lease.floor();
    // Asked once for the hold: its tail's resolution, its restore and whether it must be
    // anchored before it tells anything go by one answer.
    let read = match lease.may_be_of_an_open_gate() {
        true => cluster.history_by_record_now().await,
        false => cluster.history_by_record().await,
    };
    let mut by_record = match read {
        Ok(open) => {
            if open {
                lease.goes_by_record();
            }
            ByRecord {
                open,
                recorded: floor.filter(|_| open),
                left_out: 0,
            }
        }
        Err(why) => {
            crate::metrics::inc(&crate::metrics::METRICS.restore_failures);
            return Err(ReplicaError::Bucket(format!(
                "whether the app's nodes go by the ownership record alone: {why}"
            )));
        }
    };
    // ADR 0046, rule 2: a tail the record carries is resolved first;
    // the restore must then list what the resolution saw.
    let resolving = std::time::Instant::now();
    let tail = lease
        .peers()
        .is_some_and(|p| p.tail.is_some() && !p.tail_resolved);
    let resolved = Replica::resolve_tail(cluster, address, &lease, by_record.recorded).await;
    let resolved = resolved.map_err(ReplicaError::from);
    if tail {
        restore_part(RestorePart::Tail, resolving);
    }
    let reach = match resolved {
        Ok(reach) => reach,
        Err(e) => {
            if let (ReplicaError::Witness(_), Some(key)) = (&e, &key) {
                cluster.pending.witness_wait(key);
            }
            crate::metrics::inc(&crate::metrics::METRICS.restore_failures);
            return Err(e);
        }
    };
    let deadline = tokio::time::Instant::now() + DISCOVERY;
    let mut listings = Listings::NONE;
    let started = std::time::Instant::now();
    // Once the plan met an object that the app takes no more, or could not be made:
    // what is left out of it since.
    let mut without: Option<Without> = None;
    let restored = loop {
        let tried = restore_within(
            cluster,
            address,
            lease.clone(),
            generation,
            db_path.clone(),
            max_db_bytes,
            floor.as_ref(),
            reach,
            &mut by_record,
            without.as_mut(),
        )
        .await;
        listings.saw(matches!(tried, Err(ReplicaError::MissingLink(_))));
        match tried {
            // One was met; or such a one, which nobody read yet, may be why the plan
            // fails: a segment has no parent, or one of a hold in between hides the head.
            Err(
                ReplicaError::TakenNoMore(_)
                | ReplicaError::Visibility(_)
                | ReplicaError::MissingLink(_),
            ) if without.is_none() && cluster.sealing().looks_first() => {
                without = Some(Without::default());
                listings = Listings::NONE;
            }
            Err(ReplicaError::Visibility(why) | ReplicaError::MissingLink(why))
                if let Some(ms) = listings.pause() =>
            {
                // The hold ended: late, whatever the listing showed.
                if !lease.is_valid() {
                    break Err(ReplicaError::Late);
                }
                let pause = jittered(std::time::Duration::from_millis(ms));
                // The deadline, spent before the ten listings: nothing
                // proven either way, retryable.
                if tokio::time::Instant::now() + pause >= deadline {
                    break Err(ReplicaError::Visibility(why));
                }
                listings.attempt += 1;
                tokio::time::sleep(pause).await;
            }
            // The tenth listing.
            Err(ReplicaError::MissingLink(why)) => {
                break Err(gave_up(why, listings.all_missing));
            }
            Err(ReplicaError::Visibility(why)) => break Err(ReplicaError::Visibility(why)),
            other => break other,
        }
    };
    let restored = match without {
        Some(without) => without.end(cluster, address, restored),
        None => restored,
    };
    if let (Err(ReplicaError::Visibility(why)), Some(key)) = (&restored, &key) {
        cluster.pending.refused(key);
        tracing::warn!(app = %crate::logging::named(cluster.serves()), actor = %crate::logging::actor(address), generation, required = ?floor, attempts = listings.attempt + 1, elapsed = ?started.elapsed(), reason = %why, "refused to activate: the recorded head is not visible");
    }
    let restored = restored.and_then(|mut replica| {
        // The verified head goes into the hold cell, under its
        // lock and validity check, before activation (ADR 0035,
        // section 2): a hold that lapsed meanwhile is late.
        replica
            .lease
            .verify(replica.verified_head())
            .map_err(|_| ReplicaError::Late)?;
        // ADR 0046, rule 3: its tail resolved and its restore verified,
        // the hold's release drops the tail.
        if reach.is_some() {
            replica
                .lease
                .tail_resolved()
                .map_err(|_| ReplicaError::Late)?;
            cluster.owner_tails.forget(address);
        }
        replica.must_anchor = by_record.open && replica.lease.must_anchor(replica.head);
        Ok(replica)
    });
    if let Ok(replica) = &restored {
        by_record.end(cluster, address, replica.head);
        if let Some(key) = &key {
            cluster.pending.clear_cooldown(key);
        }
    }
    if restored.is_err() {
        crate::metrics::inc(&crate::metrics::METRICS.restore_failures);
    }
    restored
}
async fn restore_within(
    cluster: &Cluster,
    address: &ActorAddress,
    lease: LeaseView,
    generation: u64,
    db_path: PathBuf,
    max_db_bytes: u64,
    floor: Option<&Requirement>,
    reach: Option<wasmkeep_cluster::witness::Position>,
    by_record: &mut ByRecord,
    mut without: Option<&mut Without>,
) -> Result<Replica, ReplicaError> {
    let store = Arc::clone(&cluster.store);
    let prefix = format!("{}/", cluster.history_key(address));
    let listing = std::time::Instant::now();
    let mut listed = list_to_restore(&store, &prefix).await?;
    restore_part(RestorePart::List, listing);
    // Before the look of an encrypted app: what is not of the history needs no key.
    by_record.take_out(&mut listed);
    if let Some(without) = without.as_deref_mut() {
        without.take_out(cluster, &mut listed).await?;
    }
    let keys: Vec<String> = listed.iter().map(|(k, _)| k.clone()).collect();
    let sizes: std::collections::HashMap<String, u64> = listed
        .iter()
        .map(|(key, meta)| (key.clone(), meta.size))
        .collect();
    let listing = Listing::from_keys(keys.iter().map(String::as_str));
    let plan = plan_restore(&listing).map_err(|e| match e {
        // ADR 0035, section 3: with a recorded floor to reach, a missing
        // link is a listing behind its writes, listed again; without
        // one, as before.
        wasmkeep_cluster::replication::PlanError::Missing { .. }
            if floor.is_some_and(|f| matches!(f.head, Position::Known { .. })) =>
        {
            ReplicaError::MissingLink(e.to_string())
        }
        // Once more without what the app takes no more ([`Without`]).
        wasmkeep_cluster::replication::PlanError::Missing { .. }
            if without.is_none() && cluster.sealing().looks_first() =>
        {
            ReplicaError::MissingLink(e.to_string())
        }
        e => ReplicaError::Restore(e.to_string()),
    })?;
    if let Some(without) = without.as_deref()
        && let Some(why) = without.may_be_needed(&plan, floor)
    {
        return Err(ReplicaError::Restore(why.into()));
    }
    // ADR 0046: a listing behind what the tail's resolution saw (its
    // uploads, or the head that covered it) is listed again.
    if let Some(top) = reach {
        let head = plan.head();
        let at = wasmkeep_cluster::witness::Position {
            generation: head.generation,
            txid: head.txid,
        };
        if !wasmkeep_cluster::takeover::reaches(at, top) {
            return Err(ReplicaError::Visibility(format!(
                "the listing's chain ends at {head:?}, behind the witness's tail uploaded up \
                     to {top:?}"
            )));
        }
    }
    // ADR 0035, section 3: what the listing alone proves of the floor,
    // before any local file is used or changed.
    let chain: Vec<(SegmentId, Option<u64>)> = plan
        .snapshot
        .into_iter()
        .chain(plan.segments.iter().copied())
        .map(|id| (id, None))
        .collect();
    let mut structural = prove(floor, &chain);
    // Review M1: a snapshot above an exact floor hides it from the
    // plan; the listing proves descent if it shows the floor and the
    // links from the plan's base down to it. Or the holder that set the floor
    // collected it, and left a snapshot of its own past it. Nothing below the
    // base is replayed, so the later checks have no floor left to see.
    let mut floor = floor;
    if structural == Proof::Missing
        && let Some(base) = plan.snapshot
        && (linked_back(floor, base, &listing) || collected_by_its_holder(floor, base, &listing))
    {
        structural = Proof::Proven;
        floor = None;
    }
    if structural == Proof::Missing {
        // No later listing changes that.
        if without.as_deref().is_some_and(|without| without.has(floor)) {
            return Err(ReplicaError::Restore(
                "the history does not reach the recorded end of the acknowledged writes".into(),
            ));
        }
        return Err(ReplicaError::Visibility(format!(
            "the listing's chain ends at {:?} and shows neither {:?} nor what was built on it",
            plan.head(),
            floor.map(|f| f.head)
        )));
    }
    let mut replica = Replica {
        store,
        sealing: Arc::clone(cluster.sealing()),
        prefix,
        generation,
        lease,
        head: plan.head(),
        since_snapshot: plan.segments.len() as u64,
        address: address.clone(),
        app: Arc::from(cluster.serves()),
        snapshot_waits: Arc::clone(&cluster.snapshot_waits),
        periodic_flights: Arc::clone(&cluster.periodic_flights),
        snapshot_failures: 0,
        snapshot_retry_at: 0,
        snapshot_retry_after: tokio::time::Instant::now(),
        snapshot_retry_min: cluster.snapshot_retry_min,
        db_path,
        needs_snapshot: plan.head() == EMPTY,
        must_anchor: false,
        put_back: None,
        checksum: DbChecksum::default(),
        max_db_bytes,
        failed: None,
        in_flight: None,
        batched: batched::Uploads::default(),
        upload_idle: UPLOAD_IDLE,
        peer: None,
    };
    replica.batched.bytes_since_snapshot = history_bytes(&plan, &keys, &sizes);
    replica.resume_snapshot_wait();
    if plan.head() == EMPTY {
        // Nothing in the bucket yet: the local database (possibly from
        // before the node joined a cluster) becomes the first snapshot.
        // Once the app's upgrade floor is at 0.15, an empty history may
        // be a removed actor's (ADR 0054, section 4): a local file is
        // set aside, never adopted. A replicated database can lack its
        // sidecar (written without an fsync on every upload, and only
        // after it lands), so no file is told apart by it.
        replica.empty_history_set_aside(cluster).await?;
        return Ok(replica);
    }
    if let Some(sum) = replica.local_is_at(&plan).await {
        // The local file is at the chain's head: it proves an exact
        // floor only there (an earlier exact floor needs the replay).
        let at_head = vec![(plan.head(), Some(sum.value()))];
        let usable = match structural {
            Proof::NeedsReplay => match prove(floor, &at_head) {
                Proof::Proven => true,
                // A file changed outside replication proves nothing of
                // the bucket (ADR 0035, S4): set aside, as the download
                // installs its result; the replay judges the history.
                Proof::Conflict => {
                    tracing::warn!(prefix = %crate::logging::text(&replica.prefix), head = ?plan.head(), "the local database at the recorded head has another checksum; downloading instead");
                    false
                }
                Proof::Missing | Proof::NeedsReplay => false,
            },
            _ => true,
        };
        if usable {
            tracing::debug!(prefix = %crate::logging::text(&replica.prefix), head = ?plan.head(), "local database is current");
            replica.checksum = sum;
            return Ok(replica);
        }
    }
    let below = replica.claimed_below(&plan, &listing, &sizes).await;
    let reading = std::time::Instant::now();
    let sizes = &sizes;
    let replay = replica.replay(&plan, &keys, sizes, &listed, cluster, below);
    let (built, chain) = replay.await?;
    // Proven before anything is installed: a replay that does not
    // reach the floor is discarded.
    match prove(floor, &chain) {
        Proof::Proven => {}
        Proof::Conflict => {
            return Err(ReplicaError::Restore(
                "the history at the recorded head has another checksum".into(),
            ));
        }
        Proof::Missing | Proof::NeedsReplay => {
            return Err(ReplicaError::Visibility(
                "the replayed chain does not reach the recorded head".into(),
            ));
        }
    }
    replica.checksum = replica.install(&plan, built, chain).await?;
    restore_part(RestorePart::Read, reading);
    Ok(replica)
}
