//! The pass that stamps sleeping actors ([ADR 0068], sections 4 and 5): an actor whose record
//! does not say that its history ends where it does is provisional until somebody wakes it.
//! No backup is certain of it meanwhile, for months if nobody calls. So the app's collecting
//! node takes each such actor once, restores its history as a wake does, and has the release
//! say that this is the history. It runs no guest code and sends nothing of its own.
//!
//! **Which.** A round every half hour looks at the app's ownership records, the oldest first,
//! at each version of one once, and the next one goes on after the last that it looked at.
//! Most say it by themselves: the hold that released wrote its own generation as the stamp.
//! For the others it lists the history, and asks what a reader asks
//! ([`crate::replica::history::standing`]).
//!
//! **One at a time**, off the compaction's slots, at most [`TAKEN`] a round, and nobody is
//! evicted for it. A job that outlasts [`JOB_WAIT`] goes on, and ends the round. An event that
//! comes meanwhile goes on with what was restored.
//!
//! **A record that names a node.** One that lives is left alone. One that is gone is taken
//! over as an event would, by the same proof that its lease is over: that is the usual case,
//! a hold that only read and died.
//!
//! **Left alone, and counted**: a record that points at a witness, by a tail or by naming one
//! (`witness`). The next wake fetches those writes. An actor that was taken and whose restore
//! failed is `stuck`, and is tried again a day later. An actor with a long name, which its key
//! gives only as a hash, is not found: its next wake stamps it.
//!
//! **The disk.** The database of an actor that it took stays here, as after any wake. While the
//! disk is short ([`disk::disk_is_short`]) it takes nobody.
//!
//! What it knows is in memory. After a restart it looks at every record once more.
//!
//! [ADR 0068]: ../../../../docs/adr/0068-which-history-is-an-actors.md

use std::collections::HashMap;

use futures_util::StreamExt as _;
use object_store::ObjectMeta;
use object_store::path::Path;
use wasmkeep_cluster::expiry::Listed as ListedRecord;
use wasmkeep_cluster::node_lease::OwnerRecord;
use wasmkeep_cluster::object_store::written_key;
use wasmkeep_cluster::recorded_head::Position;
use wasmkeep_cluster::replication::{Listing, plan_restore};
use wasmkeep_cluster::state_root::Family;

use super::compaction::address_of;
use super::idle_sweep::{LIST_ATTEMPTS, MARGIN_MS, PERIOD_MS, SKIP_MAX, Stopped, stream_listing};
use super::resealing::Take;
use super::*;
use crate::cluster::RECORD_CHANGED;
use crate::replica::history::standing::{self, Gate, Standing};

/// Records read in a round.
const READ_AT: usize = 20_000;
/// Of those, the ones that do not say it by themselves, so that the history is listed too, and
/// actors taken in a round: as the sweep of idle histories.
const LOOKED_AT: usize = 1_000;
const TAKEN: usize = 500;
/// Records read at once.
const READS: usize = 4;
/// How long the round waits for one actor's job.
const JOB_WAIT: Duration = Duration::from_secs(120);
/// How many in a row may fail: then the bucket does, and the next round goes on.
const FAILED: usize = 3;
/// When what is stuck is tried again. And a record that names the head by an older stamp is
/// looked at once more: what a hold after that stamp sent may have landed.
const NEXT_DAY_MS: u64 = 24 * 60 * 60 * 1_000;

/// What is known of a version of an actor's record.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Known {
    /// It says what the history is, for good, or there is none.
    Certain,
    /// It says so as of this time (this node's clock).
    Named(u64),
    /// This process of this node has the actor.
    Held(String, String),
    /// It points at a witness.
    Witness,
    /// No restore opens the history, as of this time.
    Stuck(u64),
}

/// The pass of one app on one node.
#[derive(Debug)]
pub(crate) struct Proving {
    /// By the record's key: its ETag, and what that version is known for.
    known: HashMap<String, (String, Known)>,
    known_max: usize,
    /// [`READ_AT`], [`LOOKED_AT`], [`JOB_WAIT`].
    read_max: usize,
    looked_max: usize,
    job_wait: Duration,
    /// The last record that a round looked at: the next one goes on after it.
    cursor: Option<(std::time::SystemTime, String)>,
    /// The free and total bytes of the disk in place of those last sampled (tests).
    pub(super) disk: Option<(u64, u64)>,
    /// Whether it waits for room on the disk.
    waits_for_disk: bool,
}

impl Default for Proving {
    fn default() -> Self {
        Self {
            known: HashMap::new(),
            known_max: SKIP_MAX,
            read_max: READ_AT,
            looked_max: LOOKED_AT,
            job_wait: JOB_WAIT,
            cursor: None,
            disk: None,
            waits_for_disk: false,
        }
    }
}

/// A record that a round may look at.
struct Candidate {
    order: (std::time::SystemTime, String),
    address: ActorAddress,
    etag: String,
    /// When another version of the record was found stuck, if within the day.
    stuck: Option<u64>,
}

/// What one look at a record says.
enum Look {
    Known(Known),
    /// Provisional: taken like this.
    Provisional(Take),
    /// Not this time.
    Later,
}

/// What came of one actor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Proved {
    /// Its release says it, or the event that came meanwhile goes on with it.
    Stamped,
    /// Its record changed, or somebody else has it, or it is in use here.
    Elsewhere,
    /// This node takes nobody more now.
    Later(&'static str),
    /// No restore opens it.
    Stuck(String),
    /// Not this time.
    Failed(String),
}

impl Proved {
    /// `outcome` of `wasmkeep_proved_actors_total`.
    const fn label(&self) -> &'static str {
        match self {
            Self::Stamped => "stamped",
            Self::Elsewhere => "elsewhere",
            Self::Later(_) => "later",
            Self::Stuck(_) => "stuck",
            Self::Failed(_) => "failed",
        }
    }
}

impl ActorState {
    /// Takes the actor, restores its history, and has the release say that this is it.
    async fn prove(&mut self, take: Take, arms: bool) -> Proved {
        let Some(cluster) = self.cluster.clone() else {
            return Proved::Failed("not in a cluster".into());
        };
        // Woken since: that hold says it.
        if self.held.is_some() || self.live.is_some() {
            return Proved::Elsewhere;
        }
        self.owner_hint = None;
        let epoch = cluster.lease_epoch();
        let (listed, origin) = match &take {
            Take::Held => return Proved::Elsewhere,
            Take::Listed {
                version,
                idle_since_ms,
            } => (
                Some((version.as_str(), *idle_since_ms)),
                Some(*idle_since_ms),
            ),
            Take::Woken { idle_since_ms } => (None, *idle_since_ms),
        };
        match self.ensure_owner_with(listed, false).await {
            Ok(()) => {}
            Err(OwnershipError::Refused(why)) if why == RECORD_CHANGED => return Proved::Elsewhere,
            Err(OwnershipError::NotOwner { .. }) => return Proved::Elsewhere,
            Err(OwnershipError::Elsewhere { .. }) => return Proved::Later("a drain or a move"),
            Err(OwnershipError::Broken(why)) => return Proved::Stuck(why),
            // Its restore: another round would only take it again.
            Err(OwnershipError::Unavailable(why) | OwnershipError::Refused(why))
                if self.acquired && cluster.lease_valid_now() && cluster.lease_epoch() == epoch =>
            {
                return Proved::Stuck(why);
            }
            Err(OwnershipError::Unavailable(why) | OwnershipError::Refused(why)) => {
                return Proved::Failed(why);
            }
        }
        // This node holds the actor now: no other node's timer has its alarm.
        if arms && let Ok((_, _, Some(at))) = self.delete_marks().await {
            self.alarms.set_if_earlier(self.address.clone(), at);
        }
        let Some(held) = self.held.as_ref() else {
            return Proved::Failed("the actor was let go meanwhile".into());
        };
        let view = held.lease().view();
        let proven = view.prove();
        // Of the actor, if the hold stands and goes by its record.
        let stands = held.is_valid() && view.by_record();
        // Last: none of this is a use of the actor.
        if let Some(origin) = origin {
            held.lease().keep_idle_since(origin);
            cluster.note_judged(&self.address);
        }
        match (proven, stands) {
            (true, _) => Proved::Stamped,
            (false, true) => Proved::Stuck("its restore found no history to stamp".into()),
            (false, false) => Proved::Failed("the hold ended meanwhile".into()),
        }
    }
}

impl Proving {
    /// One round. `now`: this node's clock; `arms`: this node delivers alarms.
    pub(super) async fn round(
        &mut self,
        inner: &Arc<ServiceInner>,
        cluster: &Arc<Cluster>,
        now: u64,
        arms: bool,
    ) {
        // Asked here, not left to an acquisition, as the sweep of files does: this node may
        // have made none since it started.
        if !cluster.may_switch() || !matches!(cluster.records_heads().await, Ok(true)) {
            return;
        }
        let gate = match cluster.history_by_record().await {
            Ok(true) => Gate::of(&cluster.store, cluster.state_root()).await,
            _ => return,
        };
        if !matches!(gate, Gate::Open { .. }) {
            return;
        }
        let Some(mut candidates) = self.candidates(inner, cluster, now).await else {
            return;
        };
        candidates.sort_by(|a, b| a.order.cmp(&b.order));
        // Those that are stuck are counted as that.
        let mut waiting = candidates.iter().filter(|c| c.stuck.is_none()).count();
        let began = self.cursor.clone();
        if let Some(cursor) = &began {
            let before = candidates.partition_point(|c| c.order <= *cursor);
            candidates.rotate_left(before);
        }
        candidates.truncate(self.read_max);
        candidates.shrink_to_fit();
        let mut provisional = Vec::new();
        {
            let gate = &gate;
            let mut slow = 0;
            let mut looks = futures_util::stream::iter(candidates)
                .map(|c| async move {
                    let look = look(cluster, gate, &c.address, now).await;
                    (c, look)
                })
                .buffered(READS);
            while let Some((c, (listed, look))) = looks.next().await {
                self.cursor = Some(c.order.clone());
                slow += usize::from(listed || matches!(look, Look::Later));
                match look {
                    Look::Known(known) => {
                        waiting -= usize::from(c.stuck.is_none());
                        self.remember(cluster, &c, known);
                    }
                    // As it was, or not better: its record alone is another.
                    Look::Provisional(_) if let Some(at) = c.stuck => {
                        self.remember(cluster, &c, Known::Stuck(at));
                    }
                    Look::Provisional(take) => provisional.push((c, take)),
                    Look::Later => {}
                }
                if slow == self.looked_max || provisional.len() == TAKEN || !goes_on(inner, cluster)
                {
                    break;
                }
            }
        }
        self.show(cluster, waiting);
        let mut failed = 0;
        // Where the round is, if it ends before the last of them.
        let mut done_to = began;
        for (c, take) in provisional {
            // The setting too: one that cannot be read is of the app, and marks no actor.
            if failed == FAILED
                || self.waits_for_disk(inner, cluster)
                || !goes_on(inner, cluster)
                || !matches!(cluster.records_heads().await, Ok(true))
                || cluster.history_by_record().await != Ok(true)
            {
                self.cursor = done_to;
                break;
            }
            let done = one(inner, cluster, &c.address, take, arms, self.job_wait).await;
            crate::metrics::proved(cluster.sealing().labels(), done.label());
            tracing::debug!(app = %crate::logging::app(&c.address), actor = %crate::logging::actor(&c.address), ?done, "a sleeping actor's history");
            failed = match &done {
                Proved::Failed(_) => failed + 1,
                _ => 0,
            };
            match done {
                // Its record is another now: the next round looks at it once more.
                Proved::Stamped | Proved::Elsewhere => waiting -= 1,
                // Of this node, or the job of this one goes on: nobody is taken beside it.
                // The next round goes on after this one, which may never end in time.
                Proved::Later(_) => {
                    self.cursor = Some(c.order);
                    break;
                }
                Proved::Failed(why) => {
                    tracing::warn!(app = %crate::logging::app(&c.address), actor = %crate::logging::actor(&c.address), why = %crate::logging::text(&why), "a sleeping actor's history could not be proven now; the next round tries again");
                }
                Proved::Stuck(why) => {
                    tracing::warn!(app = %crate::logging::app(&c.address), actor = %crate::logging::actor(&c.address), why = %crate::logging::text(&why), "a sleeping actor's history cannot be opened; it is tried again in a day, or when somebody calls the actor");
                    waiting -= 1;
                    self.remember(cluster, &c, Known::Stuck(now));
                }
            }
            done_to = Some(c.order);
            self.show(cluster, waiting);
        }
        self.show(cluster, waiting);
    }

    /// The records that nothing is known of, or not enough. `None`: they were not listed.
    async fn candidates(
        &mut self,
        inner: &ServiceInner,
        cluster: &Cluster,
        now: u64,
    ) -> Option<Vec<Candidate>> {
        let owners = cluster.state_root().bucket_key(Family::Owners, "");
        let prefix = Path::from(cluster.state_root().prefix());
        let prefix = match prefix.as_ref() {
            "" => String::new(),
            some => format!("{some}/"),
        };
        for _ in 0..LIST_ATTEMPTS {
            let (mut found, mut still) = (Vec::new(), HashMap::new());
            let listed = stream_listing(cluster, &owners, |meta: ObjectMeta| {
                let Some(key) = written_key(&prefix, &meta.location) else {
                    return;
                };
                let etag = meta.e_tag.clone().unwrap_or_default();
                let before = self.known.get(&key);
                let within = |at: &u64| now < at.saturating_add(NEXT_DAY_MS);
                if let Some((of, known)) = before.filter(|(of, _)| *of == etag) {
                    let settled = match known {
                        Known::Certain | Known::Witness => true,
                        Known::Held(node, instance) => cluster.may_live(node, instance),
                        Known::Named(at) | Known::Stuck(at) => within(at),
                    };
                    if settled {
                        still.insert(key, (of.clone(), known.clone()));
                        return;
                    }
                }
                let modified = u64::try_from(meta.last_modified.timestamp_millis());
                if modified.unwrap_or(u64::MAX).saturating_add(MARGIN_MS) >= now {
                    return;
                }
                let stuck = match before {
                    Some((of, Known::Stuck(at))) if within(at) => {
                        // Also if this round does not come to it.
                        still.insert(key.clone(), (of.clone(), Known::Stuck(*at)));
                        Some(*at)
                    }
                    _ => None,
                };
                if let Some(address) = address_of(inner, cluster, &key) {
                    found.push(Candidate {
                        order: (meta.last_modified.into(), key),
                        address,
                        etag,
                        stuck,
                    });
                }
            })
            .await;
            match listed {
                Ok(()) => {
                    self.known = still;
                    return Some(found);
                }
                Err(Stopped::Stalled) => {}
                Err(Stopped::Failed) => return None,
            }
        }
        None
    }

    fn remember(&mut self, cluster: &Cluster, c: &Candidate, known: Known) {
        let key: String = cluster.owner_key(&c.address).into();
        // What is stuck is not many, and would be taken again. Without an ETag a later version
        // could not be told.
        let room = self.known.len() < self.known_max
            || self.known.contains_key(&key)
            || matches!(known, Known::Stuck(_));
        if !c.etag.is_empty() && room {
            self.known.insert(key, (c.etag.clone(), known));
        }
    }

    /// Each actor that the pass takes leaves its database here. Whether the disk is to be kept
    /// for the actors in use now, said once.
    fn waits_for_disk(&mut self, inner: &ServiceInner, cluster: &Cluster) -> bool {
        use std::sync::atomic::Ordering::Acquire;
        let short = self.disk.map_or_else(
            || inner.disk_short.load(Acquire) || inner.disk_low.load(Acquire),
            |(free, total)| disk::disk_is_short(free, total),
        );
        let app = crate::logging::named(cluster.serves());
        match (self.waits_for_disk, short) {
            (false, true) => {
                tracing::warn!(%app, "the disk of the data directory is short of room: the histories of sleeping actors are proven once there is more, since each leaves its database here");
            }
            (true, false) => {
                tracing::info!(%app, "the disk has room again: the histories of sleeping actors are proven");
            }
            _ => {}
        }
        self.waits_for_disk = short;
        short
    }

    /// The gauge, as of now.
    fn show(&self, cluster: &Cluster, waiting: usize) {
        let count = |is: fn(&Known) -> bool| self.known.values().filter(|(_, k)| is(k)).count();
        let labels = cluster.sealing().labels();
        for (state, n) in [
            ("waiting", waiting),
            ("witness", count(|k| matches!(k, Known::Witness))),
            ("stuck", count(|k| matches!(k, Known::Stuck(_)))),
        ] {
            crate::metrics::unproven_actors(labels, state, n as u64);
        }
    }
}

/// Whether this node may take one more: its lease is in no doubt, and nothing else goes first.
fn goes_on(inner: &ServiceInner, cluster: &Cluster) -> bool {
    let behind = &inner.deploy_behind;
    cluster.lease_valid_now()
        && cluster.sweeps_idle()
        && cluster.app_refusal().is_none()
        && !cluster.draining()
        && !behind.load(std::sync::atomic::Ordering::Acquire)
        && !inner.mailboxes.is_closed()
}

/// And whether the history was listed for it.
async fn look(cluster: &Cluster, gate: &Gate, address: &ActorAddress, now: u64) -> (bool, Look) {
    match by_itself(cluster, address).await {
        Ok(look) => (false, look),
        Err(read) => {
            let (listed, record) = *read;
            let look = by_its_history(cluster, gate, address, now, listed, &record).await;
            (true, look)
        }
    }
}

/// What the record says alone, or the record if that is not enough.
async fn by_itself(
    cluster: &Cluster,
    address: &ActorAddress,
) -> Result<Look, Box<(ListedRecord, OwnerRecord)>> {
    let limit = cluster.lease_attempt;
    let read = tokio::time::timeout(limit, cluster.owner_record_listed(address)).await;
    let (listed, record) = match read {
        Ok(Ok(Some((listed, Some(record))))) => (listed, record),
        // Removed, or being removed: it ends with the record.
        Ok(Ok(_)) => return Ok(Look::Known(Known::Certain)),
        Ok(Err(_)) | Err(_) => return Ok(Look::Later),
    };
    if record.carries() {
        return Ok(Look::Known(Known::Witness));
    }
    if let Some((node, instance)) = &record.holder {
        if cluster.may_live(node, instance) {
            return Ok(Look::Known(Known::Held(node.clone(), instance.clone())));
        }
    } else if record.recorded.as_ref().is_some_and(|recorded| {
        recorded.set_at == record.generation && recorded.head != Position::Unknown
    }) {
        // The last hold took the history as it says, and nobody had the actor since.
        return Ok(Look::Known(Known::Certain));
    }
    Err(Box::new((listed, record)))
}

async fn by_its_history(
    cluster: &Cluster,
    gate: &Gate,
    address: &ActorAddress,
    now: u64,
    listed: ListedRecord,
    record: &OwnerRecord,
) -> Look {
    let limit = cluster.lease_attempt;
    let owner = cluster.location(&cluster.owner_key(address));
    let prefix = format!("{}/", cluster.history_key(address));
    let list = || async {
        let listed = crate::replica::list_listed(&cluster.store, &prefix, Some(limit)).await?;
        Ok::<_, crate::replica::ReplicaError>(listed.into_iter().collect())
    };
    let Ok(looked) = standing::look(&cluster.store, &owner, gate, list).await else {
        return Look::Later;
    };
    let listing = Listing::from_keys(looked.objects.keys().map(String::as_str));
    if listing.segments.is_empty() && listing.snapshots.is_empty() {
        return Look::Known(Known::Certain);
    }
    // One that no plan is made of is for the restore to say.
    let certified = plan_restore(&listing)
        .is_ok_and(|plan| looked.standing(plan.head()) == Standing::Certified);
    if certified {
        let old = listed.modified_ms.saturating_add(NEXT_DAY_MS) < now;
        return Look::Known(if old {
            Known::Certain
        } else {
            Known::Named(now)
        });
    }
    let idle_since_ms = listed.idle_origin_ms();
    Look::Provisional(if record.holder.is_some() {
        Take::Woken {
            idle_since_ms: Some(idle_since_ms),
        }
    } else {
        Take::Listed {
            version: listed.version,
            idle_since_ms,
        }
    })
}

/// One actor's job, in its mailbox, and then it is let go.
async fn one(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    address: &ActorAddress,
    take: Take,
    arms: bool,
    wait: Duration,
) -> Proved {
    if removal::in_use_here(inner, cluster, address) {
        return Proved::Elsewhere;
    }
    // Nobody is evicted for it.
    let share = inner.mailboxes.resident_share();
    let room = |used: usize, most: usize| used + removal::ROOM_KEPT <= most;
    if !(room(share.residents, share.cap) && room(share.process, share.limit)) {
        return Proved::Later("no room on this node");
    }
    // An actor of a class that is not deployed gets a state for this alone, and no alarm of
    // it rings here.
    let deployed = read(&inner.classes).contains_key(address.class());
    let _codeless = (!deployed).then(|| inner.codeless.admit(address));
    let arms = arms && deployed;
    let job =
        inner
            .mailboxes
            .submit_wait(address, ADMISSION_WAIT, move |state: &mut ActorState| {
                Box::pin(state.prove(take, arms))
            });
    let done = match tokio::time::timeout(wait, job).await {
        Ok(Ok(done)) => done,
        Ok(Err(e)) => Proved::Failed(e.to_string()),
        Err(_) => Proved::Later("it takes longer than a round waits"),
    };
    // An event that waits goes on with the hold, and one that came before has its own. A
    // take that was refused leaves nothing either: the next round would find it in use.
    let woken = done == Proved::Elsewhere && cluster.holds_here(address);
    if !woken && inner.mailboxes.waiting(address) == 0 {
        inner.mailboxes.hibernate(address);
    }
    done
}

/// Runs a round every half hour, on the app's collecting node, until the service stops.
pub(super) async fn proving_loop(
    service: std::sync::Weak<ServiceInner>,
    cluster: std::sync::Weak<Cluster>,
    arms: bool,
) {
    let random = std::collections::hash_map::RandomState::new();
    let mut turn = 0_u64;
    loop {
        use std::hash::BuildHasher as _;
        turn += 1;
        let spread = random.hash_one(turn) % (PERIOD_MS / 5 + 1);
        tokio::time::sleep(Duration::from_millis(PERIOD_MS * 9 / 10 + spread)).await;
        let (Some(inner), Some(cluster)) = (service.upgrade(), cluster.upgrade()) else {
            return;
        };
        if inner.mailboxes.is_closed() {
            return;
        }
        if goes_on(&inner, &cluster) {
            let mut proving = cluster.proving.lock().await;
            proving.round(&inner, &cluster, now_ms(), arms).await;
        } else if !cluster.sweeps_idle() {
            // Another node's now: it counts them.
            let mut proving = cluster.proving.lock().await;
            *proving = Proving::default();
            proving.show(&cluster, 0);
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code

    use super::super::idle_sweep::tests::{fixture_with, released};
    use super::*;
    use object_store::ObjectStoreExt as _;
    use wasmkeep_cluster::app_format::{self, floor};
    use wasmkeep_cluster::recorded_head::RecordedHead;

    /// A node of an app that goes by its ownership records, which has taken nobody.
    async fn node() -> (tempfile::TempDir, ActorService, Arc<Cluster>) {
        node_that_reads_in(Duration::ZERO).await
    }

    /// The same, with a bucket that takes this long for each read.
    async fn node_that_reads_in(each: Duration) -> (tempfile::TempDir, ActorService, Arc<Cluster>) {
        let release = wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::throttle::ThrottledStore::new(
                object_store::memory::InMemory::new(),
                object_store::throttle::ThrottleConfig {
                    wait_get_per_call: each,
                    ..Default::default()
                },
            ));
        for (key, body) in [
            (
                app_format::key("", "default", "default"),
                app_format::ENABLED_BODY.to_vec(),
            ),
            (
                floor::relative_key("default", "default"),
                floor::encode(release),
            ),
        ] {
            store.put(&Path::from(key), body.into()).await.unwrap();
        }
        let mut config = ClusterConfig::over_one_client("b", "http://b", store);
        config.version = Some(format!("{release}.0"));
        let (dir, service, cluster) = fixture_with(config);
        cluster.identity().await.unwrap();
        while !cluster.lease_valid_now() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        (dir, service, cluster)
    }

    /// A pass with room on the disk.
    fn proving() -> Proving {
        Proving {
            disk: Some((u64::MAX, u64::MAX)),
            ..Proving::default()
        }
    }

    async fn generation(cluster: &Cluster, name: &str) -> u64 {
        let address = ActorAddress::new("default", "t", name).unwrap();
        let read = cluster.owner_record_listed(&address).await.unwrap();
        read.unwrap().1.unwrap().generation
    }

    async fn write(cluster: &Cluster, name: &str, generation: u64, recorded: Option<RecordedHead>) {
        let address = ActorAddress::new("default", "t", name).unwrap();
        let record = OwnerRecord {
            holder: None,
            generation,
            recorded,
        };
        let key = cluster.location(&cluster.owner_key(&address));
        let put = cluster.store.put(&key, record.encode().into());
        put.await.unwrap();
        // The next one is newer.
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    /// A record whose last hold says that the history ends where it does.
    async fn certain(cluster: &Cluster, name: &str) {
        let recorded = RecordedHead {
            head: Position::Empty,
            set_at: 1,
            ..RecordedHead::UNKNOWN
        };
        write(cluster, name, 1, Some(recorded)).await;
    }

    /// An actor whose last hold only read, and kept no head: [`generation`] 2.
    async fn provisional(cluster: &Cluster, name: &str) {
        released(cluster, name).await;
        write(cluster, name, 2, None).await;
    }

    /// More records than fit in what is remembered, and more than one round reads: the newest,
    /// of an actor that is provisional, is reached all the same.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_round_goes_on_after_the_last_one() {
        let (_dir, service, cluster) = node().await;
        for n in 0..7 {
            certain(&cluster, &format!("c{n}")).await;
        }
        provisional(&cluster, "last").await;
        let mut proving = Proving {
            known_max: 2,
            read_max: 3,
            looked_max: 3,
            ..proving()
        };
        let now = now_ms() + 3_600_000;
        // Two are remembered of the first three: the third is not read again for it.
        for round in 1..=3 {
            assert_eq!(generation(&cluster, "last").await, 2, "before {round}");
            proving.round(&service.inner, &cluster, now, false).await;
        }
        assert_eq!(generation(&cluster, "last").await, 3, "taken");
        // And from the start again.
        provisional(&cluster, "c0").await;
        for _ in 1..=3 {
            proving.round(&service.inner, &cluster, now, false).await;
        }
        assert_eq!(generation(&cluster, "c0").await, 3, "taken");
    }

    /// A record that says it by itself is one read. It takes no place of those for which the
    /// history is listed.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_record_that_says_it_takes_no_place_of_one_that_does_not() {
        let (_dir, service, cluster) = node().await;
        for n in 0..5 {
            certain(&cluster, &format!("c{n}")).await;
        }
        for name in ["x", "y"] {
            provisional(&cluster, name).await;
        }
        let mut proving = Proving {
            looked_max: 1,
            ..proving()
        };
        let now = now_ms() + 3_600_000;
        proving.round(&service.inner, &cluster, now, false).await;
        assert_eq!(generation(&cluster, "x").await, 3, "taken");
        assert_eq!(generation(&cluster, "y").await, 2, "one a round is listed");
    }

    /// The job of an actor that takes longer than the round waits goes on: the round takes
    /// nobody beside it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_job_that_outlasts_the_wait_ends_the_round() {
        let (_dir, service, cluster) = node_that_reads_in(Duration::from_millis(20)).await;
        for name in ["x", "y"] {
            provisional(&cluster, name).await;
        }
        let mut proving = Proving {
            job_wait: Duration::ZERO,
            ..proving()
        };
        let now = now_ms() + 3_600_000;
        proving.round(&service.inner, &cluster, now, false).await;
        let until = tokio::time::Instant::now() + Duration::from_secs(10);
        while generation(&cluster, "x").await == 2 && tokio::time::Instant::now() < until {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(generation(&cluster, "x").await, 3, "it goes on");
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(generation(&cluster, "y").await, 2, "left to the next round");
        // Which does not begin with x again: one that never ends in time would keep the rest.
        let at = proving.cursor.as_ref().map(|(_, key)| key.as_str());
        assert!(at.is_some_and(|key| key.ends_with("/x")), "{at:?}");
    }

    /// The app's setting cannot be read from the middle of a round on: that is of the app. The
    /// round ends, and no actor is said to be stuck for it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_setting_that_cannot_be_read_marks_no_actor() {
        let (_dir, service, cluster) = node_that_reads_in(Duration::from_millis(20)).await;
        for name in ["x", "y"] {
            provisional(&cluster, name).await;
        }
        let mut proving = proving();
        let now = now_ms() + 3_600_000;
        let breaks = async {
            while generation(&cluster, "x").await == 2 {}
            let key = cluster.location(&app_format::key_of(cluster.state_root()));
            let put = cluster.store.put(&key, b"no setting".to_vec().into());
            put.await.unwrap();
            // As after a lapse of the lease: it is read again.
            cluster.validity.bump_epoch();
        };
        tokio::join!(proving.round(&service.inner, &cluster, now, false), breaks);
        assert_eq!(generation(&cluster, "y").await, 2);
        // Of x its history may be known: that is no whole one.
        let of_y = proving.known.iter().find(|(key, _)| key.contains("/y"));
        assert_eq!(of_y, None);
    }

    /// Each actor that it takes leaves a database here. It takes nobody while the disk is
    /// short, long before the node says that it is full, and goes on once there is room.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_short_disk_ends_the_round() {
        const GIB: u64 = 1 << 30;
        let (_dir, service, cluster) = node().await;
        provisional(&cluster, "x").await;
        let now = now_ms() + 3_600_000;
        let mut proving = proving();
        for (free, total) in [(5 * GIB - 1, 20 * GIB), (99 * GIB, 1_000 * GIB), (0, 0)] {
            proving.disk = Some((free, total));
            proving.round(&service.inner, &cluster, now, false).await;
            assert_eq!(generation(&cluster, "x").await, 2, "{free} of {total}");
        }
        proving.disk = Some((100 * GIB, 1_000 * GIB));
        proving.round(&service.inner, &cluster, now, false).await;
        assert_eq!(generation(&cluster, "x").await, 3, "taken");
    }
}
