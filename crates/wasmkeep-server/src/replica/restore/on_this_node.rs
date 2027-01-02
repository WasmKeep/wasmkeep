//! What the shared restore ([`Restores`](wasmkeep_cluster::tenure::Restores)) asks of this
//! node: the bucket, the app's keys, the witness, the local file, and what is logged and
//! counted. When each is asked, and what follows from the answer, is decided there.

use std::collections::HashMap;
use std::time::Instant;

use wasmkeep_cluster::tenure::{Chain, Discovery, NotRestored, RestoreNote, Restoring, Without};
use wasmkeep_cluster::witness;

use super::*;

/// Of one hold.
pub(super) struct OnThisNode<'a> {
    cluster: &'a Cluster,
    address: &'a ActorAddress,
    lease: LeaseView,
    generation: u64,
    db_path: PathBuf,
    max_db_bytes: u64,
    /// The key of its record.
    key: Option<String>,
    /// The actor's folder in the bucket.
    prefix: String,
    /// The discovery began then.
    began: Instant,
    /// What was listed last, but for what was left out or taken out of it.
    listed: Vec<bucket::Listed>,
    /// Its keys and sizes, once it has a plan.
    keys: Vec<String>,
    sizes: HashMap<String, u64>,
    /// The end of that plan.
    head: SegmentId,
    /// The replay began then.
    reading: Instant,
    /// The tail was resolved from what this node kept, and its witness may hold a write
    /// after that: the record lets go of the tail before the actor runs.
    pub(super) record_first: bool,
}

impl From<ReplicaError> for NotRestored<ReplicaError> {
    fn from(e: ReplicaError) -> Self {
        match e {
            ReplicaError::Late => Self::Late,
            ReplicaError::Visibility(why) => Self::NotVisible(why),
            ReplicaError::TakenNoMore(why) => Self::TakenNoMore(why),
            ReplicaError::Restore(why) => Self::Incomplete(why),
            e => Self::Other(e),
        }
    }
}

impl From<NotRestored<Self>> for ReplicaError {
    fn from(e: NotRestored<Self>) -> Self {
        match e {
            NotRestored::Late => Self::Late,
            NotRestored::NotVisible(why) => Self::Visibility(why),
            NotRestored::Incomplete(why)
            | NotRestored::MissingLink(why)
            | NotRestored::TakenNoMore(why) => Self::Restore(why),
            NotRestored::Other(e) => e,
        }
    }
}

type Fail = NotRestored<ReplicaError>;

impl<'a> OnThisNode<'a> {
    pub(super) fn new(
        cluster: &'a Cluster,
        address: &'a ActorAddress,
        lease: LeaseView,
        generation: u64,
        db_path: PathBuf,
        max_db_bytes: u64,
        key: Option<String>,
    ) -> Self {
        Self {
            cluster,
            address,
            lease,
            generation,
            db_path,
            max_db_bytes,
            key,
            prefix: format!("{}/", cluster.history_key(address)),
            began: Instant::now(),
            listed: Vec::new(),
            keys: Vec::new(),
            sizes: HashMap::new(),
            head: EMPTY,
            reading: Instant::now(),
            record_first: false,
        }
    }

    /// What is left out since the app takes it no more, by name, for an error.
    fn named(&self, left_out: &[String]) -> String {
        let named = |key: &String| format!("{}/{key}", self.cluster.history_key(self.address));
        let mut objects: Vec<String> = left_out.iter().take(3).map(named).collect();
        if left_out.len() > objects.len() {
            objects.push(format!("{} more", left_out.len() - objects.len()));
        }
        objects.join(", ")
    }

    /// `why` of a restore that left something out since the app takes it no more.
    fn not_without(&self, why: Fail, left_out: &[String]) -> Fail {
        let (app, actor) = (
            crate::logging::app(self.address),
            crate::logging::actor(self.address),
        );
        let objects = self.named(left_out);
        match why {
            // What is missing may only not be listed yet: later, and no damage.
            NotRestored::NotVisible(why) => NotRestored::NotVisible(format!(
                "{why}. Left out, since the app takes them no more: {objects}. If this lasts, one \
                 of them is needed: copy each to a safe place; a backup of the app has the actor \
                 as it was before"
            )),
            NotRestored::Incomplete(why)
            | NotRestored::MissingLink(why)
            | NotRestored::TakenNoMore(why) => {
                tracing::error!(app = %app, actor = %actor, ?left_out, "an actor stays closed: an object that the app takes no more may hold an acknowledged write");
                NotRestored::Incomplete(format!(
                    "the app takes these objects no more, in the clear or under a retired data \
                     key, and one may hold an acknowledged write, so the actor stays closed: \
                     {objects}. Without them: {why}. First copy each to a safe place. A backup of \
                     the app has the actor as it was before"
                ))
            }
            e => e,
        }
    }
}

/// What `discovery` left out since the app takes it no more; `None` if it did not look, or
/// looked in vain: something else is wrong then.
fn taken_out<'d>(discovery: &Discovery<'d>) -> Option<&'d [String]> {
    let left_out = discovery.without?.keys.as_slice();
    (!left_out.is_empty()).then_some(left_out)
}

impl Restoring for OnThisNode<'_> {
    type Actor = Replica;
    type Built = Built;
    type Error = ReplicaError;

    async fn by_record(&mut self, now: bool) -> Result<bool, Fail> {
        let read = match now {
            true => self.cluster.history_by_record_now().await,
            false => self.cluster.history_by_record().await,
        };
        read.map_err(|why| {
            NotRestored::Other(ReplicaError::Bucket(format!(
                "whether the app's nodes go by the ownership record alone: {why}"
            )))
        })
    }

    async fn resolve_tail(
        &mut self,
        recorded: Option<Requirement>,
    ) -> Result<Option<witness::Position>, Fail> {
        let resolving = Instant::now();
        let peers = self.lease.peers();
        let tail = peers.is_some_and(|p| p.tail.is_some() && !p.tail_resolved);
        let resolved =
            Replica::resolve_tail(self.cluster, self.address, &self.lease, recorded).await;
        if tail {
            restore_part(RestorePart::Tail, resolving);
        }
        if let (Err(ReplicaError::Witness(_)), Some(key)) = (&resolved, &self.key) {
            self.cluster.pending.witness_wait(key);
        }
        self.began = Instant::now();
        let (reach, more) = resolved?;
        self.record_first = more;
        Ok(reach)
    }

    async fn list(&mut self) -> Result<Listing, Fail> {
        let listing = Instant::now();
        self.listed = list_to_restore(&self.cluster.store, &self.prefix).await?;
        restore_part(RestorePart::List, listing);
        Ok(listing_of(&self.listed))
    }

    fn leave_out(&mut self, kept: &Listing) {
        keep(&mut self.listed, kept);
    }

    fn looks_first(&self) -> bool {
        self.cluster.sealing().looks_first()
    }

    async fn again_without(&mut self, listing: &mut Listing) -> Result<Without, Fail> {
        let without = take_out(self.cluster, &mut self.listed).await?;
        *listing = listing_of(&self.listed);
        Ok(without)
    }

    fn planned(&mut self, plan: &Plan) -> Replica {
        self.keys = self.listed.iter().map(|(key, _)| key.clone()).collect();
        let sizes = self.listed.iter();
        self.sizes = sizes.map(|(key, meta)| (key.clone(), meta.size)).collect();
        self.head = plan.head();
        let cluster = self.cluster;
        let mut replica = Replica {
            store: Arc::clone(&cluster.store),
            sealing: Arc::clone(cluster.sealing()),
            prefix: self.prefix.clone(),
            generation: self.generation,
            lease: self.lease.clone(),
            head: plan.head(),
            since_snapshot: plan.segments.len() as u64,
            address: self.address.clone(),
            app: Arc::from(cluster.serves()),
            snapshot_waits: Arc::clone(&cluster.snapshot_waits),
            periodic_flights: Arc::clone(&cluster.periodic_flights),
            snapshot_failures: 0,
            snapshot_retry_at: 0,
            snapshot_retry_after: tokio::time::Instant::now(),
            snapshot_retry_min: cluster.snapshot_retry_min,
            db_path: self.db_path.clone(),
            needs_snapshot: plan.head() == EMPTY,
            must_anchor: false,
            put_back: None,
            checksum: DbChecksum::default(),
            max_db_bytes: self.max_db_bytes,
            failed: None,
            in_flight: None,
            batched: batched::Uploads::default(),
            upload_idle: UPLOAD_IDLE,
            peer: None,
        };
        replica.batched.bytes_since_snapshot = history_bytes(plan, &self.keys, &self.sizes);
        replica.resume_snapshot_wait();
        replica
    }

    /// Once the app's upgrade floor is at 0.15, an empty history may
    /// be a removed actor's (ADR 0054, section 4): a local file is
    /// set aside, never adopted. A replicated database can lack its
    /// sidecar (written without an fsync on every upload, and only
    /// after it lands), so no file is told apart by it.
    async fn adopt_empty(&mut self, replica: &mut Replica) -> Result<(), Fail> {
        Ok(replica.empty_history_set_aside(self.cluster).await?)
    }

    async fn local_sum(&mut self, replica: &mut Replica, plan: &Plan) -> Option<u64> {
        let sum = replica.local_is_at(plan).await?;
        replica.checksum = sum;
        Some(sum.value())
    }

    async fn replay(
        &mut self,
        replica: &mut Replica,
        plan: &Plan,
        listing: &Listing,
    ) -> Result<(Built, Chain), Fail> {
        let below = replica.claimed_below(plan, listing, &self.sizes).await;
        self.reading = Instant::now();
        let (listed, cluster) = (&self.listed, self.cluster);
        let replay = replica.replay(plan, &self.keys, &self.sizes, listed, cluster, below);
        Ok(replay.await?)
    }

    async fn install(
        &mut self,
        replica: &mut Replica,
        plan: &Plan,
        built: Built,
        chain: Chain,
    ) -> Result<u64, Fail> {
        replica.checksum = replica.install(plan, built, chain).await?;
        restore_part(RestorePart::Read, self.reading);
        Ok(replica.checksum.value())
    }

    fn jittered(&mut self, pause: std::time::Duration) -> std::time::Duration {
        jittered(pause)
    }

    fn found(&mut self, replica: &Replica, discovery: &Discovery<'_>) {
        let Some(left_out) = taken_out(discovery) else {
            return;
        };
        let (app, actor) = (
            crate::logging::app(self.address),
            crate::logging::actor(self.address),
        );
        crate::metrics::left_out(self.cluster.sealing().labels(), left_out.len() as u64);
        tracing::warn!(app = %app, actor = %actor, ?left_out, head = ?replica.head, "objects that the app takes no more were left out of an actor's restore: the rest is whole and has every acknowledged write. They stay where they are until a collection removes them; `wasmkeep cluster verify` names them");
    }

    fn not_found(&mut self, why: Fail, discovery: &Discovery<'_>) -> Fail {
        let why = match taken_out(discovery) {
            Some(left_out) => self.not_without(why, left_out),
            None => why,
        };
        if let (NotRestored::NotVisible(why), Some(key)) = (&why, &self.key) {
            self.cluster.pending.refused(key);
            tracing::warn!(app = %crate::logging::named(self.cluster.serves()), actor = %crate::logging::actor(self.address), generation = self.generation, required = ?discovery.floor, attempts = discovery.attempts, elapsed = ?self.began.elapsed(), reason = %why, "refused to activate: the recorded head is not visible");
        }
        why
    }

    fn note(&mut self, note: RestoreNote) {
        let prefix = crate::logging::text(&self.prefix);
        match note {
            RestoreNote::LocalIsCurrent => {
                tracing::debug!(prefix = %prefix, head = ?self.head, "local database is current");
            }
            RestoreNote::LocalDiffers => {
                tracing::warn!(prefix = %prefix, head = ?self.head, "the local database at the recorded head has another checksum; downloading instead");
            }
            RestoreNote::MissingLink | RestoreNote::Again(_) | RestoreNote::BuiltOnIt => {}
        }
    }
}

fn listing_of(listed: &[bucket::Listed]) -> Listing {
    Listing::from_keys(listed.iter().map(|(key, _)| key.as_str()))
}
