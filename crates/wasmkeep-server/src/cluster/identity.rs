//! Whether another process runs with this node id, and whether the bucket
//! enforces conditional writes: checked at start.

use wasmkeep_cluster::lease::{Bucket as _, Version};
use wasmkeep_cluster::node_lease::{NodeLeaseObject, NodeState};

use super::*;

/// Whether this process may use its node id (see [`Cluster::check_identity`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Identity {
    /// Not checked yet: no heartbeat written, no lease taken.
    Checking,
    /// No other process wrote this id's heartbeat while it was checked.
    Unique,
    /// This process must not serve: another writer has its id or its
    /// lease. The verdict, and why in full for the operator (starting
    /// with the verdict's words).
    Taken(Stopped, String),
    /// The bucket breaks a guarantee leases rely on; why, for the operator
    /// ([`Cluster::check_bucket`]).
    Refused(String),
    /// The app's restore mark could not be read; why
    /// ([`Cluster::read_restored_to`]).
    NoRestoreMark(String),
    /// The node's witness store could not be compared with its lease, or is an older
    /// copy that could not be set aside; why ([`Cluster::compare_witness`]).
    WitnessDisk(String),
    /// The app's upgrade floor is above this binary's minor version, or
    /// unreadable; why, for the operator ([`Cluster::read_floor`]).
    BelowFloor(String),
    /// A live node of the app runs a version this one cannot run beside,
    /// or the app's floor is below the version before this one; why, for
    /// the operator ([`Cluster::version_guard`], ADR 0043, section 5).
    VersionSkew(String),
    /// The app's generation floor does not say `markers none`, or is
    /// unreadable, and this node reads no per-actor marker; why, naming
    /// `wasmkeep cluster markers clean` of 0.14 ([`Cluster::check_markers`],
    /// ADR 0045, as built in 0.11).
    MarkersLeft(String),
}

/// Why [`Cluster::born_finalized`] gives no floor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Unborn {
    /// The app has a floor (another writer changed it first): read it again.
    HasFloor,
    /// The bucket did not answer: try again.
    NoAnswer,
    /// This version does not take the app over: why. The node does not start.
    TooOld(String),
}

/// Where a node is that began over an upgrade floor more than one minor version below it
/// ([`Cluster::floor_once_live`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FromBelow {
    /// It did not: the floor is read again, and that is all.
    No,
    /// Its lease is there, and the nodes are to be listed before the floor is raised.
    Look,
    /// No node of another version was there: the floor is to be raised.
    Raise,
}

/// What one read of the app's upgrade floor found ([`Cluster::read_floor`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum FloorRead {
    /// Absent (`None`), or at most this binary's minor version: the floor
    /// found.
    Allowed(Option<wasmkeep_cluster::app_format::floor::Minor>),
    /// Above this binary's minor version, or unreadable: why.
    Refused(String),
    /// No answer, or an error: proves nothing.
    NoAnswer(String),
}

/// What a node read under its own id before it was ready to start
/// ([`ClusterConfig::first_read`]).
#[derive(Debug, Clone)]
pub struct FirstRead {
    found: Option<(Vec<u8>, Version)>,
    /// When its answer was there.
    at: tokio::time::Instant,
}

/// Reads the lease of node id `node` in `store`, under `prefix`, for a start check that
/// comes later: while the components are compiled. `None` if the bucket did not answer:
/// the check reads for itself.
pub async fn first_lease_read(
    store: Arc<dyn object_store::ObjectStore>,
    prefix: String,
    node: String,
) -> Option<Arc<FirstRead>> {
    let keys = ObjectStoreBucket::new(crate::counted_store::counted(store), prefix);
    let found = keys.get(&format!("{NODES_PREFIX}{node}")).await.ok()?;
    // From the answer, not from the question: the bucket may have looked at any moment in
    // between, and found a lease that was renewed right then.
    let at = tokio::time::Instant::now();
    Some(Arc::new(FirstRead { found, at }))
}

/// Why this process stops serving (ADR 0020): what it found writing its
/// node id or over its lease. One phrase per verdict, the same in the
/// exit reason, the readiness answer and the logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stopped {
    /// Another process writes this node id.
    Twin,
    /// During the start check, another process's `live` write of this node
    /// id appeared: one that runs, or the last write of one that was
    /// killed, landing late. The start cannot tell which.
    WrittenAtStart,
    /// A peer or an operator fenced this node's lease.
    Fenced,
    /// Another process wrote this node's lease `released`.
    Released,
    /// This node's lease object was deleted.
    Deleted,
    /// Something this version cannot read under this node id.
    Unreadable,
    /// The mark of a `wasmkeep cluster forget` under this node id, which
    /// that command did not remove in time.
    Forgotten,
    /// This process held no lease to write (not expected while running).
    NotHeld,
}

impl Stopped {
    /// The verdict, in the words every report of it uses.
    pub(crate) fn words(self) -> &'static str {
        match self {
            Self::Twin => "another process runs with this node id",
            Self::WrittenAtStart => "another process wrote this node's lease while it started",
            Self::Fenced => "this node was fenced",
            Self::Released => "this node's lease was released by another process",
            Self::Deleted => "this node's lease object was deleted",
            Self::Unreadable => "this node's lease object holds something this version cannot read",
            Self::Forgotten => "this node's lease is being removed by cluster forget",
            Self::NotHeld => "this node holds no lease",
        }
    }

    /// What a write over the node lease found there.
    pub(crate) fn of(cause: wasmkeep_cluster::node_lease::LostCause) -> Self {
        use wasmkeep_cluster::node_lease::LostCause;
        match cause {
            LostCause::Fenced => Self::Fenced,
            LostCause::Released => Self::Released,
            LostCause::OtherProcess => Self::Twin,
            LostCause::Deleted => Self::Deleted,
            LostCause::Unreadable => Self::Unreadable,
            LostCause::Forgotten => Self::Forgotten,
            LostCause::NotHeld => Self::NotHeld,
        }
    }

    /// The identity state for this verdict, with `detail` after its words.
    pub(crate) fn identity(self, detail: &str) -> Identity {
        Identity::Taken(self, format!("{}: {detail}", self.words()))
    }
}

/// What a start says that found node id `node`'s lease written by another
/// process (advertised at `address`) during its check, whose next one waits
/// for `wait` (whole seconds, rounded up).
pub(super) fn written_at_start_message(node: &str, address: &str, wait: Duration) -> String {
    let secs = wait.as_millis().div_ceil(1000);
    format!(
        "node {node}'s lease changed (advertised at {address}). Either another process runs with \
         this node id, or the one before was killed and a write it had sent arrived late: this \
         start cannot tell. It ends here, and the next one checks again for about {secs} s. \
         A late write comes once, so nothing is to be done if the next start passes (with no \
         supervisor, start the node again yourself). If it ends the same way, another process \
         runs: stop it, or give this node an id of its own"
    )
}

/// The start check's line, before the wait: what it waits for, and for how
/// long (whole seconds, rounded up).
pub(super) fn checking_message(node: &str, wait: Duration) -> String {
    let secs = wait.as_millis().div_ceil(1000);
    format!("checking that no other process runs node id {node}; ready in about {secs} s")
}

/// The start check's line when an operator's fence over this node id's
/// missing lease holds the first write back (ADR 0020, amendment on lease
/// reads): seen `when`, and for how long more (whole seconds, rounded up).
pub(super) fn fence_wait_message(node: &str, when: &str, wait: Duration) -> String {
    let secs = wait.as_millis().div_ceil(1000);
    format!(
        "an operator's fence of node id {node} {when}: its first lease write waits until the \
         fence is twice the allowed clock skew old on this clock; ready in about {secs} s"
    )
}

/// The start check's line when `wasmkeep cluster forget` is removing this
/// node id's released lease: the first write waits for the key to be
/// absent, for at most `wait` (whole seconds, rounded up).
pub(super) fn forgotten_wait_message(node: &str, wait: Duration) -> String {
    let secs = wait.as_millis().div_ceil(1000);
    format!(
        "`wasmkeep cluster forget` is removing node id {node}'s released lease: waiting up to \
         {secs} s for it to be gone, then checking the node id again"
    )
}

/// The line once the start check passed and the first lease write landed.
pub(super) fn checked_message(node: &str) -> String {
    format!("no other process runs node id {node}: ready to take actors")
}

impl Cluster {
    /// Whether another writer was found with this node id or over its
    /// lease (at start, or since).
    pub(crate) fn identity_taken(&self) -> bool {
        matches!(*self.identity.borrow(), Identity::Taken(..))
    }

    /// Resolves, with why, once another process is found running with
    /// this node id: at start, or while running ([`Cluster::check_twin`]).
    pub(crate) async fn identity_lost(&self) -> String {
        let mut seen = self.identity.subscribe();
        // The reason copied out, so no guard lives across an await.
        let why = match seen.wait_for(|s| matches!(s, Identity::Taken(..))).await {
            Ok(state) => match &*state {
                Identity::Taken(_, why) => Some(why.clone()),
                _ => Some(String::new()),
            },
            Err(_) => None,
        };
        match why {
            Some(why) => why,
            // The sender lives in `self`: not reached.
            None => std::future::pending().await,
        }
    }

    /// The running check: two processes started with one id at the same
    /// moment both pass the start check, then take turns writing this id's
    /// heartbeat. Each heartbeat carries its process's token, so a listing
    /// that shows this id with another token (or none) means a twin: this
    /// process stops writing its node lease, ends every hold at once without
    /// releasing it (`invalidate_node_lease`), takes no more, and
    /// `wasmkeep serve` shuts down. Listings come just before each write, so
    /// at least one twin always sees the other's write; usually exactly one
    /// does, stops, and the other goes on.
    pub(crate) fn check_twin(&self, nodes: &[NodeInfo]) {
        let Some(ours) = self.membership.instance() else {
            return;
        };
        // This runtime's lease task has ended (a clean stop's `released`
        // write, or a lost lease): it writes and holds nothing under this
        // id any more, so a heartbeat there is its successor's, which this
        // runtime must not judge (issue #642). Its tasks can outlive its
        // server for a while; a twin of a runtime still running is caught
        // as before, and one met during the release by that write's
        // condition. Not before the task ends: until then a real twin
        // still counts.
        if *self.lease_done.borrow() {
            return;
        }
        // Until this process's own heartbeat has reached the bucket, the
        // key may still hold a stopped predecessor's (the start check let
        // this one go on): not a twin.
        if self
            .heartbeat_ok_ms
            .load(std::sync::atomic::Ordering::Relaxed)
            == 0
        {
            return;
        }
        let Some(listed) = nodes.iter().find(|n| n.id == self.node_id) else {
            return;
        };
        // Once this process's write has landed, only another writer can put
        // a different heartbeat under this id: one with another token, or
        // one with none (a process of an older version, which writes no
        // token and does not check).
        if listed.instance.as_deref() == Some(ours) || self.identity_taken() {
            return;
        }
        // A runtime restarted in place: the process may still hold its
        // stopped predecessor's heartbeat as last read (a read of a peer
        // alone brings every node as last read here), or a read issued
        // before this runtime's first write may land after it. That
        // instance ran in this process and stopped before this one joined:
        // it writes no more, so its heartbeat is not a twin's. Judged by
        // the writer, not by when the body was read, so no read in flight,
        // of this runtime or a sibling's, can bring it back as one.
        if listed
            .instance
            .as_deref()
            .is_some_and(|i| self.transport.ran_here(&self.node_id, i))
        {
            return;
        }
        // A new process (another instance) whose first write replaced its
        // stopped predecessor's node lease: a read that answers with that
        // body again after the write (a replica behind the acknowledged
        // write, or a read that lands late), or with an earlier one of the
        // same writer, shows the past, not a twin. That writer can put
        // nothing more under this id: every write of a node lease is
        // conditional on its own last version, which this process's first
        // write replaced, and a body of it written since would be dated
        // later on its own clock. Any other instance, or a later body of
        // that one, is judged below as before.
        if listed.lease.is_some()
            && let Some(instance) = listed.instance.as_deref()
            && self
                .replaced
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .as_ref()
                .is_some_and(|(was, at)| was == instance && listed.written_at_ms <= *at)
        {
            return;
        }
        // The same verdict the next lease write's re-read would give.
        let stopped = match listed.lease {
            None => Stopped::Unreadable,
            Some(NodeState::Live) => Stopped::Twin,
            Some(NodeState::Released) => Stopped::Released,
            Some(NodeState::Fenced) => Stopped::Fenced,
        };
        let verdict = stopped.identity(&format!(
            "node {} is also advertised at {} (both started at about the same moment): this one \
             stops and the other goes on; give each node an id of its own",
            self.node_id, listed.address
        ));
        if let Identity::Taken(_, why) = &verdict {
            tracing::error!("{why}");
        }
        self.identity.send_replace(verdict);
        // The other process may take this id's actors: stop acting now,
        // without releasing anything.
        self.invalidate_node_lease(false);
    }

    /// Waits for the node id check; `Err` (why) if another process runs
    /// with this id.
    pub(crate) async fn identity(&self) -> Result<(), String> {
        let mut seen = self.identity.subscribe();
        let state = seen
            .wait_for(|s| *s != Identity::Checking)
            .await
            .map(|s| s.clone());
        match state {
            Ok(
                Identity::Taken(_, why)
                | Identity::Refused(why)
                | Identity::NoRestoreMark(why)
                | Identity::WitnessDisk(why)
                | Identity::BelowFloor(why)
                | Identity::VersionSkew(why)
                | Identity::MarkersLeft(why),
            ) => Err(why),
            Ok(_) => Ok(()),
            // The sender lives in `self`: not reached.
            Err(_) => Err("the node id check stopped".into()),
        }
    }

    /// Whether the bucket enforces the conditional writes leases,
    /// replication and the alarm index rely on, proven on a throwaway object
    /// under `probe/` before this node writes or takes anything
    /// ([`wasmkeep_cluster::bucket_check`]). `Some(why)` if it breaks one: the
    /// node must not run. A bucket that does not answer is tried again
    /// every half period, as at any start before the bucket exists.
    pub(super) async fn check_bucket(&self) -> Option<String> {
        use wasmkeep_cluster::bucket_check::{CheckError, check_conditional_writes};
        let period = self.heartbeat_every;
        for attempt in 0u64.. {
            // The instance, never the nonce seed: this key is in the bucket.
            let instance = self.membership.instance().unwrap_or_default();
            let key = format!("probe/{}-{instance}-{attempt}", self.node_id);
            let verdict = check_conditional_writes(&self.control_keys, &key).await;
            let path = self.location(&key);
            let _ = self.store.delete(&path).await;
            match verdict {
                Ok(()) => {
                    // Not needed to run: said in the log, and in `cluster diagnose`.
                    let _ = self.file_requests.proven().await;
                    return None;
                }
                Err(CheckError::Unsafe(why)) => {
                    return Some(format!(
                        "the bucket does not enforce conditional writes: {why}. WasmKeep relies on \
                         them to keep one owner per actor; use a store that implements them \
                         (Cloudflare R2 and OVHcloud Object Storage pass this check; AWS S3 and MinIO document both conditions)"
                    ));
                }
                Err(CheckError::Unavailable(why)) => {
                    tracing::warn!(error = %why, "checking the bucket's conditional writes failed; retrying before starting");
                    tokio::time::sleep(period / 2).await;
                }
            }
        }
        None
    }

    /// One read of the app's upgrade floor
    /// ([`wasmkeep_cluster::app_format::floor`]), within one lease attempt.
    /// Refused only on an answer: the floor above this binary's minor
    /// version (the message names both), or a body this version cannot
    /// read (fail closed, as an unreadable format setting; the message
    /// names the key). Absent or at most this version: allowed.
    pub(super) async fn read_floor(&self) -> FloorRead {
        use wasmkeep_cluster::app_format::floor;
        let name = floor::key_of(&self.root);
        let key = object_store::path::Path::from(name.as_str());
        let this = match &self.own_minor {
            Ok(this) => *this,
            Err(why) => return FloorRead::Refused(why.clone()),
        };
        let read = tokio::time::timeout(self.lease_attempt, async {
            match self.store.get(&key).await {
                Ok(got) => got.bytes().await.map(Some),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(e),
            }
        })
        .await;
        match read {
            Ok(Ok(body)) => match floor::decode_record(body.as_deref()) {
                Ok(record) => {
                    if record.is_some_and(|record| record.sealed) {
                        self.sealing.marked_in_floor();
                    }
                    let found = record.map(|record| record.floor);
                    self.note_floor(found);
                    match floor::allows(found, this) {
                        Ok(()) => FloorRead::Allowed(found),
                        Err(why) => FloorRead::Refused(why),
                    }
                }
                Err(e) => FloorRead::Refused(format!(
                    "the app's upgrade floor `{name}` is unreadable ({} bytes); refusing to start",
                    e.len
                )),
            },
            Ok(Err(e)) => FloorRead::NoAnswer(e.to_string()),
            Err(_) => FloorRead::NoAnswer("no answer".to_owned()),
        }
    }

    /// How far a node is that began over `floor` ([`FromBelow`]).
    pub(super) fn began_over(
        &self,
        floor: Option<wasmkeep_cluster::app_format::floor::Minor>,
    ) -> FromBelow {
        use wasmkeep_cluster::app_format::floor::{OLDEST, in_force};
        // One below the oldest passes the checks for a deleted app alone, of which nothing is
        // served or written: `deploy --recreate` raises its floor.
        let far = |this: &_| {
            in_force(floor) >= OLDEST && wasmkeep_cluster::upgrade::far_below(floor, *this)
        };
        if self.own_minor.as_ref().is_ok_and(far) {
            FromBelow::Look
        } else {
            FromBelow::No
        }
    }

    /// The read of the app's upgrade floor once this node's first lease write is there:
    /// [`Self::read_floor`]. A node that began over a floor more than one minor version below
    /// lets that floor decide who serves, as `finalize` does (ADR 0043, section 3, amendment of
    /// 2026-12-30):
    ///
    /// 1. it lists the nodes: beside one of another version that runs, or may still run, it
    ///    gives its lease back, with nothing changed;
    /// 2. it raises the floor to the version before its own, and reads it;
    /// 3. it lists the nodes again: `Err(why)` if one older than that floor runs, or may.
    ///
    /// Every node writes its lease, then reads the floor, and serves only if that allows it.
    /// So one that read the floor before the raise had its lease there before the second
    /// listing, which finds it, and one that reads it later stops, however long either was cut
    /// off or slow. Nothing here goes by a clock. It holds for the raise of another node of
    /// this version too: what counts is that the floor was read as raised before the listing.
    ///
    /// `at` keeps what is done, for a read that is dropped at a renewal and made again. A
    /// dropped or unanswered raise may still land, and is asked again.
    pub(super) async fn floor_once_live(&self, at: &mut FromBelow) -> Result<FloorRead, String> {
        use wasmkeep_cluster::app_format::floor::{RaiseError, Raised, raise};
        loop {
            let read = self.read_floor().await;
            let FloorRead::Allowed(found) = &read else {
                return Ok(read);
            };
            let this = self.own_minor.clone()?;
            let far = wasmkeep_cluster::upgrade::far_below(*found, this);
            if *at == FromBelow::No {
                return Ok(read);
            }
            if !far || *at == FromBelow::Look {
                let list = wasmkeep_cluster::upgrade::list_nodes(&self.control_keys);
                let listed = match tokio::time::timeout(self.lease_attempt, list).await {
                    Ok(Ok(listed)) => listed,
                    Ok(Err(e)) => return Ok(FloorRead::NoAnswer(e.to_string())),
                    Err(_) => return Ok(FloorRead::NoAnswer("no answer to a listing".into())),
                };
                let beside = (self.skewed(&listed)).or(self.over_the_floor(*found, &listed).err());
                match (beside, found) {
                    (None, _) if far => *at = FromBelow::Raise,
                    (None, _) => return Ok(read),
                    (Some(why), Some(floor)) if !far => {
                        return Err(format!(
                            "this app's upgrade floor is now {floor}: a node of {this} raised it \
                             as it started, and a node older than that had started meanwhile. This \
                             node gave its lease back and served nothing: {why}. No node older \
                             than {floor} starts again. Stop this node and the older ones, then \
                             start every node on {this}, or on {floor}"
                        ));
                    }
                    (Some(why), _) => return Err(why),
                }
            }
            let to = wasmkeep_cluster::upgrade::lowest_floor_of(this);
            let key = wasmkeep_cluster::app_format::floor::relative_key(
                self.root.tenant(),
                self.root.app(),
            );
            match raise(&self.control_keys, &key, to).await {
                Ok(Raised::Kept(_)) => {}
                Ok(_) => tracing::info!(
                    floor = %to,
                    "raised this app's upgrade floor, before this node serves: no node older than \
                     that starts for it any more"
                ),
                Err(RaiseError::Bucket(e)) => return Ok(FloorRead::NoAnswer(e)),
                Err(e) => return Ok(FloorRead::Refused(e.to_string())),
            }
        }
    }

    /// The app's generation floor at start (ADR 0045, section 6, as built
    /// in 0.11), after the upgrade floor (`floor`, as read) and before the
    /// first lease write: `Err(why)` if this node must not start. It reads
    /// no per-actor marker, whatever version it reports, so it refuses an
    /// app whose floor does not say `markers none` or is unreadable, and
    /// one with state under it and no floor, naming `wasmkeep cluster
    /// markers clean` with a `wasmkeep` of 0.14, the last that has it. It
    /// never cleans and writes nothing here.
    ///
    /// An app that holds nothing and has no floor starts: its floor is
    /// created at the first acquisition that needs it, once this node's
    /// lease is valid and the app's fences are checked
    /// ([`wasmkeep_cluster::generation_floor::seed`]).
    /// A deleted app, or one being restored, is left to the checks of those
    /// fences.
    ///
    /// No answer is tried again every half period, as the upgrade floor.
    pub(super) async fn check_markers(&self) -> Result<(), String> {
        use wasmkeep_cluster::generation_floor::{self as gf, Empty, FloorError};
        let key = gf::key(&self.root);
        let found = loop {
            let read = tokio::time::timeout(
                self.lease_attempt.saturating_mul(2),
                gf::read_or_absent(&self.control_keys, &self.root),
            )
            .await;
            match read {
                Ok(Ok(found)) => break found,
                Ok(Err(FloorError::Unreadable { key, len })) => {
                    return Err(format!(
                        "the app's generation floor `{key}` is unreadable ({len} bytes); \
                         refusing to start. It has no repair command: rewrite it by hand"
                    ));
                }
                Ok(Err(FloorError::Bucket(e))) => {
                    tracing::warn!(error = %e, "reading the app's generation floor failed; retrying before starting");
                }
                Err(_) => {
                    tracing::warn!(
                        "reading the app's generation floor got no answer; retrying before starting"
                    );
                }
            }
            tokio::time::sleep(self.heartbeat_every / 2).await;
        };
        match found {
            Empty::Found(f) if gf::markers_cleaned(f) => return Ok(()),
            Empty::Deleted | Empty::Restoring => return Ok(()),
            // Its floor is created at the first acquisition.
            Empty::Creatable => return Ok(()),
            _ => {}
        }
        let app = format!("{}/{}", self.root.tenant(), self.root.app());
        let clean = gf::clean_with("<this cluster's bucket>", &app);
        Err(format!(
            "the app's generation floor `{key}` does not say `markers none`: per-actor markers \
             may be left under the app, and this version does not read them, so it could reuse \
             a generation a restore recorded there. Nothing was cleaned; run {clean} (with nodes \
             of {} live or none), then start this node again",
            gf::CLEANED_BY
        ))
    }

    /// The last restore of the whole app, for the actors that have written
    /// nothing since ([`wasmkeep_cluster::restored_to`]). No answer is tried
    /// again, as the floor: an actor that ran before it is known would not be
    /// recognised afterwards.
    pub(super) async fn read_restored_to(&self) -> Result<(), String> {
        use wasmkeep_cluster::restored_to::{self, Failed};
        let key = restored_to::key(&self.root);
        loop {
            let read = tokio::time::timeout(
                self.lease_attempt.saturating_mul(2),
                restored_to::read(&self.control_keys, &key),
            )
            .await;
            match read {
                Ok(Ok(found)) => {
                    if let Some(found) = found {
                        let _ = self.restored_to.set(found);
                    }
                    return Ok(());
                }
                Ok(Err(e @ Failed::Unreadable { .. })) => {
                    return Err(format!(
                        "what the last restore of the app brought back: {e}; refusing to start. \
                         A newer version may have written it"
                    ));
                }
                Ok(Err(Failed::Bucket(e))) => {
                    tracing::warn!(error = %e, "reading what the last restore of the app brought back failed; retrying before starting");
                }
                Err(_) => {
                    tracing::warn!(
                        "reading what the last restore of the app brought back got no answer; retrying before starting"
                    );
                }
            }
            tokio::time::sleep(self.heartbeat_every / 2).await;
        }
    }

    /// The app's upgrade floor, read before this node writes its first
    /// lease ([`Self::read_floor`]): `Err(why)` if the node must not
    /// start, the floor in force to go on. A read with no answer proves
    /// nothing and is tried again every half period, as the bucket check
    /// is.
    ///
    /// An app without a floor, or with one below the oldest this version
    /// takes over ([`wasmkeep_cluster::app_format::floor::OLDEST`]), that
    /// holds nothing is born finalized (ADR 0043, section 3): this node gives
    /// it its floor ([`wasmkeep_cluster::upgrade::born_finalized`]). One that
    /// holds something is refused, and nothing is written.
    pub(super) async fn check_floor(
        &self,
    ) -> Result<Option<wasmkeep_cluster::app_format::floor::Minor>, String> {
        use wasmkeep_cluster::app_format::floor;
        // A birth check without an answer is tried again, however long it
        // takes, as the other start reads. Each try waits twice as long as the
        // one before (up to 30 s), so a slow but answering bucket is answered
        // in the end.
        let mut patience = self.lease_attempt.saturating_mul(2);
        loop {
            match self.read_floor().await {
                FloorRead::Allowed(found) if floor::in_force(found) >= floor::OLDEST => {
                    return Ok(found);
                }
                FloorRead::Allowed(_) => match self.born_finalized(patience).await {
                    Ok(floor) => return Ok(floor),
                    Err(Unborn::TooOld(why)) => return Err(why),
                    Err(Unborn::NoAnswer) => {
                        patience = patience.saturating_mul(2).min(Duration::from_secs(30));
                    }
                    Err(Unborn::HasFloor) => {}
                },
                FloorRead::Refused(why) => return Err(why),
                FloorRead::NoAnswer(e) => {
                    tracing::warn!(error = %e, "reading the app's upgrade floor failed; retrying before starting");
                }
            }
            tokio::time::sleep(self.heartbeat_every / 2).await;
        }
    }

    /// Raises the floor of an app that holds nothing; the floor in force
    /// after (`None`: the app was deleted, which the checks of its tombstone
    /// answer).
    ///
    /// The nodes are listed again after the create. An older node of the
    /// app found then started between the listing and the create: the
    /// floor stays, and this node does not start beside it
    /// ([`Self::version_guard`] reports it).
    async fn born_finalized(
        &self,
        patience: Duration,
    ) -> Result<Option<wasmkeep_cluster::app_format::floor::Minor>, Unborn> {
        use wasmkeep_cluster::upgrade::{Born, FirstWriter, born_finalized};
        let this = self.own_minor.clone().map_err(Unborn::TooOld)?;
        let born = tokio::time::timeout(
            patience,
            born_finalized(
                &self.control_keys,
                self.root.tenant(),
                self.root.app(),
                FirstWriter::Node(&self.node_id),
                this,
                now_ms(),
                self.heartbeat_horizon_ms,
            ),
        )
        .await;
        match born {
            Ok(Ok(Born::Late { floor, nodes })) => {
                let why = format!(
                    "this node created its app's upgrade floor at {floor}, and the listing after \
                     it shows older nodes of the app that started meanwhile: {nodes}. The floor \
                     stays, and such a node cannot come back on its old version: upgrade each of \
                     them (or stop it, or `wasmkeep cluster fence` it), then start this node again"
                );
                *self.born_late.lock().unwrap_or_else(|p| p.into_inner()) = Some(why);
                Ok(Some(floor))
            }
            Ok(Ok(Born::Created(floor))) => {
                tracing::info!(
                    %floor,
                    "this app held nothing: raised its upgrade floor (ADR 0043)"
                );
                Ok(Some(floor))
            }
            Ok(Ok(Born::HasFloor)) => Err(Unborn::HasFloor),
            Ok(Ok(Born::Deleted)) => Ok(None),
            Ok(Ok(Born::TooOld(why))) => Err(Unborn::TooOld(why)),
            // No answer is not an app that is too old.
            Ok(Err(e)) => {
                tracing::warn!(error = %e, "checking whether this app is new failed; retrying before starting");
                Err(Unborn::NoAnswer)
            }
            Err(_) => {
                tracing::warn!(
                    "checking whether this app is new got no answer; retrying before starting"
                );
                Err(Unborn::NoAnswer)
            }
        }
    }

    /// One listing of the node objects for the start's version check,
    /// tried again every half period until the bucket answers.
    async fn list_for_start(&self) -> wasmkeep_cluster::upgrade::Listed {
        loop {
            match wasmkeep_cluster::upgrade::list_nodes(&self.control_keys).await {
                Ok(listed) => return listed,
                Err(e) => {
                    tracing::warn!(error = %e, "listing the nodes failed; retrying before starting");
                    tokio::time::sleep(self.heartbeat_every / 2).await;
                }
            }
        }
    }

    /// The live nodes of this app in `listed` that this node must not run
    /// beside (ADR 0043, section 5), as one sentence naming each; `None`
    /// if it may. This node's own id is left out; unreadable objects
    /// are watched for changes before the start is allowed.
    fn skewed(&self, listed: &wasmkeep_cluster::upgrade::Listed) -> Option<String> {
        let served = format!("{}/{}", self.root.tenant(), self.root.app());
        let now = now_ms();
        let live = listed.nodes.iter().filter(|n| {
            n.id != self.node_id
                && wasmkeep_cluster::membership::serves(n, &served)
                && n.lease.is_some()
                && wasmkeep_cluster::membership::is_live(n, now, self.heartbeat_horizon_ms)
        });
        let outside = match &self.own_minor {
            Ok(this) => wasmkeep_cluster::upgrade::skew(*this, live),
            Err(why) => vec![why.clone()],
        };
        (!outside.is_empty()).then(|| outside.join("; "))
    }

    /// The skew check at start (ADR 0043, section 5), first half, beside
    /// the node id check: `Err(why)` if this node must not start, else
    /// the listing it judged, for [`Self::version_recheck`].
    ///
    /// A node of minor version N refuses to start while a live node of
    /// its app runs a version outside N-1 to N+1, or names one that does
    /// not parse, and names that node. Over a floor (as read before) below N-1 it
    /// also refuses unless every node of another version has stopped for sure
    /// ([`Self::over_the_floor`]).
    pub(super) async fn version_guard(
        &self,
        floor: Option<wasmkeep_cluster::app_format::floor::Minor>,
    ) -> Result<(wasmkeep_cluster::upgrade::Listed, tokio::time::Instant), String> {
        let born_late = self
            .born_late
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if let Some(why) = born_late {
            return Err(why);
        }
        let first = self.list_for_start().await;
        if let Some(why) = self.skewed(&first) {
            return Err(why);
        }
        self.over_the_floor(floor, &first)?;
        if wasmkeep_cluster::upgrade::far_below(floor, self.own_minor.clone()?) {
            tracing::info!(
                floor = %wasmkeep_cluster::app_format::floor::in_force(floor),
                "this app's upgrade floor is more than one minor version below this binary, and \
                 every node of another version has stopped: this node raises the floor to the \
                 version before its own, then serves"
            );
        }
        Ok((first, tokio::time::Instant::now()))
    }

    /// Whether this node may start over the app's upgrade floor (`floor`, as read) beside
    /// the nodes in `listed` ([`wasmkeep_cluster::upgrade::starts_over`], section 3).
    /// What is under its own id is the node id check's to judge: that one waits for a lease
    /// which may still be renewed, and this node's first write replaces it.
    fn over_the_floor(
        &self,
        floor: Option<wasmkeep_cluster::app_format::floor::Minor>,
        listed: &wasmkeep_cluster::upgrade::Listed,
    ) -> Result<(), String> {
        let this = self.own_minor.clone()?;
        let served = format!("{}/{}", self.root.tenant(), self.root.app());
        // This node's own earlier lease counts when it names an older
        // version: a node restarted in place on a newer binary.
        let registered = listed.registered_at_start(&served, &self.node_id, this);
        let others: Vec<NodeInfo> = (listed.nodes.iter())
            .filter(|n| n.id != self.node_id)
            .cloned()
            .collect();
        let judged = wasmkeep_cluster::upgrade::assess(
            &served,
            Ok(floor),
            &others,
            now_ms(),
            self.heartbeat_horizon_ms,
        );
        wasmkeep_cluster::upgrade::starts_over(floor, this, registered, &judged.nodes)
    }

    /// The skew check's second half, once the node id check passed and
    /// before the first lease write: `Some(why)` if this node must not
    /// start. The nodes are listed again, for one that became live
    /// meanwhile, and for an object under `nodes/` that does not decode:
    /// it cannot be judged by its fields, but rewritten between the two
    /// listings (or written since the first), a node this version cannot
    /// read is running. Only when the first listing (`first`, made at
    /// `at`) held such an object is the second one held back until a
    /// lease's ttl plus grace after it, the time its writer is given to
    /// show itself; a start with none is not delayed. This node's own key
    /// is the node id check's to judge.
    pub(super) async fn version_recheck(
        &self,
        floor: Option<wasmkeep_cluster::app_format::floor::Minor>,
        first: &wasmkeep_cluster::upgrade::Listed,
        at: tokio::time::Instant,
    ) -> Option<String> {
        let own = self.node_key();
        if first.unread.iter().any(|(key, _)| *key != own) {
            tokio::time::sleep_until(at + self.alarm_overdue).await;
        }
        let second = self.list_for_start().await;
        if let Some(why) = (self.skewed(&second)).or(self.over_the_floor(floor, &second).err()) {
            return Some(why);
        }
        let rewritten: Vec<&str> = second
            .rewritten(first)
            .into_iter()
            .filter(|key| *key != own)
            .collect();
        (!rewritten.is_empty()).then(|| {
            format!(
                "a node of a WasmKeep version this one cannot read runs in this cluster (`{}` \
                 holds something this version does not read, written while this node started): \
                 this version ({}) runs only beside the one before and the one after",
                rewritten.join("`, `"),
                self.own_minor
                    .as_ref()
                    .map_or_else(String::clone, ToString::to_string)
            )
        })
    }

    /// [`Self::check_identity_once`], begun again whenever a released
    /// lease it was watching is gone, or it meets the mark of a `wasmkeep
    /// cluster forget` under this node id (ADR 0043):
    /// that command replaced this id's released lease with the mark and
    /// deletes it next, without a condition, so a lease written over the
    /// mark would be deleted with it. This node never writes over a mark.
    /// It reads the key every half period until the mark is gone, then
    /// runs the whole check again, its full wait included, and so creates
    /// its lease over no object. A mark still there four times a lease's ttl
    /// plus grace after it was first read (60 s at the defaults; the
    /// command's delete follows its write at once) is one its command did
    /// not remove: the node does not start, and says to run the command
    /// again.
    pub(super) async fn check_identity(
        &self,
    ) -> (Identity, Option<Version>, Option<(String, u64)>) {
        // Whether this start met a removal: a mark under its id, or the
        // released lease it watched gone. It then watches the absent key
        // longer before it creates its lease ([`Cluster::after_removal_wait`]).
        // Also a mark that only the first read saw, before this check, and
        // that is gone by now.
        let mut met_removal = self
            .first_read
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .and_then(|early| early.found.as_ref())
            .is_some_and(|(body, _)| wasmkeep_cluster::node_lease::forgotten(body).is_some());
        loop {
            match self.forgotten_gone().await {
                Err(verdict) => return (verdict, None, None),
                Ok(waited) => met_removal |= waited,
            }
            match self.check_identity_once(met_removal).await {
                (Identity::Checking, _, _) => met_removal = true,
                checked => return checked,
            }
        }
    }

    /// Waits while this node id's key holds the mark of a `cluster forget`
    /// ([`wasmkeep_cluster::node_lease::forgotten`]), reading it every
    /// half period. `Err`: it is still there after four times a lease's ttl
    /// plus grace, with the verdict that stops the start. A read that
    /// fails proves nothing and is made again. `Ok(true)`: a mark was read.
    async fn forgotten_gone(&self) -> Result<bool, Identity> {
        let period = self.heartbeat_every;
        let key = self.node_key();
        let bound = self.alarm_overdue * 4;
        let mut until = None;
        loop {
            let marked = match self.control_keys.get(&key).await {
                Ok(found) => found.is_some_and(|(body, _)| {
                    wasmkeep_cluster::node_lease::forgotten(&body).is_some()
                }),
                Err(e) => {
                    tracing::warn!(error = %e, "reading this node id's heartbeat failed; retrying before starting");
                    tokio::time::sleep(period / 2).await;
                    continue;
                }
            };
            if !marked {
                return Ok(until.is_some());
            }
            let until = *until.get_or_insert_with(|| {
                tracing::info!("{}", forgotten_wait_message(&self.node_id, bound));
                tokio::time::Instant::now() + bound
            });
            if tokio::time::Instant::now() >= until {
                return Err(Stopped::Forgotten.identity(&format!(
                    "`{key}` holds the mark of a `wasmkeep cluster forget` that did not finish, \
                     and this node never writes over it: run `wasmkeep cluster forget {}` \
                     again, then start this node",
                    self.node_id
                )));
            }
            tokio::time::sleep(period / 2).await;
        }
    }

    /// From when (ms, this clock) this process may follow at once the one that left
    /// `body`: its stop was complete, and it is out of the data directory, which this
    /// process holds for itself.
    fn follows_at_once_from(&self, body: &[u8]) -> Option<u64> {
        wasmkeep_cluster::node_lease::follows_at_once_from_ms(body, &self.lease_config)
            .filter(|_| self.data_dir_held)
    }

    /// Whether another process runs with this node id, checked before this
    /// one writes its first node lease; with the version of the object to
    /// condition that write on (`None`: there is none, create it) and, if
    /// that object is a node lease naming an instance, its instance and
    /// `written_at` (the predecessor that write replaces).
    /// [`Identity::Checking`]: a read found the mark of a `cluster forget`,
    /// or the released lease read before is gone, and nothing was judged
    /// ([`Self::check_identity`] begins again).
    ///
    /// The object is read (a versioned GET) every half period, and at the end, for at least
    /// a lease's ttl plus grace from the first read in every case, even
    /// when there is none (ADR 0020, section 1): a process whose object was
    /// deleted while it still ran is given time to show itself. A running
    /// process rewrites it: taken. A `fenced` or `released` object, or such
    /// a write over the process first read, is not another process: that
    /// one lapsed once the object's kept `written_at` is ttl plus grace old
    /// on this clock, and the check goes on then. An unreadable object is
    /// watched for the whole ttl plus grace without trusting its fields.
    /// Unchanged through a successful read at the end: the predecessor
    /// stopped, and this one goes on. Failed reads are retried and never
    /// count as unchanged; nothing is claimed meanwhile.
    ///
    /// Any read, the first or a later one, that shows a fence naming this
    /// process's own instance stops the start, with the fenced verdict
    /// ([`own_end`]): an instance never writes `live` after its own fence
    /// (ADR 0020, amendment of 2026-11-29). A backstop: the first write
    /// already stops the start when its condition fails after a try that
    /// got no answer, the one way such a fence comes about.
    async fn check_identity_once(
        &self,
        met_removal: bool,
    ) -> (Identity, Option<Version>, Option<(String, u64)>) {
        let period = self.heartbeat_every;
        let key = self.node_key();
        // The mark of a `cluster forget` is never judged, and never the
        // object a first write is conditioned on.
        let forgotten = |found: &Option<(Vec<u8>, Version)>| {
            found
                .as_ref()
                .is_some_and(|(body, _)| wasmkeep_cluster::node_lease::forgotten(body).is_some())
        };
        let read = async || loop {
            match self.control_keys.get(&key).await {
                Ok(found) => return found,
                Err(e) => {
                    tracing::warn!(error = %e, "reading this node id's heartbeat failed; retrying before starting");
                    tokio::time::sleep(period / 2).await;
                }
            }
        };
        let decode = |body: &[u8]| NodeInfo::decode(body).filter(|i| i.id == self.node_id);
        let ttl_grace = u64::try_from(self.alarm_overdue.as_millis()).unwrap_or(u64::MAX);
        // When a process whose last live write was at `written_at` lapsed
        // for sure, as a moment on this node's clock: `written_at + ttl +
        // grace` (now, if that passed).
        let lapsed_at =
            |written_at: u64| no_sooner_than(written_at.saturating_add(ttl_grace), now_ms);
        let at_ms = |ms: u64| no_sooner_than(ms, now_ms);
        let window = wasmkeep_cluster::node_lease::fence_window_ms(&self.lease_config);
        let own = self.membership.instance();
        // The wait counts from the answer to the first read, also of one made before this
        // check was ready to run: a process that writes the lease since shows at the next
        // read, as one that writes it between two reads here, and what it wrote then has a
        // wait of its own.
        let early = self
            .first_read
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .filter(|early| !met_removal && !forgotten(&early.found));
        let (mut last, began) = match early {
            Some(early) => (early.found.clone(), early.at),
            None => (read().await, tokio::time::Instant::now()),
        };
        if forgotten(&last) {
            return (Identity::Checking, None, None);
        }
        if let Some(verdict) = own_end(&self.node_id, own, &last) {
            return (verdict, None, None);
        }
        // The lease's ttl plus grace in every case, also with no object: a
        // process whose object was deleted while it ran is given time to
        // show itself.
        let mut deadline = began + self.alarm_overdue;
        // After a removal, over no object: the client's whole request
        // budget more, so that removal's delete, if the network holds it,
        // lands before this lease is created (ADR 0020, amendment of
        // 2026-11-27).
        if met_removal && last.is_none() {
            deadline = began + self.after_removal_wait;
        }
        // The process the first read names, if live.
        let mut first_instance = None;
        if let Some((body, _)) = &last {
            // A fence an operator created over a deleted object (no
            // instance, no payload): the first write lands no earlier than
            // its `written_at` plus twice the skew on this clock, so this
            // process's bodies are dated after it as `older_than` orders
            // them (ADR 0020, amendment on lease reads).
            if let Some(o) =
                NodeLeaseObject::decode(body).filter(wasmkeep_cluster::node_lease::created_fence)
            {
                deadline = deadline.max(at_ms(o.written_at_ms.saturating_add(window)));
            }
            match decode(body) {
                // A node lease (ADR 0020): its process acts only until its
                // last write's `written_at + ttl - safety`, and any write of
                // its own changes the object, so watching it unchanged for
                // ttl plus grace from the first read is enough.
                Some(i) if i.lease == Some(NodeState::Live) => {
                    first_instance.clone_from(&i.instance);
                }
                // Fenced or released: no write of that process can land any
                // more; it lapsed once its kept `written_at` is that old.
                // At once if it was released by a stop that was complete: no
                // request of that process can land any more either.
                Some(i) => {
                    deadline = self
                        .follows_at_once_from(body)
                        .map_or_else(|| lapsed_at(i.written_at_ms), at_ms);
                }
                // A format this version cannot read: watched for the whole
                // wait (at least until it would have stopped being live, had
                // it been one).
                None => {
                    deadline =
                        deadline.max(began + Duration::from_millis(self.heartbeat_horizon_ms));
                }
            }
        }
        let wait = deadline.saturating_duration_since(tokio::time::Instant::now());
        tracing::info!(
            wait_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
            "{}",
            checking_message(&self.node_id, wait)
        );
        loop {
            // No longer than what is left: a predecessor that lapsed long ago is
            // read again at once. A write in between makes this one's first lease
            // write fail, which is conditional on the version read last.
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            tokio::time::sleep((period / 2).min(left)).await;
            let now = read().await;
            if forgotten(&now) {
                return (Identity::Checking, None, None);
            }
            if let Some(verdict) = own_end(&self.node_id, own, &now) {
                return (verdict, None, None);
            }
            // A released or fenced node lease that is gone: `cluster
            // forget` or the live nodes' removal removed it (its mark is
            // there for less than the time between two reads; the live
            // nodes remove fenced leases too, from 0.15), or an operator
            // deleted it. Its process stopped or was fenced, and its
            // conditional writes are refused, so this is no other writer:
            // the check runs again from its first read, over no object,
            // with its full wait. A live lease, or a heartbeat from before
            // node leases, that goes absent keeps the deleted verdict.
            if now.is_none()
                && last
                    .as_ref()
                    .and_then(|(body, _)| NodeLeaseObject::decode(body))
                    .is_some_and(|o| matches!(o.state, NodeState::Released | NodeState::Fenced))
            {
                tracing::info!(
                    "node id {}'s ended lease was removed during the start check; checking again",
                    self.node_id
                );
                return (Identity::Checking, None, None);
            }
            let changed = now.as_ref().map(|(body, _)| body) != last.as_ref().map(|(body, _)| body);
            if changed {
                // A fence or a release over the process first read: that
                // process stopped writing, not another one started.
                // Over no object: an operator's fence (`cluster fence`
                // writes one with no instance) ends nothing more than the
                // absence did, and is not a twin either.
                let ended = now
                    .as_ref()
                    .and_then(|(body, _)| NodeLeaseObject::decode(body))
                    .filter(|o| {
                        o.state != NodeState::Live
                            && ((first_instance.is_some() && o.instance == first_instance)
                                || (last.is_none() && o.instance.is_none()))
                    });
                if let Some(o) = ended {
                    // It lapsed once its kept `written_at` is ttl plus grace
                    // old: the check goes on then (ADR 0020, section 1),
                    // and no sooner. The wait that began with the first read
                    // is over: that process may have renewed its lease since,
                    // unseen, up to its end. Ttl plus grace from now at most,
                    // whatever its clock said. Any later change is another
                    // writer.
                    // At once if it says that its stop was complete.
                    let at_once = now
                        .as_ref()
                        .and_then(|(body, _)| self.follows_at_once_from(body));
                    let own_wait = at_once
                        .map_or_else(|| lapsed_at(o.written_at_ms), at_ms)
                        .min(tokio::time::Instant::now() + self.alarm_overdue);
                    // An operator's fence ends nothing more than the absence
                    // did, whose wait goes on.
                    deadline = if o.instance.is_none() {
                        deadline.max(own_wait)
                    } else {
                        own_wait
                    };
                    // An operator's fence over no object: the first write
                    // lands no earlier than its `written_at` plus twice the
                    // skew, as for one read first.
                    if o.instance.is_none() {
                        let fenced = at_ms(o.written_at_ms.saturating_add(window));
                        // Logged only when the fence is what holds the
                        // first write back.
                        if fenced > deadline {
                            deadline = fenced;
                            tracing::info!(
                                "{}",
                                fence_wait_message(
                                    &self.node_id,
                                    "was written during the start check",
                                    deadline.saturating_duration_since(tokio::time::Instant::now()),
                                )
                            );
                        }
                    }
                    first_instance = None;
                } else {
                    // Classified as a lease write's re-read classifies it.
                    let body = now.as_ref().map(|(body, _)| body.as_slice());
                    let verdict = Stopped::of(wasmkeep_cluster::node_lease::LostCause::of(body));
                    if verdict == Stopped::Twin {
                        let info = body.and_then(decode);
                        let address = info.as_ref().map_or("an unknown address", |i| &i.address);
                        let why =
                            written_at_start_message(&self.node_id, address, self.alarm_overdue);
                        return (Stopped::WrittenAtStart.identity(&why), None, None);
                    }
                    let by = match body {
                        Some(body) => match decode(body) {
                            Some(i) => format!("advertised at {}", i.address),
                            None => {
                                "in an object this version cannot read as a heartbeat".to_owned()
                            }
                        },
                        None => "the object was removed meanwhile".to_owned(),
                    };
                    return (
                        verdict.identity(&format!(
                            "node {}'s heartbeat was changed by another writer ({by}) while this \
                             one started: stop any other process with the same --node-id, or \
                             give this node an id of its own",
                            self.node_id
                        )),
                        None,
                        None,
                    );
                }
            }
            last = now;
            // Over a created fence, on the clock that dates the first write
            // (the wait above runs on the monotonic one).
            if tokio::time::Instant::now() >= deadline
                && let Some((body, _)) = &last
                && let Some(o) = NodeLeaseObject::decode(body)
                    .filter(wasmkeep_cluster::node_lease::created_fence)
                && now_ms() < o.written_at_ms.saturating_add(window)
            {
                deadline = at_ms(o.written_at_ms.saturating_add(window));
                tracing::info!(
                    "{}",
                    fence_wait_message(
                        &self.node_id,
                        "is dated ahead of this clock",
                        deadline.saturating_duration_since(tokio::time::Instant::now()),
                    )
                );
                continue;
            }
            if tokio::time::Instant::now() >= deadline {
                // Of the very version that the first write is conditioned on.
                *self.witness_said.lock().unwrap_or_else(|p| p.into_inner()) = last
                    .as_ref()
                    .and_then(|(body, _)| decode(body))
                    .map(|i| i.witness_says.all(i.witness_store))
                    .unwrap_or_default();
                // Format 3 only: a process of an older version writes
                // without conditions, so a copy of its body proves nothing.
                let replaced = last
                    .as_ref()
                    .and_then(|(body, _)| decode(body))
                    .filter(|i| i.lease.is_some())
                    .and_then(|i| Some((i.instance?, i.written_at_ms)));
                return (Identity::Unique, last.map(|(_, version)| version), replaced);
            }
        }
    }
}

/// The moment `ms` of the wall clock that `wall` reads, as an instant to wait for (now, if
/// it passed). The wall clock first: a process that stands still between the two then
/// waits longer, and never goes on too early.
fn no_sooner_than(ms: u64, wall: impl FnOnce() -> u64) -> tokio::time::Instant {
    let left = Duration::from_millis(ms.saturating_sub(wall()));
    tokio::time::Instant::now() + left
}

/// The verdict that stops a start whose check read `found`, if it is a
/// fence naming this process's own instance (`own`): a first lease write
/// of this process landed without an answer and was fenced (a peer's
/// fence once it was ttl plus grace old, an operator's `cluster fence`)
/// before this process confirmed it. That instance never writes `live`
/// again: peers that read the fence rank every later `live` body of it as
/// older (ADR 0020, amendment of 2026-11-29). The process exits; the next
/// one, under an instance of its own, replaces the fence as a stopped
/// predecessor's. A `released` body of this instance is not looked for:
/// only this process writes one, after its start.
fn own_end(node: &str, own: Option<&str>, found: &Option<(Vec<u8>, Version)>) -> Option<Identity> {
    let own = own?;
    let (body, _) = found.as_ref()?;
    let o = NodeLeaseObject::decode(body)?;
    if o.state != NodeState::Fenced || o.instance.as_deref() != Some(own) {
        return None;
    }
    Some(Stopped::Fenced.identity(&format!(
        "node {node}'s first lease write, under this process's instance {own}, landed without an \
         answer and was fenced before this process confirmed it; this instance never writes \
         its lease again: start the node again (the next process has an instance of its own)"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A process that stands still between its two clocks waits longer for it, never less.
    #[test]
    fn a_pause_between_the_two_clocks_shortens_no_wait() {
        let pause = Duration::from_millis(80);
        let before = tokio::time::Instant::now();
        let until = no_sooner_than(5_100, || {
            let now = 5_000;
            std::thread::sleep(pause);
            now
        });
        assert!(until - before >= Duration::from_millis(100) + pause);
    }

    /// A fence naming this process's instance stops the start, with the
    /// fenced verdict; one naming another instance, a live or released
    /// body of this one, an operator's fence with no instance and no
    /// object do not.
    #[test]
    fn only_an_end_of_this_instance_stops_the_start() {
        use wasmkeep_cluster::node_lease::NodeLeaseObject;
        let body = |state, instance: Option<&str>| {
            Some((
                NodeLeaseObject {
                    state,
                    instance: instance.map(str::to_owned),
                    written_at_ms: 1_000,
                }
                .encode_with(&[]),
                Version("1".into()),
            ))
        };
        let stopped = |found| match own_end("a", Some("me"), &found) {
            Some(Identity::Taken(verdict, why)) => {
                assert!(why.contains("instance me"), "{why}");
                Some(verdict)
            }
            Some(other) => panic!("{other:?}"),
            None => None,
        };
        assert_eq!(
            stopped(body(NodeState::Fenced, Some("me"))),
            Some(Stopped::Fenced)
        );
        assert_eq!(stopped(body(NodeState::Released, Some("me"))), None);
        assert_eq!(stopped(body(NodeState::Live, Some("me"))), None);
        assert_eq!(stopped(body(NodeState::Fenced, Some("other"))), None);
        assert_eq!(stopped(body(NodeState::Released, Some("other"))), None);
        assert_eq!(stopped(body(NodeState::Fenced, None)), None);
        assert_eq!(stopped(None), None);
        assert!(own_end("a", None, &body(NodeState::Fenced, Some("me"))).is_none());
    }

    /// One line when the start check begins, with the node id and the
    /// wait in seconds, and one once the node is ready.
    #[test]
    fn the_start_check_says_how_long_and_when_it_is_done() {
        assert_eq!(
            checking_message("a", Duration::from_millis(14_999)),
            "checking that no other process runs node id a; ready in about 15 s"
        );
        assert_eq!(
            checking_message("b", Duration::from_millis(3_200)),
            "checking that no other process runs node id b; ready in about 4 s"
        );
        assert_eq!(
            checking_message("c", Duration::ZERO),
            "checking that no other process runs node id c; ready in about 0 s"
        );
        assert_eq!(
            checked_message("a"),
            "no other process runs node id a: ready to take actors"
        );
    }
}
