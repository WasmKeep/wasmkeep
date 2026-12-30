//! ADR 0051, sections 5, 7 and 8: the end of a data key rotation, or of a
//! conversion, against uploads that take their time. One actor on three nodes,
//! its history written under the number that each node knows of, and an operator
//! who rotates again and again and raises the oldest number accepted. Now and
//! then nobody asks for the actor, or another one begins in its place.
//!
//! Real: what a node says it seals under (`sealed_state::Writing`), and when
//! nothing older can come from any node lease (`sealed_state::Quiet`). Modelled:
//! the bucket, the leases, the uploads, the witness, the pass that seals old
//! history again.
//!
//! Uploads take from a second to longer than any wait of the operator's; their
//! first try may land unanswered, and they are sent again with the same bytes.
//! Nodes stop (crash, or a clean stop), start again, and are paused. Once its lease
//! is over a node sends nothing more, but what had left it by then may land for two
//! minutes. Another takes the actor over meanwhile. Now and then the witness is lost,
//! and only the owner that gave the actor up has kept what it held: that one brings it
//! home. A node that comes back says what it said before in its first heartbeat, and
//! reads the line before it takes anything.
//!
//! The pass that seals old history again writes a segment and a snapshot, and deletes
//! what lies below a retention window later: under that hold, or under the next if it
//! wrote nothing, and otherwise it writes once more. An actor that was deleted it
//! deletes once more, or that one would count as living from then on.
//!
//! Now and then the whole app is put back as a backup had it, objects in the clear or
//! under old numbers and deleted actors included, and a rotation follows.
//!
//! - Nothing lands under a number below the oldest accepted, or in the clear
//!   once only sealed objects are.
//! - Every acknowledged write is in the bucket or on its witness, under a number
//!   that the app takes, whoever holds the actor.
//! - An upload whose first try landed is not taken for another writer's.
//! - The mutants are caught: a node that says the number it read; an operator who
//!   asks live nodes only, or who does not wait for the requests on the wire; a
//!   taker that sends a witness's tail as it is; a sealing at each attempt.
//! - An object that is let through late takes no history with it. The pass that
//!   seals old history again leaves a snapshot at or above any that an earlier
//!   holder still sends, so the late one is never what a collection relies on. And
//!   a witness's sweep does not drop the bytes it holds because the late object has
//!   the same: caught if it does.
//!
//! - A machine whose clock stood still sends one small upload after it wakes, under
//!   whatever number, and tells its client that it is kept, as long as nobody took the
//!   actor over. The restore leaves out what the app takes no more, by the rule of the
//!   real one (`local_heads::may_be_needed`), and only if the rest is whole: the actor
//!   opens without it, or stays closed where a write that was acknowledged is in it. None
//!   goes without a word. That the pass took the actor over before the end of the
//!   rotation makes such an object the last of its history hardly ever: only of an actor
//!   that had nothing else in the bucket yet. A restore that opens all the same is caught.
#![cfg(madsim)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::{BTreeMap, BTreeSet};

use wasmkeep_cluster::lease::LeaseConfig;
use wasmkeep_cluster::local_heads::{Requirement, may_be_needed};
use wasmkeep_cluster::node_lease::NodeState;
use wasmkeep_cluster::recorded_head::{Completeness, Position};
use wasmkeep_cluster::replication::SegmentId;
use wasmkeep_cluster::sealed_state::{LATE_MS, LeaseSeen, Quiet, SealedState, Writing};
use wasmkeep_sim::rng::Rng;

fn seeds() -> u64 {
    std::env::var("WASMKEEP_SIM_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200)
}

/// Seconds. A lease lapses after this without a renewal.
const LEASE: u64 = 15;
/// The longest that what had left a process may still land.
const LATE: u64 = LATE_MS / 1_000;
/// The retention window.
const WINDOW: u64 = 120;
/// How long a run goes on.
const RUN: u64 = 6_000;

const LANDED_BELOW: &str = "an object landed that the app takes no more";
const LOST: &str = "an acknowledged write is gone";
const UNREADABLE: &str = "an acknowledged write cannot be read";
const CONFLICT: &str = "an upload took its own object for another's";
const LIVES: &str = "a deleted actor counts as living";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mutation {
    None,
    /// A node says the number it read, whatever it still has to send.
    SaysWhatItRead,
    /// The operator asks the live nodes only.
    LiveOnly,
    /// The operator does not wait for the requests on the wire.
    NoWait,
    /// A taker sends what a witness held as it is.
    TailAsItIs,
    /// [`Self::LiveOnly`], and a witness's sweep counts any object that has the
    /// bytes it holds, taken by the app or not.
    LiveOnlySweepingBytes,
    /// Each attempt seals again.
    SealsEachAttempt,
    /// The pass writes a deleted actor as any other.
    WritesOverADelete,
    /// Not a mutant: a machine whose clock stood still while it was paused.
    ClockStoodStill,
    /// That machine, and a restore that leaves out whatever the app takes no more.
    ClockStoodStillAndAllIsLeftOut,
}

impl Mutation {
    fn clock_stands_still(self) -> bool {
        matches!(
            self,
            Self::ClockStoodStill | Self::ClockStoodStillAndAllIsLeftOut
        )
    }
}

impl Key {
    fn id(self) -> SegmentId {
        let (Self::Segment { txid, generation } | Self::Snapshot { txid, generation }) = self;
        SegmentId { generation, txid }
    }
}

/// An object, as far as this model tells them apart: by its sealing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Object {
    under: Option<u64>,
    sealing: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Key {
    Segment {
        txid: u64,
        generation: u64,
    },
    /// Of every write up to `txid`.
    Snapshot {
        txid: u64,
        generation: u64,
    },
}

#[derive(Debug, Clone)]
struct Upload {
    key: Key,
    object: Object,
    generation: u64,
    /// When its request reaches the bucket.
    lands: u64,
    /// Its first try's answer is lost: it is sent again.
    unanswered: bool,
}

#[derive(Debug, Clone, Default)]
struct Node {
    /// `None`: stopped.
    running: bool,
    paused_until: u64,
    renewed: u64,
    /// The line it read: the number, and when it reads the next.
    reads_at: u64,
    writing: Writing,
    read: Option<u64>,
    uploads: Vec<Upload>,
    /// Its lease object: its state, what it said last, when it was written, and by
    /// which of its processes.
    object: Option<LeaseObject>,
    process: u64,
}

#[derive(Debug, Clone)]
struct LeaseObject {
    state: NodeState,
    said: SealedState,
    written: u64,
    process: String,
}

impl LeaseObject {
    fn end(&mut self, state: NodeState, now: u64) {
        (self.state, self.written) = (state, now);
    }
}

/// The actor's ownership record.
#[derive(Debug, Clone, Default)]
struct Record {
    holder: Option<usize>,
    generation: u64,
    /// The tenure whose writes a witness may hold.
    witness: Option<u64>,
    /// Where the acknowledged writes of a hold ended.
    head: Option<Requirement>,
}

/// What a backup of the app has.
#[derive(Debug, Clone)]
struct Backup {
    bucket: BTreeMap<Key, Object>,
    acknowledged: BTreeSet<u64>,
    head: u64,
    deleted: Option<u64>,
    oldest: Option<u64>,
}

/// Where a rotation, or the conversion, is.
#[derive(Debug, Clone)]
enum Step {
    Idle,
    /// `current` moved: until nothing older can come from any node. Looked at again
    /// at that time.
    Waiting(Quiet, u64),
    /// So it is.
    Reported,
}

struct World {
    mutation: Mutation,
    rng: Rng,
    now: u64,
    nodes: Vec<Node>,
    record: Record,
    bucket: BTreeMap<Key, Object>,
    /// Requests of processes that are gone: they land by then, or never.
    on_the_wire: Vec<(u64, Key, Object)>,
    /// What the witness holds, by tenure and transaction.
    witness: BTreeMap<(u64, u64), Object>,
    /// Whose tenure that is.
    owner: Option<usize>,
    /// It does not open, until its operator has put that right: not in this run.
    closed: bool,
    /// The witness is lost: what it held is with that owner alone.
    witness_lost: bool,
    /// When each object landed.
    landed: BTreeMap<Key, u64>,
    acknowledged: BTreeSet<u64>,
    head: u64,
    /// The delete that the actor ended with, where nothing was written since.
    deleted: Option<u64>,
    backup: Option<Backup>,
    sealings: u64,
    /// `state-keys/current`: `None` until the app is sealed.
    line: Option<u64>,
    /// The oldest number accepted; `None`: plain objects too.
    oldest: Option<u64>,
    step: Step,
    /// Until then nobody asks for the actor: it is not taken over, and writes
    /// nothing.
    quiet_until: u64,
    /// Until then the bucket takes minutes for a segment: what is acknowledged is
    /// on the witness alone.
    slow_until: u64,
    out: Outcome,
}

#[derive(Debug, Default)]
struct Outcome {
    violation: Option<&'static str>,
    rotations: usize,
    takeovers: usize,
    tails: usize,
    pauses: usize,
    /// Rotations that ended over a node that had said nothing.
    silent: usize,
    late: usize,
    resent: usize,
    held_back: usize,
    actors: usize,
    /// Tails that the app would not have taken as they were.
    rescued: usize,
    /// Of those, brought home by the owner that had kept them.
    kept: usize,
    /// First heartbeats of a node that came back and said an older number.
    older: usize,
    /// Collections that waited for the window, and those by the hold after.
    waited: usize,
    by_the_next: usize,
    /// Deleted actors that the pass deleted once more, and restores of the whole app that
    /// brought a deleted one back.
    deleted_again: usize,
    brought_back: usize,
    /// Restores that left an object out, and actors that did not open for one.
    left_out: usize,
    closed: usize,
}

impl World {
    fn new(seed: u64, mutation: Mutation) -> Self {
        let mut world = Self {
            mutation,
            rng: Rng::new(seed),
            now: 0,
            nodes: (0..3)
                .map(|_| Node {
                    running: true,
                    ..Node::default()
                })
                .collect(),
            record: Record::default(),
            bucket: BTreeMap::new(),
            on_the_wire: Vec::new(),
            witness: BTreeMap::new(),
            owner: None,
            closed: false,
            witness_lost: false,
            landed: BTreeMap::new(),
            acknowledged: BTreeSet::new(),
            head: 0,
            deleted: None,
            backup: None,
            sealings: 0,
            line: None,
            oldest: None,
            step: Step::Idle,
            quiet_until: 0,
            slow_until: 0,
            out: Outcome::default(),
        };
        // A node writes its lease before it does anything.
        for node in 0..3 {
            world.heartbeat(node);
        }
        world
    }

    fn violate(&mut self, what: &'static str) {
        self.out.violation.get_or_insert(what);
    }

    /// Whether the app takes an object made under `under`.
    fn takes(&self, under: Option<u64>) -> bool {
        // `None` is below every number.
        self.oldest.is_none() || under >= self.oldest
    }

    fn valid(&self, node: usize) -> bool {
        let n = &self.nodes[node];
        n.running && n.paused_until <= self.now && self.now < n.renewed + LEASE
    }

    fn holds(&self, node: usize) -> bool {
        self.record.holder == Some(node) && self.valid(node)
    }

    /// An object made now by `node`, for `key`.
    fn make(&mut self, node: usize, key: Key, seconds: u64) -> Object {
        self.sealings += 1;
        let under = self.nodes[node].writing.begin();
        let object = Object {
            under,
            sealing: self.sealings,
        };
        let upload = Upload {
            key,
            object,
            generation: self.record.generation,
            lands: self.now + 1 + self.rng.below(seconds),
            unanswered: self.rng.chance(20),
        };
        self.nodes[node].uploads.push(upload);
        object
    }

    /// A request reaches the bucket: a create, refused if the name is taken.
    /// Whether what is there now is `object`.
    fn land(&mut self, key: Key, object: Object) -> bool {
        if let Some(there) = self.bucket.get(&key) {
            return *there == object;
        }
        if !self.takes(object.under) {
            self.out.late += 1;
            // Of the paused node alone is that a mutant's doing: the real rule
            // lets none through.
            self.violate(LANDED_BELOW);
        }
        self.bucket.insert(key, object);
        self.landed.insert(key, self.now);
        true
    }

    /// The lease under which `node` began its uploads is over: asked each time a
    /// request goes on, all of them are given up.
    fn give_up(&mut self, node: usize) {
        let uploads = std::mem::take(&mut self.nodes[node].uploads);
        if self.mutation.clock_stands_still() {
            let small = |upload: &&Upload| matches!(upload.key, Key::Segment { .. });
            if let Some(upload) = uploads.iter().filter(small).min_by_key(|u| u.key) {
                let landed = self.land(upload.key, upload.object);
                // By its own clock its lease is valid: it says that the write is kept. If
                // another took the actor over, it is on no line that anybody reads: the
                // limit of every lease, sealed or not.
                let holds =
                    self.record.holder == Some(node) && self.record.generation == upload.generation;
                if landed && holds {
                    self.acknowledged.insert(upload.key.id().txid);
                }
            }
        }
        for upload in uploads {
            self.nodes[node].writing.end(upload.object.under);
        }
    }

    fn uploads(&mut self, node: usize) {
        if !self.nodes[node].running || self.nodes[node].paused_until > self.now {
            return;
        }
        if !self.valid(node) {
            return self.give_up(node);
        }
        let mut left = Vec::new();
        for mut upload in std::mem::take(&mut self.nodes[node].uploads) {
            if upload.lands > self.now {
                left.push(upload);
                continue;
            }
            let ours = self.land(upload.key, upload.object);
            if upload.unanswered {
                upload.unanswered = false;
                upload.lands = self.now + 1 + self.rng.below(30);
                self.out.resent += 1;
                if self.mutation == Mutation::SealsEachAttempt {
                    self.sealings += 1;
                    upload.object.sealing = self.sealings;
                }
                left.push(upload);
                continue;
            }
            self.nodes[node].writing.end(upload.object.under);
            let held = self.holds(node) && upload.generation == self.record.generation;
            match upload.key {
                Key::Segment { txid, .. } if held => {
                    if ours {
                        self.acknowledged.insert(txid);
                        self.head = self.head.max(txid);
                        self.witness.remove(&(upload.generation, txid));
                    } else {
                        self.violate(CONFLICT);
                    }
                }
                Key::Snapshot { txid, generation } if held => {
                    self.collect(txid, generation);
                }
                _ => {}
            }
        }
        self.nodes[node].uploads.extend(left);
    }

    /// The holder deletes what the snapshot at `txid` covers, if it may.
    fn collect(&mut self, txid: u64, generation: u64) {
        let snapshot = Key::Snapshot { txid, generation };
        let Some(object) = self.bucket.get(&snapshot) else {
            return;
        };
        if !self.takes(object.under) {
            return;
        }
        self.bucket.retain(|key, _| match key {
            Key::Segment { txid: at, .. } => *at > txid,
            Key::Snapshot { txid: at, .. } => *at >= txid,
        });
    }

    /// The witness drops a segment that the bucket has: the same bytes, in an object
    /// that the app takes.
    fn sweep(&mut self) {
        let any = self.mutation == Mutation::LiveOnlySweepingBytes;
        let oldest = self.oldest;
        let bucket = &self.bucket;
        self.witness.retain(|(generation, txid), held| {
            let key = Key::Segment {
                txid: *txid,
                generation: *generation,
            };
            let taken = |there: &Object| any || oldest.is_none() || there.under >= oldest;
            let landed = bucket.get(&key).filter(|there| taken(there));
            landed != Some(held)
        });
    }

    /// Any holder's: an idle pass, which knows a snapshot by its name.
    fn idle_pass(&mut self) {
        let snapshots = self.bucket.keys().filter_map(|key| match key {
            Key::Snapshot { txid, generation } => Some((*txid, *generation)),
            Key::Segment { .. } => None,
        });
        if let Some((txid, generation)) = snapshots.max() {
            self.collect(txid, generation);
        }
    }

    fn heartbeat(&mut self, node: usize) {
        let line = self.line;
        let now = self.now;
        let n = &mut self.nodes[node];
        // An epoch that begins reads the line before anything is acquired.
        let begins = now >= n.renewed + LEASE;
        let before = n.writing.seals();
        if (n.reads_at <= now || begins) && n.read != line {
            n.read = line;
            n.writing.set(line);
        }
        let seals = if self.mutation == Mutation::SaysWhatItRead {
            n.read
        } else if begins {
            // Its first heartbeat goes out before it reads.
            self.out.older += usize::from(before < line);
            before
        } else {
            n.writing.seals()
        };
        let said = SealedState {
            seals,
            ..SealedState::default()
        };
        n.renewed = now;
        n.object = Some(LeaseObject {
            state: NodeState::Live,
            said,
            written: now,
            process: n.process.to_string(),
        });
    }

    /// `node` takes the actor: from nobody, or from a holder whose lease lapsed,
    /// which it fences.
    fn take(&mut self, node: usize) {
        if self.closed {
            return;
        }
        if self.witness_lost && self.owner != Some(node) {
            return;
        }
        let from = self.record.holder;
        if let Some(from) = from {
            if from == node || self.valid(from) || self.now < self.nodes[from].renewed + LEASE {
                return;
            }
            self.out.takeovers += 1;
            let now = self.now;
            if let Some(object) = &mut self.nodes[from].object {
                object.end(NodeState::Fenced, now);
            }
        }
        if let Some(tenure) = self.record.witness {
            let held: Vec<_> = self
                .witness
                .iter()
                .filter(|((generation, _), _)| *generation == tenure)
                .map(|((_, txid), object)| (*txid, *object))
                .collect();
            for (txid, mut object) in held {
                // Under the number that this node reads, which may be behind.
                let read = self.nodes[node].read;
                let rescued = usize::from(!self.takes(object.under));
                self.out.rescued += rescued;
                self.out.kept += rescued * usize::from(self.witness_lost);
                if object.under != read && self.mutation != Mutation::TailAsItIs {
                    self.sealings += 1;
                    object = Object {
                        under: read,
                        sealing: self.sealings,
                    };
                }
                let key = Key::Segment {
                    txid,
                    generation: tenure,
                };
                // One that the app takes no more has the name: the takeover waits
                // until its operator has moved it aside.
                if self
                    .bucket
                    .get(&key)
                    .is_some_and(|there| !self.takes(there.under))
                {
                    self.bucket.remove(&key);
                }
                // Another object there holds the same file: the owner's, whose
                // upload landed, or an earlier taker's.
                self.land(key, object);
                self.head = self.head.max(txid);
                self.out.tails += 1;
            }
            self.witness
                .retain(|(generation, _), _| *generation != tenure);
        }
        self.witness_lost = false;
        // After a crash the recorded head is that of the hold before.
        let crashed = from.is_some();
        let floor = self.record.head.map(|head| Requirement {
            completeness: if crashed {
                Completeness::LowerBound
            } else {
                head.completeness
            },
            ..head
        });
        if !self.opens(floor) {
            return;
        }
        // The restore lists what landed since.
        let listed = self.bucket.iter().filter(|(_, o)| self.takes(o.under));
        let last = listed.map(|(key, _)| key.id().txid);
        self.head = self.head.max(last.max().unwrap_or(0));
        self.record = Record {
            holder: Some(node),
            generation: self.record.generation + 1,
            witness: None,
            head: floor.map(|head| Requirement {
                completeness: Completeness::LowerBound,
                ..head
            }),
        };
        self.check();
    }

    /// Whether the actor's history opens: without what the app takes no more, if the rest is
    /// whole and none of that may hold an acknowledged write.
    fn opens(&mut self, floor: Option<Requirement>) -> bool {
        let of = |taken: bool| -> Vec<Key> {
            let objects = self.bucket.iter();
            let objects = objects.filter(|(_, o)| self.takes(o.under) == taken);
            objects.map(|(key, _)| *key).collect()
        };
        let (left, rest) = (of(false), of(true));
        if left.is_empty() {
            return true;
        }
        let ids: Vec<SegmentId> = left.iter().map(|key| key.id()).collect();
        let head = rest.iter().map(|key| key.id());
        let head = head.max_by_key(|id| (id.generation, id.txid));
        // What the same hold wrote after it was built on it, unless a snapshot covers both.
        let gap = left.iter().any(|key| {
            let id = key.id();
            let segment = matches!(key, Key::Segment { .. });
            let after = |key: &Key| match key {
                Key::Segment { txid, generation } => {
                    *generation == id.generation && *txid > id.txid
                }
                Key::Snapshot { .. } => false,
            };
            let covers = |key: &Key| match key {
                Key::Snapshot { txid, .. } => *txid >= id.txid,
                Key::Segment { .. } => key.id() == id,
            };
            segment && rest.iter().any(after) && !rest.iter().any(covers)
        });
        let recorded = floor.map(|floor| floor.head);
        let reaches = match recorded {
            Some(Position::Known { txid, .. }) => rest.iter().any(|key| key.id().txid >= txid),
            _ => true,
        };
        let opens =
            head.is_some_and(|head| reaches && !gap && !may_be_needed(&ids, head, floor.as_ref()));
        if opens || self.mutation == Mutation::ClockStoodStillAndAllIsLeftOut {
            self.out.left_out += 1;
            return true;
        }
        self.closed = true;
        self.out.closed += 1;
        false
    }

    /// Ends a hold that has nothing on its way: the record says where it ended.
    fn release(&mut self) {
        let ids = self.bucket.iter().filter(|(_, o)| self.takes(o.under));
        let ids = ids
            .map(|(key, _)| key.id())
            .filter(|id| id.txid == self.head);
        let last = ids.max_by_key(|id| id.generation);
        self.record.head = last.map(|id| Requirement {
            head: Position::Known {
                generation: id.generation,
                txid: id.txid,
                checksum: 0,
            },
            set_at: self.record.generation,
            completeness: Completeness::Complete,
            in_bucket: None,
        });
        self.record.holder = None;
    }

    /// Every acknowledged write, wherever it is.
    fn check(&mut self) {
        let mut violation = None;
        // It is there, and the actor waits for its operator.
        if self.closed {
            return;
        }
        for txid in &self.acknowledged {
            let covering = self.bucket.iter().filter(|(key, _)| match key {
                Key::Segment { txid: at, .. } => at == txid,
                Key::Snapshot { txid: at, .. } => at >= txid,
            });
            let held = self.witness.iter().filter(|((_, at), _)| at == txid);
            let all: Vec<Object> = covering
                .map(|(_, object)| *object)
                .chain(held.map(|(_, object)| *object))
                .collect();
            if all.is_empty() {
                violation = Some(LOST);
                break;
            }
            // What a witness holds is sealed again by whoever takes it over.
            let on_witness = self.witness.keys().any(|(_, at)| at == txid);
            if !on_witness && !all.iter().any(|object| self.takes(object.under)) {
                violation = violation.or(Some(UNREADABLE));
            }
        }
        if let Some(violation) = violation {
            self.violate(violation);
        }
        if self.deleted.is_some_and(|at| at != self.head) {
            self.violate(LIVES);
        }
    }

    /// Nothing of the actor is on its way, nor with a witness.
    fn at_rest(&self) -> bool {
        let mut nodes = self.nodes.iter();
        nodes.all(|node| node.uploads.is_empty())
            && self.on_the_wire.is_empty()
            && self.witness.is_empty()
    }

    /// The holder records that the actor is deleted, under the number that it reads: a
    /// segment and a snapshot of nothing. All before it goes at once.
    fn delete(&mut self, node: usize) {
        let (txid, generation) = (self.head + 1, self.record.generation);
        self.sealings += 1;
        let object = Object {
            under: self.nodes[node].read,
            sealing: self.sealings,
        };
        self.land(Key::Segment { txid, generation }, object);
        self.land(Key::Snapshot { txid, generation }, object);
        self.acknowledged = [txid].into();
        self.head = txid;
        self.deleted = Some(txid);
        self.collect(txid, generation);
    }

    /// The whole app as a backup had it: the nodes serve it no more, and what they sent
    /// has landed or never will.
    fn restore(&mut self) {
        let Some(backup) = self.backup.clone().filter(|_| self.at_rest()) else {
            return;
        };
        self.closed = false;
        self.landed = backup.bucket.keys().map(|key| (*key, self.now)).collect();
        self.bucket = backup.bucket;
        self.acknowledged = backup.acknowledged;
        self.head = backup.head;
        self.deleted = backup.deleted;
        self.oldest = backup.oldest;
        self.record = Record {
            generation: self.record.generation + 1,
            ..Record::default()
        };
        self.out.brought_back += usize::from(self.deleted.is_some());
    }

    fn write(&mut self, node: usize) {
        self.deleted = None;
        let txid = self.head.max(self.last_begun()) + 1;
        let generation = self.record.generation;
        let slow = self.now < self.slow_until;
        let seconds = if slow { 600 } else { 25 };
        let object = self.make(node, Key::Segment { txid, generation }, seconds);
        // At the witness's level: acknowledged once another node holds it.
        if self.record.generation.is_multiple_of(2) {
            self.record.witness = Some(generation);
            self.owner = Some(node);
            self.witness.insert((generation, txid), object);
            self.acknowledged.insert(txid);
        }
    }

    /// The last transaction the holder has on its way.
    fn last_begun(&self) -> u64 {
        let of = |upload: &Upload| match upload.key {
            Key::Segment { txid, generation } if generation == self.record.generation => txid,
            _ => 0,
        };
        let all = self
            .nodes
            .iter()
            .flat_map(|node| node.uploads.iter().map(of));
        let held = self.witness.keys().map(|(_, txid)| *txid);
        all.chain(held).max().unwrap_or(0)
    }

    /// Another actor in the place of this one, once all of this one is in the
    /// bucket: for a while, all that it acknowledged may be on a witness alone, and
    /// nothing in the bucket brings the pass to it.
    fn begin_again(&mut self) {
        let segment = |upload: &Upload| matches!(upload.key, Key::Segment { .. });
        let mut nodes = self.nodes.iter();
        let sending = nodes.any(|node| node.uploads.iter().any(segment));
        if sending || !self.on_the_wire.is_empty() || !self.witness.is_empty() {
            return;
        }
        // Its snapshots go on elsewhere: nothing here depends on them.
        for node in &mut self.nodes {
            for upload in std::mem::take(&mut node.uploads) {
                node.writing.end(upload.object.under);
            }
        }
        self.closed = false;
        self.bucket.clear();
        self.witness.clear();
        self.acknowledged.clear();
        self.head = 0;
        self.deleted = None;
        self.record = Record {
            generation: self.record.generation + 1,
            ..Record::default()
        };
        self.out.actors += 1;
        if self.rng.chance(50) {
            self.slow_until = self.now + 300;
        }
    }

    /// The nodes that something older may still come from, as the operator sees it.
    fn not_quiet(&self, quiet: &mut Quiet) -> usize {
        let live_only = matches!(
            self.mutation,
            Mutation::LiveOnly | Mutation::LiveOnlySweepingBytes
        );
        let mut leases = Vec::new();
        for (node, name) in self.nodes.iter().zip(["a", "b", "c"]) {
            let Some(object) = &node.object else {
                continue;
            };
            let live = object.state == NodeState::Live && self.now < node.renewed + LEASE;
            if live || !live_only {
                leases.push(LeaseSeen {
                    node: name,
                    instance: &object.process,
                    state: object.state,
                    modified_ms: object.written * 1_000,
                    said: Some(&object.said),
                });
            }
        }
        let early = if self.mutation == Mutation::NoWait {
            LATE_MS
        } else {
            0
        };
        quiet.look(self.now * 1_000 + early, leases).len()
    }

    fn operator(&mut self) {
        let next = self.line.map_or(0, |n| n + 1);
        match std::mem::replace(&mut self.step, Step::Idle) {
            Step::Idle if self.rng.chance(2) => {
                if self.rng.chance(50) {
                    self.begin_again();
                } else if self.rng.chance(30) {
                    self.restore();
                }
                self.line = Some(next);
                for node in &mut self.nodes {
                    // The marker, a period, or the minute's fallback.
                    node.reads_at = self.now + 1 + self.rng.below(60);
                }
                let lease = LeaseConfig::new_unchecked(LEASE * 1_000, 0, 0, 0);
                self.step = Step::Waiting(Quiet::new(next, &lease), self.now);
            }
            Step::Idle => {}
            Step::Waiting(quiet, at) if self.now < at => self.step = Step::Waiting(quiet, at),
            Step::Waiting(mut quiet, _) => {
                if self.not_quiet(&mut quiet) == 0 {
                    self.out.silent += usize::from(!quiet.silent().is_empty());
                    self.step = Step::Reported;
                } else {
                    self.out.held_back += 1;
                    // A pass looks when its turn comes.
                    let next = self.now + 1 + self.rng.below(90);
                    self.step = Step::Waiting(quiet, next);
                }
            }
            Step::Reported => {
                let old = |world: &Self| {
                    let wanted = world.line;
                    world.bucket.values().any(|object| object.under < wanted)
                };
                if old(self) {
                    self.reseal();
                }
                if old(self) {
                    self.step = Step::Reported;
                    return;
                }
                self.oldest = self.line;
                self.out.rotations += 1;
                self.check();
            }
        }
    }

    /// The snapshot under the number in use, with its segment, above all that is older,
    /// and when the last of that landed.
    fn above_all_old(&self) -> Option<(u64, u64, u64)> {
        let good = |key: &Key| self.bucket.get(key).is_some_and(|o| o.under == self.line);
        let old = self.bucket.iter().filter(|(_, o)| o.under < self.line);
        let old: Vec<(u64, u64)> = old
            .map(|(key, _)| match key {
                Key::Segment { txid, .. } | Key::Snapshot { txid, .. } => (*txid, self.landed[key]),
            })
            .collect();
        let last = old.iter().map(|(txid, _)| *txid).max()?;
        let landed = old.iter().map(|(_, at)| *at).max()?;
        self.bucket.keys().rev().find_map(|key| match key {
            Key::Snapshot { txid, generation }
                if *txid > last
                    && good(key)
                    && good(&Key::Segment {
                        txid: *txid,
                        generation: *generation,
                    }) =>
            {
                Some((*txid, *generation, landed))
            }
            _ => None,
        })
    }

    /// The pass that seals old history again: a hold of the actor's own, which
    /// brings its witness's tail to the bucket, and writes a segment and a snapshot
    /// under the number in use. What is below goes a window after it landed.
    fn reseal(&mut self) {
        let above = self.above_all_old();
        if above.is_some_and(|(_, _, landed)| self.now < landed + WINDOW) {
            self.out.waited += 1;
            return;
        }
        let Some(node) = (0..3).find(|n| self.valid(*n) && self.nodes[*n].read == self.line) else {
            return;
        };
        if self.record.holder.is_some_and(|holder| self.valid(holder))
            && self.record.holder != Some(node)
        {
            // Handed over, its backlog in the bucket first.
            let holder = self.record.holder.unwrap();
            if !self.nodes[holder].uploads.is_empty() {
                return;
            }
            self.release();
        }
        if self.record.holder == Some(node) {
            if !self.nodes[node].uploads.is_empty() {
                return;
            }
            // Its own backlog is in the bucket: the record says so.
            if self.record.witness.is_some() {
                self.witness.clear();
                self.witness_lost = false;
                self.record.witness = None;
            }
        } else {
            self.take(node);
        }
        if self.record.holder != Some(node) || self.out.violation.is_some() {
            return;
        }
        let generation = self.record.generation;
        if let Some((txid, of, _)) = above {
            let mut keys = self.bucket.keys();
            let wrote = keys.any(|key| match key {
                Key::Segment { generation: g, .. } | Key::Snapshot { generation: g, .. } => {
                    *g == generation
                }
            });
            if of == generation || (of + 1 == generation && !wrote) {
                self.out.by_the_next += usize::from(of != generation);
                self.collect(txid, of);
                return;
            }
        }
        if self.deleted.is_some() && self.mutation != Mutation::WritesOverADelete {
            self.out.deleted_again += 1;
            self.delete(node);
            return;
        }
        let txid = self.head + 1;
        self.sealings += 1;
        let object = Object {
            under: self.line,
            sealing: self.sealings,
        };
        self.land(Key::Segment { txid, generation }, object);
        self.land(Key::Snapshot { txid, generation }, object);
        self.head = txid;
    }

    /// What of `uploads` had left its process by now: it lands within [`LATE`], or
    /// never. Its segments go one at a time, a snapshot beside them.
    fn leaves(&mut self, uploads: Vec<Upload>) {
        let segment = |upload: &Upload| matches!(upload.key, Key::Segment { .. });
        let first = uploads.iter().filter(|u| segment(u)).map(|u| u.key).min();
        for upload in uploads {
            let sent = !segment(&upload) || Some(upload.key) == first;
            if sent && self.rng.chance(50) {
                let at = self.now + self.rng.below(LATE);
                self.on_the_wire.push((at, upload.key, upload.object));
            }
        }
    }

    fn faults(&mut self) {
        for node in 0..3 {
            let running = self.nodes[node].running;
            if !running {
                if self.rng.chance(5) && self.now >= self.nodes[node].renewed + LEASE {
                    // Another process: what the one before held, it acquires.
                    if self.record.holder == Some(node) {
                        self.record.holder = None;
                    }
                    let object = self.nodes[node].object.clone();
                    self.nodes[node] = Node {
                        running: true,
                        object,
                        process: self.nodes[node].process + 1,
                        ..Node::default()
                    };
                }
                continue;
            }
            if self.nodes[node].paused_until > self.now {
                continue;
            }
            // It woke, and nothing went on before its lease was looked at.
            if !self.valid(node) {
                self.give_up(node);
            }
            if self.rng.below(1_500) == 0
                && self.record.witness.is_some()
                && self.owner == Some(node)
            {
                self.witness_lost = true;
            }
            match self.rng.below(1_500) {
                // Paused, half-way through whatever it was sending.
                0..=3 => {
                    self.out.pauses += 1;
                    self.nodes[node].paused_until = self.now + 5 + self.rng.below(1_500);
                    let sending = self.nodes[node].uploads.clone();
                    self.leaves(sending);
                }
                // Its process is gone; what it had sent may still land.
                4..=5 => {
                    let gone = std::mem::take(&mut self.nodes[node].uploads);
                    self.leaves(gone);
                    self.nodes[node].running = false;
                    // Never both at once: that is a loss, and not of this model's.
                    self.witness_lost &= self.owner != Some(node);
                    // Whoever asked for its actors gave up with it, or not.
                    if self.rng.chance(50) {
                        self.quiet_until = self.now + self.rng.below(600);
                    }
                }
                // Stopped by its operator, once nothing is on its way.
                6 if self.nodes[node].uploads.is_empty() && self.record.witness.is_none() => {
                    if self.record.holder == Some(node) {
                        self.release();
                    }
                    let now = self.now;
                    if let Some(object) = &mut self.nodes[node].object {
                        object.end(NodeState::Released, now);
                    }
                    self.nodes[node].running = false;
                }
                _ => {}
            }
        }
        let due: Vec<_> = {
            let now = self.now;
            let (due, later) = std::mem::take(&mut self.on_the_wire)
                .into_iter()
                .partition(|(at, ..)| *at <= now);
            self.on_the_wire = later;
            due
        };
        for (_, key, object) in due {
            self.land(key, object);
        }
    }

    fn tick(&mut self) {
        self.now += 1;
        self.faults();
        for node in 0..3 {
            let n = &self.nodes[node];
            if n.running && n.paused_until <= self.now && self.now.is_multiple_of(3) {
                // A lapse ends its holds: what it held is another's to take, or
                // its own again in a new tenure.
                let lapsed = self.now >= n.renewed + LEASE;
                if lapsed {
                    self.give_up(node);
                }
                if lapsed && self.record.holder == Some(node) {
                    let asked = self.now >= self.quiet_until;
                    match (0..3).find(|o| asked && *o != node && self.valid(*o)) {
                        Some(other) => self.take(other),
                        // Nobody could: the hold is over all the same, and the
                        // next one, its own included, is a new tenure.
                        None => self.record.holder = None,
                    }
                    // Nor could that one, without what this node has kept.
                    if self.record.holder == Some(node) {
                        self.record.holder = None;
                    }
                }
                self.heartbeat(node);
            }
            self.uploads(node);
        }
        if self.rng.chance(1) {
            self.sweep();
        }
        if self.rng.below(500) == 0 {
            self.quiet_until = self.now + self.rng.below(600);
        }
        let quiet = self.now < self.quiet_until;
        let taker = self.rng.below(3) as usize;
        if !quiet && self.valid(taker) && self.record.holder != Some(taker) {
            self.take(taker);
        }
        if let Some(holder) = self.record.holder.filter(|h| self.holds(*h)) {
            if !quiet && self.rng.chance(10) {
                self.write(holder);
            }
            if self.rng.chance(1) && self.head > 0 {
                // Of what is acknowledged; as long as a large database takes.
                let segment = self.bucket.keys().rev().find_map(|key| match key {
                    Key::Segment { txid, generation } => Some((*txid, *generation)),
                    Key::Snapshot { .. } => None,
                });
                if let Some((txid, generation)) = segment {
                    self.make(holder, Key::Snapshot { txid, generation }, 1_200);
                }
            }
            if self.rng.chance(1) {
                self.idle_pass();
            }
            if self.rng.below(400) == 0 && self.head > 0 && self.at_rest() {
                self.record.witness = None;
                self.delete(holder);
                // Nobody asks for it for a while.
                self.quiet_until = self.now + self.rng.below(2_000);
            }
            if self.rng.below(400) == 0 && self.head > 0 && self.at_rest() {
                self.backup = Some(Backup {
                    bucket: self.bucket.clone(),
                    acknowledged: self.acknowledged.clone(),
                    head: self.head,
                    deleted: self.deleted,
                    oldest: self.oldest,
                });
            }
        }
        self.operator();
    }
}

fn run(seed: u64, mutation: Mutation) -> Outcome {
    let mut world = World::new(seed, mutation);
    while world.now < RUN && world.out.violation.is_none() {
        world.tick();
    }
    world.check();
    world.out
}

#[test]
fn nothing_lands_below_the_oldest_number_and_nothing_acknowledged_is_lost() {
    let mut seen = Outcome::default();
    for seed in 0..seeds() {
        let out = run(seed, Mutation::None);
        assert_eq!(out.violation, None, "seed {seed}: {out:?}");
        seen.rotations += out.rotations;
        seen.takeovers += out.takeovers;
        seen.tails += out.tails;
        seen.pauses += out.pauses;
        seen.resent += out.resent;
        seen.held_back += out.held_back;
        seen.actors += out.actors;
        seen.rescued += out.rescued;
        seen.silent += out.silent;
        seen.kept += out.kept;
        seen.older += out.older;
        seen.waited += out.waited;
        seen.by_the_next += out.by_the_next;
        seen.deleted_again += out.deleted_again;
        seen.brought_back += out.brought_back;
    }
    // The runs reach what they are for.
    let all = [
        seen.rotations,
        seen.takeovers,
        seen.tails,
        seen.pauses,
        seen.resent,
        seen.held_back,
        seen.actors,
        seen.rescued,
        seen.silent,
        seen.kept,
        seen.older,
        seen.waited,
        seen.by_the_next,
        seen.deleted_again,
        seen.brought_back,
    ];
    assert!(all.iter().all(|n| *n > 0), "{seen:?}");
}

fn caught(mutation: Mutation, violations: &[&str]) {
    let found: BTreeSet<_> = (0..seeds())
        .filter_map(|seed| run(seed, mutation).violation)
        .collect();
    for violation in violations {
        assert!(found.contains(violation), "{mutation:?}: {found:?}");
    }
}

#[test]
fn a_node_that_says_the_number_it_read_is_caught() {
    caught(Mutation::SaysWhatItRead, &[LANDED_BELOW]);
}

/// A node paused with an upload under way, across a whole rotation.
#[test]
fn asking_live_nodes_only_is_caught() {
    caught(Mutation::LiveOnly, &[LANDED_BELOW]);
}

/// What a late object does, were it let through: it is refused by its readers,
/// and nothing that was acknowledged is lost or hidden by it, unless the witness
/// that holds the same bytes takes them for landed.
#[test]
fn an_object_that_is_late_takes_no_history_with_it() {
    let after = |mutation, seeds| {
        let mut late = 0;
        let mut lost = BTreeSet::new();
        for seed in 0..seeds {
            let mut world = World::new(seed, mutation);
            while world.now < RUN {
                world.tick();
                if world.now.is_multiple_of(100) {
                    world.check();
                }
                match world.out.violation {
                    // Go on past what the rule on nodes keeps out.
                    Some(LANDED_BELOW) => world.out.violation = None,
                    Some(other) => {
                        lost.insert(other);
                        break;
                    }
                    None => {}
                }
            }
            late += world.out.late;
        }
        assert!(late > 0);
        lost
    };
    assert_eq!(after(Mutation::LiveOnly, seeds()), BTreeSet::new());
    // Seldom reached: about once in 1,000 seeds.
    let found = after(Mutation::LiveOnlySweepingBytes, seeds().max(2_000));
    assert_eq!(found, [UNREADABLE].into());
}

/// A machine whose clock stood still: its actor opens without what it sent, or stays
/// closed where that may be needed, and no acknowledged write goes without a word.
#[test]
fn an_actor_opens_beside_a_late_object_or_stays_closed() {
    let after = |seed, mutation| {
        let mut world = World::new(seed, mutation);
        while world.now < RUN {
            world.tick();
            // On past what the rule on nodes does not keep out.
            world.out.violation.take_if(|what| *what == LANDED_BELOW);
            if world.out.violation.is_some() {
                break;
            }
        }
        world.out
    };
    let mut left_out = 0;
    for seed in 0..seeds() {
        let out = after(seed, Mutation::ClockStoodStill);
        assert_eq!(out.violation, None, "seed {seed}: {out:?}");
        left_out += out.left_out;
    }
    assert!(left_out > 0);
    // Seldom reached: about once in 2,000 seeds.
    let mut found = (0..8_000).filter_map(|seed| {
        let mutation = Mutation::ClockStoodStillAndAllIsLeftOut;
        after(seed, mutation).violation
    });
    assert_eq!(found.next(), Some(UNREADABLE));
}

#[test]
fn not_waiting_for_the_requests_on_the_wire_is_caught() {
    caught(Mutation::NoWait, &[LANDED_BELOW]);
}

#[test]
fn a_tail_that_goes_up_as_it_is_is_caught() {
    caught(Mutation::TailAsItIs, &[LANDED_BELOW]);
}

#[test]
fn a_pass_that_writes_over_a_delete_is_caught() {
    caught(Mutation::WritesOverADelete, &[LIVES]);
}

#[test]
fn sealing_at_each_attempt_is_caught() {
    caught(Mutation::SealsEachAttempt, &[CONFLICT]);
}
