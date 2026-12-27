//! The seventh part of `madsim_witness` (#1046; ADR 0046, amendment of
//! 2026-12-27): a witness whose disk is put back from an older copy of itself.
//!
//! One node with one data directory, whose process serves two apps that start
//! apart, each with a lease of its own in the bucket, and an owner elsewhere for
//! each. The real store and the real beat; the steps between them, in the server's
//! order, are cut anywhere. Copies of the whole disk are taken while the process
//! runs, and put back after it was killed, the same one twice, or the right one
//! again. A lease write is conditional on the lease that the process read or wrote
//! last; one whose process was killed can land later, into the next start's check.
//! Some processes are of a version without a beat: it ignores the beat's
//! file, and writes a lease without the words.
//!
//! Judged:
//!
//! - an actor is never served without a write that was acknowledged before a lease
//!   of its app was begun, unless a version without a beat wrote that lease since,
//!   or answers itself. What was acknowledged after the last lease may be lost, and
//!   is counted: the gap that the documentation names;
//! - a disk that lacks nothing, the beat's file included, is never set aside. (A
//!   copy from before the last start is, though the store may have changed no more:
//!   the start counts as a change, since the process before may have died between
//!   one and its number.)
//!
//! An older copy that no lease could tell goes on as a **branch** of its store: from
//! there each of two disks has what the other lacks, and a lease of one is evidence
//! against the other.

use super::*;
use witness::beat::{Beat, Raised, Said, Says};

const SHORT: &str = "served without a write that a lease was written after";
const FALSE_ALARM: &str = "the right disk was set aside as an older copy";
const TOO_SOON: &str = "a number drawn on an older copy before every app was heard";
const APPS: usize = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Order {
    AsBuilt,
    /// The lease says a number before the disk has it.
    LeaseBeforeDisk,
    /// The first lease is written before the one that was there is compared.
    CompareAfterLease,
    /// A change counts before it is on disk, so the number can be drawn, and
    /// copied, without it.
    CountedBeforeChange,
    /// An app counts from the process's start on, before its lease was compared.
    CoveredBeforeCompare,
    /// The store counts, and answers, once the first app was compared.
    CountedAtOnce,
    /// A start draws a number before its first lease write landed.
    CountedBeforeFirstLease,
    /// No start has a run of its own.
    RunsAlike,
    /// The lease forgets the store that was set aside.
    PastDropped,
}

/// A data directory, as a copy of it has it.
#[derive(Debug, Clone, Default)]
struct Data {
    /// `witness/`, if there.
    store: Option<BTreeMap<String, Vec<u8>>>,
    /// `witness-beat-<id>`.
    beats: BTreeMap<StoreId, Vec<u8>>,
    /// For the judgement alone: the branches each store went through, and those it
    /// had when the number of an app was drawn last.
    branch: BTreeMap<StoreId, Branch>,
    drawn: BTreeMap<(StoreId, usize), Branch>,
}

type Branch = Vec<usize>;
/// A store's files and its beat's.
type State = (BTreeMap<String, Vec<u8>>, Option<Vec<u8>>);

struct Process {
    disk: MemoryDisk,
    store: Store<MemoryDisk>,
    beat: Beat,
    /// Whether it knows the beat.
    knows: bool,
    /// The apps that it is known to serve from the start on.
    opened: [bool; APPS],
    /// Those whose lease was compared.
    heard: [bool; APPS],
    /// The apps it serves: compared, and the lease written.
    serves: [bool; APPS],
    /// The version of each lease that its next write lands on.
    read: [u64; APPS],
    /// It settled without having heard all.
    late: bool,
    /// What each app's lease said when it was compared.
    asked: [Vec<(Said, Branch)>; APPS],
}

impl Process {
    /// Whether its store answers for app `k`: from the comparison on, before the first
    /// lease is written. Without a beat, there is nothing to wait for but that.
    fn answers(&self, k: usize) -> bool {
        if self.knows {
            self.heard[k] && self.beat.settled()
        } else {
            self.serves[k]
        }
    }
}

#[derive(Debug, Clone)]
struct Lease {
    store: StoreId,
    says: Says,
    /// The branch in which each number it says was drawn.
    drawn: Vec<(Said, Branch)>,
}

/// A lease on its way to the bucket.
#[derive(Debug)]
struct Sent {
    lease: Lease,
    /// It lands on this version only.
    on: u64,
    /// The writes held that its number stands for; `None` from a version without a
    /// beat, which drops what was said before.
    covers: Option<Vec<Position>>,
}

#[derive(Debug)]
struct Write {
    append: Append,
    /// Whether a number of the beat was drawn for its app since.
    raised: bool,
    /// Whether a lease said it.
    leased: bool,
}

/// An app's one actor, as its owner and the bucket have it.
#[derive(Debug)]
struct Actor {
    generation: u64,
    /// The store its record names; none while it is strict.
    named: Option<StoreId>,
    owner: bool,
    /// Acknowledged and not in the bucket.
    owed: Vec<Write>,
    head: Position,
}

#[derive(Debug, Default)]
struct OlderOutcome {
    violation: Option<&'static str>,
    acknowledged: usize,
    copies: usize,
    put_back: usize,
    set_aside: usize,
    /// Set aside again, of the same store.
    again: usize,
    /// Found out by one app while another was served from it.
    under_another: usize,
    /// The right disk back after a copy of it was set aside, and asked.
    right_again: usize,
    served_whole: usize,
    waits: usize,
    gap: usize,
    without_a_beat: usize,
    cut: usize,
    /// The store answered before an app that it knows was heard.
    late: usize,
    /// A lease write landed after its process was gone.
    landed_late: usize,
    /// A start found the lease changed at its first write, and compared again.
    compared_again: usize,
    /// Writes held for an app whose first lease of that process was not written yet.
    held_before_lease: usize,
}

struct Node {
    rng: Rng,
    order: Order,
    data: Data,
    process: Option<Process>,
    leases: [Option<Lease>; APPS],
    /// The version of each app's lease in the bucket.
    versions: [u64; APPS],
    /// A write of each that was sent by a process that is gone, and may land.
    in_flight: [Option<Sent>; APPS],
    actors: [Actor; APPS],
    /// The newest state of each branch of each store: its right disk.
    newest: BTreeMap<(StoreId, Branch), State>,
    branches: usize,
    aside: BTreeSet<StoreId>,
    copies: Vec<Data>,
    right: Option<Data>,
    next_id: u8,
    out: OlderOutcome,
}

fn app(k: usize) -> String {
    format!("t/app{k}")
}
fn actor(k: usize) -> String {
    format!("t/app{k}/counter/a")
}
fn id_of(store: &BTreeMap<String, Vec<u8>>) -> StoreId {
    let bytes = &store["id"];
    StoreId(bytes[bytes.len() - 16..].try_into().unwrap())
}

impl Node {
    fn fresh_id(&mut self) -> StoreId {
        self.next_id += 1;
        StoreId([self.next_id; 16])
    }

    fn violation(&mut self, what: &'static str) {
        self.out.violation.get_or_insert(what);
    }

    /// The disk as a copy taken now has it.
    fn image(&self) -> Data {
        let mut data = self.data.clone();
        if let Some(p) = &self.process {
            data.store = Some(p.disk.0.lock().unwrap().durable.clone());
        }
        data
    }

    /// The state of the store the process runs on, and its branch.
    fn state(&self) -> ((StoreId, Branch), State) {
        let now = self.image();
        let store = now.store.unwrap();
        let id = id_of(&store);
        let branch = now.branch.get(&id).cloned().unwrap_or_default();
        ((id, branch), (store, now.beats.get(&id).cloned()))
    }

    fn is_newest(&self) -> bool {
        let (at, state) = self.state();
        self.newest.get(&at).is_none_or(|newest| *newest == state)
    }

    /// Before the disk changes: an older copy that goes on is a branch from here.
    /// Whether it is.
    fn branch(&mut self) -> bool {
        let older = !self.is_newest();
        if older {
            let id = self.state().0.0;
            let branch = self.data.branch.entry(id).or_default();
            branch.push(self.branches);
            self.branches += 1;
        }
        older
    }

    /// The disk has changed: this is the newest state of its branch.
    fn changed(&mut self) {
        let (at, state) = self.state();
        self.newest.insert(at, state);
    }

    fn open_store(&mut self, image: BTreeMap<String, Vec<u8>>) -> (MemoryDisk, Store<MemoryDisk>) {
        let disk = MemoryDisk::default();
        disk.0.lock().unwrap().durable = image;
        let id = self.fresh_id();
        let store = Store::open(disk.clone(), id, STORE_BYTES).unwrap();
        (disk, store)
    }

    fn start(&mut self, knows: bool) {
        let image = self.data.store.take().unwrap_or_default();
        let (disk, store) = self.open_store(image);
        let file = self.data.beats.get(&store.id()).map(Vec::as_slice);
        // The others are late: they come once the store settled, or before.
        let opened: [bool; APPS] = std::array::from_fn(|_| self.rng.chance(90));
        let serves = (0..APPS).filter(|k| opened[*k]).map(app).collect();
        let run = match self.order {
            Order::RunsAlike => 0,
            _ => self.rng.next_u64(),
        };
        let mut beat = Beat::open(store.id(), file, run, serves).unwrap();
        if self.order == Order::CoveredBeforeCompare {
            for k in 0..APPS {
                beat.compared(&app(k), &[]);
                beat.began(&app(k));
            }
            beat.settle();
        }
        self.process = Some(Process {
            disk,
            store,
            beat,
            knows,
            opened,
            heard: [false; APPS],
            serves: [false; APPS],
            read: [0; APPS],
            late: false,
            asked: Default::default(),
        });
        self.out.put_back += usize::from(!self.is_newest());
        self.out.without_a_beat += usize::from(!knows);
    }

    fn kill(&mut self) {
        self.data = self.image();
        self.process = None;
        self.out.cut += 1;
    }

    /// The process starts to serve app `k`: compared, then its first lease.
    fn serve(&mut self, k: usize) {
        while !self.serve_once(k) {
            self.out.compared_again += 1;
        }
    }

    /// `false` if the lease changed between the comparison and the first write.
    fn serve_once(&mut self, k: usize) -> bool {
        let p = self.process.as_mut().unwrap();
        p.opened[k] = true;
        p.read[k] = self.versions[k];
        let said: Vec<Said> = self.leases[k]
            .as_ref()
            .map(|l| l.says.all(Some(l.store)))
            .unwrap_or_default();
        if !self.process.as_ref().unwrap().knows {
            return self.first_lease(k);
        }
        if self.order == Order::CompareAfterLease {
            let p = self.process.as_mut().unwrap();
            p.beat.compared(&app(k), &[]);
            p.beat.began(&app(k));
            p.beat.settle();
            p.heard[k] = true;
            // What it compares now is its own lease.
            return self.first_lease(k);
        }
        let asked = self.leases[k].as_ref().map(|l| l.drawn.clone());
        let p = self.process.as_mut().unwrap();
        p.asked[k] = asked.unwrap_or_default();
        let found = p.beat.compare(&app(k), &said);
        if found.is_err() {
            self.set_aside(k);
        }
        self.process.as_mut().unwrap().beat.compared(&app(k), &said);
        let p = self.process.as_mut().unwrap();
        p.heard[k] = true;
        if self.order == Order::CountedBeforeFirstLease {
            p.beat.began(&app(k));
        }
        if p.beat.heard_all() || self.order == Order::CountedAtOnce {
            self.settle();
        }
        // The store answers already, and copies are taken.
        for _ in 0..self.rng.below(3) {
            match self.rng.below(4) {
                0 | 1 => {
                    let before = self.out.acknowledged;
                    self.append(k);
                    self.out.held_before_lease += self.out.acknowledged - before;
                }
                2 => self.take(k),
                _ => {
                    let copy = self.image();
                    self.copies.push(copy);
                }
            }
        }
        if self.rng.chance(10) {
            self.kill();
            return true;
        }
        self.first_lease(k)
    }

    /// The first lease write of a start; `false` if another was there before it.
    fn first_lease(&mut self, k: usize) -> bool {
        if self.rng.chance(30) {
            self.land(k);
        }
        let landed = self.lease(k);
        if landed && let Some(p) = &mut self.process {
            p.serves[k] = true;
            p.beat.began(&app(k));
        }
        landed || self.process.is_none()
    }

    /// A lease write of a process that is gone lands, if nobody wrote since.
    fn land(&mut self, k: usize) {
        if let Some(sent) = self.in_flight[k].take()
            && sent.on == self.versions[k]
        {
            self.out.landed_late += 1;
            self.put(k, sent);
        }
    }

    /// Whether `sent` lands.
    fn put(&mut self, k: usize, sent: Sent) -> bool {
        if sent.on != self.versions[k] {
            return false;
        }
        self.versions[k] += 1;
        self.leases[k] = Some(sent.lease);
        for w in &mut self.actors[k].owed {
            w.leased = sent
                .covers
                .as_ref()
                .is_some_and(|covers| w.leased || covers.contains(&w.append.segment));
        }
        true
    }

    fn set_aside(&mut self, k: usize) {
        let ((id, branch), _) = self.state();
        // By a number of this very branch: one from before it went off may be above
        // where that was.
        let of_this = |(said, drawn): &(Said, Branch)| said.store == id && *drawn == branch;
        let asked = &self.process.as_ref().unwrap().asked[k];
        if asked.iter().any(of_this) && self.is_newest() {
            self.violation(FALSE_ALARM);
        }
        self.out.set_aside += 1;
        self.out.again += usize::from(!self.aside.insert(id));
        let served = self.process.as_ref().unwrap().serves;
        self.out.under_another += usize::from(served[1 - k]);
        if self.rng.chance(10) {
            // Killed between the move and the fresh store.
            let asked = self.process.as_ref().unwrap().asked[k].clone();
            self.kill();
            self.data.store = None;
            self.start(true);
            self.process.as_mut().unwrap().asked[k] = asked;
            return;
        }
        let (disk, store) = self.open_store(BTreeMap::new());
        let p = self.process.as_mut().unwrap();
        p.beat.replaced(store.id());
        (p.disk, p.store) = (disk, store);
    }

    /// One write of app `k`'s lease, killed at any step.
    /// Whether it landed and the process knows.
    fn lease(&mut self, k: usize) -> bool {
        let p = self.process.as_mut().unwrap();
        let store = p.store.id();
        let on = p.read[k];
        if !p.knows {
            // Nothing is known any more of what was said before.
            let lease = Lease {
                store,
                says: Says::default(),
                drawn: Vec::new(),
            };
            let covers = None;
            return self.send(k, Sent { lease, on, covers });
        }
        // Not before the store settled: what the process before left uncounted waits
        // for that. Of the writes that this very disk has: a number of an older copy that
        // nothing tells any more says nothing of what it lacks.
        for w in &mut self.actors[k].owed {
            w.raised = p.beat.settled() && p.serves[k] && p.store.holds(&w.append);
        }
        let raised = p.beat.raise(&app(k));
        if self.order == Order::LeaseBeforeDisk
            && let Some(raised) = &raised
        {
            let mut ahead = p.beat.clone();
            ahead.written(raised.clone());
            let says = ahead.says(&app(k));
            let lease = self.said(k, store, says);
            let covers = Some(Vec::new());
            if !self.put(k, Sent { lease, on, covers }) {
                return false;
            }
            self.process.as_mut().unwrap().read[k] += 1;
        }
        if let Some(raised) = raised
            && !self.raise(store, raised)
        {
            self.kill();
            return false;
        }
        // Changes meanwhile are for the next number.
        if self.rng.chance(20) {
            self.append(self.rng.clone().below(APPS as u64) as usize);
        }
        let Some(p) = self.process.as_mut() else {
            return false;
        };
        let on = p.read[k];
        let mut says = p.beat.says(&app(k));
        if self.order == Order::PastDropped {
            says.past.clear();
        }
        let said = says.beat.is_some_and(|n| {
            // A number that was not raised for want of a disk stands for less.
            n.number
                == p.beat
                    .clone()
                    .raise(&app(k))
                    .map_or(n.number, |r| number(&r) - 1)
        });
        let lease = self.said(k, store, says);
        let owed = self.actors[k].owed.iter().filter(|w| said && w.raised);
        let covers = Some(owed.map(|w| w.append.segment).collect());
        self.send(k, Sent { lease, on, covers })
    }

    /// A lease write, and whether the process learns that it landed: it may be killed
    /// before that, with the write done, lost, or still on its way.
    fn send(&mut self, k: usize, sent: Sent) -> bool {
        if self.rng.chance(12) {
            match self.rng.below(3) {
                0 => drop(self.put(k, sent)),
                1 => {}
                _ => self.in_flight[k] = Some(sent),
            }
            self.kill();
            return false;
        }
        let landed = self.put(k, sent);
        if landed {
            self.process.as_mut().unwrap().read[k] += 1;
        }
        landed
    }

    /// `k`'s lease saying `says`, with the branch of each number.
    fn said(&self, k: usize, store: StoreId, says: Says) -> Lease {
        let p = self.process.as_ref().unwrap();
        let drawn = says.all(Some(store)).into_iter().map(|said| {
            // Of a store set aside: as it was asked. Or it names this process's run, for
            // what the app changed on a disk that another app's lease then spoke
            // against: no disk is the right one for both.
            let asked = p.asked[k].iter().find(|(a, _)| *a == said);
            let branch = match asked {
                Some((_, branch)) => branch.clone(),
                None if said.store == store => self
                    .data
                    .drawn
                    .get(&(store, k))
                    .cloned()
                    .unwrap_or_default(),
                None => vec![usize::MAX],
            };
            (said, branch)
        });
        Lease {
            store,
            drawn: drawn.collect(),
            says,
        }
    }

    fn beat_file(&mut self, store: StoreId, raised: &Raised) {
        let older = self.branch();
        self.data.beats.insert(store, raised.bytes.clone());
        self.changed();
        let branch = self.state().0.1;
        let p = self.process.as_ref().unwrap();
        for k in (0..APPS).filter(|k| p.serves[*k]) {
            self.data.drawn.insert((store, k), branch.clone());
        }
        let judged = matches!(self.order, Order::AsBuilt | Order::CountedAtOnce);
        if older && judged && (0..APPS).any(|k| p.opened[k] && !p.heard[k]) && !p.late {
            self.violation(TOO_SOON);
        }
    }

    /// The beat's file written; `false` if the process is killed there.
    fn raise(&mut self, store: StoreId, raised: Raised) -> bool {
        let fate = self.rng.below(20);
        if fate != 0 && fate != 2 {
            self.beat_file(store, &raised);
        }
        let p = self.process.as_mut().unwrap();
        match fate {
            // Killed, the file written or not.
            0 | 1 => return false,
            // An error, the file written or not.
            2 | 3 => p.beat.failed(raised),
            _ => p.beat.written(raised),
        }
        true
    }

    /// The owner of `k` writes; acknowledged once the witness holds it.
    fn append(&mut self, k: usize) {
        let Some(p) = &mut self.process else { return };
        let a = &mut self.actors[k];
        if !a.owner || !p.answers(k) {
            return;
        }
        let id = p.store.id();
        if a.named != Some(id) {
            // It lives: what it owes is in the bucket before another is named.
            if let Some(last) = a.owed.last() {
                a.head = last.append.segment;
            }
            a.owed.clear();
            a.generation += 1;
            a.named = Some(id);
        }
        let parent = a.owed.last().map_or(a.head, |w| w.append.segment);
        let append = Append {
            actor: actor(k),
            generation: a.generation,
            segment: Position {
                generation: a.generation,
                txid: parent.txid + 1,
            },
            parent,
            bytes: vec![k as u8 + 1; 8],
        };
        if self.order == Order::CountedBeforeChange {
            p.beat.moved(&app(k));
            // Another app's lease, and a copy, in between.
            if self.rng.chance(30) {
                let other = 1 - k;
                if let Some(raised) = p.beat.raise(&app(other)) {
                    p.beat.written(raised.clone());
                    self.beat_file(id, &raised);
                    let copy = self.image();
                    self.copies.push(copy);
                }
            }
        }
        self.branch();
        let p = self.process.as_mut().unwrap();
        match p.store.append(id, append.clone()) {
            Ok(Answer::Held) => {
                if self.order != Order::CountedBeforeChange {
                    p.beat.moved(&app(k));
                }
                self.actors[k].owed.push(Write {
                    append,
                    raised: false,
                    leased: false,
                });
                self.out.acknowledged += 1;
                self.changed();
            }
            // Its tenure ended on this store, or an older copy lacks its start.
            Err(Error::Sealed | Error::Gap | Error::Conflict) => {
                let a = &mut self.actors[k];
                if let Some(last) = a.owed.last() {
                    a.head = last.append.segment;
                }
                a.owed.clear();
                a.generation += 1;
            }
            other => panic!("{other:?}"),
        }
    }

    /// Some of what `k`'s owner owes lands, and the store is told or not.
    fn upload(&mut self, k: usize) {
        let a = &mut self.actors[k];
        if !a.owner || a.owed.is_empty() {
            return;
        }
        let n = 1 + self.rng.below(a.owed.len() as u64) as usize;
        let last = a.owed.drain(..n).next_back().unwrap();
        a.head = last.append.segment;
        let (id, generation, head) = (a.named.unwrap(), a.generation, a.head);
        if self.process.as_ref().is_some_and(|p| p.answers(k)) {
            self.branch();
        }
        if self.rng.chance(50)
            && let Some(p) = &mut self.process
            && p.answers(k)
            && p.store.id() == id
            && p.store.landed(id, &actor(k), generation, head).is_ok()
        {
            if p.knows {
                p.beat.moved(&app(k));
            }
            self.changed();
        }
    }

    /// The owner of `k` is gone: the next one asks the store its record names.
    fn take(&mut self, k: usize) {
        let a = &self.actors[k];
        let (Some(named), generation, head) = (a.named, a.generation, a.head) else {
            return;
        };
        if a.owner {
            return;
        }
        if self.process.as_ref().is_some_and(|p| p.answers(k)) {
            self.branch();
        }
        let answer = match &mut self.process {
            Some(p) if p.answers(k) => p.store.seal(named, &actor(k), generation, head),
            _ => return,
        };
        let entries = match answer {
            Ok(entries) => entries,
            Err(Error::WrongStore | Error::Gap) => {
                self.out.waits += 1;
                return;
            }
            Err(e) => panic!("{e:?}"),
        };
        self.changed();
        let p = self.process.as_mut().unwrap();
        if p.knows {
            p.beat.moved(&app(k));
        }
        let knows = p.knows;
        let a = &mut self.actors[k];
        let mut lost = 0;
        for w in &a.owed {
            if !entries.contains(&w.append) {
                lost += 1;
                if knows && w.leased {
                    self.out.violation.get_or_insert(SHORT);
                }
            }
        }
        if lost > 0 {
            self.out.gap += 1;
        } else if !a.owed.is_empty() {
            self.out.served_whole += 1;
            self.out.right_again += usize::from(self.aside.contains(&named));
        }
        if let Some(last) = entries.last() {
            a.head = last.segment;
        }
        a.owed.clear();
        a.generation += 1;
        a.named = None;
        a.owner = true;
    }

    /// The operator gives up what `k` waits for.
    fn accept_loss(&mut self, k: usize) {
        let a = &mut self.actors[k];
        if !a.owner {
            a.owed.clear();
            a.generation += 1;
            a.named = None;
            a.owner = true;
        }
    }

    /// Another disk for the next start: a copy, or the right one again.
    fn put_back(&mut self) {
        let roll = self.rng.below(100);
        if roll < 35 && !self.copies.is_empty() {
            let i = self.rng.below(self.copies.len() as u64) as usize;
            let was = std::mem::replace(&mut self.data, self.copies[i].clone());
            self.right.get_or_insert(was);
        } else if roll < 55
            && let Some(right) = self.right.take()
        {
            self.data = right;
        }
    }

    fn step(&mut self) {
        let k = self.rng.below(APPS as u64) as usize;
        if self.rng.chance(5) {
            self.land(k);
        }
        let roll = self.rng.below(100);
        let Some(p) = &self.process else {
            match roll {
                0..=49 => {
                    self.put_back();
                    let knows = !self.rng.chance(12);
                    self.start(knows);
                }
                50..=69 => self.actors[k].owner = false,
                70..=71 => self.accept_loss(k),
                _ => self.upload(k),
            }
            return;
        };
        match roll {
            0..=29 if p.serves[k] => self.append(k),
            // One of an earlier process never lands on this one's own.
            0..=49 if p.serves[k] => {
                let landed = self.lease(k);
                assert!(landed || self.process.is_none(), "not its lease");
            }
            0..=24 => self.serve(k),
            50..=59 => self.upload(k),
            60..=69 => {
                self.out.copies += 1;
                let copy = self.image();
                self.copies.push(copy);
            }
            70..=74 => self.actors[k].owner = false,
            75..=89 => self.take(k),
            90 => self.accept_loss(k),
            91..=96 => self.kill(),
            // An app is late: the store waited long enough.
            97 => {
                let late = !p.beat.settled();
                self.out.late += usize::from(late);
                if let Some(p) = &mut self.process {
                    p.late |= late;
                }
                self.settle();
            }
            _ => {}
        }
    }

    fn settle(&mut self) {
        if let Some(p) = &mut self.process {
            p.beat.settle();
        }
    }
}

/// The number that `raised` puts on disk: the file's third line.
fn number(raised: &Raised) -> u64 {
    let text = std::str::from_utf8(&raised.bytes).unwrap();
    text.lines().nth(2).unwrap().parse().unwrap()
}

fn older_simulate(seed: u64, order: Order) -> OlderOutcome {
    Runtime::with_seed_and_config(seed, Default::default()).block_on(async move {
        let new = |_| Actor {
            generation: 1,
            named: None,
            owner: true,
            owed: Vec::new(),
            head: Position::default(),
        };
        let mut node = Node {
            rng: Rng::new(seed ^ 0x1046),
            order,
            data: Data::default(),
            process: None,
            leases: [None, None],
            versions: [0; APPS],
            in_flight: [None, None],
            actors: std::array::from_fn(new),
            newest: BTreeMap::new(),
            branches: 0,
            aside: BTreeSet::new(),
            copies: Vec::new(),
            right: None,
            next_id: 0,
            out: OlderOutcome::default(),
        };
        for _ in 0..200 {
            node.step();
            if node.out.violation.is_some() {
                break;
            }
        }
        node.out
    })
}

#[test]
fn an_older_copy_never_serves_less_than_its_lease_said() {
    let mut t = OlderOutcome::default();
    for seed in 0..seeds() {
        let out = older_simulate(seed, Order::AsBuilt);
        assert!(out.violation.is_none(), "seed {seed}: {out:?}");
        t.acknowledged += out.acknowledged;
        t.copies += out.copies;
        t.put_back += out.put_back;
        t.set_aside += out.set_aside;
        t.again += out.again;
        t.under_another += out.under_another;
        t.right_again += out.right_again;
        t.served_whole += out.served_whole;
        t.waits += out.waits;
        t.gap += out.gap;
        t.without_a_beat += out.without_a_beat;
        t.cut += out.cut;
        t.late += out.late;
        t.landed_late += out.landed_late;
        t.compared_again += out.compared_again;
        t.held_before_lease += out.held_before_lease;
    }
    assert!(
        [
            t.acknowledged,
            t.copies,
            t.put_back,
            t.set_aside,
            t.again,
            t.under_another,
            t.right_again,
            t.served_whole,
            t.waits,
            t.gap,
            t.without_a_beat,
            t.cut,
            t.late,
            t.landed_late,
            t.compared_again,
            t.held_before_lease,
        ]
        .iter()
        .all(|n| *n > 0),
        "{t:?}"
    );
    eprintln!("older disk: {} seeds, {t:?}", seeds());
}

/// Some of these need several steps in one order: looked for until found.
fn older_caught(order: Order, expected: &'static str) {
    let most = seeds().max(20_000);
    let first = (0..most).find(|seed| older_simulate(*seed, order).violation == Some(expected));
    let first = first.unwrap_or_else(|| panic!("{order:?} was never caught in {most} seeds"));
    eprintln!("{order:?}: caught at seed {first}: {expected}");
}

/// Killed between the two, the right disk is behind its own lease.
#[test]
fn a_lease_written_before_the_beat_is_caught() {
    older_caught(Order::LeaseBeforeDisk, FALSE_ALARM);
}

/// The first lease has taken the evidence with it.
#[test]
fn a_comparison_after_the_first_lease_is_caught() {
    older_caught(Order::CompareAfterLease, SHORT);
}

#[test]
fn a_change_counted_before_it_is_on_disk_is_caught() {
    older_caught(Order::CountedBeforeChange, SHORT);
}

/// The line that its lease would be compared with is written over.
#[test]
fn an_app_counted_before_its_lease_is_compared_is_caught() {
    older_caught(Order::CoveredBeforeCompare, FALSE_ALARM);
}

/// The right disk would not know that number when it comes back.
#[test]
fn a_number_drawn_before_every_app_was_heard_is_caught() {
    older_caught(Order::CountedAtOnce, TOO_SOON);
}

/// A lease write of the process before lands meanwhile, and names a run that the disk
/// has no more.
#[test]
fn a_number_drawn_before_the_first_lease_landed_is_caught() {
    older_caught(Order::CountedBeforeFirstLease, FALSE_ALARM);
}

/// Two disks of one store that parted draw the same numbers.
#[test]
fn starts_that_do_not_tell_their_numbers_apart_are_caught() {
    older_caught(Order::RunsAlike, SHORT);
}

/// Put back a second time, a copy finds no lease that knows its store.
#[test]
fn a_lease_that_forgets_the_store_set_aside_is_caught() {
    older_caught(Order::PastDropped, SHORT);
}
