//! What a hold restored, and when it may be told (ADR 0007's amendment to come, and G8 of
//! ADR 0067): one actor, its history with snapshots, resets and collection, its ownership
//! record with a recorded head, holds that die with an upload on its way, and the idle pass.
//!
//! `gated.rs` has neither snapshots nor the record's head; the orders here need both and
//! none of its gate, so they have a small model of their own. No time passes in a step, so
//! it needs no runtime: a run is a list of steps, written out for the orders that a review
//! found, drawn from a seed for the rest.
//!
//! What is the server's own code here: the choice of what a restore reads
//! ([`plan_restore`]), the keys, what the idle pass deletes ([`idle_collectable`]), whether a
//! chain proves a recorded head ([`prove`]), and whether an earlier hold can still change
//! the end of a history ([`settled`]). What the server does not have yet is written here and
//! marked `to take over`: the planner's head over snapshots too, the word in the record, the
//! release that does not promote a head it has not settled, and the order of a hold's first
//! steps.
//!
//! A database is the list of the rows ever written to it, as in `gated.rs`: a delete's reset
//! and a hold's anchor are rows. So "was it taken back" is a question about prefixes.

use std::collections::{BTreeMap, BTreeSet};

use wasmkeep_cluster::blob_sweep::{QUIET_MS, settled};
use wasmkeep_cluster::local_heads::{Proof, Requirement, prove};
use wasmkeep_cluster::recorded_head::{Completeness, Position};
use wasmkeep_cluster::replication::{
    EMPTY, Listing, Plan, PlanError, Segment, SegmentId, idle_collectable, plan_restore,
    segment_key, snapshot_key,
};
use wasmkeep_sim::rng::Rng;

/// No request to the bucket lands later than this after it was sent: what the 30 minutes
/// of [`QUIET_MS`] stand on.
const LANDS_WITHIN_MS: u64 = 60_000;
const STEP_MS: u64 = 1_000;

/// Which server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Rule {
    /// `0.26.0`: what was restored is told at once.
    Released,
    /// The first repair: one row before the first event of a hold that is not anchored,
    /// none for an actor that ended, after the component's start functions.
    FirstRepair,
    /// The design.
    Designed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Violation {
    /// Somebody was told a history that a later restore does not continue.
    ToldAndLost,
    /// No node opens the actor, with the bucket well and nothing on its way.
    NeverOpens,
    /// A hand-over after a clean end cost an upload.
    PaidWhenClean,
    /// A reader was refused although nothing could change what it would have read.
    RefusedWhenSettled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Row {
    /// What `on-init` writes.
    Init,
    Write(u64),
    Reset,
    /// A hold's own row above what it restored.
    Anchor,
}

/// Whether the actor ended: a reset, and above it nothing but anchors.
fn ended(rows: &[Row]) -> bool {
    rows.iter().rev().find(|r| **r != Row::Anchor) == Some(&Row::Reset)
}

/// Whether the guest's first event must run `on-init`.
fn new_life(rows: &[Row]) -> bool {
    let life = rows.iter().rev().take_while(|r| **r != Row::Reset);
    !life.into_iter().any(|r| *r == Row::Init)
}

#[derive(Debug, Clone)]
enum Body {
    /// The rows it adds, and how many it was cut after.
    Segment(usize, Vec<Row>),
    Snapshot(Vec<Row>),
}

/// An upload that its hold got no answer for.
#[derive(Debug, Clone)]
struct Late {
    key: String,
    body: Body,
    sent_ms: u64,
}

#[derive(Debug, Clone, Default)]
struct Record {
    generation: u64,
    held: bool,
    /// When it was last written, or when its holder died.
    ended_ms: u64,
    /// ADR 0035, in an app that has it.
    head: Option<Requirement>,
    /// To take over: the hold of this generation ended with every upload of its own
    /// answered, and nothing of a hold up to it can still come in front of this head.
    word: Option<(u64, SegmentId)>,
}

/// One step of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    /// A hold: what its events do, and how it ends.
    Hold(Events, Ending),
    /// An idle pass.
    Pass,
    /// The idle expiry of a record whose history is empty: a reset, no snapshot before it.
    ExpireEmpty(Upload),
    /// The oldest upload on its way lands.
    Land,
    /// The bucket takes no object of a history, or takes them again.
    Writes(bool),
    /// Half an hour and more goes by; whatever was on its way has landed or never will.
    Quiet,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Events {
    /// The node dies before any event, after the start functions.
    None,
    Read,
    Write(Upload),
    /// One write that is answered, then another.
    WriteThen(Upload),
    Delete(Upload),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Upload {
    Answered,
    /// On its way with no answer: the hold is over.
    OnItsWay,
    /// Refused, and it will not land.
    Refused,
    /// The node died before it was sent.
    Lost,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ending {
    Released,
    Dies,
}

/// What a run is given.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Setting {
    /// The app's records carry the head (ADR 0035).
    pub(crate) recorded: bool,
    /// The component has a start function that reads the database and sends something.
    pub(crate) start_function: bool,
    /// A database from before the node joined a cluster lies on the node.
    pub(crate) local_database: bool,
    /// How the anchors end, in the order in which holds send one; answered once these
    /// are used up.
    pub(crate) anchors: &'static [Upload],
}

#[derive(Debug, Default)]
pub(crate) struct Outcome {
    pub(crate) violations: BTreeSet<Violation>,
    pub(crate) notes: Vec<String>,
    /// Rows that holds uploaded above what they restored, to settle it.
    pub(crate) anchors: u64,
    /// Times that somebody was told something.
    pub(crate) served: u64,
    /// Of those, from a history that was one snapshot and nothing else, with rows in it.
    pub(crate) from_a_snapshot_alone: u64,
}

struct World {
    rule: Rule,
    setting: Setting,
    objects: BTreeMap<String, Body>,
    late: Vec<Late>,
    record: Option<Record>,
    told: Vec<Vec<Row>>,
    writes: bool,
    now_ms: u64,
    next_row: u64,
    anchors_sent: usize,
    out: Outcome,
}

/// Where a hold's own row above `head` is.
fn rows_head(generation: u64, head: SegmentId) -> SegmentId {
    SegmentId {
        generation,
        txid: head.txid + 1,
    }
}

fn rank(id: SegmentId) -> (u64, u64) {
    (id.generation, id.txid)
}

fn known(id: SegmentId) -> Position {
    if id == EMPTY {
        return Position::Empty;
    }
    Position::Known {
        generation: id.generation,
        txid: id.txid,
        checksum: 0,
    }
}

/// To take over: the head is the newest object of the highest generation, a snapshot too.
/// A hold's first snapshot is its only object until it next writes.
fn plan(rule: Rule, listing: &Listing) -> Result<Plan, PlanError> {
    let newest = |ids: &mut dyn Iterator<Item = SegmentId>| ids.max_by_key(|id| rank(*id));
    let segment = newest(&mut listing.segments.iter().map(|s| s.id));
    let snapshot = newest(&mut listing.snapshots.iter().copied());
    if rule == Rule::Designed
        && let Some(snapshot) = snapshot
        && segment.is_none_or(|s| rank(snapshot) > rank(s))
    {
        return Ok(Plan {
            snapshot: Some(snapshot),
            segments: Vec::new(),
        });
    }
    plan_restore(listing)
}

/// The rule of `0.26.1` for a recorded head (ADR 0035, amendment of 2026-12-29), which the
/// design keeps: of a hold below the stamp, and in front of the head.
fn abandoned(floor: &Requirement, id: SegmentId) -> bool {
    match floor.head {
        Position::Known {
            generation, txid, ..
        } => id.generation < floor.set_at && rank(id) > (generation, txid),
        _ => false,
    }
}

/// To take over: whether what a hold restored can still be changed by an upload of a hold
/// before it. `end`: where the restored history ends. `word`: the record's, as acquired.
/// `quiet_for`: how long ago the hold before ended, by the bucket's clock.
fn is_settled(
    end: SegmentId,
    hold: u64,
    word: Option<(u64, SegmentId)>,
    quiet_for: Option<u64>,
) -> bool {
    end == EMPTY
        || settled(Some(end.generation), hold - 1, quiet_for, QUIET_MS)
        || word == Some((hold - 1, end))
}

enum Restored {
    Yes(SegmentId, Vec<Row>),
    /// The history is not one chain, or does not show the recorded head.
    Refused(&'static str),
}

impl World {
    fn found(&mut self, v: Violation, note: String) {
        self.out.violations.insert(v);
        self.out.notes.push(format!("{v:?}: {note}"));
    }

    fn listing(&self) -> Listing {
        Listing::from_keys(self.objects.keys().map(String::as_str))
    }

    fn rows_of(&self, listing: &Listing, plan: &Plan) -> Option<Vec<Row>> {
        let mut rows = match plan.snapshot {
            Some(id) => match self.objects.get(&snapshot_key(id))? {
                Body::Snapshot(rows) => rows.clone(),
                Body::Segment(..) => return None,
            },
            None => Vec::new(),
        };
        for id in &plan.segments {
            let segment = listing.segments.iter().find(|s| s.id == *id)?;
            match self.objects.get(&segment_key(segment))? {
                Body::Segment(after, more) if *after == rows.len() => rows.extend(more),
                _ => return None,
            }
        }
        Some(rows)
    }

    /// What a hold that inherited `floor` restores.
    fn restore(&self, floor: Option<&Requirement>) -> Restored {
        let mut listing = self.listing();
        let mut left_out = false;
        loop {
            let Ok(plan) = plan(self.rule, &listing) else {
                return Restored::Refused("a link is missing");
            };
            let chain: Vec<(SegmentId, Option<u64>)> = plan
                .snapshot
                .into_iter()
                .chain(plan.segments.iter().copied())
                .map(|id| (id, Some(0)))
                .collect();
            if prove(floor, &chain) == Proof::Missing {
                let head_listed = floor.is_some_and(|f| {
                    let ids = listing.segments.iter().map(|s| s.id);
                    ids.chain(listing.snapshots.iter().copied())
                        .any(|id| known(id) == f.head)
                });
                if self.rule == Rule::Designed
                    && !left_out
                    && head_listed
                    && let Some(floor) = floor
                {
                    listing.segments.retain(|s| !abandoned(floor, s.id));
                    listing.snapshots.retain(|s| !abandoned(floor, *s));
                    left_out = true;
                    continue;
                }
                return Restored::Refused("the recorded head is not visible");
            }
            return match self.rows_of(&listing, &plan) {
                Some(rows) => Restored::Yes(plan.head(), rows),
                None => Restored::Refused("the chain does not apply"),
            };
        }
    }

    /// An upload of a hold: what became of it. A bucket that takes no writes refuses.
    fn put(&mut self, key: String, body: Body, how: Upload) -> Upload {
        let how = if self.writes { how } else { Upload::Refused };
        match how {
            Upload::Answered => {
                self.objects.entry(key).or_insert(body);
            }
            Upload::OnItsWay => {
                let sent_ms = self.now_ms;
                self.late.push(Late { key, body, sent_ms });
            }
            Upload::Refused | Upload::Lost => {}
        }
        how
    }

    fn tell(&mut self, rows: &[Row], head: SegmentId) {
        self.told.push(rows.to_vec());
        self.out.served += 1;
        let listing = self.listing();
        let alone = listing.snapshots.contains(&head)
            && !listing
                .segments
                .iter()
                .any(|s| s.id.generation >= head.generation);
        self.out.from_a_snapshot_alone += u64::from(alone && !rows.is_empty());
    }

    /// Whoever restores now: is it what everybody was told?
    fn check(&mut self, rows: &[Row], when: &str) {
        let lost = self.told.iter().find(|t| rows.get(..t.len()) != Some(t));
        if let Some(lost) = lost.cloned() {
            self.found(
                Violation::ToldAndLost,
                format!("{when}: told {lost:?}, restored {rows:?}"),
            );
        }
    }

    fn acquire(&mut self) -> (u64, Record) {
        let before = self.record.clone().unwrap_or_else(|| Record {
            // An actor without a record starts above the keys of its history.
            generation: self.listing().highest_generation(),
            ended_ms: self.now_ms,
            ..Record::default()
        });
        let generation = before.generation + 1;
        self.record = Some(Record {
            generation,
            held: true,
            ended_ms: self.now_ms,
            head: before.head,
            word: None,
        });
        (generation, before)
    }

    /// The record that a hold leaves when it ends in order.
    fn release(&mut self, generation: u64, head: Option<Requirement>, word: Option<SegmentId>) {
        self.record = Some(Record {
            generation,
            held: false,
            ended_ms: self.now_ms,
            head: head.filter(|_| self.setting.recorded),
            // Kept whichever server runs, so that each can be judged by it; only the
            // design reads it.
            word: word.map(|at| (generation, at)),
        });
    }

    fn dies(&mut self) {
        if let Some(record) = &mut self.record {
            record.ended_ms = self.now_ms;
        }
    }

    /// The segment that adds `add` above `head`, for a hold of `generation`.
    fn segment(
        generation: u64,
        head: SegmentId,
        after: usize,
        add: Vec<Row>,
    ) -> (SegmentId, String, Body) {
        let id = SegmentId {
            generation,
            txid: head.txid + 1,
        };
        let key = segment_key(&Segment {
            id,
            parent_generation: head.generation,
        });
        (id, key, Body::Segment(after, add))
    }

    /// A hold from its acquisition to its end.
    fn hold(&mut self, events: Events, ending: Ending) {
        let (generation, before) = self.acquire();
        let floor = before.head;
        let (mut head, mut rows) = match self.restore(floor.as_ref()) {
            Restored::Yes(head, rows) => (head, rows),
            Restored::Refused(why) => {
                if self.late.is_empty() && self.writes {
                    self.found(Violation::NeverOpens, format!("hold {generation}: {why}"));
                }
                // The record keeps the head it had.
                self.release(generation, floor, None);
                return;
            }
        };
        self.check(&rows, "a hold's restore");
        let quiet_for = Some(self.now_ms.saturating_sub(before.ended_ms));
        let word = before.word.filter(|_| !before.held);
        // What the design's evidence says, whichever server runs.
        let by_design = is_settled(head, generation, word, quiet_for);
        let proven = match self.rule {
            Rule::Released => true,
            Rule::FirstRepair => {
                head == EMPTY
                    || ended(&rows)
                    || settled(Some(head.generation), generation - 1, None, QUIET_MS)
            }
            Rule::Designed => by_design,
        };
        let first_snapshot = Upload::Answered;
        let mut is_settled_now = proven;
        // The first snapshot of an empty history, a local database in it if there is one.
        if head == EMPTY {
            if self.setting.local_database {
                rows = vec![Row::Init, Row::Write(0)];
            }
            let id = SegmentId {
                generation,
                txid: 1,
            };
            match self.put(
                snapshot_key(id),
                Body::Snapshot(rows.clone()),
                first_snapshot,
            ) {
                Upload::Answered => head = id,
                Upload::OnItsWay | Upload::Lost => return self.dies(),
                Upload::Refused => return self.release(generation, floor, None),
            }
        }
        // To take over: before the component is instantiated, and for an actor that
        // ended too.
        if self.rule == Rule::Designed && !proven {
            match self.anchor(generation, head, &mut rows, by_design) {
                Upload::Answered => (head, is_settled_now) = (rows_head(generation, head), true),
                Upload::OnItsWay | Upload::Lost => return self.dies(),
                // The record keeps the head it had: this one is not settled.
                Upload::Refused => return self.release(generation, floor, None),
            }
        }
        if self.setting.start_function {
            self.tell(&rows, head);
        }
        if events == Events::None {
            return match ending {
                Ending::Dies => self.dies(),
                Ending::Released => self.end(generation, head, floor, is_settled_now),
            };
        }
        if self.rule == Rule::FirstRepair && !proven {
            match self.anchor(generation, head, &mut rows, by_design) {
                Upload::Answered => (head, is_settled_now) = (rows_head(generation, head), true),
                Upload::OnItsWay | Upload::Lost => return self.dies(),
                Upload::Refused => return self.end(generation, head, floor, is_settled_now),
            }
        }
        // `on-init` sees the database and may send something; what it writes goes up
        // with the first event.
        let mut add = Vec::new();
        if new_life(&rows) {
            self.tell(&rows, head);
            add.push(Row::Init);
        }
        let writes: &[(Row, Upload)] = match events {
            Events::Read | Events::None => &[],
            Events::Write(how) => &[(Row::Write(0), how)],
            Events::WriteThen(how) => &[(Row::Write(0), Upload::Answered), (Row::Write(0), how)],
            Events::Delete(how) => &[(Row::Reset, how)],
        };
        let mut uploads: Vec<(Vec<Row>, Upload)> = Vec::new();
        for (row, how) in writes {
            let row = match row {
                Row::Write(_) => {
                    self.next_row += 1;
                    Row::Write(self.next_row)
                }
                other => *other,
            };
            add.push(row);
            uploads.push((std::mem::take(&mut add), *how));
        }
        if !add.is_empty() {
            uploads.push((add, Upload::Answered));
        }
        for (add, how) in uploads {
            let (id, key, body) = Self::segment(generation, head, rows.len(), add.clone());
            match self.put(key, body, how) {
                Upload::Answered => {
                    rows.extend(add);
                    (head, is_settled_now) = (id, true);
                    self.tell(&rows, head);
                }
                // Its caller is told "unknown", and the actor is given up.
                Upload::OnItsWay | Upload::Lost => return self.dies(),
                Upload::Refused => return self.end(generation, head, floor, is_settled_now),
            }
        }
        if events == Events::Read {
            self.tell(&rows, head);
        }
        if ending == Ending::Dies {
            return self.dies();
        }
        // The snapshot that a hibernation takes of a small database it wrote.
        if head.generation == generation {
            let _ = self.put(
                snapshot_key(head),
                Body::Snapshot(rows.clone()),
                Upload::Answered,
            );
        }
        self.end(generation, head, floor, is_settled_now);
    }

    /// One row of the hold's own above what it restored. Counted, and judged against what
    /// the design's evidence said.
    fn anchor(
        &mut self,
        generation: u64,
        head: SegmentId,
        rows: &mut Vec<Row>,
        by_design: bool,
    ) -> Upload {
        let how = self.setting.anchors.get(self.anchors_sent);
        let how = how.copied().unwrap_or(Upload::Answered);
        self.anchors_sent += 1;
        let (_, key, body) = Self::segment(generation, head, rows.len(), vec![Row::Anchor]);
        let sent = self.put(key, body, how);
        match sent {
            Upload::Answered => {
                self.out.anchors += 1;
                rows.push(Row::Anchor);
                if by_design {
                    self.found(
                        Violation::PaidWhenClean,
                        format!("hold {generation} anchored what the hold before left settled"),
                    );
                }
            }
            Upload::Refused if by_design => self.found(
                Violation::RefusedWhenSettled,
                format!("hold {generation} ran no event on a history that nothing can change"),
            ),
            Upload::Refused | Upload::OnItsWay | Upload::Lost => {}
        }
        sent
    }

    /// The hold ends in order. The head that it verified goes into the record with its
    /// own generation as the stamp. To take over: only once it is settled; until then
    /// the record keeps what it had.
    fn end(
        &mut self,
        generation: u64,
        head: SegmentId,
        floor: Option<Requirement>,
        is_settled_now: bool,
    ) {
        let verified = Requirement {
            head: known(head),
            set_at: generation,
            completeness: Completeness::Complete,
        };
        let promoted = match self.rule {
            Rule::Designed if !is_settled_now => floor,
            _ => Some(verified),
        };
        self.release(generation, promoted, is_settled_now.then_some(head));
    }

    fn pass(&mut self) {
        if self.record.as_ref().is_none_or(|r| r.held) {
            return;
        }
        let (generation, before) = self.acquire();
        let listing = self.listing();
        let head = plan(self.rule, &listing).map(|p| p.head()).ok();
        if self.writes
            && let Some((_, gone)) = idle_collectable(&listing, before.generation)
        {
            for key in gone {
                self.objects.remove(&key);
            }
        }
        // To take over: the pass uploads nothing, so the word goes on if the history
        // still ends where it says.
        let word = before
            .word
            .filter(|(g, at)| *g == before.generation && Some(*at) == head)
            .map(|(_, at)| at);
        self.release(generation, before.head, word);
    }

    fn expire_empty(&mut self, how: Upload) {
        if !self.objects.is_empty() || self.record.as_ref().is_some_and(|r| r.held) {
            return;
        }
        let (generation, before) = self.acquire();
        let (id, key, body) = Self::segment(generation, EMPTY, 0, vec![Row::Reset]);
        match self.put(key, body, how) {
            Upload::Answered => self.end(generation, id, before.head, true),
            Upload::OnItsWay | Upload::Lost => self.dies(),
            Upload::Refused => self.release(generation, before.head, None),
        }
    }

    fn land(&mut self) {
        if self.late.is_empty() {
            return;
        }
        let late = self.late.remove(0);
        self.objects.entry(late.key).or_insert(late.body);
    }

    fn step(&mut self, step: Step) {
        self.now_ms += STEP_MS;
        // Nothing stays on its way for longer than a request lives.
        while self
            .late
            .first()
            .is_some_and(|l| l.sent_ms + LANDS_WITHIN_MS <= self.now_ms)
        {
            self.land();
        }
        match step {
            Step::Hold(events, ending) => self.hold(events, ending),
            Step::Pass => self.pass(),
            Step::ExpireEmpty(how) => self.expire_empty(how),
            Step::Land => self.land(),
            Step::Writes(on) => self.writes = on,
            Step::Quiet => {
                while !self.late.is_empty() {
                    self.land();
                }
                self.now_ms += QUIET_MS + STEP_MS;
            }
        }
    }

    /// At the end, with the bucket well and everything landed: the actor opens, and to
    /// what everybody was told.
    fn judge(mut self) -> Outcome {
        self.writes = true;
        while !self.late.is_empty() {
            self.land();
        }
        let floor = self.record.as_ref().and_then(|r| r.head);
        match self.restore(floor.as_ref()) {
            Restored::Yes(_, rows) => self.check(&rows, "at the end"),
            Restored::Refused(why) => {
                self.found(Violation::NeverOpens, format!("at the end: {why}"))
            }
        }
        self.out
    }
}

/// Runs `steps` under `rule`.
pub(crate) fn run(rule: Rule, setting: Setting, steps: &[Step]) -> Outcome {
    let mut w = World {
        rule,
        setting,
        objects: BTreeMap::new(),
        late: Vec::new(),
        record: None,
        told: Vec::new(),
        writes: true,
        now_ms: 0,
        next_row: 0,
        anchors_sent: 0,
        out: Outcome::default(),
    };
    for step in steps {
        w.step(*step);
    }
    w.judge()
}

/// Steps drawn from `seed`: holds that read, write and delete, that die with an upload on
/// its way, passes, landings in any order of time, a bucket that takes no writes for a
/// while, and long silences.
pub(crate) fn drawn(seed: u64) -> (Setting, Vec<Step>) {
    let mut rng = Rng::new(seed);
    let upload = |rng: &mut Rng| match rng.below(10) {
        0..=5 => Upload::Answered,
        6..=8 => Upload::OnItsWay,
        _ => Upload::Refused,
    };
    let setting = Setting {
        recorded: rng.chance(50),
        start_function: rng.chance(50),
        local_database: rng.chance(20),
        anchors: [
            &[][..],
            &[Upload::OnItsWay],
            &[Upload::Answered, Upload::OnItsWay, Upload::Refused],
            &[Upload::Lost, Upload::Answered, Upload::OnItsWay],
        ][rng.below(4) as usize],
    };
    let mut steps = Vec::new();
    if rng.chance(20) {
        steps.push(Step::Hold(Events::None, Ending::Released));
        steps.push(Step::ExpireEmpty(upload(&mut rng)));
    }
    for _ in 0..40 {
        let ending = if rng.chance(25) {
            Ending::Dies
        } else {
            Ending::Released
        };
        steps.push(match rng.below(20) {
            0..=4 => Step::Hold(Events::Read, ending),
            5..=7 => Step::Hold(Events::Write(upload(&mut rng)), ending),
            8..=9 => Step::Hold(Events::WriteThen(upload(&mut rng)), ending),
            10 => Step::Hold(Events::Delete(upload(&mut rng)), ending),
            11 => Step::Hold(Events::None, Ending::Dies),
            12..=14 => Step::Pass,
            15..=17 => Step::Land,
            18 => Step::Writes(rng.chance(50)),
            _ => Step::Quiet,
        });
    }
    (setting, steps)
}

/// The design on every seed: nothing told is taken back, and the actor opens at the end.
pub(crate) fn safe_on_every_seed() -> (u64, u64) {
    let (mut anchors, mut served) = (0, 0);
    for seed in 0..wasmkeep_sim::seeds() {
        let (setting, steps) = drawn(seed);
        let o = run(Rule::Designed, setting, &steps);
        assert!(
            o.violations.is_empty(),
            "seed {seed}, {setting:?}: {:?}\n{}\n{steps:#?}",
            o.violations,
            o.notes.join("\n")
        );
        anchors += o.anchors;
        served += o.served;
    }
    (anchors, served)
}

/// How many seeds find `by` under `rule`.
pub(crate) fn seeds_that_find(rule: Rule, by: Violation) -> u64 {
    (0..wasmkeep_sim::seeds())
        .filter(|seed| {
            let (setting, steps) = drawn(*seed);
            run(rule, setting, &steps).violations.contains(&by)
        })
        .count() as u64
}
