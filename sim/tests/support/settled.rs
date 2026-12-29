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
//! marked `to take over`: the one decision on the listing and the record ([`decide`]), which
//! leaves out what was abandoned before it plans and lets a snapshot be the end; whether
//! that end is settled; the record written once more as the anchor, before the component is
//! instantiated; the release and the idle pass that stamp only a settled head; and the tools
//! that read through the same decision.
//!
//! Four servers run the same steps: the released one, the first repair (a row in the
//! history), the repair tried for `0.26.1`, and the design.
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
    /// The repair tried for `0.26.1`: the released server, and a late upload in front of
    /// a recorded head is left out once the plan with it has proven nothing.
    StuckRepair,
    /// The design: one decision on the listing and the record, and the record written
    /// once more as the anchor.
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
    /// A tool that reads the bucket (a backup, a restore to a point) took a history that
    /// the server does not continue, and did not say so.
    ReaderOnAnotherBranch,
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
    /// It names a witness whose tail the next hold resolves first.
    tail: bool,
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
    /// A tool reads the actor's history from the bucket: a backup, a restore to a point.
    Reader,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Events {
    /// The node dies before any event, after the start functions.
    None,
    /// The hold writes its record once more, to name a witness, and nothing else.
    NamesWitness,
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
    /// Times that a tool said "not settled", or "by the listing alone", and kept nothing.
    pub(crate) not_settled_said: u64,
    /// Histories that tools kept.
    pub(crate) copies: u64,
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
    /// What tools kept.
    copies: Vec<Vec<Row>>,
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

/// Of a hold below the record's stamp, and after its head: on a branch that the stamp's
/// hold did not take.
fn abandoned(floor: &Requirement, id: SegmentId) -> bool {
    let after = match floor.head {
        Position::Known {
            generation, txid, ..
        } => rank(id) > (generation, txid),
        Position::Empty => true,
        Position::Unknown => false,
    };
    id.generation < floor.set_at && after
}

/// Which history is this actor's, by the listing and the record's head: the plan, or
/// why there is none. To take over (the design's): what was abandoned is left out before
/// anything is planned.
pub(crate) fn decide(
    rule: Rule,
    mut listing: Listing,
    floor: Option<&Requirement>,
) -> Result<(Listing, Plan), &'static str> {
    let leave_out = |listing: &mut Listing, floor: &Requirement| {
        listing.segments.retain(|s| !abandoned(floor, s.id));
        listing.snapshots.retain(|s| !abandoned(floor, *s));
    };
    if rule == Rule::Designed
        && let Some(floor) = floor
    {
        leave_out(&mut listing, floor);
    }
    let mut left_out = false;
    loop {
        let plan = plan(rule, &listing).map_err(|_| "a link is missing")?;
        let chain: Vec<(SegmentId, Option<u64>)> = plan
            .snapshot
            .into_iter()
            .chain(plan.segments.iter().copied())
            .map(|id| (id, Some(0)))
            .collect();
        if prove(floor, &chain) != Proof::Missing {
            return Ok((listing, plan));
        }
        let head_listed = floor.is_some_and(|f| {
            let ids = listing.segments.iter().map(|s| s.id);
            ids.chain(listing.snapshots.iter().copied())
                .any(|id| known(id) == f.head)
        });
        match floor {
            Some(floor) if rule == Rule::StuckRepair && !left_out && head_listed => {
                leave_out(&mut listing, floor);
                left_out = true;
            }
            _ => return Err("the recorded head is not visible"),
        }
    }
}

/// To take over: whether what hold `hold` restored can still be changed by an upload of a
/// hold before it. `end`: where the history ends. `word`: the stamp and head of the
/// record as acquired. `quiet_for`: how long ago the hold before ended, by the bucket's
/// clock. An empty history is no exception: its end is of no hold.
fn is_settled(
    end: SegmentId,
    hold: u64,
    word: Option<(u64, SegmentId)>,
    quiet_for: Option<u64>,
) -> bool {
    settled(Some(end.generation), hold - 1, quiet_for, QUIET_MS) || word == Some((hold - 1, end))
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
        match decide(self.rule, self.listing(), floor) {
            Ok((listing, plan)) => match self.rows_of(&listing, &plan) {
                Some(rows) => Restored::Yes(plan.head(), rows),
                None => Restored::Refused("the chain does not apply"),
            },
            Err(why) => Restored::Refused(why),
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
            // The record keeps its head and stamp, and its tail, while it is held.
            head: before.head,
            word: before.word,
            tail: before.tail,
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
            tail: false,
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
        // The tail's resolution took a position that the restore must reach. To take
        // over: the decision's end, not the listing's.
        let reach = match self.rule {
            Rule::Designed => Some(head),
            _ => plan_restore(&self.listing()).ok().map(|p| p.head()),
        };
        if before.tail
            && let Some(reach) = reach
            && rank(head) < rank(reach)
        {
            if self.late.is_empty() && self.writes {
                self.found(
                    Violation::NeverOpens,
                    format!(
                        "hold {generation}: behind {reach:?}, which the tail's resolution took"
                    ),
                );
            }
            self.release(generation, floor, None);
            if let Some(record) = &mut self.record {
                record.tail = true;
            }
            return;
        }
        self.check(&rows, "a hold's restore");
        let quiet_for = Some(self.now_ms.saturating_sub(before.ended_ms));
        let word = before.word;
        // What the design's evidence says, whichever server runs.
        let by_design = is_settled(head, generation, word, quiet_for);
        let proven = match self.rule {
            Rule::Released | Rule::StuckRepair => true,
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
        // To take over: the record written once more, before the component is
        // instantiated, and for an actor that ended too.
        if self.rule == Rule::Designed && !proven {
            let how = self.setting.anchors.get(self.anchors_sent);
            let how = how.copied().unwrap_or(Upload::Answered);
            self.anchors_sent += 1;
            // A write of the record is read back: it is there or it is not.
            if matches!(how, Upload::Answered | Upload::OnItsWay) {
                self.out.anchors += 1;
                self.stamp(generation, head);
            }
            match how {
                Upload::Answered => is_settled_now = true,
                Upload::OnItsWay | Upload::Lost => return self.dies(),
                // The record keeps the head it had: this one is not settled.
                Upload::Refused => return self.release(generation, floor, None),
            }
        }
        if self.setting.start_function {
            self.tell(&rows, head);
        }
        if events == Events::NamesWitness {
            self.stamp(generation, head);
            if let Some(record) = &mut self.record {
                record.tail = true;
            }
        }
        if matches!(events, Events::None | Events::NamesWitness) {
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
            Events::Read | Events::None | Events::NamesWitness => &[],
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

    /// The held record names `head` with the hold's own generation as the stamp.
    fn stamp(&mut self, generation: u64, head: SegmentId) {
        let recorded = self.setting.recorded;
        if let Some(record) = &mut self.record {
            record.word = Some((generation, head));
            record.head = recorded.then_some(Requirement {
                head: known(head),
                set_at: generation,
                completeness: Completeness::Complete,
            });
        }
    }

    /// The first repair's: one row of the hold's own above what it restored. Counted,
    /// and judged against what the design's evidence said.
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
        let end = match self.restore(before.head.as_ref()) {
            Restored::Yes(end, _) => Some(end),
            Restored::Refused(_) => None,
        };
        if self.writes
            && let Some((_, gone)) = idle_collectable(&listing, before.generation)
        {
            for key in gone {
                self.objects.remove(&key);
            }
        }
        // To take over: the pass uploads nothing, so it stamps its own generation on a
        // history that still ends where the record says.
        let word = before
            .word
            .filter(|(g, at)| *g == before.generation && Some(*at) == end)
            .map(|(_, at)| at);
        let head = match (self.rule, word) {
            (Rule::Designed, Some(at)) => Some(Requirement {
                head: known(at),
                set_at: generation,
                completeness: Completeness::Complete,
            }),
            _ => before.head,
        };
        self.release(generation, head, word);
    }

    /// A tool reads the actor from the bucket and keeps what it read.
    fn reader(&mut self) {
        let record = self.record.clone();
        let floor = record.as_ref().and_then(|r| r.head);
        // What a hold would restore now.
        let Restored::Yes(end, live) = self.restore(floor.as_ref()) else {
            return;
        };
        let rows = if self.rule == Rule::Designed {
            let quiet = |r: &Record| self.now_ms.saturating_sub(r.ended_ms) >= QUIET_MS;
            let is_settled = record
                .as_ref()
                .is_some_and(|r| !r.held && (r.word == Some((r.generation, end)) || quiet(r)));
            if !is_settled {
                self.out.not_settled_said += 1;
                return;
            }
            live.clone()
        } else {
            // By the listing alone.
            let listing = self.listing();
            let Ok(plan) = plan_restore(&listing) else {
                return;
            };
            let Some(rows) = self.rows_of(&listing, &plan) else {
                return;
            };
            rows
        };
        if live.get(..rows.len()) != Some(&rows) {
            self.found(
                Violation::ReaderOnAnotherBranch,
                format!("kept {rows:?}, the server restores {live:?}"),
            );
        }
        self.out.copies += 1;
        self.copies.push(rows);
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
            Step::Reader => self.reader(),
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
            Restored::Yes(_, rows) => {
                self.check(&rows, "at the end");
                let kept = self.copies.iter().find(|c| rows.get(..c.len()) != Some(c));
                if let Some(kept) = kept.cloned() {
                    self.found(
                        Violation::ReaderOnAnotherBranch,
                        format!("at the end: kept {kept:?}, the actor is {rows:?}"),
                    );
                }
            }
            Restored::Refused(why) => {
                self.found(Violation::NeverOpens, format!("at the end: {why}"))
            }
        }
        self.out
    }
}

/// Runs `steps` under `rule`.
pub(crate) fn run(rule: Rule, setting: Setting, steps: &[Step]) -> Outcome {
    // An app without the recorded head has no stamp for the decision: the design is the
    // released server there.
    let rule = match rule {
        Rule::Designed if !setting.recorded => Rule::Released,
        rule => rule,
    };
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
        copies: Vec::new(),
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
            12 if rng.chance(30) => Step::Hold(Events::NamesWitness, Ending::Dies),
            12 if rng.chance(50) => Step::Reader,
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
        let setting = Setting {
            recorded: true,
            ..setting
        };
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
    // Some are rare in a draw: never fewer runs than find each.
    (0..wasmkeep_sim::seeds().max(5_000))
        .filter(|seed| {
            let (setting, steps) = drawn(*seed);
            run(rule, setting, &steps).violations.contains(&by)
        })
        .count() as u64
}
