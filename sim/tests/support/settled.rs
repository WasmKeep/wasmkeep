//! Which history is an actor's, and when it may be told (the ADR proposed beside ADR 0067,
//! and its G8): one actor, its history with snapshots, resets and collection, its ownership
//! record with a head and a stamp, holds that die with an upload on its way, the idle pass,
//! and the tools that read the bucket.
//!
//! `gated.rs` has neither snapshots nor the record's head; the orders here need both and
//! none of its gate, so they have a small model of their own. No time passes inside a step,
//! so it needs no runtime: a run is a list of steps, written out for the orders that the
//! reviews found, drawn from a seed for the rest. An upload on its way lands when a step
//! says so, however much later: nothing bounds it.
//!
//! What is the server's own code here: the choice of what a restore reads
//! ([`plan_restore`]), the keys, what the idle pass deletes ([`idle_collectable`]), whether a
//! chain proves a recorded head ([`prove`]), and the one decision of ADR 0068
//! ([`wasmkeep_cluster::ancestry`]): what is left out before anything is planned, whether a
//! hold's history is settled, and what a tool may keep. And how a hold starts
//! ([`tenure::activate`]) and anchors, and what its release says if it ran nothing
//! (`anchored.rs`).
//!
//! Five servers run the same steps: the released one, the first repair (a row in the
//! history), the repair tried for `0.26.1`, the design's second draft, and the design.
//!
//! A database is the list of the rows ever written to it, as in `gated.rs`: a delete's reset
//! and the first repair's anchor are rows. So "was it taken back" is a question about
//! prefixes.

use std::collections::{BTreeMap, BTreeSet};

use wasmkeep_cluster::ancestry;
use wasmkeep_cluster::blob_sweep::{QUIET_MS, settled};
use wasmkeep_cluster::local_heads::{Proof, Requirement, prove};
use wasmkeep_cluster::recorded_head::{Completeness, Position};
use wasmkeep_cluster::replication::{
    EMPTY, Listing, Plan, PlanError, Segment, SegmentId, idle_collectable, plan_restore,
    segment_key, snapshot_key,
};
use wasmkeep_cluster::tenure::{self, ActivateFault, LeaseView, NotActivated};
use wasmkeep_sim::rng::Rng;

use anchored::{Still, Verified, at_once};

#[path = "anchored.rs"]
mod anchored;
#[path = "switched.rs"]
pub(crate) mod switched;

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
    /// The design's second draft: the record as the anchor, and with it half an hour of
    /// silence as a proof, a tool that uses a hold's test, an `accept-loss` that forgets
    /// the stamp, a release that writes the stamp it inherited.
    SecondDraft,
    /// The design.
    Designed,
}

impl Rule {
    /// Whether the record's stamp decides, and is the anchor.
    pub(crate) fn by_record(self) -> bool {
        matches!(self, Self::SecondDraft | Self::Designed)
    }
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
    /// A tool that reads the bucket (a backup, a restore to a point) kept or put back a
    /// history that the actor's does not continue, and did not say so.
    ToolOnAnotherBranch,
    /// A hold that ran nothing, and wrote nothing of the history, said more of it in its
    /// release than its record did.
    SaidMore,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Row {
    /// What `on-init` writes.
    Init,
    Write(u64),
    Reset,
    /// The first repair's: a hold's own row above what it restored.
    Anchor,
}

/// Whether the actor ended: a reset, and above it nothing but anchors.
fn ended(rows: &[Row]) -> bool {
    rows.iter().rev().find(|r| **r != Row::Anchor) == Some(&Row::Reset)
}

/// Whether the guest's first event must run `on-init`.
fn new_life(rows: &[Row]) -> bool {
    let mut life = rows.iter().rev().take_while(|r| **r != Row::Reset);
    !life.any(|r| *r == Row::Init)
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
}

/// A stamp and the head it names: "the hold of this generation took this as the end".
type Stamp = (u64, SegmentId);

#[derive(Debug, Clone, Default)]
struct Record {
    generation: u64,
    held: bool,
    /// When it was last written, or when its holder died.
    ended_ms: u64,
    /// The head and stamp that the record carries (ADR 0035), in an app that has them.
    head: Option<Requirement>,
    /// The same as the design writes it, kept whichever server runs so that each can be
    /// judged by it. Under the design it is what `head` says.
    word: Option<Stamp>,
    /// It names a witness whose tail the next hold resolves first.
    tail: bool,
}

/// One step of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    /// A hold: what its events do, and how it ends.
    Hold(Events, Ending),
    /// A hold acquires and lists, and goes no further yet.
    Open,
    /// The hold that opened goes on.
    Resume(Events, Ending),
    /// A hold acquires and ends before it restored anything.
    Fumble,
    /// An idle pass.
    Pass,
    /// The idle expiry of a record whose history is empty: a reset, no snapshot before it.
    ExpireEmpty(Upload),
    /// The oldest upload on its way lands.
    Land,
    /// The bucket takes no object of a history, or takes them again.
    Writes(bool),
    /// Half an hour and more goes by. What is on its way stays on its way.
    Quiet,
    /// A tool reads the actor's history from the bucket and keeps it: a backup.
    Reader,
    /// A tool reads it and stages it, to put it back later: a restore to a point.
    Stage,
    /// What was staged is asked of the node that serves the actor.
    Install,
    /// The operator gives up what only the witness had.
    AcceptLoss,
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
    /// On its way with no answer: the hold is over. For a write of the record: it is
    /// there, and the hold believes that it failed.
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
    /// A fault put into the design: a hold that believes that its anchor failed writes
    /// the stamp it inherited when it releases.
    pub(crate) takes_back: bool,
    /// A fault in how a hold starts.
    pub(crate) fault: ActivateFault,
}

#[derive(Debug, Default)]
pub(crate) struct Outcome {
    pub(crate) violations: BTreeSet<Violation>,
    pub(crate) notes: Vec<String>,
    /// Writes that holds made only to settle what they restored.
    pub(crate) anchors: u64,
    /// Times that somebody was told something.
    pub(crate) served: u64,
    /// Of those, from a history that was one snapshot and nothing else, with rows in it.
    pub(crate) from_a_snapshot_alone: u64,
    /// Times that a tool said "provisional" and kept or staged nothing, or that the node
    /// refused what was staged.
    pub(crate) provisional_said: u64,
    /// Histories that tools kept.
    pub(crate) copies: u64,
}

/// A hold that acquired and listed.
struct Opened {
    generation: u64,
    before: Record,
    /// Whether the actor had a record before this hold.
    had_record: bool,
    head: SegmentId,
    rows: Vec<Row>,
}

/// A hold whose anchor is there, and which believes that it failed.
struct Failing {
    generation: u64,
    before: Record,
    hold: Verified,
}

/// The start of a hold that verified a history which ends at `head`.
struct Starting<'a> {
    world: &'a mut World,
    generation: u64,
    head: &'a mut SegmentId,
    rows: &'a mut Vec<Row>,
    hold: &'a Verified,
    /// It must anchor what it restored.
    waits: bool,
    /// How its anchor ends.
    how: Upload,
}

impl tenure::Activating for Starting<'_> {
    type Clock = Still;
    type Timer = Still;
    /// What became of its first snapshot.
    type Error = Upload;

    /// The first snapshot of an empty history, a local database in it if there is one.
    async fn replicate(&mut self) -> Result<(), Upload> {
        if *self.head != EMPTY {
            return Ok(());
        }
        if self.world.setting.local_database {
            *self.rows = vec![Row::Init, Row::Write(0)];
        }
        let id = SegmentId {
            generation: self.generation,
            txid: 1,
        };
        let body = Body::Snapshot(self.rows.clone());
        match self.world.put(snapshot_key(id), body, Upload::Answered) {
            Upload::Answered => {
                *self.head = id;
                self.hold.lease.acknowledge(Some(known(id))).unwrap();
                Ok(())
            }
            how => Err(how),
        }
    }

    async fn learn(&mut self) -> Result<(), Upload> {
        Ok(())
    }

    async fn hold(&mut self) -> Option<tenure::Verified<Still, Still>> {
        Some(tenure::Verified {
            lease: self.hold.lease.clone(),
            waits: self.waits,
        })
    }

    async fn anchor(&mut self, _lease: &LeaseView<Still, Still>) -> Result<(), String> {
        let anchored = self.hold.anchor(self.how).await;
        let own = |said: &(Requirement, ancestry::Stamp)| said.1.hold == self.generation;
        if let Some((head, stamp)) = self.hold.said().filter(own) {
            assert_eq!(stamp.end, *self.head, "an anchor of another end");
            self.world.out.anchors += 1;
            let record = self.world.record.as_mut().unwrap();
            (record.head, record.word) = (Some(head), Some((stamp.hold, stamp.end)));
        }
        anchored
    }
}

struct World {
    rule: Rule,
    setting: Setting,
    objects: BTreeMap<String, Body>,
    late: Vec<Late>,
    record: Option<Record>,
    /// The hold that opened and has not gone on.
    opened: Option<Opened>,
    /// The hold whose anchor is there, and which believes that it failed: it has run
    /// nothing and has yet to release.
    failing: Option<Failing>,
    told: Vec<Vec<Row>>,
    writes: bool,
    now_ms: u64,
    next_row: u64,
    anchors_sent: usize,
    /// What tools kept.
    copies: Vec<Vec<Row>>,
    staged: Option<Vec<Row>>,
    /// Servers of several kinds run the steps (`switched.rs`). What one that does not go by
    /// the record read and told is not promised, nor that it opens every actor.
    several: bool,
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

fn requirement(stamp: Stamp) -> Requirement {
    Requirement {
        head: known(stamp.1),
        set_at: stamp.0,
        completeness: Completeness::Complete,
        in_bucket: None,
    }
}

/// The server's planner. The second draft's took the newest object of the highest
/// generation, a snapshot too; the design leaves the planner as it is.
fn plan(rule: Rule, listing: &Listing) -> Result<Plan, PlanError> {
    let newest = |ids: &mut dyn Iterator<Item = SegmentId>| ids.max_by_key(|id| rank(*id));
    let segment = newest(&mut listing.segments.iter().map(|s| s.id));
    let snapshot = newest(&mut listing.snapshots.iter().copied());
    if rule == Rule::SecondDraft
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

/// The earlier rule, by the planner's order: of a hold below the stamp, and after the head.
fn after_the_head(floor: &Requirement, id: SegmentId) -> bool {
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
/// why there is none. The design's is the server's own ([`ancestry::decide`]).
pub(crate) fn decide(
    rule: Rule,
    mut listing: Listing,
    floor: Option<&Requirement>,
) -> Result<(Listing, Plan), &'static str> {
    let by_order = |listing: &mut Listing, floor: &Requirement| {
        listing.segments.retain(|s| !after_the_head(floor, s.id));
        listing.snapshots.retain(|s| !after_the_head(floor, *s));
    };
    if let (Rule::SecondDraft, Some(floor)) = (rule, floor) {
        by_order(&mut listing, floor);
    }
    let mut left_out = false;
    loop {
        let plan = match rule {
            Rule::Designed => {
                let decided = ancestry::decide(listing, floor).map_err(|_| "a link is missing")?;
                listing = decided.listing;
                decided.plan
            }
            _ => plan(rule, &listing).map_err(|_| "a link is missing")?,
        };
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
                by_order(&mut listing, floor);
                left_out = true;
            }
            _ => return Err("the recorded head is not visible"),
        }
    }
}

/// The server's test ([`ancestry::is_settled`]), on a stamp of the model.
fn is_settled(end: SegmentId, hold: u64, stamp: Option<Stamp>, had_record: bool) -> bool {
    ancestry::is_settled(end, hold, stamp.map(said), had_record)
}

fn said((hold, end): Stamp) -> ancestry::Stamp {
    ancestry::Stamp { hold, end }
}

/// The second draft's: half an hour of silence too, and an empty history by the same test.
fn was_settled(end: SegmentId, hold: u64, stamp: Option<Stamp>, quiet_for: u64) -> bool {
    settled(Some(end.generation), hold - 1, Some(quiet_for), QUIET_MS)
        || stamp == Some((hold - 1, end))
}

enum Restored {
    Yes(SegmentId, Vec<Row>),
    /// The history is not one chain, or does not show the recorded head.
    Refused(&'static str),
}

impl World {
    fn new(rule: Rule, setting: Setting) -> Self {
        Self {
            rule,
            setting,
            objects: BTreeMap::new(),
            late: Vec::new(),
            record: None,
            opened: None,
            failing: None,
            told: Vec::new(),
            writes: true,
            now_ms: 0,
            next_row: 0,
            anchors_sent: 0,
            copies: Vec::new(),
            staged: None,
            several: false,
            out: Outcome::default(),
        }
    }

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

    /// What the decision gives with the record's head `floor`.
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
            Upload::OnItsWay => self.late.push(Late { key, body }),
            Upload::Refused | Upload::Lost => {}
        }
        how
    }

    fn tell(&mut self, rows: &[Row], head: SegmentId) {
        let hold = self.record.as_ref().map_or(0, |r| r.generation);
        if self.several && !self.rule.by_record() && head.generation != hold {
            return;
        }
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

    /// A hold takes the record. One that had opened and not gone on is over.
    fn acquire(&mut self) -> (u64, Record) {
        self.opened = None;
        // One that had yet to release never does: its lease is over.
        self.failing = None;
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

    fn release(&mut self, generation: u64, head: Option<Requirement>, word: Option<Stamp>) {
        self.record = Some(Record {
            generation,
            held: false,
            ended_ms: self.now_ms,
            head: head.filter(|_| self.setting.recorded),
            word,
            tail: false,
        });
    }

    /// A hold ends having settled nothing of its own: what the record keeps.
    ///
    /// What the record holds now, so an anchor of this hold that landed, though the hold
    /// believed that it failed, is not taken back: so does the server. The second draft wrote
    /// what the hold had inherited.
    fn release_as_it_was(&mut self, generation: u64, before: &Record) {
        let now = self.record.clone().unwrap_or_default();
        match self.rule {
            Rule::Designed if !self.setting.takes_back => {
                self.release(generation, now.head, now.word);
            }
            Rule::Designed | Rule::SecondDraft => {
                self.release(generation, before.head, before.word);
            }
            _ => self.release(generation, before.head, None),
        }
    }

    /// The held record names `head` with the hold's own generation as the stamp.
    fn stamp(&mut self, generation: u64, head: SegmentId) {
        let recorded = self.setting.recorded;
        if let Some(record) = &mut self.record {
            record.word = Some((generation, head));
            record.head = recorded.then(|| requirement((generation, head)));
        }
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
        let id = rows_head(generation, head);
        let key = segment_key(&Segment {
            id,
            parent_generation: head.generation,
        });
        (id, key, Body::Segment(after, add))
    }

    /// A hold acquires, resolves a tail, and restores.
    fn open(&mut self) -> Option<Opened> {
        let had_record = self.record.is_some();
        let (generation, before) = self.acquire();
        let refused = |w: &mut Self, why: String| {
            if w.late.is_empty() && w.writes && (w.rule.by_record() || !w.several) {
                w.found(Violation::NeverOpens, format!("hold {generation}: {why}"));
            }
            w.release_as_it_was(generation, &before);
            if let Some(record) = &mut w.record {
                record.tail = before.tail;
            }
        };
        let (head, rows) = match self.restore(before.head.as_ref()) {
            Restored::Yes(head, rows) => (head, rows),
            Restored::Refused(why) => {
                refused(self, why.to_owned());
                return None;
            }
        };
        // The tail's resolution took a position that the restore must reach. To take
        // over: the decision's end, not the listing's.
        let reach = match self.rule.by_record() {
            true => Some(head),
            false => plan_restore(&self.listing()).ok().map(|p| p.head()),
        };
        if before.tail
            && let Some(reach) = reach
            && rank(head) < rank(reach)
        {
            let why = format!("behind {reach:?}, which the tail's resolution took");
            refused(self, why);
            return None;
        }
        self.check(&rows, "a hold's restore");
        Some(Opened {
            generation,
            before,
            had_record,
            head,
            rows,
        })
    }

    /// The hold that opened goes on to its end.
    fn resume(&mut self, opened: Opened, events: Events, ending: Ending) {
        let Opened {
            generation,
            before,
            had_record,
            mut head,
            mut rows,
        } = opened;
        // What the design's evidence says, whichever server runs.
        let by_design = is_settled(head, generation, before.word, had_record);
        let quiet_for = self.now_ms.saturating_sub(before.ended_ms);
        let proven = match self.rule {
            Rule::Released | Rule::StuckRepair => true,
            Rule::FirstRepair => {
                head == EMPTY
                    || ended(&rows)
                    || settled(Some(head.generation), generation - 1, None, QUIET_MS)
            }
            Rule::SecondDraft => was_settled(head, generation, before.word, quiet_for),
            Rule::Designed => by_design,
        };
        // The server's start of a hold: the first snapshot of an empty history, and the record
        // written once more, for an actor that ended too, before the component is
        // instantiated.
        let fault = self.setting.fault;
        let hold = Verified::new(
            generation,
            before.head,
            before.tail,
            had_record,
            head,
            fault,
        );
        let waits = self.rule.by_record() && !proven;
        if self.rule == Rule::Designed {
            assert_eq!(waits, hold.lease.must_anchor(head));
        }
        let mut how = Upload::Answered;
        if waits {
            let next = self.setting.anchors.get(self.anchors_sent);
            how = next.copied().unwrap_or(Upload::Answered);
            self.anchors_sent += 1;
        }
        let mut starting = Starting {
            world: self,
            generation,
            head: &mut head,
            rows: &mut rows,
            hold: &hold,
            waits,
            how,
        };
        let started = tenure::activate_with(&mut starting, fault);
        match at_once(started) {
            Ok(_) => {}
            Err(NotActivated::Failed(Upload::Refused)) => {
                return self.gives_up(generation, &before, hold);
            }
            Err(NotActivated::Failed(_)) => return self.dies(),
            // The hold runs nothing. If its anchor is there, it has yet to release, and
            // others can read the record meanwhile.
            Err(NotActivated::NotAnchored(why)) => match how {
                Upload::Answered => panic!("an anchor that was answered: {why}"),
                Upload::Lost => return self.dies(),
                Upload::Refused => return self.gives_up(generation, &before, hold),
                Upload::OnItsWay => {
                    return self.failing = Some(Failing {
                        generation,
                        before,
                        hold,
                    });
                }
            },
        }
        let mut is_settled_now = proven || waits;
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
                Ending::Released => self.end(generation, head, is_settled_now),
            };
        }
        if self.rule == Rule::FirstRepair && !proven {
            match self.anchor_row(generation, head, &mut rows, by_design) {
                Upload::Answered => (head, is_settled_now) = (rows_head(generation, head), true),
                Upload::OnItsWay | Upload::Lost => return self.dies(),
                Upload::Refused => return self.end(generation, head, is_settled_now),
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
                Upload::Refused => return self.end(generation, head, is_settled_now),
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
        self.end(generation, head, is_settled_now);
    }

    /// The first repair's: one row of the hold's own above what it restored. Counted,
    /// and judged against what the design's evidence said.
    fn anchor_row(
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

    /// The hold ends in order, at `head`. The released servers record the head that the
    /// hold verified with its own generation as the stamp, settled or not.
    fn end(&mut self, generation: u64, head: SegmentId, is_settled_now: bool) {
        let own = (generation, head);
        self.release(
            generation,
            Some(requirement(own)),
            is_settled_now.then_some(own),
        );
    }

    /// The hold that believes that its anchor failed releases.
    fn give_up(&mut self) {
        if let Some(failing) = self.failing.take() {
            self.gives_up(failing.generation, &failing.before, failing.hold);
        }
    }

    /// A hold that verified a history, and ran nothing, releases: by the server's code in the
    /// design. It says of the history what its record does by then, unless it brought a tail
    /// to the bucket, or wrote the end itself.
    fn gives_up(&mut self, generation: u64, before: &Record, hold: Verified) {
        let was = self.record.clone().unwrap_or_default();
        self.release_as_it_was(generation, before);
        if self.rule != Rule::Designed || self.setting.takes_back {
            return;
        }
        let said = at_once(hold.release());
        let head = said.map(|(head, _)| head);
        let word = said.map(|(_, stamp)| (stamp.hold, stamp.end));
        let own = word.is_some_and(|(_, end)| end.generation == generation);
        let now = head.map(|h| (h.head, h.set_at));
        if now != was.head.map(|h| (h.head, h.set_at)) && !before.tail && !own {
            self.found(
                Violation::SaidMore,
                format!("hold {generation} ran nothing, and says {word:?}"),
            );
        }
        self.release(generation, head, word);
    }

    fn pass(&mut self) {
        // Not on a record that is held, nor on one whose tail is not resolved.
        if self.record.as_ref().is_none_or(|r| r.held || r.tail) {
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
        // The pass restores nothing, so it proves less than a hold: only that the
        // history still ends where the hold just before it stamped. Then its own
        // generation is the stamp, and the wake after it pays nothing. Otherwise the
        // record keeps the stamp it has.
        let carried = end.filter(|end| before.word == Some((before.generation, *end)));
        match (self.rule.by_record(), carried) {
            (true, Some(end)) => self.end(generation, end, true),
            (true, None) => self.release(generation, before.head, before.word),
            (false, carried) => {
                self.release(generation, before.head, carried.map(|at| (generation, at)));
            }
        }
    }

    /// What a tool may keep: the history as the decision gives it, if the record
    /// certifies it. `None`: provisional, or by the listing alone.
    ///
    /// Never a hold's test ([`ancestry::is_certified`]). The record is read before the
    /// listing and again after it, and must be the same (a step here is one moment).
    fn certified(&self) -> Option<Vec<Row>> {
        let record = self.record.as_ref();
        let floor = record.and_then(|r| r.head);
        match self.rule {
            Rule::Released | Rule::FirstRepair | Rule::StuckRepair => {
                // By the listing alone, and kept.
                let listing = self.listing();
                let plan = plan_restore(&listing).ok()?;
                self.rows_of(&listing, &plan)
            }
            Rule::SecondDraft => {
                let Restored::Yes(end, rows) = self.restore(floor.as_ref()) else {
                    return None;
                };
                let record = record?;
                // The page gave a reader the acquiring hold's test.
                let hold = record.generation + u64::from(!record.held);
                let quiet_for = self.now_ms.saturating_sub(record.ended_ms);
                was_settled(end, hold, record.word, quiet_for).then_some(rows)
            }
            Rule::Designed => {
                let Restored::Yes(end, rows) = self.restore(floor.as_ref()) else {
                    return None;
                };
                let record = record?;
                ancestry::is_certified(end, record.generation, record.word.map(said))
                    .then_some(rows)
            }
        }
    }

    /// A backup: it keeps what it read, or says "provisional".
    fn reader(&mut self) {
        match self.certified() {
            Some(rows) => {
                self.out.copies += 1;
                self.copies.push(rows);
            }
            None => self.out.provisional_said += 1,
        }
    }

    /// A restore to a point reads its source.
    fn stage(&mut self) {
        self.staged = self.certified();
        self.out.provisional_said += u64::from(self.staged.is_none());
    }

    /// The node that serves the actor is asked to put back what was staged. To take
    /// over: the source says which chain it is of, and the node checks that it is on its
    /// own. Until then a transaction number alone is accepted.
    fn install(&mut self) {
        let Some(staged) = self.staged.take() else {
            return;
        };
        let floor = self.record.as_ref().and_then(|r| r.head);
        let Restored::Yes(_, live) = self.restore(floor.as_ref()) else {
            return;
        };
        let on_it = live.get(..staged.len()) == Some(&staged);
        match (self.rule, on_it) {
            (_, true) => {}
            (Rule::Designed, false) => self.out.provisional_said += 1,
            (_, false) => self.found(
                Violation::ToolOnAnotherBranch,
                format!("put back {staged:?} above {live:?}"),
            ),
        }
    }

    /// `accept-loss`: the tail goes, and the head and stamp stay. There is no witness here,
    /// so every head is one that the bucket has; one that it does not have goes with the
    /// tail, which `wasmkeep_cluster::takeover` tests.
    fn accept_loss(&mut self) {
        let Some(record) = self.record.clone().filter(|r| r.tail) else {
            return;
        };
        (self.opened, self.failing) = (None, None);
        match self.rule {
            Rule::Designed => self.release(record.generation + 1, record.head, record.word),
            _ => self.release(record.generation + 1, None, None),
        }
    }

    fn expire_empty(&mut self, how: Upload) {
        if !self.objects.is_empty() || self.record.as_ref().is_some_and(|r| r.held) {
            return;
        }
        let (generation, before) = self.acquire();
        let (id, key, body) = Self::segment(generation, EMPTY, 0, vec![Row::Reset]);
        match self.put(key, body, how) {
            // Its own object, and the bucket answered for it.
            Upload::Answered => self.end(generation, id, true),
            Upload::Lost => self.dies(),
            // Not known to be there: the release says nothing of it.
            Upload::OnItsWay | Upload::Refused => self.release_as_it_was(generation, &before),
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
        match step {
            Step::Hold(events, ending) => {
                if let Some(opened) = self.open() {
                    self.resume(opened, events, ending);
                }
                self.give_up();
            }
            Step::Open => self.opened = self.open(),
            Step::Resume(events, ending) => match self.opened.take() {
                Some(opened) => self.resume(opened, events, ending),
                None => self.give_up(),
            },
            Step::Fumble => {
                let (generation, before) = self.acquire();
                self.release_as_it_was(generation, &before);
                if let Some(record) = &mut self.record {
                    record.tail = before.tail;
                }
            }
            Step::Pass => self.pass(),
            Step::ExpireEmpty(how) => self.expire_empty(how),
            Step::Land => self.land(),
            Step::Writes(on) => self.writes = on,
            Step::Quiet => self.now_ms += QUIET_MS + STEP_MS,
            Step::Reader => self.reader(),
            Step::Stage => self.stage(),
            Step::Install => self.install(),
            Step::AcceptLoss => self.accept_loss(),
        }
    }

    /// At the end, with the bucket well and everything landed: the actor opens, to what
    /// everybody was told, and to what every tool kept.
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
                        Violation::ToolOnAnotherBranch,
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
    // An app without the recorded head has no stamp for the decision: there the design
    // is the released server.
    let rule = match rule {
        rule if rule.by_record() && !setting.recorded => Rule::Released,
        rule => rule,
    };
    let mut w = World::new(rule, setting);
    for step in steps {
        w.step(*step);
    }
    w.judge()
}

/// Steps drawn from `seed`: holds that read, write and delete, that die with an upload on
/// its way or stop between their listing and their first step, passes, landings at any
/// time, tools that read, an `accept-loss`, a bucket that takes no writes for a while,
/// and long silences.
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
        takes_back: false,
        fault: ActivateFault::None,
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
        let events = match rng.below(12) {
            0..=4 => Events::Read,
            5..=7 => Events::Write(upload(&mut rng)),
            8..=9 => Events::WriteThen(upload(&mut rng)),
            10 => Events::Delete(upload(&mut rng)),
            _ => Events::None,
        };
        steps.push(match rng.below(30) {
            0..=11 => Step::Hold(events, ending),
            12 => Step::Hold(Events::NamesWitness, Ending::Dies),
            13..=14 => Step::Open,
            15..=16 => Step::Resume(events, ending),
            17 => Step::Fumble,
            18..=20 => Step::Pass,
            21..=24 => Step::Land,
            25 => Step::Reader,
            26 => Step::Stage,
            27 => Step::Install,
            28 if rng.chance(50) => Step::AcceptLoss,
            28 => Step::Writes(rng.chance(50)),
            _ => Step::Quiet,
        });
    }
    (setting, steps)
}

/// The design on every seed: nothing told is taken back, no tool kept another branch, and
/// the actor opens at the end.
pub(crate) fn safe_on_every_seed() -> Outcome {
    let mut all = Outcome::default();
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
        all.anchors += o.anchors;
        all.served += o.served;
        all.copies += o.copies;
        all.provisional_said += o.provisional_said;
    }
    all
}

/// How many seeds find `by` under `rule`, in an app whose records carry the head.
pub(crate) fn seeds_that_find(rule: Rule, by: Violation) -> u64 {
    seeds_that_find_with(rule, ActivateFault::None, by)
}

/// The same with a fault in how a hold starts.
pub(crate) fn seeds_that_find_with(rule: Rule, fault: ActivateFault, by: Violation) -> u64 {
    // Some are rare in a draw: never fewer runs than find each.
    (0..wasmkeep_sim::seeds().max(5_000))
        .filter(|seed| {
            let (setting, steps) = drawn(*seed);
            let setting = Setting {
                recorded: setting.recorded || rule.by_record(),
                fault,
                ..setting
            };
            run(rule, setting, &steps).violations.contains(&by)
        })
        .count() as u64
}
