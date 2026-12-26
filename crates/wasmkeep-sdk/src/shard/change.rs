//! A change (ADR 0049, section 5): the source's state machine, one row in
//! its database driven by its alarm, and the target's handlers. Every step
//! is repeatable; the target is the record of how far the copy got.
use super::incarnation::{Dropped, EMPTYING_COPY, HELD, Reset, STALE, asked_token, token_with};
use super::node::{
    Config, Db, Env, Row, Store, blob, corrupt, flush, held_in, i, int, opt_point_of, opt_pt,
    point_of, pt, ranges_in, sql, text, transaction,
};
use super::serve::{Says, Shares, To, Word, ask, ask_ending, lay};
use super::*;
use crate::Value;

/// The `change` table. `op` is the keeper's and is unknown until the grant,
/// so it may be null; `request` is the id of the source's request, and on a
/// target what it knows of its copy's source ([`CopyMark`]).
pub(crate) const CHANGE_TABLE: &str = "CREATE TABLE IF NOT EXISTS wasmkeep_shard_change (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    role TEXT NOT NULL, op INTEGER, request BLOB, kind TEXT, entry BLOB, at BLOB, keep TEXT,
    lo BLOB NOT NULL, hi BLOB, peer TEXT, step TEXT NOT NULL,
    round INTEGER NOT NULL, have INTEGER, cursor BLOB NOT NULL, last_id BLOB NOT NULL,
    sealed INTEGER NOT NULL, walked INTEGER, closed_at INTEGER,
    fence_after INTEGER NOT NULL, fence_wait INTEGER NOT NULL,
    retry_at INTEGER NOT NULL, backoff INTEGER NOT NULL, version INTEGER,
    cancel INTEGER NOT NULL, reopenings INTEGER NOT NULL, pages INTEGER NOT NULL,
    started INTEGER NOT NULL, closed_ms INTEGER NOT NULL)";

/// A page holds at most this many rows (or one larger row alone).
pub const PAGE_ROWS: usize = 4096;
/// A page holds at most this many bytes of keys and rows, or one row alone.
pub const PAGE_BYTES: usize = 1 << 20;
/// Rows the source deletes per alarm once the target has opened.
pub const CLEAN_ROWS: u64 = 4096;
/// After a page of the walk, or a page of `delta` that took every key,
/// sent while the moving range still serves (`copying`), the source waits
/// this many times what the page's event took before it sends the next
/// (ADR 0049, section 6): those pages take at most a quarter of the
/// source's time, and the requests queued for the ranges it keeps run
/// between two of them. A `delta` that does not fit one page is sent
/// without the wait, so that the change can still fence under writes.
pub const PAGE_GAP_FACTOR: u64 = 3;
/// The shortest and the longest wait between two paced pages.
pub const PAGE_GAP_MIN_MS: u64 = 1;
pub const PAGE_GAP_MAX_MS: u64 = 5_000;
/// The cursor of a finished walk; pages of `delta` start and end there.
pub const WALKED: &[u8] = &[2];
const OUTCOMES: u64 = 16;

/// Which side of a change a shard is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Source,
    Target,
}
/// A split moves `[at, hi)` of an entry to a new shard; a merge moves a
/// whole entry to its neighbour (`keep` names which entry's shard stays, as
/// the directory's merge does). A move, which only a repair starts or takes
/// over (ADR 0049, section 9), gives `[lo, hi)` to the shard the map
/// already names for it: the steps of a change without the directory's,
/// taken while the map is held.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Split { at: u64 },
    Merge { keep: directory::Keep },
    Move,
}
/// The steps of a change. The source's: `asked` (P1), `copying` (P2, P3),
/// `closed` (P4, P5), `sealed` (P6), `committed` (P7), `cleaning` and
/// `finishing` (P8), `cancelling`. The target's: `incoming`, `open`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    Asked,
    Copying,
    Closed,
    Sealed,
    Committed,
    Cleaning,
    Finishing,
    Cancelling,
    Incoming,
    Open,
}
impl Step {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Asked => "asked",
            Self::Copying => "copying",
            Self::Closed => "closed",
            Self::Sealed => "sealed",
            Self::Committed => "committed",
            Self::Cleaning => "cleaning",
            Self::Finishing => "finishing",
            Self::Cancelling => "cancelling",
            Self::Incoming => "incoming",
            Self::Open => "open",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "asked" => Self::Asked,
            "copying" => Self::Copying,
            "closed" => Self::Closed,
            "sealed" => Self::Sealed,
            "committed" => Self::Committed,
            "cleaning" => Self::Cleaning,
            "finishing" => Self::Finishing,
            "cancelling" => Self::Cancelling,
            "incoming" => Self::Incoming,
            "open" => Self::Open,
            _ => return None,
        })
    }
    /// Inside the closed window: retries are 250 ms doubling to 5 s.
    fn in_window(self) -> bool {
        matches!(self, Self::Closed | Self::Sealed | Self::Committed)
    }
}

/// The `change` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeRow {
    pub side: Side,
    pub op: Option<u64>,
    pub request: Vec<u8>,
    /// The target's: whose copy it holds, stored in the same column.
    pub copy: CopyMark,
    pub kind: Option<Kind>,
    /// The entry's `lo` (the source's), and its `hi`.
    pub entry: u64,
    /// The moving range.
    pub lo: u64,
    pub hi: Option<u64>,
    pub peer: Option<String>,
    pub step: Step,
    pub round: u64,
    /// The target's `have`, as the source last learned it (`None`: ask).
    pub have: Option<u64>,
    pub cursor: Vec<u8>,
    pub last_id: Vec<u8>,
    pub sealed: u64,
    pub walked: Option<u64>,
    pub closed_at: Option<u64>,
    pub fence_after: u64,
    pub fence_wait: u64,
    pub retry_at: u64,
    pub backoff: u64,
    pub version: Option<u64>,
    pub cancel: bool,
    pub reopenings: u64,
    pub pages: u64,
    /// When the change was granted, then when the walk last moved.
    pub started: u64,
    pub closed_ms: u64,
}
impl ChangeRow {
    pub(crate) fn new(side: Side, step: Step, lo: u64, hi: Option<u64>, now: u64) -> Self {
        Self {
            side,
            op: None,
            request: Vec::new(),
            copy: CopyMark::default(),
            kind: None,
            entry: lo,
            lo,
            hi,
            peer: None,
            step,
            round: 1,
            have: None,
            cursor: Vec::new(),
            last_id: Vec::new(),
            sealed: 0,
            walked: None,
            closed_at: None,
            fence_after: 0,
            fence_wait: 0,
            retry_at: 0,
            backoff: 0,
            version: None,
            cancel: false,
            reopenings: 0,
            pages: 0,
            started: now,
            closed_ms: 0,
        }
    }
}

/// The source's next action (ADR 0049, section 5, as a pure function of
/// its row, the clock and two facts of its `delta`: whether it fits one
/// page and whether it is empty).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    /// Nothing is due before this time.
    Wait(u64),
    Begin,
    Progress,
    Walk,
    Delta,
    Fence,
    Last,
    Reopen,
    Commit,
    Open,
    Clean,
    Finish,
    Cancel,
    Drop,
}
impl Action {
    pub fn as_str(self) -> String {
        match self {
            Self::Wait(t) => format!("wait {t}"),
            a => format!("{a:?}").to_lowercase(),
        }
    }
}
pub fn next_action(
    row: &ChangeRow,
    now: u64,
    config: &Config,
    fits: bool,
    delta_empty: bool,
) -> Action {
    if now < row.retry_at {
        return Action::Wait(row.retry_at);
    }
    // Counted from the end of the walk, or, while the walk has not ended,
    // from its last progress: a walk that stops moving gives up too.
    let give_up = (config.give_up_after_ms > 0).then(|| {
        row.walked
            .unwrap_or(row.started)
            .saturating_add(config.give_up_after_ms)
    });
    match row.step {
        Step::Asked => Action::Begin,
        Step::Copying => {
            if row.cancel || give_up.is_some_and(|t| now >= t) {
                Action::Cancel
            } else if row.have.is_none() {
                Action::Progress
            } else if row.cursor != WALKED {
                Action::Walk
            } else if fits && now >= row.fence_after {
                Action::Fence
            } else if delta_empty {
                Action::Wait(give_up.map_or(row.fence_after, |t| t.min(row.fence_after)))
            } else {
                Action::Delta
            }
        }
        Step::Closed => {
            // A seal of this round already seen (a target put back behind
            // it, section 9's guard): the copy is sent again, never
            // reopened, since the map may name the target.
            let sealed_before = row.sealed == row.round;
            if row.cancel && !sealed_before {
                Action::Cancel
            } else if !sealed_before
                && row
                    .closed_at
                    .is_some_and(|c| now >= c.saturating_add(config.close_budget_ms))
            {
                Action::Reopen
            } else if row.have.is_none() {
                Action::Progress
            } else if row.cursor != WALKED {
                Action::Walk
            } else {
                Action::Last
            }
        }
        Step::Sealed => Action::Commit,
        Step::Committed => Action::Open,
        Step::Cleaning => Action::Clean,
        Step::Finishing => Action::Finish,
        Step::Cancelling => Action::Drop,
        Step::Incoming | Step::Open => Action::Wait(u64::MAX),
    }
}
/// The retry after a call that failed: 250 ms doubling to 5 s inside the
/// closed window, 1 s doubling to 60 s outside. Returns `(retry_at,
/// backoff)`.
pub fn retry(row: &ChangeRow, now: u64) -> (u64, u64) {
    let (first, max) = if row.step.in_window() {
        (250, 5_000)
    } else {
        (1_000, 60_000)
    };
    let backoff = if row.backoff == 0 {
        first
    } else {
        row.backoff.saturating_mul(2).min(max)
    };
    (now.saturating_add(backoff), backoff)
}
/// The earliest time of the next page after a paced page of `copying`
/// whose event began at `started` and sent it by `ended` (the flush before
/// the page included): [`PAGE_GAP_FACTOR`] times that, within
/// [`PAGE_GAP_MIN_MS`] and [`PAGE_GAP_MAX_MS`]. The source keeps it in its
/// row's `retry_at`, so that an earlier wake of the same instance (the
/// store's expiry, a request finding no alarm) waits too. A source taken
/// over usually pages at once: the row saved after a page is in the bucket
/// only once something flushed it.
pub fn page_gap(started: u64, ended: u64) -> u64 {
    let spent = ended.saturating_sub(started);
    ended.saturating_add(
        spent
            .saturating_mul(PAGE_GAP_FACTOR)
            .clamp(PAGE_GAP_MIN_MS, PAGE_GAP_MAX_MS),
    )
}
/// What a target does with a page (ADR 0049, section 5): `seq <= have` is
/// skipped; `seq = have + 1` from the expected cursor is applied; anything
/// else is refused. A range already opened applies nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageDecision {
    Skip,
    Apply,
    Refuse,
}
pub fn page_decision(have: u64, cursor: &[u8], open: bool, seq: u64, after: &[u8]) -> PageDecision {
    if seq <= have {
        PageDecision::Skip
    } else if !open && seq == have + 1 && after == cursor {
        PageDecision::Apply
    } else {
        PageDecision::Refuse
    }
}

/// Whether a target that keeps round `kept` refuses a page or an `open` of
/// round `round` (#686): a round older than one it already took is from a
/// source put back by a restore, and nothing of it is applied, whatever its
/// sequence. A page with no round (from a source before 0.17) is not
/// compared.
pub fn older_round(kept: u64, round: Option<u64>) -> bool {
    round.is_some_and(|r| r < kept)
}

// The row in the database.
fn kind_text(k: Option<Kind>) -> (Value, Value, Value) {
    match k {
        None => (Value::Null, Value::Null, Value::Null),
        Some(Kind::Split { at }) => (Value::Text("split".into()), pt(at), Value::Null),
        Some(Kind::Merge { keep }) => (
            Value::Text("merge".into()),
            Value::Null,
            Value::Text(
                if keep == directory::Keep::Left {
                    "left"
                } else {
                    "right"
                }
                .into(),
            ),
        ),
        Some(Kind::Move) => (Value::Text("move".into()), Value::Null, Value::Null),
    }
}
pub(crate) fn load(db: &mut dyn Db) -> Result<Option<ChangeRow>, Error> {
    let rows = db
        .query(
            "SELECT role, op, request, kind, entry, at, keep, lo, hi, peer, step, round, have, cursor, last_id, sealed, walked, closed_at, fence_after, fence_wait, retry_at, backoff, version, cancel, reopenings, pages, started, closed_ms FROM wasmkeep_shard_change WHERE id = 1",
            &[],
        )
        .map_err(sql)?;
    let Some(r) = rows.first() else {
        return Ok(None);
    };
    let n = |k: usize| int(r.get(k));
    let side = match text(r.first()).as_deref() {
        Some("source") => Side::Source,
        Some("target") => Side::Target,
        _ => return Err(corrupt()),
    };
    let kind = match text(r.get(3)).as_deref() {
        None => None,
        Some("split") => Some(Kind::Split {
            at: point_of(r.get(5))?,
        }),
        Some("merge") => Some(Kind::Merge {
            keep: match text(r.get(6)).as_deref() {
                Some("left") => directory::Keep::Left,
                Some("right") => directory::Keep::Right,
                _ => return Err(corrupt()),
            },
        }),
        Some("move") => Some(Kind::Move),
        _ => return Err(corrupt()),
    };
    let request = blob(r.get(2)).unwrap_or_default();
    let cancel = n(23).ok_or_else(corrupt)? != 0;
    let (request, copy, cancel) = match side {
        Side::Source => (request, CopyMark::default(), cancel),
        Side::Target => {
            // The TypeScript classes of 0.19.1 and later mark a copy that is
            // being emptied in this column, which only a source uses here.
            let mut copy = CopyMark::decode(&request)?;
            copy.emptying |= cancel;
            (Vec::new(), copy, false)
        }
    };
    Ok(Some(ChangeRow {
        side,
        op: n(1),
        request,
        copy,
        kind,
        entry: opt_point_of(r.get(4))?.unwrap_or(0),
        lo: point_of(r.get(7))?,
        hi: opt_point_of(r.get(8))?,
        peer: text(r.get(9)),
        step: text(r.get(10))
            .as_deref()
            .and_then(Step::parse)
            .ok_or_else(corrupt)?,
        round: n(11).ok_or_else(corrupt)?,
        have: n(12),
        cursor: blob(r.get(13)).ok_or_else(corrupt)?,
        last_id: blob(r.get(14)).ok_or_else(corrupt)?,
        sealed: n(15).ok_or_else(corrupt)?,
        walked: n(16),
        closed_at: n(17),
        fence_after: n(18).ok_or_else(corrupt)?,
        fence_wait: n(19).ok_or_else(corrupt)?,
        retry_at: n(20).ok_or_else(corrupt)?,
        backoff: n(21).ok_or_else(corrupt)?,
        version: n(22),
        cancel,
        reopenings: n(24).ok_or_else(corrupt)?,
        pages: n(25).ok_or_else(corrupt)?,
        started: n(26).ok_or_else(corrupt)?,
        closed_ms: n(27).ok_or_else(corrupt)?,
    }))
}
pub(crate) fn save(db: &mut dyn Db, r: &ChangeRow) -> Result<(), Error> {
    let (kind, at, keep) = kind_text(r.kind);
    let opt = |v: Option<u64>| v.map_or(Value::Null, i);
    db.exec(
        "INSERT OR REPLACE INTO wasmkeep_shard_change (id, role, op, request, kind, entry, at, keep, lo, hi, peer, step, round, have, cursor, last_id, sealed, walked, closed_at, fence_after, fence_wait, retry_at, backoff, version, cancel, reopenings, pages, started, closed_ms) VALUES (1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27, ?28)",
        &[
            Value::Text(if r.side == Side::Source { "source" } else { "target" }.into()),
            opt(r.op),
            Value::Blob(if r.side == Side::Source {
                r.request.clone()
            } else {
                r.copy.encode()
            }),
            kind,
            pt(r.entry),
            at,
            keep,
            pt(r.lo),
            opt_pt(r.hi),
            r.peer.clone().map_or(Value::Null, Value::Text),
            Value::Text(r.step.as_str().into()),
            i(r.round),
            opt(r.have),
            Value::Blob(r.cursor.clone()),
            Value::Blob(r.last_id.clone()),
            i(r.sealed),
            opt(r.walked),
            opt(r.closed_at),
            i(r.fence_after),
            i(r.fence_wait),
            i(r.retry_at),
            i(r.backoff),
            opt(r.version),
            i(u64::from(r.cancel)),
            i(r.reopenings),
            i(r.pages),
            i(r.started),
            i(r.closed_ms),
        ],
    )
    .map_err(sql)?;
    Ok(())
}
pub(crate) fn delete_row(db: &mut dyn Db) -> Result<(), Error> {
    db.exec("DELETE FROM wasmkeep_shard_change WHERE id = 1", &[])
        .map_err(sql)?;
    Ok(())
}
/// The highest `op` this shard has seen and ended.
pub(super) fn meta(db: &mut dyn Db) -> Result<(u64, u64), Error> {
    let rows = db
        .query(
            "SELECT seen, ended FROM wasmkeep_shard_meta WHERE id = 1",
            &[],
        )
        .map_err(sql)?;
    let r = rows.first().ok_or_else(corrupt)?;
    Ok((
        int(r.first()).ok_or_else(corrupt)?,
        int(r.get(1)).ok_or_else(corrupt)?,
    ))
}
pub(crate) fn set_ended(db: &mut dyn Db, op: u64) -> Result<(), Error> {
    db.exec(
        "UPDATE wasmkeep_shard_meta SET ended = max(ended, ?1), seen = max(seen, ?1) WHERE id = 1",
        &[i(op)],
    )
    .map_err(sql)?;
    Ok(())
}
pub(crate) fn outcome(
    db: &mut dyn Db,
    request: &[u8],
    op: Option<u64>,
    result: &str,
    now: u64,
) -> Result<(), Error> {
    db.exec(
        "INSERT OR REPLACE INTO wasmkeep_shard_outcome (request, op, result, at) VALUES (?1, ?2, ?3, ?4)",
        &[
            Value::Blob(request.to_vec()),
            op.map_or(Value::Null, i),
            Value::Text(result.into()),
            i(now),
        ],
    )
    .map_err(sql)?;
    db.exec(
        "DELETE FROM wasmkeep_shard_outcome WHERE request NOT IN (SELECT request FROM wasmkeep_shard_outcome ORDER BY at DESC LIMIT ?1)",
        &[i(OUTCOMES)],
    )
    .map_err(sql)?;
    Ok(())
}
fn set_range(db: &mut dyn Db, lo: u64, state: State, held: bool) -> Result<(), Error> {
    let n = db
        .exec(
            "UPDATE wasmkeep_shard_ranges SET state = ?1, held = ?2 WHERE lo = ?3",
            &[
                Value::Text(state.as_str().into()),
                i(u64::from(held)),
                pt(lo),
            ],
        )
        .map_err(sql)?;
    if n == 1 { Ok(()) } else { Err(corrupt()) }
}

// The wire of a change.
fn put_hi(w: &mut Writer, hi: Option<u64>) {
    w.u64(u64::from(hi.is_some())).u64(hi.unwrap_or(0));
}
fn get_hi(r: &mut Reader<'_>, lo: u64) -> Result<Option<u64>, Error> {
    match (r.u64(), r.u64()) {
        (Some(0), Some(0)) => Ok(None),
        (Some(1), Some(hi)) if hi > lo => Ok(Some(hi)),
        _ => Err(invalid()),
    }
}
fn num(r: &mut Reader<'_>) -> Result<u64, Error> {
    r.u64().ok_or_else(invalid)
}
fn bytes(r: &mut Reader<'_>) -> Result<Vec<u8>, Error> {
    r.bytes().map(<[u8]>::to_vec).ok_or_else(invalid)
}
/// The end of the fields a `v1` decoder knows. The bytes after them are a
/// later version's optional fields and are ignored (ADR 0049, section 10):
/// never read as items or as other fields. A body cut short has already
/// failed in the field it ended in.
pub(crate) fn end(_: &Reader<'_>) {}
/// What a change asks: the entry `[lo, hi)` and the kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ask {
    pub lo: u64,
    pub hi: Option<u64>,
    pub kind: Kind,
}
impl Ask {
    pub(crate) fn encode(&self, w: &mut Writer) {
        w.u64(self.lo);
        put_hi(w, self.hi);
        match self.kind {
            Kind::Split { at } => w.u64(0).u64(at),
            Kind::Merge { keep } => w.u64(1).u64(u64::from(keep == directory::Keep::Right)),
            Kind::Move => w.u64(2).u64(0),
        };
    }
    pub(crate) fn decode(r: &mut Reader<'_>) -> Result<Self, Error> {
        let lo = num(r)?;
        let hi = get_hi(r, lo)?;
        let kind = match (num(r)?, num(r)?) {
            (0, at) if at > lo && hi.is_none_or(|hi| at < hi) => Kind::Split { at },
            (1, 0) => Kind::Merge {
                keep: directory::Keep::Left,
            },
            (1, 1) => Kind::Merge {
                keep: directory::Keep::Right,
            },
            (2, 0) => Kind::Move,
            _ => return Err(invalid()),
        };
        Ok(Self { lo, hi, kind })
    }
    /// The range that moves.
    pub fn moving(&self) -> (u64, Option<u64>) {
        match self.kind {
            Kind::Split { at } => (at, self.hi),
            Kind::Merge { .. } | Kind::Move => (self.lo, self.hi),
        }
    }
}
/// A page from the source to the target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    pub op: u64,
    pub lo: u64,
    pub hi: Option<u64>,
    pub seq: u64,
    pub id: Vec<u8>,
    pub after: Vec<u8>,
    pub end: Vec<u8>,
    /// The round this page seals, or 0.
    pub last: u64,
    pub seal: Vec<u8>,
    pub rows: Vec<Row>,
    pub absent: Vec<Vec<u8>>,
    /// The source's round when it sent the page, after the fields of 0.16
    /// (`None`: a source before 0.17 sent none).
    pub round: Option<u64>,
    /// The id of the page before it in this copy, after the round (empty:
    /// it is the first; `None`: a source before 0.19 names none).
    pub prev: Option<Vec<u8>>,
}
impl Page {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        w.u64(self.op).u64(self.lo);
        put_hi(&mut w, self.hi);
        w.u64(self.seq)
            .bytes(&self.id)
            .bytes(&self.after)
            .bytes(&self.end)
            .u64(self.last)
            .bytes(&self.seal)
            .u64(self.rows.len() as u64);
        for r in &self.rows {
            w.u64(r.point).bytes(&r.key).bytes(&r.data);
        }
        w.u64(self.absent.len() as u64);
        for k in &self.absent {
            w.bytes(k);
        }
        if let Some(round) = self.round {
            w.u64(round);
            if let Some(prev) = &self.prev {
                w.bytes(prev);
            }
        }
        w.finish()
    }
    pub fn decode(body: &[u8]) -> Result<Self, Error> {
        let mut r = Reader::new(body);
        let op = num(&mut r)?;
        let lo = num(&mut r)?;
        let hi = get_hi(&mut r, lo)?;
        let seq = num(&mut r)?;
        let id = bytes(&mut r)?;
        let after = bytes(&mut r)?;
        let end_ = bytes(&mut r)?;
        let last = num(&mut r)?;
        let seal = bytes(&mut r)?;
        let n = num(&mut r)?;
        if n > PAGE_ROWS as u64 {
            return Err(invalid());
        }
        let mut rows = Vec::new();
        for _ in 0..n {
            rows.push(Row {
                point: num(&mut r)?,
                key: bytes(&mut r)?,
                data: bytes(&mut r)?,
            });
        }
        let n = num(&mut r)?;
        if n > PAGE_ROWS as u64 {
            return Err(invalid());
        }
        let mut absent = Vec::new();
        for _ in 0..n {
            absent.push(bytes(&mut r)?);
        }
        // A trailing field: a body that ends here is a 0.16 source's (fewer
        // than its 8 bytes left are trailing bytes too).
        let round = r.u64();
        if round.is_some_and(|round| round == 0 || (last > 0 && last != round)) {
            return Err(invalid());
        }
        let prev = round.and_then(|_| r.bytes()).map(<[u8]>::to_vec);
        end(&r);
        Ok(Self {
            op,
            lo,
            hi,
            seq,
            id,
            after,
            end: end_,
            last,
            seal,
            rows,
            absent,
            round,
            prev,
        })
    }
}
/// The target's answer to a page or `progress`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress {
    pub decision: PageDecision,
    pub have: u64,
    pub cursor: Vec<u8>,
    pub last_id: Vec<u8>,
    pub sealed: u64,
    /// The highest round the target took a page of, after the fields of
    /// 0.16 (`None`: a target before 0.17).
    pub round: Option<u64>,
}
impl Progress {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        w.u64(match self.decision {
            PageDecision::Apply => 0,
            PageDecision::Skip => 1,
            PageDecision::Refuse => 2,
        })
        .u64(self.have)
        .bytes(&self.cursor)
        .bytes(&self.last_id)
        .u64(self.sealed);
        if let Some(round) = self.round {
            w.u64(round);
        }
        w.finish()
    }
    pub(crate) fn decode(body: &[u8]) -> Result<Self, Error> {
        let mut r = Reader::new(body);
        let decision = match num(&mut r)? {
            0 => PageDecision::Apply,
            1 => PageDecision::Skip,
            2 => PageDecision::Refuse,
            _ => return Err(invalid()),
        };
        let p = Self {
            decision,
            have: num(&mut r)?,
            cursor: bytes(&mut r)?,
            last_id: bytes(&mut r)?,
            sealed: num(&mut r)?,
            // A trailing field, from 0.17 (#686); fewer than its 8 bytes
            // left are trailing bytes.
            round: r.u64(),
        };
        end(&r);
        Ok(p)
    }
}
fn u64s(values: &[u64]) -> Vec<u8> {
    let mut w = Writer::default();
    for v in values {
        w.u64(*v);
    }
    w.finish()
}
fn walk_cursor(point: u64, key: &[u8]) -> Vec<u8> {
    let mut c = vec![1];
    c.extend_from_slice(&point.to_be_bytes());
    c.extend_from_slice(key);
    c
}
fn parse_cursor(c: &[u8]) -> Result<Option<(u64, &[u8])>, Error> {
    match c.first() {
        None => Ok(None),
        Some(1) if c.len() >= 9 => Ok(Some((
            u64::from_be_bytes(c[1..9].try_into().map_err(|_| invalid())?),
            &c[9..],
        ))),
        _ => Err(invalid()),
    }
}

/// The names of the map this shard is in, and its own `class/name`.
pub(crate) fn names_of(env: &impl Env) -> Result<(Names, String), Error> {
    let me = env.me();
    match Role::parse(&me.name)? {
        Role::Shard { map, .. } => Ok((
            Names::new(&me.class, &map),
            format!("{}/{}", me.class, me.name),
        )),
        Role::Keeper { .. } => Err(invalid()),
    }
}
/// A caller that is a shard of this map, as `class/name`.
fn shard_caller(env: &impl Env, names: &Names, caller: &str) -> Option<String> {
    let rest = caller.strip_prefix(&format!("{}/", env.me().tenant))?;
    names.shard_number(rest).map(|_| rest.to_owned())
}

/// What the source's alarm does in one event (ADR 0049, section 5): the
/// steps that are due, one page at most, then the time it wants the alarm.
pub(crate) fn drive<E: Env, S: Store>(
    env: &mut E,
    store: &S,
    config: &Config,
) -> Result<Option<u64>, Error> {
    let now = env.now_ms();
    // The hold (section 9): no step of a change, nothing released.
    // A move (a repair's) goes on: it is the repair.
    if super::node::held_in(env) && load(env)?.is_none_or(|r| r.kind != Some(Kind::Move)) {
        return Ok(load(env)?.map(|_| now.saturating_add(super::node::HOLD_RECHECK_MS)));
    }
    match release(env, now)? {
        Next::Continue => {}
        Next::Yield => return Ok(Some(now)),
        Next::Later(t) => return Ok(Some(t)),
    }
    for _ in 0..32 {
        let Some(mut row) = load(env)? else {
            return Ok(None);
        };
        if row.side != Side::Source {
            return Ok(None);
        }
        let mut page = None;
        let (mut fits, mut empty) = (false, false);
        if row.step == Step::Copying && row.have.is_some() && row.cursor == WALKED {
            let p = delta_page(env, store, config)?;
            fits = p.3;
            empty = p.0.is_empty() && p.1.is_empty();
            page = Some(p);
        }
        let action = next_action(&row, now, config, fits, empty);
        let r = match action {
            Action::Wait(t) => return Ok((t != u64::MAX).then_some(t)),
            Action::Begin => begin(env, &mut row, now),
            Action::Progress => progress(env, &mut row, now),
            Action::Walk => walk(env, store, config, &mut row, now),
            Action::Delta => {
                let (rows, absent, keys, all) = page.unwrap_or_default();
                send_delta(env, &mut row, rows, absent, keys, 0, Vec::new(), all, now)
            }
            Action::Fence => fence(env, &mut row, now),
            Action::Last => last(env, store, config, &mut row, now),
            Action::Reopen => reopen(env, &mut row, now),
            Action::Commit => commit(env, &mut row, now),
            Action::Open => open(env, &mut row, now),
            Action::Clean => clean(env, store, config, &mut row, now),
            Action::Finish => finish(env, &mut row, now),
            Action::Cancel => {
                let why = if row.cancel { "cancelled" } else { "gave up" };
                give_up(env, &mut row, now, why)
            }
            Action::Drop => drop_target(env, &mut row, now),
        }?;
        match r {
            Next::Continue => {}
            Next::Yield => return Ok(Some(now)),
            Next::Later(t) => return Ok(Some(t)),
        }
    }
    Ok(Some(now))
}
enum Next {
    Continue,
    /// A page went: the next one at the next alarm.
    Yield,
    Later(u64),
}
/// After a page: in `copying` the next one waits for [`page_gap`], so that
/// the source serves the ranges it keeps in between, unless `paced` is
/// false (a `delta` that did not fit one page catches up at once). The
/// closed window (a walk again after a reset, the last page) never waits:
/// its budget runs. Nor does a held shard (a repair's move): it serves no
/// key, so there is nothing to yield to. Only the time of the next step
/// changes, never which step it is.
fn pace(env: &mut impl Env, row: &mut ChangeRow, now: u64, paced: bool) -> Next {
    if !paced || row.step != Step::Copying || super::node::held_in(env) {
        return Next::Yield;
    }
    row.retry_at = page_gap(now, env.now_ms());
    Next::Later(row.retry_at)
}
fn failed(db: &mut dyn Db, row: &mut ChangeRow, now: u64) -> Result<Next, Error> {
    let (at, backoff) = retry(row, now);
    row.retry_at = at;
    row.backoff = backoff;
    row.have = None;
    save(db, row)?;
    Ok(Next::Later(at))
}
fn succeeded(row: &mut ChangeRow) {
    row.retry_at = 0;
    row.backoff = 0;
}
fn uploading(now: u64) -> Result<Next, Error> {
    Ok(Next::Later(now + 50))
}
fn keeper_of(env: &impl Env) -> Result<String, Error> {
    Ok(names_of(env)?.0.keeper())
}
fn peer(row: &ChangeRow) -> Result<String, Error> {
    row.peer.clone().ok_or_else(corrupt)
}
fn op_of(row: &ChangeRow) -> Result<u64, Error> {
    row.op.ok_or_else(corrupt)
}

/// P2: the grant. The same request is answered the same by the keeper, so a
/// lost answer is asked again.
fn begin<E: Env>(env: &mut E, row: &mut ChangeRow, now: u64) -> Result<Next, Error> {
    // The keeper's grant must never outlive the row that asked for it: the
    // `asked` row is in the bucket before the keeper hears of it.
    if !flush(env)? {
        return uploading(now);
    }
    let kind = row.kind.ok_or_else(corrupt)?;
    let entry_hi = row.hi;
    let ask = Ask {
        lo: row.entry,
        hi: entry_hi,
        kind,
    };
    let mut w = Writer::default();
    w.bytes(&row.request);
    ask.encode(&mut w);
    if let Some(mark) = super::auto::mark_of(env, &row.request)? {
        w.u64(mark);
    }
    let keeper = keeper_of(env)?;
    match env.call(&keeper, "begin", w.finish()) {
        Ok((200, body)) => {
            let mut r = Reader::new(&body);
            let op = num(&mut r)?;
            let target = String::from_utf8(bytes(&mut r)?).map_err(|_| invalid())?;
            let expect = num(&mut r)?;
            end(&r);
            row.op = Some(op);
            row.peer = Some(target);
            if kind == Kind::Move {
                // The map already names the target: its version is the
                // activation's.
                row.version = Some(expect);
            }
            row.started = now;
            succeeded(row);
            transaction(env, false, |db| {
                if row.cancel {
                    row.step = Step::Cancelling;
                } else {
                    if let Kind::Split { at } = kind {
                        // The cut: from this commit on, writes of [at, hi)
                        // record their keys in `delta`.
                        let n = db
                            .exec(
                                "UPDATE wasmkeep_shard_ranges SET hi = ?1 WHERE lo = ?2 AND state = 'serving' AND held = 0 AND hi IS ?3",
                                &[pt(at), pt(row.entry), opt_pt(row.hi)],
                            )
                            .map_err(sql)?;
                        if n != 1 {
                            return Err(corrupt());
                        }
                        db.exec(
                            "INSERT INTO wasmkeep_shard_ranges (lo, hi, state, version) SELECT ?1, ?2, 'serving', version FROM wasmkeep_shard_ranges WHERE lo = ?3",
                            &[pt(at), opt_pt(row.hi), pt(row.entry)],
                        )
                        .map_err(sql)?;
                    }
                    if kind == Kind::Move {
                        cut_out(db, row.lo, row.hi)?;
                    }
                    row.step = Step::Copying;
                    row.have = None;
                    // The mark of a copy that sent nothing yet: a target
                    // that holds a page of this round then holds a page of
                    // a history a restore took back (#686).
                    row.last_id = sent_mark(0, &[], &[]);
                }
                save(db, row)
            })?;
            Ok(Next::Continue)
        }
        Ok((409, body)) => {
            let why = String::from_utf8_lossy(&body).trim().to_owned();
            transaction(env, false, |db| {
                delete_row(db)?;
                super::auto::forget(db, &row.request)?;
                outcome(db, &row.request, None, &format!("refused: {why}"), now)
            })?;
            let _ = flush(env)?;
            Ok(Next::Continue)
        }
        _ => failed(env, row, now),
    }
}
/// Section 9's guard: the source removed `delta` keys for `pages` pages the
/// target answered, so a target that answers a lower `have` was put back
/// behind the copy (a restore), and the copy starts again from an empty
/// target. A target that took a page of a round past this source's (#686)
/// holds a copy from a history the restore took back, the source's own put
/// back to an older round: it is emptied too, and the source moves past
/// that round.
///
/// So is a target that holds a page this source never sent: the source
/// records, before each attempt at a page, its `seq` and its id, and a
/// target past that `seq`, or at it with another page's id, took a page
/// from the history the restore took back (in this round or another, or
/// another attempt at the same `seq` that carried later writes). A source
/// that went on from that target's cursor would leave rows of that history
/// in its copy, never sent again.
pub(crate) fn behind(row: &ChangeRow, p: &Progress) -> bool {
    p.have < row.pages
}
/// The mark's tag: a source's `last_id` holds no other value that starts
/// with it (a source before 0.17 kept a target's page id there, 16 random
/// bytes).
const SENT: &[u8] = b"wk-sent:";
/// The source's mark: the `seq` and id of its last attempt at a page, kept
/// in its row's `last_id` (which a source uses for nothing else), in the
/// bucket before the page leaves, since the source flushes before every
/// page. A grant sets the mark of no page (`seq` 0), so a row of this
/// version always holds one. `None`: a row granted by a source before
/// 0.17, which compares rounds alone, as that version did, until its next
/// page sets the mark.
fn sent_of(row: &ChangeRow) -> Option<Sent<'_>> {
    let rest = row.last_id.strip_prefix(SENT)?;
    let seq = u64::from_be_bytes(rest.get(..8)?.try_into().ok()?);
    let (id, prev) = match rest[8..].split_at_checked(ID) {
        Some((id, prev)) if prev.len() == ID => (id, Some(prev)),
        Some((id, prev)) if seq == 1 && prev.is_empty() => (id, Some(prev)),
        _ => (&rest[8..], (seq == 0).then_some(&[][..])),
    };
    Some(Sent { seq, id, prev })
}
/// A page's id: 16 random bytes.
const ID: usize = 16;
/// The source's mark, read: its last attempt at a page, and the id of the
/// page before it in this copy (empty: that attempt was at the first page;
/// `None`: not known, a mark of an SDK before 0.19).
struct Sent<'a> {
    seq: u64,
    id: &'a [u8],
    prev: Option<&'a [u8]>,
}
fn sent_mark(seq: u64, id: &[u8], prev: &[u8]) -> Vec<u8> {
    [SENT, &seq.to_be_bytes(), id, prev].concat()
}
/// Records the attempt at page `seq` with `id` in the source's mark, before
/// the flush that precedes the page. Returns the id of the page before it:
/// the last attempt's, or, if that was at this same page, the one before it.
fn mark_sent(
    db: &mut dyn Db,
    row: &mut ChangeRow,
    seq: u64,
    id: &[u8],
) -> Result<Option<Vec<u8>>, Error> {
    let prev = sent_of(row).and_then(|m| {
        if m.seq + 1 == seq {
            Some(m.id.to_vec())
        } else {
            m.prev.filter(|_| m.seq == seq).map(<[u8]>::to_vec)
        }
    });
    row.last_id = sent_mark(seq, id, prev.as_deref().unwrap_or_default());
    save(db, row)?;
    Ok(prev)
}
/// Empties the target's range (`reset`, a page of rows per call), then
/// starts the copy again from the start. A source past the seal stays
/// closed and sends the copy and the seal again, never reopening.
///
/// The new copy is a new round, past both the source's and the target's
/// (`theirs`, if the target named one): the target then refuses every page
/// of an older round, a late page of the copy it was emptied of included,
/// which would otherwise apply to the empty range in place of the new
/// copy's first page, and a page of a history the restore took back (#686).
/// That is not a reopening, and does not count toward the reopen limit.
fn reset_target<E: Env>(
    env: &mut E,
    row: &mut ChangeRow,
    now: u64,
    theirs: Option<u64>,
) -> Result<Next, Error> {
    let target = peer(row)?;
    // The new round goes with `reset`, and the target keeps it as it empties
    // the range: a late page of the copy it held is refused from then on.
    let round = row.round.max(theirs.unwrap_or(0)).saturating_add(1);
    let op = op_of(row)?;
    let mut reset = Reset {
        op,
        round,
        token: Some(Vec::new()),
        held: held_in(env),
    };
    let mut answer = env.call(&target, "reset", reset.encode());
    // The copy is named by its token, which only the target's refusal of
    // this very call can have said: one from before a restore of either
    // names another.
    if let Ok((409, body)) = &answer
        && let Some(token) = asked_token(body)
    {
        reset.token = Some(token);
        answer = env.call(&target, "reset", reset.encode());
    }
    match answer {
        Ok((200, body)) if body == u64s(&[1]) => {}
        Ok((200, _)) => return Ok(Next::Yield),
        Ok((409, body)) if is_open(&body) => return over(env, row, Some(has_left(&body)), now),
        Ok((409, body)) if is_ended(&body) => return over(env, row, None, now),
        _ => return failed(env, row, now),
    }
    row.have = Some(0);
    row.cursor = Vec::new();
    // A new copy: nothing of it sent yet.
    row.last_id = sent_mark(0, &[], &[]);
    row.pages = 0;
    row.walked = None;
    row.started = now;
    // Past the seal stays past it (never reopened); otherwise no seal of the
    // new round is seen yet.
    let past_seal = row.sealed == row.round;
    row.round = round;
    row.sealed = if past_seal { row.round } else { 0 };
    if matches!(row.step, Step::Sealed | Step::Committed) {
        row.step = Step::Closed;
    }
    succeeded(row);
    save(env, row)?;
    Ok(Next::Continue)
}
/// A move's cut: `[lo, hi)` becomes a serving row of its own, out of the
/// serving row that holds it.
fn cut_out(db: &mut dyn Db, lo: u64, hi: Option<u64>) -> Result<(), Error> {
    let (ranges, _) = ranges_in(db)?;
    let r = ranges
        .into_iter()
        .find(|r| {
            r.state == State::Serving
                && !r.held
                && r.lo <= lo
                && match (hi, r.hi) {
                    (_, None) => true,
                    (None, Some(_)) => false,
                    (Some(a), Some(b)) => a <= b,
                }
        })
        .ok_or_else(corrupt)?;
    if r.lo == lo && r.hi == hi {
        return Ok(());
    }
    db.exec(
        "DELETE FROM wasmkeep_shard_ranges WHERE lo = ?1",
        &[pt(r.lo)],
    )
    .map_err(sql)?;
    let mut pieces = vec![(lo, hi)];
    if r.lo < lo {
        pieces.push((r.lo, Some(lo)));
    }
    if let Some(h) = hi
        && r.hi.is_none_or(|rh| h < rh)
    {
        pieces.push((h, r.hi));
    }
    for (a, b) in pieces {
        db.exec(
            "INSERT INTO wasmkeep_shard_ranges (lo, hi, state, version) VALUES (?1, ?2, 'serving', ?3)",
            &[pt(a), opt_pt(b), i(r.version)],
        )
        .map_err(sql)?;
    }
    Ok(())
}
/// Takes the target's progress as the source's; the walk's end is noted
/// whichever answer brings it (a page's, or `progress` after a lost one).
/// The source's `last_id` is its mark ([`sent_of`]), not the target's.
fn adopt(row: &mut ChangeRow, p: &Progress, now: u64) {
    row.have = Some(p.have);
    row.cursor = p.cursor.clone();
    if row.cursor == WALKED && row.walked.is_none() {
        row.walked = Some(now);
    }
}
/// Records the seal of the current round and makes it durable before
/// anything depends on it (the commit, the refusal to cancel).
fn sealed<E: Env>(env: &mut E, row: &mut ChangeRow, now: u64) -> Result<Next, Error> {
    row.sealed = row.round;
    row.step = Step::Sealed;
    succeeded(row);
    save(env, row)?;
    if !flush(env)? {
        return uploading(now);
    }
    Ok(Next::Continue)
}
fn progress<E: Env>(env: &mut E, row: &mut ChangeRow, now: u64) -> Result<Next, Error> {
    let target = peer(row)?;
    // After the `op`, the source's round (#686): a target of 0.17 or later
    // then answers its own, one before ignores it.
    match env.call(&target, "progress", u64s(&[op_of(row)?, row.round])) {
        Ok((200, body)) => {
            let p = Progress::decode(&body)?;
            if behind(row, &p) {
                return reset_target(env, row, now, p.round);
            }
            adopt(row, &p, now);
            if row.step == Step::Closed && p.sealed == row.round {
                return sealed(env, row, now);
            }
            succeeded(row);
            save(env, row)?;
            Ok(Next::Continue)
        }
        // Ended there, while this source still copies: one was put back.
        Ok((409, body)) if is_ended(&body) => over(env, row, None, now),
        _ => failed(env, row, now),
    }
}
/// What came back of a page.
enum PageSent {
    Answered(Progress),
    /// A cleanup began on the copy and did not end: what is left of it is
    /// not a copy of anything.
    Emptying,
    Failed,
}
fn send<E: Env>(env: &mut E, row: &ChangeRow, page: &Page) -> Result<PageSent, Error> {
    Ok(match env.call(&peer(row)?, "page", page.encode()) {
        Ok((200, body)) => Progress::decode(&body).map_or(PageSent::Failed, PageSent::Answered),
        Ok((409, body)) if body.starts_with(b"emptying:") => PageSent::Emptying,
        _ => PageSent::Failed,
    })
}
/// A page of the next `seq`, with a new id, recorded in the source's mark
/// (#686); the caller flushes before it leaves.
fn new_page(env: &mut impl Env, row: &mut ChangeRow) -> Result<Page, Error> {
    let seq = row.have.ok_or_else(corrupt)? + 1;
    let id = env.random().to_vec();
    let prev = mark_sent(env, row, seq, &id)?;
    Ok(Page {
        op: op_of(row)?,
        lo: row.lo,
        hi: row.hi,
        seq,
        id,
        after: row.cursor.clone(),
        end: Vec::new(),
        last: 0,
        seal: Vec::new(),
        rows: Vec::new(),
        absent: Vec::new(),
        round: Some(row.round),
        prev,
    })
}
/// P3, the walk: the range's rows in `(point, key)` order. Nothing leaves
/// that the bucket does not hold.
fn walk<E: Env, S: Store>(
    env: &mut E,
    store: &S,
    config: &Config,
    row: &mut ChangeRow,
    now: u64,
) -> Result<Next, Error> {
    let mut page = new_page(env, row)?;
    if !flush(env)? {
        return uploading(now);
    }
    let after = parse_cursor(&row.cursor)?.map(|(p, k)| (p, k.to_vec()));
    let (rows, more) = store.rows_after(
        env,
        row.lo,
        row.hi,
        after.as_ref().map(|(p, k)| (*p, k.as_slice())),
        config.page_rows.clamp(1, PAGE_ROWS),
        config.page_bytes,
    )?;
    page.end = match (more, rows.last()) {
        (true, Some(last)) => walk_cursor(last.point, &last.key),
        _ => WALKED.to_vec(),
    };
    page.rows = rows;
    let p = match send(env, row, &page)? {
        PageSent::Answered(p) => p,
        PageSent::Emptying => return reset_target(env, row, now, None),
        PageSent::Failed => return failed(env, row, now),
    };
    // Refused though it was the next: the range is open there (#919), or the
    // copy stands elsewhere than this source believes. `reset` tells.
    if behind(row, &p) || (p.decision == PageDecision::Refuse && p.have + 1 == page.seq) {
        return reset_target(env, row, now, p.round);
    }
    adopt(row, &p, now);
    if p.last_id == page.id {
        // Its number, not one more: a page whose answer was lost and that
        // `progress` confirmed is counted too, or the guard would miss a
        // target put back to it (#920).
        row.pages = page.seq;
        row.started = now;
    }
    succeeded(row);
    let next = pace(env, row, now, true);
    save(env, row)?;
    Ok(next)
}
/// A page of `delta`: each key with its current row or its absence. The
/// flag says whether it took every key.
type DeltaPage = (Vec<Row>, Vec<Vec<u8>>, Vec<Vec<u8>>, bool);
fn delta_page(db: &mut dyn Db, store: &impl Store, config: &Config) -> Result<DeltaPage, Error> {
    let (max_rows, max_bytes) = (config.page_rows.clamp(1, PAGE_ROWS), config.page_bytes);
    let keys = db
        .query(
            "SELECT key FROM wasmkeep_shard_delta ORDER BY key LIMIT ?1",
            &[i(max_rows as u64 + 1)],
        )
        .map_err(sql)?;
    let (mut rows, mut absent, mut taken) = (Vec::new(), Vec::new(), Vec::new());
    let mut size = 0usize;
    for k in &keys {
        let key = blob(k.first()).ok_or_else(corrupt)?;
        let row = store.row(db, &key)?;
        let n = key.len() + row.as_ref().map_or(0, |r| r.data.len());
        if !taken.is_empty() && (taken.len() == max_rows || size + n > max_bytes) {
            return Ok((rows, absent, taken, false));
        }
        size += n;
        match row {
            Some(r) => rows.push(r),
            None => absent.push(key.clone()),
        }
        taken.push(key);
    }
    Ok((rows, absent, taken, true))
}
/// `all`: the page took every key of `delta` (it is paced; one that did
/// not catches up at once).
#[allow(clippy::too_many_arguments, reason = "one page's parts")]
fn send_delta<E: Env>(
    env: &mut E,
    row: &mut ChangeRow,
    rows: Vec<Row>,
    absent: Vec<Vec<u8>>,
    keys: Vec<Vec<u8>>,
    last: u64,
    seal: Vec<u8>,
    all: bool,
    now: u64,
) -> Result<Next, Error> {
    let mut page = new_page(env, row)?;
    if !flush(env)? {
        return uploading(now);
    }
    page.after = WALKED.to_vec();
    page.end = WALKED.to_vec();
    page.rows = rows;
    page.absent = absent;
    page.last = last;
    page.seal = seal;
    let p = match send(env, row, &page)? {
        PageSent::Answered(p) => p,
        PageSent::Emptying => return reset_target(env, row, now, None),
        PageSent::Failed => return failed(env, row, now),
    };
    // Refused though it was the next: the range is open there (#919), or the
    // copy stands elsewhere than this source believes. `reset` tells.
    if behind(row, &p) || (p.decision == PageDecision::Refuse && p.have + 1 == page.seq) {
        return reset_target(env, row, now, p.round);
    }
    adopt(row, &p, now);
    if p.last_id == page.id {
        // A key leaves `delta` only on an answer naming the page that
        // carried it, in this event, where no write comes between.
        // Its number, not one more: a page whose answer was lost and that
        // `progress` confirmed is counted too, or the guard would miss a
        // target put back to it (#920).
        row.pages = page.seq;
        transaction(env, false, |db| {
            for k in &keys {
                db.exec(
                    "DELETE FROM wasmkeep_shard_delta WHERE key = ?1",
                    &[Value::Blob(k.clone())],
                )
                .map_err(sql)?;
            }
            Ok(())
        })?;
    }
    if last > 0 && p.sealed == last && last == row.round {
        return sealed(env, row, now);
    }
    succeeded(row);
    let next = pace(env, row, now, all);
    save(env, row)?;
    Ok(next)
}
/// P4: the fence. Refused from the commit on; from the flush on a restarted
/// source refuses it too.
fn fence<E: Env>(env: &mut E, row: &mut ChangeRow, now: u64) -> Result<Next, Error> {
    transaction(env, false, |db| {
        set_range(db, row.lo, State::Closed, false)?;
        row.step = Step::Closed;
        row.closed_at = Some(now);
        succeeded(row);
        save(db, row)
    })?;
    if !flush(env)? {
        return uploading(now);
    }
    Ok(Next::Continue)
}
/// P5: the last page, marked with the round.
fn last<E: Env, S: Store>(
    env: &mut E,
    store: &S,
    config: &Config,
    row: &mut ChangeRow,
    now: u64,
) -> Result<Next, Error> {
    if !flush(env)? {
        return uploading(now);
    }
    let (rows, absent, keys, all) = delta_page(env, store, config)?;
    let (round, seal) = if all {
        (row.round, store.seal_data(env)?)
    } else {
        (0, Vec::new())
    };
    send_delta(env, row, rows, absent, keys, round, seal, all, now)
}
/// Reopens before the seal, when the budget ran out, if the map still names
/// this shard: one transaction records the range serving but held, the next
/// round and the step `copying`; the hold is released only once the bucket
/// holds that transaction ([`release`]). Without the keeper's answer the
/// range stays closed. A source put back to here can be long past its change,
/// and its clock says that its budget ran out.
fn reopen<E: Env>(env: &mut E, row: &mut ChangeRow, now: u64) -> Result<Next, Error> {
    // An automatic change reopened its window as often as its limit says:
    // cancelled instead (A4).
    if super::auto::limit_of(env, &row.request)?.is_some_and(|l| row.reopenings + 1 >= l) {
        return give_up(env, row, now, "reopened");
    }
    let word = match ask(env, row.lo, row.hi)? {
        Says::Mine(word) => word,
        Says::Part(_) | Says::Others(_) => {
            cancel_as(env, row, now, "cancelled", None)?;
            return Ok(Next::Continue);
        }
        Says::Unknown | Says::Pending { .. } => return failed(env, row, now),
    };
    transaction(env, false, |db| {
        let by = To::Served {
            by: &word,
            held: true,
        };
        lay(db, row.lo, row.hi, by, 0)?;
        row.round += 1;
        row.sealed = 0;
        row.step = Step::Copying;
        row.have = None;
        row.fence_wait = (row.fence_wait.saturating_mul(2)).clamp(1_000, 60_000);
        row.fence_after = now.saturating_add(row.fence_wait);
        row.reopenings += 1;
        row.closed_ms += now.saturating_sub(row.closed_at.unwrap_or(now));
        row.closed_at = None;
        succeeded(row);
        save(db, row)
    })?;
    release(env, now)
}
/// Releases a range that serves but is held, once the bucket has what set it.
/// From here on it takes requests, so the map is asked again: this can be a
/// later event than the one that set it, and a restore can lie between.
/// Another's by then, it is closed again and its change cancelled, which
/// gives each part to whom the map says ([`cancelled`]).
fn release<E: Env>(env: &mut E, now: u64) -> Result<Next, Error> {
    let held = |r: &Range| r.held;
    let Some(r) = ranges_in(env)?.0.into_iter().find(held) else {
        return Ok(Next::Continue);
    };
    if !flush(env)? {
        return uploading(now);
    }
    let mut row = load(env)?.filter(|c| c.side == Side::Source);
    // Of a change that goes on after a reopening, nothing is shut out.
    let ends = row.as_ref().filter(|c| c.step == Step::Cancelling);
    let says = ask_ending(env, (r.lo, r.hi), ends.and_then(|c| c.op))?;
    let shared;
    let to = match &says {
        Says::Mine(by) => To::Served { by, held: false },
        Says::Unknown | Says::Pending { .. } => {
            return match &mut row {
                Some(row) => failed(env, row, now),
                None => Ok(Next::Later(now.saturating_add(1_000))),
            };
        }
        Says::Part(_) | Says::Others(_) if row.is_some() => To::Closed,
        Says::Part(s) | Says::Others(s) => {
            shared = s;
            To::Shared(shared)
        }
    };
    let cancels = matches!(to, To::Closed);
    transaction(env, false, |db| {
        // Not coalesced here: a split's cut stays until its change ends.
        lay(db, r.lo, r.hi, to, 0)?;
        if let Some(row) = row.as_mut().filter(|_| cancels) {
            row.round += 1;
            row.sealed = 0;
            row.step = Step::Cancelling;
            succeeded(row);
            save(db, row)?;
        }
        Ok(())
    })?;
    Ok(Next::Continue)
}
#[cfg(test)]
pub(crate) fn released<E: Env>(env: &mut E, now: u64) -> bool {
    matches!(release(env, now), Ok(Next::Continue))
}
/// Cancels before the seal. A range closed by then serves again in the same
/// event if the map, asked now, names this shard for all of it, and stays
/// closed while the keeper does not answer. Given to others in whole or in
/// part, it stays closed until the target has dropped its copy
/// ([`cancelled`]).
fn give_up<E: Env>(env: &mut E, row: &mut ChangeRow, now: u64, why: &str) -> Result<Next, Error> {
    let word = if matches!(row.step, Step::Closed | Step::Sealed) {
        match ask_ending(env, (row.lo, row.hi), row.op)? {
            Says::Mine(word) => Some(word),
            Says::Part(_) | Says::Others(_) => None,
            Says::Unknown | Says::Pending { .. } => return failed(env, row, now),
        }
    } else {
        None
    };
    cancel_as(env, row, now, why, word.as_ref())?;
    release(env, now)
}
/// Cancels, a closed range left closed: it serves again only once the map has
/// said whose it is ([`cancelled`]).
pub(crate) fn cancel_closed(
    db: &mut dyn Db,
    row: &mut ChangeRow,
    now: u64,
    why: &str,
) -> Result<(), Error> {
    cancel_as(db, row, now, why, None)
}
/// One transaction records the round abandoned and the step `cancelling`,
/// and with the map's word the range serving, but held.
fn cancel_as(
    db: &mut dyn Db,
    row: &mut ChangeRow,
    now: u64,
    why: &str,
    word: Option<&Word>,
) -> Result<(), Error> {
    transaction(db, false, |db| {
        // Why an automatic change ends uncommitted, for `end`'s outcome: in
        // the transaction of the step.
        super::auto::set_why(db, &row.request, why)?;
        if matches!(row.step, Step::Closed | Step::Sealed) {
            if let Some(by) = word {
                lay(db, row.lo, row.hi, To::Served { by, held: true }, 0)?;
            }
            row.closed_ms += now.saturating_sub(row.closed_at.unwrap_or(now));
            row.closed_at = None;
        }
        row.round += 1;
        row.sealed = 0;
        row.step = Step::Cancelling;
        succeeded(row);
        save(db, row)
    })
}
/// P6: the commit point. Its precondition is read here: the range is
/// closed in this round and the seal of this round is held, flushed.
fn commit<E: Env>(env: &mut E, row: &mut ChangeRow, now: u64) -> Result<Next, Error> {
    if row.sealed != row.round {
        return Err(corrupt());
    }
    if !flush(env)? {
        return uploading(now);
    }
    if row.kind == Some(Kind::Move) {
        // No directory step: the map names the target already.
        row.version.ok_or_else(corrupt)?;
        row.step = Step::Committed;
        succeeded(row);
        save(env, row)?;
        return Ok(Next::Continue);
    }
    let keeper = keeper_of(env)?;
    match env.call(&keeper, "commit", u64s(&[op_of(row)?])) {
        Ok((200, body)) => {
            let mut r = Reader::new(&body);
            row.version = Some(num(&mut r)?);
            end(&r);
            row.step = Step::Committed;
            succeeded(row);
            save(env, row)?;
            Ok(Next::Continue)
        }
        Ok((409, body)) if body.starts_with(b"failed") => {
            // The directory refused at the expected version: it does not hold
            // the change and never will. Put back by a restore, it can name
            // a third shard, which serves the range.
            give_up(env, row, now, "failed")
        }
        _ => failed(env, row, now),
    }
}
/// `end`'s body: the `op`, and after it, for an automatic change only, its
/// outcome (a keeper before 0.17 ignores it).
fn end_body(db: &mut dyn Db, row: &ChangeRow, op: u64, default: &str) -> Result<Vec<u8>, Error> {
    let mut w = Writer::default();
    w.u64(op);
    if super::auto::limit_of(db, &row.request)?.is_some() {
        let why = super::auto::why_of(db, &row.request)?.unwrap_or_else(|| default.to_owned());
        w.bytes(why.as_bytes());
    }
    Ok(w.finish())
}
/// What a target of 0.20 adds to a refusal, if it serves none of the range: it was put
/// back, or a repair has set its rows aside. On this word alone a source serves again
/// that the map names. One before 0.20 never says it, and may serve: put back on a node
/// that does not tell it so, it goes on as it was. After the text that a source of 0.19
/// looks for, so that one reads no more in it than before.
const LEFT: &str = "; it serves none of that range";
fn has_left(body: &[u8]) -> bool {
    body.ends_with(LEFT.as_bytes()) || body.ends_with(format!("{LEFT}\n").as_bytes())
}
/// A source of 0.19 reads the start of a refusal, and one before 0.20 never says more.
#[cfg(test)]
#[test]
fn a_target_that_serves_none_of_it_says_so_after_what_was_said_before() {
    for text in [
        "open: an opened range is never dropped",
        "stale: that change has ended here",
        "other: the range was opened from another copy",
    ] {
        let (plain, left) = (format!("{text}\n"), format!("{text}{LEFT}\n"));
        assert!(!has_left(plain.as_bytes()) && has_left(left.as_bytes()));
        for body in [plain.as_bytes(), left.as_bytes()] {
            let is = [is_open(body), is_ended(body), is_other(body)];
            assert_eq!(is.iter().filter(|b| **b).count(), 1, "{text}");
        }
    }
}
/// `text`, and whether this shard serves none of `[lo, hi)`.
fn refusal(
    db: &mut dyn Db,
    text: &str,
    (lo, hi): (u64, Option<u64>),
) -> Result<(u16, Vec<u8>), Error> {
    let over = |r: &Range| r.hi.is_none_or(|h| lo < h) && hi.is_none_or(|h| r.lo < h);
    let serves = |r: &Range| r.state == State::Serving && over(r);
    let left = !ranges_in(db)?.0.iter().any(serves);
    text_answer(409, &format!("{text}{}", if left { LEFT } else { "" }))
}
/// Whether a target refuses a `reset` or a `drop` because it opened the
/// range: it serves it, or did when it answered this call.
fn is_open(body: &[u8]) -> bool {
    body.starts_with(b"open:")
}
/// Whether a target answers that it ended the change: it opened the range
/// and was told `done`, or it dropped a copy.
fn is_ended(body: &[u8]) -> bool {
    body.starts_with(b"stale: that change has ended here")
}
/// `open`'s body: the op, the round and the map's version, then the copy it
/// speaks of (0.19; a target before it ignores them): the range and the id
/// of the copy's last page.
fn open_body(row: &ChangeRow) -> Result<Vec<u8>, Error> {
    let mut w = Writer::default();
    w.u64(op_of(row)?)
        .u64(row.round)
        .u64(row.version.ok_or_else(corrupt)?);
    w.u64(row.lo);
    put_hi(&mut w, row.hi);
    w.bytes(sent_of(row).map_or(&[][..], |m| m.id));
    Ok(w.finish())
}
/// The target's refusal when the map does not name it for the whole range.
const NOT_NAMED: &str = "not named: the map gives some of that range to another shard";
/// What came of an `open`.
enum Opens {
    /// The target serves the range, open from the very copy this source sent.
    Opened,
    /// The map names another for some of the range, and it did not open.
    NotNamed,
    /// Any other answer: a refusal's text, or none.
    Refused(Vec<u8>),
}
/// Has the target open the copy, or say that it is open. The target asks the
/// map itself, for it is the one that starts to serve ([`target_open`]).
fn opens<E: Env>(env: &mut E, row: &ChangeRow) -> Result<Opens, Error> {
    Ok(match env.call(&peer(row)?, "open", open_body(row)?) {
        Ok((200, _)) => Opens::Opened,
        Ok((409, body)) if body.starts_with(b"not named:") => Opens::NotNamed,
        Ok((409, body)) => Opens::Refused(body),
        _ => Opens::Refused(Vec::new()),
    })
}
/// P7: the target's activation, after the seal and the commit.
fn open<E: Env>(env: &mut E, row: &mut ChangeRow, now: u64) -> Result<Next, Error> {
    match opens(env, row)? {
        Opens::Opened => {
            row.step = Step::Cleaning;
            row.closed_ms += now.saturating_sub(row.closed_at.unwrap_or(now));
            row.closed_at = None;
            succeeded(row);
            save(env, row)?;
            Ok(Next::Continue)
        }
        // It holds a copy that it has not opened.
        Opens::NotNamed => given_back(env, row, true, now),
        // The target was put back before its seal, or before its first
        // page: section 9's guard.
        Opens::Refused(body)
            if body.starts_with(b"not sealed") || body.starts_with(b"stale: no such change") =>
        {
            reset_target(env, row, now, None)
        }
        Opens::Refused(body) if is_ended(&body) || is_other(&body) => {
            given_back(env, row, has_left(&body), now)
        }
        Opens::Refused(_) => failed(env, row, now),
    }
}
/// The target of a change past its commit does not open: the map does not name it, or it
/// has ended the change, or has opened from another copy. One of them was put back. The
/// source has deleted nothing yet. If the map gives all of the range to it, and the target
/// itself says that it does not serve it (`left`), the change is cancelled and the range
/// serves again; else its rows go aside, and it ends.
fn given_back<E: Env>(
    env: &mut E,
    row: &mut ChangeRow,
    left: bool,
    now: u64,
) -> Result<Next, Error> {
    match ask(env, row.lo, row.hi)? {
        Says::Mine(_) if !left => set_aside(env, row),
        Says::Mine(_) => {
            cancel_closed(env, row, now, "the map gave the range back")?;
            Ok(Next::Continue)
        }
        Says::Part(_) | Says::Others(_) => set_aside(env, row),
        // This very change is noted still, and the map gives the range to its target.
        Says::Pending { lo, hi, mine, .. } if !mine && (lo, hi) == (row.lo, row.hi) => {
            set_aside(env, row)
        }
        Says::Unknown | Says::Pending { .. } => failed(env, row, now),
    }
}
/// P8: deletes the moved rows, a batch per alarm, then the range.
///
/// This is the step that can delete the only copy, so a row goes on
/// first-hand word only. Each batch first sends `open` again, and goes only
/// on `200`: the target has opened the range from the very copy this source sent, named
/// by its op, its range, its round and the id of its last page, and holds those rows in
/// its bucket. It serves them, or was put back to when it did and keeps them aside until
/// it has the map's word. No other answer deletes a row:
///
/// - `stale: that change has ended here`: a `done` ends a change only after
///   its source has cleaned. To a source that has not, it says that one of
///   the two was put back, and nothing about the rows: a cancel, a repair or
///   a later change end one too.
/// - `other`: the target opened the range from another copy.
///
///   After either the rest is set aside, and the change ends.
/// - `not named`: the target was put back to that copy, sealed and not open,
///   and the map gives some of the range to another shard. As after an end.
/// - `not sealed`, `no such change`, `busy`, a refusal by incarnation, `503`
///   or no answer: the source keeps its rows and asks again. `check` reports
///   the range `lost` while no shard serves it.
fn clean<E: Env, S: Store>(
    env: &mut E,
    store: &S,
    config: &Config,
    row: &mut ChangeRow,
    now: u64,
) -> Result<Next, Error> {
    match opens(env, row)? {
        Opens::Opened => {}
        Opens::NotNamed => return set_aside(env, row),
        Opens::Refused(body) if is_ended(&body) || is_other(&body) => return set_aside(env, row),
        Opens::Refused(_) => return failed(env, row, now),
    }
    // A guard that passes ends the backoff of one that failed (a target
    // still uploading answers 503).
    if row.backoff != 0 {
        succeeded(row);
        save(env, row)?;
    }
    if store.delete_range(env, row.lo, row.hi, config.clean_rows.max(1))? > 0 {
        return Ok(Next::Yield);
    }
    let version = row.version.ok_or_else(corrupt)?;
    transaction(env, false, |db| {
        db.exec(
            "DELETE FROM wasmkeep_shard_ranges WHERE lo = ?1",
            &[pt(row.lo)],
        )
        .map_err(sql)?;
        db.exec("DELETE FROM wasmkeep_shard_delta", &[])
            .map_err(sql)?;
        raise_versions(db, version)?;
        db.exec(
            "UPDATE wasmkeep_shard_ranges SET version = max(version, ?1)",
            &[i(version)],
        )
        .map_err(sql)?;
        row.step = Step::Finishing;
        save(db, row)
    })?;
    Ok(Next::Continue)
}
fn raise_versions(db: &mut dyn Db, version: u64) -> Result<(), Error> {
    db.exec(
        "UPDATE wasmkeep_shard_meta SET version = max(version, ?1) WHERE id = 1",
        &[i(version)],
    )
    .map_err(sql)?;
    Ok(())
}
/// Sets this source's range aside, whole, and goes on to the change's end:
/// never served again here, never deleted by the protocol, listed by
/// `check`.
fn set_aside<E: Env>(env: &mut E, row: &mut ChangeRow) -> Result<Next, Error> {
    transaction(env, false, |db| {
        // Cleaned, no row holds it: an empty range says what it had.
        lay(db, row.lo, row.hi, To::Aside, 0)?;
        db.exec("DELETE FROM wasmkeep_shard_delta", &[])
            .map_err(sql)?;
        if let Some(version) = row.version {
            raise_versions(db, version)?;
        }
        row.step = Step::Finishing;
        row.closed_at = None;
        succeeded(row);
        save(db, row)
    })?;
    Ok(Next::Continue)
}
/// Whether this source set its range aside: it is still here, where a
/// change that ends has deleted it.
fn is_aside(db: &mut dyn Db, row: &ChangeRow) -> Result<bool, Error> {
    let (ranges, _) = ranges_in(db)?;
    let mine = |r: &Range| r.lo == row.lo && r.state == State::Aside;
    Ok(row.step == Step::Finishing && ranges.iter().any(mine))
}
/// The outcomes of a source that set its range aside: before its seal, the
/// map had given the range away ([`map_decides`]); past it, its target did
/// not hold the copy it had sent ([`clean`]).
const GAVE_WAY: &str = "done: gave way, its own range set aside";
const NOT_CLEANED: &str =
    "done: its own range set aside, not cleaned: the target does not hold the copy it sent";
/// P8's end: `done` to the target, `end` to the keeper, then the row.
fn finish<E: Env>(env: &mut E, row: &mut ChangeRow, now: u64) -> Result<Next, Error> {
    // `done` and `end` end the change elsewhere: the source's own progress
    // is in the bucket first, or a restarted source would ask a keeper that
    // released the grant to commit it again.
    if !flush(env)? {
        return uploading(now);
    }
    let op = op_of(row)?;
    let target = peer(row)?;
    let aside = is_aside(env, row)?;
    match env.call(&target, "done", u64s(&[op])) {
        Ok((200, _)) => {}
        // This source has nothing more to send, nor to delete: whatever the
        // target holds of the change is `check`'s to name.
        Ok((409, _)) if aside => {}
        // The target was put back by a restore to before it opened (#786).
        // Its copy sealed in this round is complete: it opens it again, and
        // the next `done` ends the change. Any other copy is refused as not
        // sealed, and the range is lost (`check`'s line `lost`): the source
        // keeps asking, and holds the keeper's grant, so that nothing more
        // changes the map.
        Ok((409, body)) if body.starts_with(b"not open") => {
            return match opens(env, row)? {
                Opens::Opened => Ok(Next::Continue),
                Opens::NotNamed => set_aside(env, row),
                Opens::Refused(_) => failed(env, row, now),
            };
        }
        _ => return failed(env, row, now),
    }
    let keeper = keeper_of(env)?;
    let body = end_body(env, row, op, "done")?;
    if !matches!(env.call(&keeper, "end", body), Ok((200, _))) {
        return failed(env, row, now);
    }
    let how = match (aside, row.sealed == row.round) {
        (false, _) => "done",
        (true, false) => GAVE_WAY,
        (true, true) => NOT_CLEANED,
    };
    transaction(env, false, |db| {
        delete_row(db)?;
        super::auto::forget(db, &row.request)?;
        set_ended(db, op)?;
        outcome(db, &row.request, Some(op), how, now)
    })?;
    let _ = flush(env)?;
    Ok(Next::Continue)
}
/// Whether the target opened the range from another copy than this source's.
fn is_other(body: &[u8]) -> bool {
    body.starts_with(b"other:")
}
/// What the map says of the range of a source whose target opened it, or
/// ended the change, before this source has seen its own seal: it was put
/// back, or that end was a cancel's.
enum Decided {
    /// The range is another shard's: this source has set its own aside.
    Aside(Next),
    /// The range is this shard's.
    Mine(Word),
    /// In part: the rest is to be set aside.
    Part(Shares),
    /// Not known: asked again.
    Unknown(Next),
}
/// The map alone decides who serves: this source never asks a shard whether
/// it does. A shard that serves can be another history's (it was put back
/// too), and one that does not can be the one that should.
fn map_decides<E: Env>(
    env: &mut E,
    row: &mut ChangeRow,
    opened: bool,
    now: u64,
) -> Result<Decided, Error> {
    // A target opens only after the commit. Asked again, it is done again
    // in a map that was put back since. Not on an end: a cancel's leaves
    // the target with no row.
    if opened && row.kind != Some(Kind::Move) {
        let keeper = keeper_of(env)?;
        match env.call(&keeper, "commit", u64s(&[op_of(row)?])) {
            Ok((200, _)) => {}
            Ok((409, body)) if body.starts_with(b"stale:") => {}
            // A map put back to where the change cannot be made: it names
            // whom it names.
            Ok((409, body)) if body.starts_with(b"failed") => {}
            _ => return failed(env, row, now).map(Decided::Unknown),
        }
    }
    Ok(match ask_ending(env, (row.lo, row.hi), row.op)? {
        Says::Mine(word) => Decided::Mine(word),
        Says::Part(shares) => Decided::Part(shares),
        Says::Others(shares) => {
            row.version = Some(shares.version());
            Decided::Aside(set_aside(env, row)?)
        }
        Says::Unknown | Says::Pending { .. } => Decided::Unknown(failed(env, row, now)?),
    })
}
/// The range came back to this source in part since the change, and it was
/// put back into it: what the map gives another shard goes aside, the rest
/// serves. In the transaction that ends the round, so that it serves no point
/// beside another.
fn share<E: Env>(
    env: &mut E,
    row: &mut ChangeRow,
    shares: &Shares,
    now: u64,
) -> Result<Next, Error> {
    transaction(env, false, |db| {
        lay(db, row.lo, row.hi, To::Shared(shares), 0)?;
        raise_versions(db, shares.version())?;
        row.version = Some(shares.version());
        row.closed_ms += now.saturating_sub(row.closed_at.unwrap_or(now));
        row.closed_at = None;
        row.sealed = 0;
        row.step = Step::Cancelling;
        save(db, row)
    })?;
    ended_here(env, row, now)
}
/// Whether the map, asked now, gives the whole range of this change to another
/// shard, with that change ended or not.
fn given_away<E: Env>(env: &mut E, row: &mut ChangeRow) -> Result<bool, Error> {
    Ok(match ask(env, row.lo, row.hi)? {
        Says::Others(shares) => {
            row.version = Some(shares.version());
            true
        }
        Says::Pending { lo, hi, mine, .. } => !mine && (lo, hi) == (row.lo, row.hi),
        Says::Mine(_) | Says::Part(_) | Says::Unknown => false,
    })
}
/// The target ended the change, or opened the range (`opened`), and this
/// source neither copies nor cleans any more.
///
/// `target`: it has opened the range, and whether it says that it serves none of it.
fn over<E: Env>(
    env: &mut E,
    row: &mut ChangeRow,
    target: Option<bool>,
    now: u64,
) -> Result<Next, Error> {
    let (opened, left) = (target.is_some(), target == Some(true));
    // A cancel whose range the map has not given back yet is fenced too.
    let closed = |r: &Range| r.lo == row.lo && r.state == State::Closed;
    let fenced = match row.step {
        Step::Closed | Step::Sealed | Step::Committed => true,
        Step::Cancelling => ranges_in(env)?.0.iter().any(closed),
        _ => false,
    };
    match row.step {
        // Told again that the target has dropped it.
        Step::Cancelling if !opened => cancelled(env, row, now),
        // It takes no page of this change any more: a repair ended it there
        // and was cut off before it told this source, or it was put back to
        // after its end. Not sealed in this round, nothing is committed.
        Step::Copying | Step::Closed if !opened && row.sealed != row.round => {
            give_up(env, row, now, "the target ended it")
        }
        // The target was put back twice, the second time to after it had
        // opened: it takes no round of this source any more. Fenced, this
        // one serves nothing. If the map, asked now, gives the range to
        // another shard, it keeps its rows aside and ends the change: it
        // deletes nothing, so nothing hangs on which round was opened.
        _ if opened && fenced => {
            if given_away(env, row)? {
                return set_aside(env, row);
            }
            // Or it gives all of it to this one again: the directory was put back too. The
            // cancel ends here if the target says that it does not serve the range, and
            // leaves its row to a repair. That the map names this one is not enough: a
            // target that was put back on an older node can have come to serve since.
            match (row.step, ask(env, row.lo, row.hi)?) {
                (Step::Cancelling, Says::Mine(_)) if left => cancelled(env, row, now),
                _ => failed(env, row, now),
            }
        }
        _ => failed(env, row, now),
    }
}
/// A cancel's end: the target drops what it holds, a page per call, then
/// the keeper's grant is released ([`cancelled`]).
fn drop_target<E: Env>(env: &mut E, row: &mut ChangeRow, now: u64) -> Result<Next, Error> {
    if !flush(env)? {
        return uploading(now);
    }
    let op = op_of(row)?;
    let held = Some(held_in(env));
    match env.call(&peer(row)?, "drop", Dropped { op, held }.encode()) {
        Ok((200, body)) if body == u64s(&[1]) => cancelled(env, row, now),
        // It had ended there before: by this cancel, whose answer was lost,
        // or long ago, and this source was put back into it. The map tells.
        Ok((200, body)) if body == u64s(&[1, 1]) => over(env, row, None, now),
        Ok((200, _)) => Ok(Next::Yield),
        Ok((409, body)) if is_open(&body) => over(env, row, Some(has_left(&body)), now),
        _ => failed(env, row, now),
    }
}
/// A cancel's last part, once the target holds nothing of the change, or
/// never will: the keeper's grant is released, and the row goes.
fn cancelled<E: Env>(env: &mut E, row: &mut ChangeRow, now: u64) -> Result<Next, Error> {
    let (ranges, _) = ranges_in(env)?;
    let closed = |r: &Range| r.lo == row.lo && r.state == State::Closed;
    if ranges.iter().any(closed) {
        match map_decides(env, row, false, now)? {
            Decided::Aside(next) | Decided::Unknown(next) => return Ok(next),
            Decided::Part(shares) => return share(env, row, &shares, now),
            Decided::Mine(by) => {
                let to = To::Served {
                    by: &by,
                    held: true,
                };
                transaction(env, false, |db| lay(db, row.lo, row.hi, to, 0))?;
            }
        }
    }
    ended_here(env, row, now)
}
/// The last of a cancel, its range where the map says: what serves again is
/// released, the keeper's grant ends, and the row goes.
fn ended_here<E: Env>(env: &mut E, row: &mut ChangeRow, now: u64) -> Result<Next, Error> {
    match release(env, now)? {
        Next::Continue => {}
        later => return Ok(later),
    }
    // The release can have found the range another's.
    let still = |r: &Range| r.lo == row.lo && r.state == State::Closed;
    if ranges_in(env)?.0.iter().any(still) {
        return Ok(Next::Yield);
    }
    let op = op_of(row)?;
    let keeper = keeper_of(env)?;
    let body = end_body(env, row, op, "cancelled")?;
    if !matches!(env.call(&keeper, "end", body), Ok((200, _))) {
        return failed(env, row, now);
    }
    transaction(env, false, |db| {
        delete_row(db)?;
        super::auto::forget(db, &row.request)?;
        db.exec("DELETE FROM wasmkeep_shard_delta", &[])
            .map_err(sql)?;
        set_ended(db, op)?;
        super::node::coalesce(db)?;
        outcome(db, &row.request, Some(op), "cancelled", now)
    })?;
    let _ = flush(env)?;
    Ok(Next::Continue)
}

/// A change's state as `status` reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeStatus {
    pub source: bool,
    pub op: Option<u64>,
    pub request: Vec<u8>,
    pub step: String,
    pub round: u64,
    pub lo: u64,
    pub hi: Option<u64>,
    pub peer: String,
    /// Keys written since the copy began and not yet sent.
    pub delta: u64,
    /// Past `stall_after` since the walk ended, still copying.
    pub stalled: bool,
    pub closed_ms: u64,
    pub reopenings: u64,
    pub pages: u64,
}
/// A shard's `status`: its change, if any, and its last outcomes
/// (`request`, `op`, what happened).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ShardStatus {
    pub change: Option<ChangeStatus>,
    pub outcomes: Vec<(Vec<u8>, Option<u64>, String)>,
}
impl ShardStatus {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        match &self.change {
            None => {
                w.u64(0);
            }
            Some(c) => {
                w.u64(1)
                    .u64(u64::from(c.source))
                    .u64(c.op.map_or(0, |o| o + 1))
                    .bytes(&c.request)
                    .bytes(c.step.as_bytes())
                    .u64(c.round)
                    .u64(c.lo);
                put_hi(&mut w, c.hi);
                w.bytes(c.peer.as_bytes())
                    .u64(c.delta)
                    .u64(u64::from(c.stalled))
                    .u64(c.closed_ms)
                    .u64(c.reopenings)
                    .u64(c.pages);
            }
        }
        w.u64(self.outcomes.len() as u64);
        for (r, op, s) in &self.outcomes {
            w.bytes(r).u64(op.map_or(0, |o| o + 1)).bytes(s.as_bytes());
        }
        w.finish()
    }
    pub(crate) fn decode(body: &[u8]) -> Result<Self, Error> {
        let mut r = Reader::new(body);
        let s = |r: &mut Reader<'_>| String::from_utf8(bytes(r)?).map_err(|_| invalid());
        let opt = |v: u64| v.checked_sub(1);
        let change = match num(&mut r)? {
            0 => None,
            1 => {
                let source = num(&mut r)? == 1;
                let op = opt(num(&mut r)?);
                let request = bytes(&mut r)?;
                let step = s(&mut r)?;
                let round = num(&mut r)?;
                let lo = num(&mut r)?;
                let hi = get_hi(&mut r, lo)?;
                Some(ChangeStatus {
                    source,
                    op,
                    request,
                    step,
                    round,
                    lo,
                    hi,
                    peer: s(&mut r)?,
                    delta: num(&mut r)?,
                    stalled: num(&mut r)? == 1,
                    closed_ms: num(&mut r)?,
                    reopenings: num(&mut r)?,
                    pages: num(&mut r)?,
                })
            }
            _ => return Err(invalid()),
        };
        let n = num(&mut r)?;
        let mut outcomes = Vec::new();
        for _ in 0..n.min(OUTCOMES) {
            outcomes.push((bytes(&mut r)?, opt(num(&mut r)?), s(&mut r)?));
        }
        end(&r);
        Ok(Self { change, outcomes })
    }
}

/// Who sent a call: its address and, if the host said it, its incarnation.
struct Caller<'a> {
    name: &'a str,
    incarnation: Option<&'a Incarnation>,
}

/// Serves a shard's protocol calls; `None` if `op` is not one.
pub(crate) fn serve<E: Env, S: Store>(
    env: &mut E,
    store: &S,
    config: &Config,
    (caller, incarnations): (&str, &Incarnations),
    op: &str,
    body: &[u8],
) -> Option<(u16, Vec<u8>)> {
    let from = &Caller {
        name: caller,
        incarnation: incarnations.caller.as_ref(),
    };
    if matches!(op, "start" | "cancel") && super::node::held_in(env) {
        return Some(super::node::held_answer());
    }
    let result = match op {
        "start" => start(env, body),
        "cancel" => cancel(env, body),
        "status" => status(env, config),
        "inspect" => super::restore::inspect(env, store),
        "middle" => super::auto::middle(env, store, body),
        "aside" => super::auto::aside(env, store, config, body),
        "repair" => super::repair::serve(env, body),
        "reset" => target_reset(env, store, config, from, body),
        "page" => page(env, store, from, body),
        "progress" => target_progress(env, from, body),
        "open" => target_open(env, from, body),
        "drop" => target_drop(env, store, config, from, body),
        "done" => target_done(env, from, body),
        _ => return None,
    };
    Some(match result {
        Ok(r) => r,
        Err(Error::Invalid(m)) => (400, format!("{m}\n").into_bytes()),
        Err(e) => (500, format!("{e}\n").into_bytes()),
    })
}
fn text_answer(status: u16, s: &str) -> Result<(u16, Vec<u8>), Error> {
    Ok((status, format!("{s}\n").into_bytes()))
}
/// `cancel`'s request: the change's `op` (0 before the grant) and the
/// request id `start` answered (empty: none).
pub(crate) fn decode_cancel(body: &[u8]) -> Result<(u64, Vec<u8>), Error> {
    let mut r = Reader::new(body);
    let op = num(&mut r)?;
    let request = bytes(&mut r)?;
    end(&r);
    Ok((op, request))
}
/// P1: records the change asked for, with a request id, flushes it, and sets
/// the alarm. Answers the request id.
fn start<E: Env>(env: &mut E, body: &[u8]) -> Result<(u16, Vec<u8>), Error> {
    let mut r = Reader::new(body);
    let ask = Ask::decode(&mut r)?;
    // After the ask: the keeper's reopen limit, which marks the change
    // automatic (amendment of 2026-12-18, A4).
    // Then the keeper's mark of its decision, sent back with `begin`.
    let limit = r.u64().filter(|l| *l > 0);
    let mark = r.u64().filter(|m| *m > 0).unwrap_or(1);
    end(&r);
    names_of(env)?;
    if let Some(row) = load(env)? {
        return text_answer(
            409,
            &format!("busy: a change is in progress (step {})", row.step.as_str()),
        );
    }
    let (ranges, _) = ranges_in(env)?;
    if !ranges
        .iter()
        .any(|r| r.state == State::Serving && !r.held && r.lo == ask.lo && r.hi == ask.hi)
    {
        return text_answer(409, "refused: this shard does not serve that entry");
    }
    let now = env.now_ms();
    let (lo, hi) = ask.moving();
    let mut row = ChangeRow::new(Side::Source, Step::Asked, lo, hi, now);
    // The request is this shard's own counter, never reused: the keeper
    // refuses a request at or below the last it saw from this shard. It
    // starts again past the clock, so that a shard put back by a restore
    // (its counter with it) asks past what the keeper saw.
    env.exec(
        "UPDATE wasmkeep_shard_meta SET asks = max(asks + 1, ?1) WHERE id = 1",
        &[i(now)],
    )
    .map_err(sql)?;
    let asks = env
        .query("SELECT asks FROM wasmkeep_shard_meta WHERE id = 1", &[])
        .map_err(sql)?;
    row.request = int(asks.first().and_then(|r| r.first()))
        .ok_or_else(corrupt)?
        .to_be_bytes()
        .to_vec();
    row.kind = Some(ask.kind);
    row.entry = ask.lo;
    row.hi = hi;
    transaction(env, false, |db| {
        save(db, &row)?;
        match limit {
            Some(l) => super::auto::mark_start(db, &row.request, l, mark),
            None => super::auto::forget(db, &row.request),
        }
    })?;
    if !flush(env)? {
        // Committed: the alarm takes it from here once it is in the bucket.
        env.set_alarm(Some(now + 50));
        return text_answer(503, "not durable: still uploading");
    }
    env.set_alarm(Some(now));
    let mut w = Writer::default();
    w.bytes(&row.request);
    Ok((200, w.finish()))
}
/// `cancel`: accepted until the source has seen the seal. Before the grant
/// it is recorded and done once the keeper answers.
/// `cancel` names the change: its `op` (0 before the grant) or the request
/// `start` answered, so a cancel that runs late never cancels the next one.
fn cancel<E: Env>(env: &mut E, body: &[u8]) -> Result<(u16, Vec<u8>), Error> {
    let (op, request) = decode_cancel(body)?;
    let now = env.now_ms();
    let Some(mut row) = load(env)? else {
        return text_answer(409, "no change in progress");
    };
    let named = (op != 0 && row.op == Some(op)) || (!request.is_empty() && row.request == request);
    if !named {
        return text_answer(409, "stale: not the change in progress");
    }
    if row.side != Side::Source {
        return text_answer(409, "this shard is the target of the change");
    }
    match row.step {
        Step::Asked => {
            row.cancel = true;
            save(env, &row)?;
        }
        // Closed, and the keeper not answering: the alarm asks again.
        Step::Copying | Step::Closed if row.step == Step::Copying || row.sealed != row.round => {
            row.cancel = true;
            row.retry_at = 0;
            save(env, &row)?;
            let _ = give_up(env, &mut row, now, "cancelled")?;
        }
        Step::Cancelling => {}
        _ => return text_answer(409, "sealed: the change can no longer be cancelled"),
    }
    env.set_alarm(Some(now));
    // A shard that begins again from its bucket has it only then: not known until
    // then, and asked again.
    if !flush(env)? {
        return text_answer(503, "not durable: still uploading");
    }
    text_answer(200, "cancelling")
}
fn status<E: Env>(env: &mut E, config: &Config) -> Result<(u16, Vec<u8>), Error> {
    let now = env.now_ms();
    let delta = int(env
        .query("SELECT count(*) FROM wasmkeep_shard_delta", &[])
        .map_err(sql)?
        .first()
        .and_then(|r| r.first()))
    .unwrap_or(0);
    let change = load(env)?.map(|row| ChangeStatus {
        source: row.side == Side::Source,
        op: row.op,
        request: row.request.clone(),
        step: row.step.as_str().into(),
        round: row.round,
        lo: row.lo,
        hi: row.hi,
        peer: row.peer.clone().unwrap_or_default(),
        delta,
        stalled: row.step == Step::Copying
            && row
                .walked
                .is_some_and(|w| now >= w.saturating_add(config.stall_after_ms)),
        closed_ms: row.closed_ms + row.closed_at.map_or(0, |c| now.saturating_sub(c)),
        reopenings: row.reopenings,
        pages: row.pages,
    });
    let rows = env
        .query(
            "SELECT request, op, result FROM wasmkeep_shard_outcome ORDER BY at DESC",
            &[],
        )
        .map_err(sql)?;
    let outcomes = rows
        .iter()
        .map(|r| {
            (
                blob(r.first()).unwrap_or_default(),
                int(r.get(1)),
                text(r.get(2)).unwrap_or_default(),
            )
        })
        .collect();
    Ok((200, ShardStatus { change, outcomes }.encode()))
}

/// The target's state, as a page or `progress` answers it, once flushed.
/// Its round only to a source that sent one (`theirs`): a source before
/// 0.16 refuses any byte after the fields it knows.
fn state_answer<E: Env>(
    env: &mut E,
    row: &ChangeRow,
    decision: PageDecision,
    theirs: Option<u64>,
) -> Result<(u16, Vec<u8>), Error> {
    if !flush(env)? {
        return text_answer(503, "not durable: still uploading");
    }
    Ok((
        200,
        Progress {
            decision,
            have: row.have.unwrap_or(0),
            cursor: row.cursor.clone(),
            last_id: row.last_id.clone(),
            sealed: row.sealed,
            round: theirs.map(|_| row.round),
        }
        .encode(),
    ))
}
/// Applies a page exactly once, durably. The `incoming` row is created by
/// page 1 of an `op` above every one this shard has seen, for a range that
/// overlaps none of its rows.
fn page<E: Env, S: Store>(
    env: &mut E,
    store: &S,
    caller: &Caller<'_>,
    body: &[u8],
) -> Result<(u16, Vec<u8>), Error> {
    let (names, _) = names_of(env)?;
    let Some(from) = shard_caller(env, &names, caller.name) else {
        return text_answer(403, "only a shard of this map may send pages");
    };
    let page = Page::decode(body)?;
    let (seen, ended) = meta(env)?;
    if page.op <= ended {
        return text_answer(409, "stale: that change has ended here");
    }
    let now = env.now_ms();
    let (mut row, creating) = match load(env)? {
        None => {
            let (ranges, _) = ranges_in(env)?;
            let overlaps = ranges
                .iter()
                .any(|r| r.hi.is_none_or(|h| page.lo < h) && page.hi.is_none_or(|h| r.lo < h));
            if page.seq != 1 || page.op <= seen || !page.after.is_empty() || overlaps {
                return text_answer(409, "stale: not the first page of a new change");
            }
            let mut row = ChangeRow::new(Side::Target, Step::Incoming, page.lo, page.hi, now);
            row.op = Some(page.op);
            row.peer = Some(from.clone());
            row.have = Some(0);
            // A target's `round` is the highest round it took a page of.
            row.round = page.round.unwrap_or(1);
            row.copy.hear(caller.incarnation);
            row.copy.token = env.random().to_vec();
            (row, true)
        }
        Some(row)
            if row.side == Side::Target
                && row.op == Some(page.op)
                && row.peer.as_deref() == Some(&from)
                && row.lo == page.lo
                && row.hi == page.hi =>
        {
            (row, false)
        }
        Some(_) => return text_answer(409, "busy: another change holds this shard"),
    };
    if !creating {
        if let Some(refused) = hear(env, &mut row, caller)? {
            return Ok(refused);
        }
        // A cleanup has deleted rows of this copy: a page that came late
        // could seal it with rows missing.
        if row.copy.emptying {
            return text_answer(409, EMPTYING_COPY);
        }
    }
    // A page of a round older than one this target took (#686) is from a
    // source put back by a restore: nothing of it is applied, and the answer
    // names the newer round so that the source moves past it.
    //
    // Nor is a page put on another copy than the one it follows, which ends
    // with another page of that number (#932).
    let follows = row.have.unwrap_or(0) + 1 != page.seq
        || page.prev.as_ref().is_none_or(|prev| *prev == row.last_id);
    let decision = if older_round(row.round, page.round) || !follows {
        PageDecision::Refuse
    } else {
        page_decision(
            row.have.unwrap_or(0),
            &row.cursor,
            row.step == Step::Open,
            page.seq,
            &page.after,
        )
    };
    if decision != PageDecision::Apply {
        return state_answer(env, &row, decision, page.round);
    }
    let inside = |p: u64| page.lo <= p && page.hi.is_none_or(|h| p < h);
    if !page.rows.iter().all(|r| inside(r.point))
        || !page.absent.iter().all(|k| inside(directory::point(k)))
    {
        return Err(Error::Invalid("a row outside the page's range".into()));
    }
    transaction(env, false, |db| {
        if creating {
            db.exec(
                "INSERT INTO wasmkeep_shard_ranges (lo, hi, state, version) VALUES (?1, ?2, 'incoming', 0)",
                &[pt(page.lo), opt_pt(page.hi)],
            )
            .map_err(sql)?;
            db.exec(
                "UPDATE wasmkeep_shard_meta SET seen = max(seen, ?1) WHERE id = 1",
                &[i(page.op)],
            )
            .map_err(sql)?;
        }
        store.apply(db, &page.rows, &page.absent)?;
        row.have = Some(page.seq);
        row.cursor = page.end.clone();
        row.last_id = page.id.clone();
        row.sealed = page.last;
        if let Some(r) = page.round {
            row.round = row.round.max(r);
        }
        if page.last > 0 {
            store.apply_seal(db, &page.seal)?;
        }
        save(db, &row)
    })?;
    state_answer(env, &row, PageDecision::Apply, page.round)
}
/// Records the caller's incarnation, in the bucket before any answer that
/// follows from it; or the refusal to send, for a call that left the source
/// before it was put back.
fn hear<E: Env>(
    env: &mut E,
    row: &mut ChangeRow,
    caller: &Caller<'_>,
) -> Result<Option<(u16, Vec<u8>)>, Error> {
    let heard = row.copy.hear(caller.incarnation);
    if heard == Heard::Raised {
        save(env, row)?;
    }
    if heard == Heard::Stale {
        return text_answer(409, STALE).map(Some);
    }
    // What an earlier call recorded and could not flush counts too; nothing
    // is uploaded when there is nothing new.
    if caller.incarnation.is_some() && row.step == Step::Incoming && !flush(env)? {
        return text_answer(503, "not durable: still uploading").map(Some);
    }
    Ok(None)
}
/// The target's row for a call from the source, or the refusal to send.
#[allow(clippy::type_complexity, reason = "a row or an answer")]
fn target_row<E: Env>(
    env: &mut E,
    caller: &Caller<'_>,
    op: u64,
) -> Result<Result<Option<ChangeRow>, (u16, Vec<u8>)>, Error> {
    let (names, _) = names_of(env)?;
    let Some(from) = shard_caller(env, &names, caller.name) else {
        return Ok(Err((403, b"only a shard of this map\n".to_vec())));
    };
    let (_, ended) = meta(env)?;
    if op <= ended {
        return Ok(Ok(None));
    }
    match load(env)? {
        Some(mut row)
            if row.side == Side::Target
                && row.op == Some(op)
                && row.peer.as_deref() == Some(&from) =>
        {
            Ok(match hear(env, &mut row, caller)? {
                Some(refused) => Err(refused),
                None => Ok(Some(row)),
            })
        }
        Some(_) => Ok(Err((
            409,
            b"busy: another change holds this shard\n".to_vec(),
        ))),
        None => Ok(Err((404, Vec::new()))),
    }
}
fn one(body: &[u8], n: usize) -> Result<Vec<u64>, Error> {
    let mut r = Reader::new(body);
    let v = (0..n).map(|_| num(&mut r)).collect::<Result<Vec<_>, _>>()?;
    end(&r);
    Ok(v)
}
fn target_progress<E: Env>(
    env: &mut E,
    caller: &Caller<'_>,
    body: &[u8],
) -> Result<(u16, Vec<u8>), Error> {
    let mut r = Reader::new(body);
    let op = num(&mut r)?;
    // The source's round, after the `op`, from 0.17 (#686).
    let rounds = r.u64();
    match target_row(env, caller, op)? {
        Ok(Some(row)) => state_answer(env, &row, PageDecision::Skip, rounds),
        Ok(None) => text_answer(409, "stale: that change has ended here"),
        // No page yet: nothing applied.
        Err((404, _)) => {
            let mut row = ChangeRow::new(Side::Target, Step::Incoming, 0, None, 0);
            row.have = Some(0);
            row.round = 0;
            state_answer(env, &row, PageDecision::Skip, rounds)
        }
        Err(e) => Ok(e),
    }
}
/// P7 at the target: checks the seal of the source's round and commits the
/// range `serving`; answers once that is flushed. `200` says that this shard
/// holds, open, the copy the call names, and nothing else does: the source
/// deletes its rows on it.
/// Whether this shard has, or is about to open, the copy of that
/// change: its rows are from it or later.
pub(crate) fn has_opened(db: &mut dyn Db, op: u64) -> Result<bool, Error> {
    let (_, ended) = meta(db)?;
    let row = load(db)?;
    Ok(op <= ended
        || row.is_some_and(|c| {
            // Or it was its source, and gave up: it asks where its range went.
            let gave_up = c.side == Side::Source && c.step == Step::Cancelling;
            c.op == Some(op) && (c.side == Side::Target || gave_up)
        }))
}
/// A target whose source says nothing asks the keeper what became
/// of their change. Returns when to ask again.
pub(crate) fn partner<E: Env>(env: &mut E) -> Result<Option<u64>, Error> {
    let Some(mut row) = load(env)?.filter(|c| c.side == Side::Target) else {
        return Ok(None);
    };
    let now = env.now_ms();
    let again = Some(now.saturating_add(60_000));
    if held_in(env) {
        return Ok(again);
    }
    let op = op_of(&row)?;
    let keeper = keeper_of(env)?;
    let fate = match env.call(&keeper, "fate", u64s(&[op])) {
        Ok((200, body)) => Reader::new(&body).u64(),
        _ => None,
    };
    match (fate, row.step) {
        // Over, and nobody told this shard: what it opened is its own.
        (Some(0), Step::Open) => leave(env, op)?,
        // Over, and never opened: another life of its source can have sent
        // rows that nobody else has. Kept, aside.
        (Some(0), Step::Incoming) => {
            transaction(env, false, |db| {
                let ours = "UPDATE wasmkeep_shard_ranges SET state = 'aside' WHERE lo = ?1 AND state = 'incoming'";
                db.exec(ours, &[pt(row.lo)]).map_err(sql)?;
                delete_row(db)?;
                set_ended(db, op)
            })?;
        }
        // Committed, and its source put back since: the map gives the range to
        // this shard, and nobody else will say `open`. A commit comes only
        // after the seal, so a sealed copy is the one that was committed.
        (Some(3), Step::Incoming) if row.sealed > 0 && row.sealed == row.round => {
            let Says::Mine(word) = ask(env, row.lo, row.hi)? else {
                return Ok(again);
            };
            transaction(env, false, |db| {
                let to = To::Served {
                    by: &word,
                    held: false,
                };
                lay(db, row.lo, row.hi, to, word.version)?;
                raise_versions(db, word.version)?;
                super::node::coalesce(db)?;
                row.step = Step::Open;
                save(db, &row)
            })?;
            if !flush(env)? {
                return Ok(Some(now.saturating_add(50)));
            }
            return Ok(Some(now));
        }
        // Not whole: it can never open.
        (Some(3), Step::Incoming) => {
            transaction(env, false, |db| {
                let ours = "UPDATE wasmkeep_shard_ranges SET state = 'aside' WHERE lo = ?1 AND state = 'incoming'";
                db.exec(ours, &[pt(row.lo)]).map_err(sql)?;
                delete_row(db)
            })?;
        }
        (Some(3), Step::Open) => {
            if !flush(env)? {
                return Ok(Some(now.saturating_add(50)));
            }
            if !matches!(env.call(&keeper, "end", u64s(&[op])), Ok((200, _))) {
                return Ok(again);
            }
            leave(env, op)?;
        }
        _ => return Ok(again),
    }
    Ok(None)
}
fn leave(db: &mut dyn Db, op: u64) -> Result<(), Error> {
    transaction(db, false, |db| {
        delete_row(db)?;
        set_ended(db, op)
    })
}
fn target_open<E: Env>(
    env: &mut E,
    caller: &Caller<'_>,
    body: &[u8],
) -> Result<(u16, Vec<u8>), Error> {
    let mut r = Reader::new(body);
    let (op, round, version) = (num(&mut r)?, num(&mut r)?, num(&mut r)?);
    // The copy it speaks of: a source before 0.19 names none.
    let copy = match r.is_empty() {
        true => None,
        false => {
            let lo = num(&mut r)?;
            Some((lo, get_hi(&mut r, lo)?, bytes(&mut r)?))
        }
    };
    let mut row = match target_row(env, caller, op)? {
        Ok(Some(row)) => row,
        Ok(None) => {
            let text = "stale: that change has ended here";
            return match &copy {
                Some((lo, hi, _)) => refusal(env, text, (*lo, *hi)),
                None => text_answer(409, text),
            };
        }
        Err((404, _)) => return text_answer(409, "stale: no such change here"),
        Err(e) => return Ok(e),
    };
    let that_copy = copy.as_ref().is_none_or(|(lo, hi, id)| {
        row.sealed == round && row.lo == *lo && row.hi == *hi && row.last_id == *id
    });
    if row.step == Step::Open && !that_copy {
        let text = "other: the range was opened from another copy";
        return refusal(env, text, (row.lo, row.hi));
    }
    if row.step == Step::Incoming {
        if row.sealed == 0 || row.sealed != round || older_round(row.round, Some(round)) {
            return text_answer(409, "not sealed in that round");
        }
        if !that_copy {
            return text_answer(409, "not sealed by that copy's last page");
        }
        let word = match ask(env, row.lo, row.hi)? {
            Says::Mine(word) => word,
            Says::Part(_) | Says::Others(_) => return text_answer(409, NOT_NAMED),
            Says::Unknown | Says::Pending { .. } => {
                return text_answer(503, "the keeper does not say whom the map names");
            }
        };
        let version = version.max(word.version);
        transaction(env, false, |db| {
            let incoming = |r: &Range| r.lo == row.lo && r.state == State::Incoming;
            if !ranges_in(db)?.0.iter().any(incoming) {
                return Err(corrupt());
            }
            let to = To::Served {
                by: &word,
                held: false,
            };
            lay(db, row.lo, row.hi, to, version)?;
            raise_versions(db, version)?;
            super::node::coalesce(db)?;
            row.step = Step::Open;
            save(db, &row)
        })?;
    }
    if !flush(env)? {
        return text_answer(503, "not durable: still uploading");
    }
    // The moved rows' expiry is this shard's alarm from now on.
    let now = env.now_ms();
    if env.alarm().is_none_or(|t| t > now) {
        env.set_alarm(Some(now));
    }
    text_answer(200, "open")
}
/// Deletes up to `batch` rows of a copy, inside the caller's transaction;
/// `true` once none is left. The first that deletes any marks the copy
/// (`emptying`) and takes its seal: with rows missing it takes no page and
/// is never opened, whoever asks, until the cleanup has ended.
fn delete_batch(
    db: &mut dyn Db,
    store: &impl Store,
    row: &mut ChangeRow,
    batch: u64,
) -> Result<bool, Error> {
    let n = store.delete_range(db, row.lo, row.hi, batch)?;
    if n > 0 && !row.copy.emptying {
        row.copy.emptying = true;
        row.sealed = 0;
        save(db, row)?;
    }
    Ok(n < batch)
}
/// Drops what a cancelled change brought, a page per call; ends the `op`
/// even when no row is left. Never drops an opened range.
fn target_drop<E: Env, S: Store>(
    env: &mut E,
    store: &S,
    config: &Config,
    caller: &Caller<'_>,
    body: &[u8],
) -> Result<(u16, Vec<u8>), Error> {
    let batch = config.clean_rows.max(1);
    let asked = Dropped::decode(body)?;
    let op = asked.op;
    // A call that left its source before the map was held may be of a past
    // that a restore has since taken back: under the hold only a source
    // that `repair` steps is obeyed, and it says that it is held.
    if asked.held != Some(true) && held_in(env) {
        return text_answer(503, HELD);
    }
    // A shard is in one change at a time: in another than this one, as its
    // source or its target, it holds nothing of it. Two shards put back into
    // changes that wait for each other's end would otherwise never end.
    let other = load(env)?.filter(|r| {
        let from = r
            .peer
            .as_deref()
            .map(|p| format!("{}/{p}", env.me().tenant));
        r.side == Side::Source || r.op != Some(op) || from.as_deref() != Some(caller.name)
    });
    // Its own change goes on: the end of a later one would end it too.
    let ends = other
        .as_ref()
        .is_none_or(|r| r.side == Side::Source || r.op.is_some_and(|o| o > op));
    let mut row = match target_row(env, caller, op)? {
        Ok(Some(row)) => Some(row),
        // Ended here: a retry answers once that end is in the bucket, as the
        // first call does, or the source would end a change a restored
        // target still holds.
        Ok(None) if !flush(env)? => return text_answer(503, "not durable: still uploading"),
        Ok(None) => return Ok((200, asked.done(true))),
        Err((404, _)) => None,
        Err((409, _)) if other.is_some() => None,
        Err(e) => return Ok(e),
    };
    if row.as_ref().is_some_and(|r| r.step == Step::Open) {
        let span = row.as_ref().map_or((0, None), |r| (r.lo, r.hi));
        return refusal(env, "open: an opened range is never dropped", span);
    }
    let done = transaction(env, false, |db| {
        if let Some(row) = &mut row {
            if !delete_batch(db, store, row, batch)? {
                return Ok(false);
            }
            db.exec(
                "DELETE FROM wasmkeep_shard_ranges WHERE lo = ?1 AND state = 'incoming'",
                &[pt(row.lo)],
            )
            .map_err(sql)?;
            delete_row(db)?;
        }
        if ends {
            set_ended(db, op)?;
        }
        Ok(true)
    })?;
    if !done {
        return Ok((200, u64s(&[0])));
    }
    if row.is_some() {
        rests(env);
    }
    if !flush(env)? {
        return text_answer(503, "not durable: still uploading");
    }
    Ok((200, u64s(&[1])))
}
/// Section 9's guard at the target: empties the range of an `incoming`
/// change (a page of rows per call) and its progress, so that the copy
/// starts again; answers 1 once done. A target with no row for the change
/// has nothing to empty. Never an opened range.
fn target_reset<E: Env, S: Store>(
    env: &mut E,
    store: &S,
    config: &Config,
    caller: &Caller<'_>,
    body: &[u8],
) -> Result<(u16, Vec<u8>), Error> {
    let batch = config.clean_rows.max(1);
    let Reset {
        op,
        round,
        token,
        held,
    } = Reset::decode(body)?;
    if !held && held_in(env) {
        return text_answer(503, HELD);
    }
    let row = match target_row(env, caller, op)? {
        Ok(Some(row)) => Some(row),
        Ok(None) => return text_answer(409, "stale: that change has ended here"),
        Err((404, _)) => None,
        Err(e) => return Ok(e),
    };
    if let Some(mut row) = row {
        if row.step == Step::Open {
            let span = (row.lo, row.hi);
            return refusal(env, "open: an opened range is never reset", span);
        }
        let named = token.as_ref().is_some_and(|t| *t == row.copy.token);
        // Only a call that names this very copy empties it: one from before
        // this shard was put back, or before the copy began, does not
        // (#922). A source before 0.19 knows no token, and is obeyed.
        if token.is_some() && !named && row.have.unwrap_or(0) > 0 {
            return text_answer(409, &token_with(&row.copy.token));
        }
        // A reset of a round this target already holds is done: it emptied
        // the range for that round, and a late or repeated call would empty
        // the copy that came after it (a source before 0.17 sends none).
        if round != 0 && round <= row.round {
            return Ok((200, u64s(&[1])));
        }
        // The last batch and the emptied copy, its round with it, in one
        // transaction: a target never holds the new round over rows of the
        // old copy, nor an empty range under the old round.
        let next = env.random();
        let emptied = transaction(env, false, |db| {
            if !delete_batch(db, store, &mut row, batch)? {
                return Ok(false);
            }
            row.copy.emptied(next);
            row.have = Some(0);
            row.cursor = Vec::new();
            row.last_id = Vec::new();
            row.sealed = 0;
            row.round = row.round.max(round);
            save(db, &row)?;
            Ok(true)
        })?;
        if !emptied {
            return Ok((200, u64s(&[0])));
        }
    }
    if !flush(env)? {
        return text_answer(503, "not durable: still uploading");
    }
    Ok((200, u64s(&[1])))
}
/// P8 at the target: the change is over.
/// The change of this target is over. Its alarm was for the next question to the keeper
/// ([`partner`]), a minute from now at most: worked out again at once, or a shard with
/// nothing to do would not come to rest until then.
fn rests<E: Env>(env: &mut E) {
    let now = env.now_ms();
    if env.alarm().is_some_and(|at| at > now) {
        env.set_alarm(Some(now));
    }
}
fn target_done<E: Env>(
    env: &mut E,
    caller: &Caller<'_>,
    body: &[u8],
) -> Result<(u16, Vec<u8>), Error> {
    let op = one(body, 1)?[0];
    match target_row(env, caller, op)? {
        Ok(Some(row)) if row.step == Step::Open => {
            transaction(env, false, |db| {
                delete_row(db)?;
                set_ended(db, op)
            })?;
            rests(env);
            if !flush(env)? {
                return text_answer(503, "not durable: still uploading");
            }
            text_answer(200, "done")
        }
        Ok(Some(_)) => text_answer(409, "not open"),
        // Ended here: answered once that end is in the bucket (`target_drop`).
        Ok(None) if !flush(env)? => text_answer(503, "not durable: still uploading"),
        Ok(None) => text_answer(200, "done"),
        Err((404, _)) => text_answer(409, "stale: no such change here"),
        Err(e) => Ok(e),
    }
}
