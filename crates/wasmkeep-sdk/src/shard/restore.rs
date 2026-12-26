//! After a restore (ADR 0049, section 9): what a shard shows of itself
//! (`inspect`), and `check`, which reads every shard of a map from `0` to
//! the highest number the bucket holds, the keeper and the directory, and
//! reports each range served by two shards, by none, held `incoming`, or
//! held by a shard the directory does not name. The analysis is a pure
//! function of what it read (`report-vectors.txt`), so that it is the same
//! in every SDK.
use super::*;

/// The most ranges `inspect` lists; a shard holds far fewer.
const MAX_RANGES: u64 = 4096;

/// One of a shard's ranges, as `inspect` shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeView {
    pub lo: u64,
    pub hi: Option<u64>,
    pub state: State,
    /// A reopened or cancelled range, serving once the bucket holds it.
    pub held: bool,
    pub version: u64,
    /// The store's rows in the range and their bytes, if the store counts.
    pub rows: Option<u64>,
    pub bytes: Option<u64>,
    /// The highest version of a row in the range (0.19): read only while
    /// the map is held, if the store has versions.
    pub latest: Option<u64>,
}
/// A shard's change row, as `inspect` shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeView {
    /// The source's row (`false`: the target's).
    pub source: bool,
    pub op: Option<u64>,
    pub step: String,
    /// `split`, `merge`, `move` or empty (a target's row).
    pub kind: String,
    pub lo: u64,
    pub hi: Option<u64>,
    /// The other shard, `class/name`, or empty before the grant.
    pub peer: String,
    pub round: u64,
    pub sealed: u64,
}
/// What a shard shows of itself: whether the hold names its map, its map
/// version, the highest `op` it has seen and ended, its ranges and its
/// change.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ShardView {
    pub held: bool,
    pub version: u64,
    pub seen: u64,
    pub ended: u64,
    pub ranges: Vec<RangeView>,
    pub change: Option<ChangeView>,
    /// Whether the shard's SDK says on a call that it is held (0.19).
    pub marks: bool,
    /// The incarnation that answered (0.19): what is decided from this view is
    /// for that one alone.
    pub incarnation: Option<String>,
    /// The release of its SDK: 20 for 0.20, 1002 for 1.2. 0: before 0.20.
    pub sdk: u64,
}
/// This SDK's release, as a shard and a keeper say it.
pub(crate) fn sdk() -> u64 {
    let n = |s: &str| s.parse::<u64>().unwrap_or(0);
    n(env!("CARGO_PKG_VERSION_MAJOR")) * 1_000 + n(env!("CARGO_PKG_VERSION_MINOR"))
}
/// Why this SDK may not repair the map, if a part of it runs a later one: its steps
/// could mean something else there.
pub(crate) fn newer_sdk(names: &Names, report: &Report) -> Option<String> {
    let shards = (0u64..).zip(&report.shards);
    let shards = shards.filter_map(|(n, v)| Some((names.shard(n), v.as_ref()?.sdk)));
    let keeper = report.keeper.iter().map(|k| (names.keeper(), k.sdk));
    let (who, theirs) = shards.chain(keeper).find(|(_, v)| *v > sdk())?;
    let name = |v: u64| format!("{}.{}", v / 1_000, v % 1_000);
    Some(format!(
        "{who} runs the SDK of {}, and this repair is of {}: deploy the map's operator of that \
         release (map-operator.wasm), or build the app that repairs with it",
        name(theirs),
        name(sdk())
    ))
}
fn put_hi(w: &mut Writer, hi: Option<u64>) {
    w.u64(u64::from(hi.is_some())).u64(hi.unwrap_or(0));
}
fn get_hi(r: &mut Reader<'_>, lo: u64) -> Option<Option<u64>> {
    match (r.u64()?, r.u64()?) {
        (0, 0) => Some(None),
        (1, hi) if hi > lo => Some(Some(hi)),
        _ => None,
    }
}
fn opt(v: Option<u64>) -> u64 {
    v.map_or(0, |v| v.saturating_add(1))
}
fn text(r: &mut Reader<'_>) -> Option<String> {
    String::from_utf8(r.bytes()?.to_vec()).ok()
}
impl ShardView {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        w.u64(u64::from(self.held))
            .u64(self.version)
            .u64(self.seen)
            .u64(self.ended)
            .u64(self.ranges.len() as u64);
        for r in &self.ranges {
            w.u64(r.lo);
            put_hi(&mut w, r.hi);
            w.bytes(r.state.as_str().as_bytes())
                .u64(u64::from(r.held))
                .u64(r.version)
                .u64(opt(r.rows))
                .u64(opt(r.bytes));
        }
        match &self.change {
            None => {
                w.u64(0);
            }
            Some(c) => {
                w.u64(1)
                    .u64(u64::from(c.source))
                    .u64(opt(c.op))
                    .bytes(c.step.as_bytes())
                    .bytes(c.kind.as_bytes())
                    .u64(c.lo);
                put_hi(&mut w, c.hi);
                w.bytes(c.peer.as_bytes()).u64(c.round).u64(c.sealed);
            }
        }
        // From 0.19; a reader before it ignores what follows the change.
        if self.marks {
            w.u64(1);
            for r in &self.ranges {
                w.u64(opt(r.latest));
            }
            let own = self.incarnation.as_deref();
            if own.is_some() || self.sdk > 0 {
                w.bytes(own.unwrap_or_default().as_bytes());
            }
            if self.sdk > 0 {
                w.u64(self.sdk);
            }
        }
        w.finish()
    }
    /// Reads `inspect`'s answer; bytes after the fields are ignored.
    pub fn decode(body: &[u8]) -> Result<Self, Error> {
        Self::read(body).ok_or_else(invalid)
    }
    fn read(body: &[u8]) -> Option<Self> {
        let mut r = Reader::new(body);
        let held = r.u64()? == 1;
        let (version, seen, ended) = (r.u64()?, r.u64()?, r.u64()?);
        let n = r.u64()?;
        let mut ranges = Vec::new();
        for _ in 0..n.min(MAX_RANGES) {
            let lo = r.u64()?;
            let hi = get_hi(&mut r, lo)?;
            let state = State::parse(&text(&mut r)?)?;
            ranges.push(RangeView {
                lo,
                hi,
                state,
                held: r.u64()? == 1,
                version: r.u64()?,
                rows: r.u64()?.checked_sub(1),
                bytes: r.u64()?.checked_sub(1),
                latest: None,
            });
        }
        let change = match r.u64()? {
            0 => None,
            1 => {
                let source = r.u64()? == 1;
                let op = r.u64()?.checked_sub(1);
                let step = text(&mut r)?;
                let kind = text(&mut r)?;
                let lo = r.u64()?;
                let hi = get_hi(&mut r, lo)?;
                Some(ChangeView {
                    source,
                    op,
                    step,
                    kind,
                    lo,
                    hi,
                    peer: text(&mut r)?,
                    round: r.u64()?,
                    sealed: r.u64()?,
                })
            }
            _ => return None,
        };
        let marks = r.u64() == Some(1);
        if marks {
            for v in &mut ranges {
                v.latest = r.u64()?.checked_sub(1);
            }
        }
        let incarnation = marks.then(|| text(&mut r)).flatten();
        let incarnation = incarnation.filter(|i| !i.is_empty());
        let sdk = marks.then(|| r.u64()).flatten().unwrap_or(0);
        Some(Self {
            sdk,
            incarnation,
            held,
            version,
            seen,
            ended,
            ranges,
            change,
            marks,
        })
    }
    /// The store's rows and bytes over every range, if the store counts.
    pub fn size(&self) -> Option<(u64, u64)> {
        self.ranges.iter().try_fold((0u64, 0u64), |(n, b), r| {
            Some((n.saturating_add(r.rows?), b.saturating_add(r.bytes?)))
        })
    }
}

/// One line of a [`Report`]. There can be more kinds in any version.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Line {
    /// No highest shard number was given: the inventory is unknown.
    NoNumber,
    /// The directory did not answer.
    NoMap,
    /// The keeper did not answer.
    NoKeeper,
    /// The keeper or its directory was put back. Blocks.
    Unconfirmed,
    /// The directory's class runs an SDK before 0.19, or one in another language,
    /// and cannot note a change: the keeper begins none. Shards serve as before, so
    /// it does not block.
    OldDirectory,
    /// A shard in `0..=highest` did not answer.
    Silent(u64),
    /// The map names a target that is not a shard of `0..=highest`.
    Beyond(String),
    /// A range served by more than one shard.
    Two {
        lo: u64,
        hi: Option<u64>,
        shards: Vec<u64>,
    },
    /// A range served by no shard, and moved by no change in progress.
    Unserved { lo: u64, hi: Option<u64> },
    /// A range a change past its commit moved (#786), that no shard serves:
    /// its source (`shard`) has cleaned it or is cleaning it, and its
    /// target was put back by a restore to before it opened the range, and
    /// holds no copy sealed in the source's round. The writes of the range
    /// since the target's copy are gone. They come back only from the
    /// target's bucket history after it opened the range, or from the
    /// source's before its cleaning (a source put back to `committed`
    /// copies the range again).
    Lost {
        shard: u64,
        op: u64,
        lo: u64,
        hi: Option<u64>,
    },
    /// A range a change past its seal moves, that its target serves from a
    /// history before the change: put back by a restore to a point where it
    /// served the range itself (before a split it merges back), it holds no
    /// row of the change and has not ended it. It serves the rows of that
    /// earlier point; the source (`shard`) holds the newer ones, and its
    /// copy is refused (the range overlaps the target's).
    Stale {
        shard: u64,
        op: u64,
        lo: u64,
        hi: Option<u64>,
    },
    /// An `incoming` range that no change in progress is bringing.
    Incoming {
        shard: u64,
        lo: u64,
        hi: Option<u64>,
        /// The round its last page sealed, 0: not sealed.
        sealed: u64,
        rows: Option<u64>,
    },
    /// A range a shard serves that the directory gives to another
    /// (`named`: the target the map names, empty if none).
    Unnamed {
        shard: u64,
        lo: u64,
        hi: Option<u64>,
        named: String,
        rows: Option<u64>,
    },
    /// The keeper's grant in progress, whose source has no change with its
    /// `op`.
    Grant { op: u64, source: String },
    /// A source's change whose `op` the keeper does not hold as its grant.
    Ungranted { shard: u64, op: u64 },
    /// A target's change that no source's change names.
    Orphan { shard: u64, op: u64 },
    /// A shard that keeps rows aside over the range that change `op` is to
    /// bring it (0.19): it takes no page of it, and the change waits, with
    /// nobody serving the range once its source has closed it. Blocks until
    /// those rows are cleared. Rust and TypeScript name it; to the other
    /// SDKs' `check` it is a `change`.
    Blocked { shard: u64, op: u64 },
    /// A source put back into its closed window behind its change: its
    /// target was activated, or the map names it, so a reopening would make
    /// two servers. Or past its seal, for a target that has ended the change
    /// and holds nothing of it (0.19): that one never opens the range, and
    /// nobody would serve it. Blocks until `repair` takes it on from its
    /// commit, or ends it.
    Behind { shard: u64, op: u64 },
    /// A range set aside by a repair: kept, never served; for the operator
    /// to export. Does not make the report unclean.
    Aside {
        shard: u64,
        lo: u64,
        hi: Option<u64>,
        rows: Option<u64>,
    },
    /// A change in progress, resumed by its source's alarm once the map is
    /// not held. Does not make the report unclean.
    Change { shard: u64, op: u64, step: String },
    /// The map notes a change that no shard is in: one of its two was put back,
    /// and the other ended it with no keeper that knew it. Until the note goes
    /// no shard serves that range anew. Blocks until `repair` takes it out.
    Noted { op: u64 },
    /// A range closed by no change: its shard was put back, and waits for the
    /// map to say whose it is. Told, for its rows can be the newest; does not
    /// make the report unclean.
    Waits {
        shard: u64,
        lo: u64,
        hi: Option<u64>,
    },
    /// A shard the hold does not name. Does not make the report unclean;
    /// `repair` refuses to run.
    NotHeld(u64),
    /// At the end of a repair only: rows of `shard` in a range that the map gives
    /// `named`, and that were not compared, since an SDK before 0.19 runs one of the
    /// two; or since a map that is not held gave no answer in time. Newer ones can be among them. Does not make the report unclean.
    NotCompared {
        shard: u64,
        named: u64,
        lo: u64,
        hi: Option<u64>,
    },
    /// At the end of a repair of a map that is not held: `keys` keys of `shard` in a range
    /// that the map gives `named`, which lacks them or has something else, and that
    /// nobody has accepted. Clients write, so the number is one of a moment: hold the map
    /// and repair it to accept them. Does not make the report unclean.
    LeftBehind {
        shard: u64,
        named: u64,
        lo: u64,
        hi: Option<u64>,
        keys: u64,
    },
}
impl Line {
    /// Whether the line makes the report unclean.
    pub fn blocks(&self) -> bool {
        !matches!(
            self,
            Self::Aside { .. }
                | Self::Change { .. }
                | Self::NotHeld(_)
                | Self::Waits { .. }
                | Self::OldDirectory
                | Self::NotCompared { .. }
                | Self::LeftBehind { .. }
        )
    }
}
fn hex_point(p: u64) -> String {
    format!("{p:x}")
}
pub(super) fn span(lo: u64, hi: Option<u64>) -> String {
    format!("{}-{}", hex_point(lo), hi.map_or("max".into(), hex_point))
}
impl std::fmt::Display for Line {
    /// The line as `report-vectors.txt` writes it.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoNumber => write!(f, "no-number"),
            Self::NoMap => write!(f, "no-map"),
            Self::NoKeeper => write!(f, "no-keeper"),
            Self::Unconfirmed => write!(f, "unconfirmed"),
            Self::OldDirectory => write!(f, "old-directory"),
            Self::Noted { op } => write!(f, "noted {op}"),
            Self::Waits { shard, lo, hi } => write!(f, "waits {shard} {}", span(*lo, *hi)),
            Self::Silent(n) => write!(f, "silent {n}"),
            Self::Beyond(t) => write!(f, "beyond {t}"),
            Self::Two { lo, hi, shards } => {
                let s: Vec<String> = shards.iter().map(u64::to_string).collect();
                write!(f, "two {} {}", span(*lo, *hi), s.join(","))
            }
            Self::Unserved { lo, hi } => write!(f, "none {}", span(*lo, *hi)),
            Self::Lost { shard, op, lo, hi } => write!(f, "lost {shard} {op} {}", span(*lo, *hi)),
            Self::Stale { shard, op, lo, hi } => write!(f, "stale {shard} {op} {}", span(*lo, *hi)),
            Self::Incoming {
                shard,
                lo,
                hi,
                sealed,
                ..
            } => write!(f, "incoming {shard} {} sealed={sealed}", span(*lo, *hi)),
            Self::Unnamed {
                shard,
                lo,
                hi,
                named,
                ..
            } => write!(
                f,
                "unnamed {shard} {} {}",
                span(*lo, *hi),
                if named.is_empty() { "-" } else { named }
            ),
            Self::Grant { op, source } => write!(f, "grant {op} {source}"),
            Self::Ungranted { shard, op } => write!(f, "ungranted {shard} {op}"),
            Self::Orphan { shard, op } => write!(f, "orphan {shard} {op}"),
            Self::Behind { shard, op } => write!(f, "behind {shard} {op}"),
            Self::Blocked { shard, op } => write!(f, "blocked {shard} {op}"),
            Self::Aside { shard, lo, hi, .. } => write!(f, "aside {shard} {}", span(*lo, *hi)),
            Self::Change { shard, op, step } => write!(f, "change {shard} {op} {step}"),
            Self::NotHeld(n) => write!(f, "not-held {n}"),
            Self::NotCompared {
                shard,
                named,
                lo,
                hi,
            } => write!(f, "not-compared {shard} {} {named}", span(*lo, *hi)),
            Self::LeftBehind {
                shard,
                named,
                lo,
                hi,
                keys,
            } => write!(f, "left-behind {shard} {} {named} {keys}", span(*lo, *hi)),
        }
    }
}

/// What `check` found. Clean only when the highest shard number was given,
/// every shard from `0` to it, the keeper and the directory answered, and
/// no line makes it unclean: [`Report::clean`] is computed, never set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    pub highest: Option<u64>,
    pub lines: Vec<Line>,
    /// What was read: each shard of `0..=highest` (`None`: silent), the
    /// keeper's status and the map.
    pub shards: Vec<Option<ShardView>>,
    pub keeper: Option<KeeperStatus>,
    pub map: Option<Map>,
}
impl Report {
    pub fn clean(&self) -> bool {
        self.highest.is_some() && self.lines.iter().all(|l| !l.blocks())
    }
}
/// Whether a source past its seal, not cleaning yet, waits for a target that
/// has ended its change and holds nothing of it: asked to open, that one says
/// that the change has ended.
pub(crate) fn never_opens(
    c: &ChangeView,
    op: u64,
    names: &Names,
    shards: &[Option<ShardView>],
) -> bool {
    let sealed = matches!(&*c.step, "closed" | "sealed" | "committed") && c.sealed == c.round;
    let target = names.shard_number(&c.peer);
    let target = target.and_then(|t| shards.get(t as usize)?.as_ref());
    c.source
        && sealed
        && target.is_some_and(|t| {
            let over =
                |r: &RangeView| r.hi.is_none_or(|h| c.lo < h) && c.hi.is_none_or(|h| r.lo < h);
            let knows = |t: &ChangeView| !t.source && t.op == Some(op);
            t.marks
                && t.ended >= op
                && !t.change.as_ref().is_some_and(knows)
                && !t.ranges.iter().any(over)
        })
}

/// The analysis of `check` (ADR 0049, section 9): a pure function of what
/// it read. `shards[n]` is shard `n`'s view, `None` if it did not answer;
/// `highest` is the number the listing gave (`None`: no inventory).
pub fn analyze(
    names: &Names,
    highest: Option<u64>,
    shards: &[Option<ShardView>],
    keeper: Option<&KeeperStatus>,
    map: Option<&Map>,
) -> Vec<Line> {
    let mut lines = Vec::new();
    if highest.is_none() {
        lines.push(Line::NoNumber);
    }
    // Or the keeper had no answer from it: whether it was put back is not known.
    if map.is_none() || keeper.is_some_and(KeeperStatus::no_directory) {
        lines.push(Line::NoMap);
    }
    if keeper.is_none() {
        lines.push(Line::NoKeeper);
    }
    // A map without a keeper that knows it: a repair needs one.
    if keeper.is_some_and(|k| k.unconfirmed || k.no_map() && map.is_some()) {
        lines.push(Line::Unconfirmed);
    }
    if keeper.is_some_and(KeeperStatus::old_directory) {
        lines.push(Line::OldDirectory);
    }
    let count = highest.map_or(shards.len() as u64, |h| h.saturating_add(1));
    for n in 0..count {
        if shards.get(n as usize).is_none_or(Option::is_none) {
            lines.push(Line::Silent(n));
        }
    }
    let seen = |n: u64| shards.get(n as usize).and_then(Option::as_ref);
    let number = |t: &str| names.shard_number(t).filter(|n| *n < count);
    if let Some(map) = map {
        // Each target once, in the map's order.
        let mut beyond: Vec<&str> = Vec::new();
        for e in &map.entries {
            if number(&e.target).is_none() && !beyond.contains(&e.target.as_str()) {
                beyond.push(&e.target);
            }
        }
        lines.extend(beyond.into_iter().map(|t| Line::Beyond(t.into())));
    }
    // Changes in progress: a source's row with its op and the range it
    // moves, and the target it names.
    let moving: Vec<(u64, &ChangeView)> = (0..count)
        .filter_map(|n| Some((n, seen(n)?.change.as_ref()?)))
        .filter(|(_, c)| c.source && c.step != "asked")
        .collect();
    let inside = |c: &ChangeView, p: u64| c.lo <= p && c.hi.is_none_or(|h| p < h);
    // Past its commit, a change's range is the target's (#786): the source
    // is cleaning it or has cleaned it. Served by none, it is lost, unless
    // the target holds the copy sealed in the source's round, which the
    // source opens again.
    let past_commit = |c: &ChangeView| matches!(c.step.as_str(), "cleaning" | "finishing");
    let reopens = |c: &ChangeView| {
        names.shard_number(&c.peer).is_some_and(|t| {
            seen(t).and_then(|tv| tv.change.as_ref()).is_some_and(|tc| {
                !tc.source
                    && tc.op == c.op
                    && tc.step == "incoming"
                    && tc.sealed != 0
                    && tc.sealed == c.round
            })
        })
    };
    // The newest change over the point: an older one is a row a restore
    // brought back with its shard (a merge's target put back to before
    // the merge holds its own split's row).
    let lost_at = |p: u64| {
        moving
            .iter()
            .filter(|(_, c)| inside(c, p) && past_commit(c) && !reopens(c))
            .max_by_key(|(_, c)| c.op)
            .map(|(n, c)| (*n, c.op.unwrap_or(0)))
    };
    // The same, hidden: only a shard that the map does not name serves the
    // point, put back to when it did, and the change that gave the point to
    // the shard it names can never end. That one was put back to before it
    // opened, and the source deletes for nobody else.
    let hidden_at = |p: u64, server: u64| {
        let named = map.and_then(|m| m.lookup(p)).map(|e| e.target.as_str());
        let to = named.and_then(|t| names.shard_number(t));
        let (n, op) = lost_at(p).filter(|_| to != Some(server))?;
        let change = moving.iter().find(|(s, c)| *s == n && c.op == Some(op));
        let (_, c) = change.filter(|(_, c)| Some(c.peer.as_str()) == named)?;
        let target = to.and_then(seen)?;
        let row = target.change.as_ref();
        let open = row.is_some_and(|tc| !tc.source && tc.op == c.op && tc.step == "open");
        (target.ended < op && !open).then_some((n, op))
    };
    let in_change = |p: u64| moving.iter().any(|(_, c)| inside(c, p));
    // Past its seal, a change's target holds its row or has ended it. One
    // serving the range with neither was put back to before the change,
    // to rows of its own from an earlier history.
    // Back at `closed` with its seal, a source sends the copy again (0.19).
    let stale_at = |p: u64, server: u64| {
        moving
            .iter()
            .filter(|(_, c)| {
                inside(c, p)
                    && (matches!(
                        c.step.as_str(),
                        "sealed" | "committed" | "cleaning" | "finishing"
                    ) || c.step == "closed" && c.sealed != 0 && c.sealed == c.round)
                    && names.shard_number(&c.peer) == Some(server)
                    && seen(server).is_some_and(|tv| {
                        tv.ended < c.op.unwrap_or(0)
                            && !tv
                                .change
                                .as_ref()
                                .is_some_and(|tc| !tc.source && tc.op == c.op)
                    })
            })
            .max_by_key(|(_, c)| c.op)
            .map(|(n, c)| (*n, c.op.unwrap_or(0)))
    };
    // The elementary segments: every boundary any shard or the map holds,
    // and those of the changes: a source that has cleaned holds no range.
    let mut cuts = vec![0u64];
    for n in 0..count {
        for r in seen(n).map_or(&[][..], |v| &v.ranges) {
            cuts.push(r.lo);
            cuts.extend(r.hi);
        }
    }
    for e in map.map_or(&[][..], |m| &m.entries) {
        cuts.push(e.lo);
        cuts.extend(e.hi);
    }
    // A source at its last step has no range left, and a merge leaves no
    // boundary in the map: the change alone says where its range began.
    for (_, c) in &moving {
        cuts.push(c.lo);
        cuts.extend(c.hi);
    }
    cuts.sort_unstable();
    cuts.dedup();
    // The keeper's grant of `op` to `me`, whose source asks again (put
    // back before it learnt the op): its change goes on.
    let asked_again = |op: u64, me: &str| {
        keeper.and_then(|k| k.current.as_ref()).is_some_and(|g| {
            g.op == op
                && g.target == me
                && names
                    .shard_number(&g.source)
                    .and_then(seen)
                    .is_some_and(|sv| {
                        sv.change
                            .as_ref()
                            .is_some_and(|c| c.source && c.step == "asked" && c.op.is_none())
                    })
        })
    };
    let range_at = |n: u64, p: u64| {
        seen(n).and_then(|v| {
            v.ranges
                .iter()
                .find(|r| r.lo <= p && r.hi.is_none_or(|h| p < h))
        })
    };
    let mut two: Vec<Line> = Vec::new();
    let mut none: Vec<Line> = Vec::new();
    let mut lost: Vec<Line> = Vec::new();
    let mut stale: Vec<Line> = Vec::new();
    let mut unnamed: Vec<Line> = Vec::new();
    for (i, lo) in cuts.iter().copied().enumerate() {
        let hi = cuts.get(i + 1).copied();
        let serving: Vec<u64> = (0..count)
            .filter(|n| range_at(*n, lo).is_some_and(|r| r.state == State::Serving))
            .collect();
        let named = map
            .and_then(|m| m.lookup(lo))
            .map(|e| e.target.clone())
            .unwrap_or_default();
        if serving.len() > 1 {
            extend(
                &mut two,
                Line::Two {
                    lo,
                    hi,
                    shards: serving.clone(),
                },
            );
        } else if serving.is_empty() {
            // The map's shard has opened this very change, or ended it, and its
            // range waits for the map's word: put back to then, it is whole. Put
            // back to before, it knows neither.
            let waits = |op: u64| {
                let n = names.shard_number(&named);
                let open = |v: &ShardView| {
                    let row = v.change.as_ref();
                    v.ended >= op
                        || row.is_some_and(|c| !c.source && c.op == Some(op) && c.step == "open")
                };
                n.is_some_and(|n| {
                    seen(n).is_some_and(open)
                        && range_at(n, lo).is_some_and(|r| r.state == State::Closed)
                })
            };
            if let Some((shard, op)) = lost_at(lo) {
                if !waits(op) {
                    extend(&mut lost, Line::Lost { shard, op, lo, hi });
                }
            } else if !in_change(lo) {
                extend(&mut none, Line::Unserved { lo, hi });
            }
        } else if let Some((shard, op)) = hidden_at(lo, serving[0]) {
            extend(&mut lost, Line::Lost { shard, op, lo, hi });
        } else if let Some((shard, op)) = stale_at(lo, serving[0]) {
            extend(&mut stale, Line::Stale { shard, op, lo, hi });
        }
        if map.is_some() {
            for n in &serving {
                if names.shard(*n) != named {
                    let rows = range_at(*n, lo).and_then(|r| r.rows);
                    extend(
                        &mut unnamed,
                        Line::Unnamed {
                            shard: *n,
                            lo,
                            hi,
                            named: named.clone(),
                            rows,
                        },
                    );
                }
            }
        }
    }
    lines.extend(two);
    lines.extend(none);
    lines.extend(lost);
    lines.extend(stale);
    lines.extend(unnamed);
    for n in 0..count {
        let Some(v) = seen(n) else { continue };
        for r in &v.ranges {
            match r.state {
                State::Incoming => {
                    let me = names.shard(n);
                    let target_op = v
                        .change
                        .as_ref()
                        .filter(|c| !c.source && c.lo == r.lo && c.hi == r.hi)
                        .and_then(|c| c.op);
                    // Brought by a source's change of that op, or by the
                    // keeper's grant of it to this shard while its source
                    // asks again (put back before it learnt the op).
                    let brought = target_op.is_some_and(|op| {
                        moving.iter().any(|(_, c)| c.op == Some(op) && c.peer == me)
                            || asked_again(op, &me)
                    });
                    if !brought {
                        let sealed = v.change.as_ref().filter(|_| target_op.is_some());
                        lines.push(Line::Incoming {
                            shard: n,
                            lo: r.lo,
                            hi: r.hi,
                            sealed: sealed.map_or(0, |c| c.sealed),
                            rows: r.rows,
                        });
                    }
                }
                State::Aside => lines.push(Line::Aside {
                    shard: n,
                    lo: r.lo,
                    hi: r.hi,
                    rows: r.rows,
                }),
                State::Closed => {
                    let of = |c: &ChangeView| {
                        c.hi.is_none_or(|h| r.lo < h) && r.hi.is_none_or(|h| c.lo < h)
                    };
                    if !v.change.as_ref().is_some_and(of) {
                        lines.push(Line::Waits {
                            shard: n,
                            lo: r.lo,
                            hi: r.hi,
                        });
                    }
                }
                State::Serving => {}
            }
        }
    }
    for n in 0..count {
        let Some(c) = seen(n)
            .and_then(|v| v.change.as_ref())
            .filter(|c| !c.source)
        else {
            continue;
        };
        let me = names.shard(n);
        let op = c.op.unwrap_or(0);
        if !moving.iter().any(|(_, s)| s.op == c.op && s.peer == me) && !asked_again(op, &me) {
            lines.push(Line::Orphan { shard: n, op });
        }
    }
    for (_, c) in &moving {
        let (Some(op), Some(t)) = (c.op, names.shard_number(&c.peer)) else {
            continue;
        };
        let brings = matches!(&*c.step, "copying" | "closed" | "sealed" | "committed");
        // Not of one that it has ended: its source hears that, and the map decides.
        let kept = seen(t).filter(|v| v.ended < op).filter(|v| {
            v.change.as_ref().is_none_or(|t| t.source || t.op != c.op)
                && v.ranges.iter().any(|r| {
                    r.state == State::Aside
                        && r.hi.is_none_or(|h| c.lo < h)
                        && c.hi.is_none_or(|h| r.lo < h)
                })
        });
        if brings && kept.is_some() {
            lines.push(Line::Blocked { shard: t, op });
        }
    }
    // A change's target activated (an open change of that op, or the range
    // served there), or named by the map for all of the range.
    let activated_or_named = |c: &ChangeView, op: u64| {
        let activated = names.shard_number(&c.peer).is_some_and(|t| {
            seen(t).is_some_and(|tv| {
                tv.change
                    .as_ref()
                    .is_some_and(|tc| !tc.source && tc.op == Some(op) && tc.step == "open")
                    || tv.ranges.iter().any(|r| {
                        r.state == State::Serving
                            && r.hi.is_none_or(|h| c.lo < h)
                            && c.hi.is_none_or(|h| r.lo < h)
                    })
            })
        });
        let named = map.is_some_and(|m| {
            m.entries
                .iter()
                .filter(|e| e.hi.is_none_or(|h| c.lo < h) && c.hi.is_none_or(|h| e.lo < h))
                .all(|e| e.target == c.peer)
        });
        activated || named
    };
    let grant = keeper.and_then(|k| k.current.as_ref());
    let last_ended = keeper.map_or(0, |k| k.last_ended);
    for (n, c) in &moving {
        let Some(op) = c.op else { continue };
        // Ending: the keeper has released the grant, the source finishes.
        let ending = matches!(c.step.as_str(), "finishing" | "cancelling") && op <= last_ended;
        let granted = grant.is_some_and(|g| g.op == op && g.source == names.shard(*n));
        if (c.step == "closed" && c.sealed != c.round && activated_or_named(c, op))
            || never_opens(c, op, names, shards)
        {
            lines.push(Line::Behind { shard: *n, op });
        } else if keeper.is_some() && !granted && !ending {
            lines.push(Line::Ungranted { shard: *n, op });
        } else {
            lines.push(Line::Change {
                shard: *n,
                op,
                step: c.step.clone(),
            });
        }
    }
    if let Some(super::node::Note::Open(o)) = keeper.map(|k| &k.note) {
        let mut views = (0..count).filter_map(seen);
        let there = |v: &ShardView| v.change.as_ref().is_some_and(|c| c.op == Some(o.op));
        // A shard that did not answer can be in it, and is reported as silent.
        let silent = (0..count).any(|n| seen(n).is_none());
        if !silent && !views.any(there) {
            lines.push(Line::Noted { op: o.op });
        }
    }
    if let Some(g) = grant {
        let source = names
            .shard_number(&g.source)
            .and_then(|n| seen(n).map(|v| (n, v)));
        let held = source.is_some_and(|(_, v)| {
            v.change
                .as_ref()
                // One that asks, and has ended this very change, asks for another.
                .is_some_and(|c| c.source && c.op.map_or(v.ended < g.op, |op| op == g.op))
        });
        // A silent source is reported as silent, not as an orphan.
        let silent = names
            .shard_number(&g.source)
            .is_some_and(|n| n < count && seen(n).is_none());
        if !held && !silent {
            lines.push(Line::Grant {
                op: g.op,
                source: g.source.clone(),
            });
        }
    }
    for n in 0..count {
        if seen(n).is_some_and(|v| !v.held) {
            lines.push(Line::NotHeld(n));
        }
    }
    lines
}
/// The shards of an SDK before 0.19 beside others of 0.19 or later: a held
/// target of 0.19 deletes nothing at their request, since they cannot say
/// that they are held too, and `repair` waits for a change that never ends.
pub(crate) fn older(names: &Names, report: &Report) -> Option<String> {
    let by = |marks: bool| {
        let shards = report.shards.iter().enumerate();
        let of: Vec<String> = shards
            .filter(|(_, v)| v.as_ref().is_some_and(|v| v.marks == marks))
            .map(|(n, _)| names.shard(n as u64))
            .collect();
        of
    };
    let (old, new) = (by(false), by(true));
    (!old.is_empty() && !new.is_empty()).then(|| {
        format!(
            "An SDK before 0.19 runs {}, one of 0.19 or later {}: while the map is held, the \
             later ones delete nothing for the older ones, and a repair between them does not \
             end. Finish the deployment of the class, so that every shard runs one version, \
             then run repair again.",
            old.join(", "),
            new.join(", ")
        )
    })
}
/// Adds a segment's line, merged into the last one when they are the same
/// finding on adjacent segments.
fn extend(lines: &mut Vec<Line>, line: Line) {
    if let Some(last) = lines.last_mut() {
        match (last, &line) {
            (
                Line::Two { hi, shards, .. },
                Line::Two {
                    lo,
                    hi: h,
                    shards: s,
                    ..
                },
            ) if *hi == Some(*lo) && shards == s => {
                *hi = *h;
                return;
            }
            (Line::Unserved { hi, .. }, Line::Unserved { lo, hi: h }) if *hi == Some(*lo) => {
                *hi = *h;
                return;
            }
            (
                Line::Lost { shard, op, hi, .. },
                Line::Lost {
                    shard: s,
                    op: o,
                    lo,
                    hi: h,
                },
            ) if *hi == Some(*lo) && shard == s && op == o => {
                *hi = *h;
                return;
            }
            (
                Line::Stale { shard, op, hi, .. },
                Line::Stale {
                    shard: s,
                    op: o,
                    lo,
                    hi: h,
                },
            ) if *hi == Some(*lo) && shard == s && op == o => {
                *hi = *h;
                return;
            }
            (
                Line::Unnamed {
                    shard,
                    hi,
                    named,
                    rows,
                    ..
                },
                Line::Unnamed {
                    shard: s,
                    lo,
                    hi: h,
                    named: m,
                    ..
                },
            ) if *hi == Some(*lo) && shard == s && named == m => {
                *hi = *h;
                // A range's count is the range's, not the segment's.
                let _ = rows;
                return;
            }
            _ => {}
        }
    }
    lines.push(line);
}

#[cfg(feature = "actor")]
pub(crate) use node_side::inspect;
#[cfg(feature = "actor")]
mod node_side {
    use super::super::node::{Db, Env, Store, held_in, int, ranges_in, sql};
    use super::*;

    /// `inspect`: what `check` reads of a shard, served while the map is
    /// held. Reads only.
    pub(crate) fn inspect<E: Env, S: Store>(
        env: &mut E,
        store: &S,
    ) -> Result<(u16, Vec<u8>), Error> {
        let held = held_in(env);
        let (ranges, version) = ranges_in(env)?;
        let meta = env
            .query(
                "SELECT seen, ended FROM wasmkeep_shard_meta WHERE id = 1",
                &[],
            )
            .map_err(sql)?;
        let m = meta.first();
        let (seen, ended) = (
            int(m.and_then(|r| r.first())).unwrap_or(0),
            int(m.and_then(|r| r.get(1))).unwrap_or(0),
        );
        let mut views = Vec::new();
        for r in ranges {
            let size = store.size(env as &mut dyn Db, r.lo, r.hi)?;
            // Not on every reading of a map with a policy: a second scan.
            let latest = if held {
                store.latest(env as &mut dyn Db, r.lo, r.hi)?
            } else {
                None
            };
            views.push(RangeView {
                lo: r.lo,
                hi: r.hi,
                state: r.state,
                held: r.held,
                version: r.version,
                rows: size.map(|s| s.0),
                bytes: size.map(|s| s.1),
                latest,
            });
        }
        let change = super::super::change::load(env)?.map(|c| ChangeView {
            source: c.side == super::super::change::Side::Source,
            op: c.op,
            step: c.step.as_str().into(),
            kind: match c.kind {
                None => String::new(),
                Some(super::super::change::Kind::Split { .. }) => "split".into(),
                Some(super::super::change::Kind::Merge { .. }) => "merge".into(),
                Some(super::super::change::Kind::Move) => "move".into(),
            },
            lo: c.lo,
            hi: c.hi,
            peer: c.peer.unwrap_or_default(),
            round: c.round,
            sealed: c.sealed,
        });
        let view = ShardView {
            held,
            version,
            seen,
            ended,
            ranges: views,
            change,
            marks: true,
            incarnation: env.incarnation(),
            sdk: super::sdk(),
        };
        Ok((200, view.encode()))
    }
}
