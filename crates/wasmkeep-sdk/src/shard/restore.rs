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
    /// The highest version of a row in the range (0.18): read only while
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
    /// The target keeps its copy (0.18): its source was put back by a
    /// restore, and no call of that source deletes or adds to the copy.
    pub kept: bool,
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
    /// Whether the shard's SDK says on a call that it is held (0.18).
    pub marks: bool,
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
        // From 0.18; a reader before it ignores what follows the change.
        if self.marks {
            w.u64(1)
                .u64(u64::from(self.change.as_ref().is_some_and(|c| c.kept)));
            for r in &self.ranges {
                w.u64(opt(r.latest));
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
        let mut change = match r.u64()? {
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
                    kept: false,
                })
            }
            _ => return None,
        };
        let marks = r.u64() == Some(1);
        if marks {
            let kept = r.u64()? == 1;
            if let Some(c) = &mut change {
                c.kept = kept;
            }
            for v in &mut ranges {
                v.latest = r.u64()?.checked_sub(1);
            }
        }
        Some(Self {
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

/// One line of a [`Report`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Line {
    /// No highest shard number was given: the inventory is unknown.
    NoNumber,
    /// The directory did not answer.
    NoMap,
    /// The keeper did not answer.
    NoKeeper,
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
    /// A target that keeps its copy (0.18): its source was put back by a
    /// restore. Blocks unless that source still has the change and ends it
    /// by itself (`ends`), which it cannot while the map is held. Rust and
    /// TypeScript name it; to the other SDKs' `check` it is a `change`.
    Kept { shard: u64, op: u64, ends: bool },
    /// A source put back into its closed window behind its change: its
    /// target was activated, or the map names it, so a reopening would make
    /// two servers. Blocks until `repair` takes it on from its commit.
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
    /// A shard the hold does not name. Does not make the report unclean;
    /// `repair` refuses to run.
    NotHeld(u64),
}
impl Line {
    /// Whether the line makes the report unclean.
    pub fn blocks(&self) -> bool {
        !matches!(
            self,
            Self::Aside { .. }
                | Self::Change { .. }
                | Self::NotHeld(_)
                | Self::Kept { ends: true, .. }
        )
    }
}
fn hex_point(p: u64) -> String {
    format!("{p:x}")
}
fn span(lo: u64, hi: Option<u64>) -> String {
    format!("{}-{}", hex_point(lo), hi.map_or("max".into(), hex_point))
}
impl std::fmt::Display for Line {
    /// The line as `report-vectors.txt` writes it.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoNumber => write!(f, "no-number"),
            Self::NoMap => write!(f, "no-map"),
            Self::NoKeeper => write!(f, "no-keeper"),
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
            Self::Kept { shard, op, ends } => {
                write!(f, "kept {shard} {op}{}", if *ends { " ends" } else { "" })
            }
            Self::Aside { shard, lo, hi, .. } => write!(f, "aside {shard} {}", span(*lo, *hi)),
            Self::Change { shard, op, step } => write!(f, "change {shard} {op} {step}"),
            Self::NotHeld(n) => write!(f, "not-held {n}"),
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
    if map.is_none() {
        lines.push(Line::NoMap);
    }
    if keeper.is_none() {
        lines.push(Line::NoKeeper);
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
    let in_change = |p: u64| moving.iter().any(|(_, c)| inside(c, p));
    // Past its seal, a change's target holds its row or has ended it. One
    // serving the range with neither was put back to before the change,
    // to rows of its own from an earlier history.
    let stale_at = |p: u64, server: u64| {
        moving
            .iter()
            .filter(|(_, c)| {
                inside(c, p)
                    && matches!(
                        c.step.as_str(),
                        "sealed" | "committed" | "cleaning" | "finishing"
                    )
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
    // The elementary segments: every boundary any shard or the map holds.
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
            if let Some((shard, op)) = lost_at(lo) {
                extend(&mut lost, Line::Lost { shard, op, lo, hi });
            } else if !in_change(lo) {
                extend(&mut none, Line::Unserved { lo, hi });
            }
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
                State::Serving | State::Closed => {}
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
        if c.kept {
            // Before its seal a source cancels, past it it has the copy
            // emptied by its token, which one of 0.17 does not know. Once
            // it cleans, its range `lost`, it only asks.
            let gone = lines.iter().any(|l| {
                matches!(l, Line::Lost { op: o, .. } | Line::Stale { op: o, .. } if Some(*o) == c.op)
            });
            let ends = !gone
                && (moving.iter().any(|(n, s)| {
                    s.op == c.op
                        && s.peer == me
                        && (s.sealed != s.round
                            || s.step == "cancelling"
                            || seen(*n).is_some_and(|v| v.marks))
                }) || asked_again(op, &me));
            lines.push(Line::Kept { shard: n, op, ends });
        }
        if !moving.iter().any(|(_, s)| s.op == c.op && s.peer == me) && !asked_again(op, &me) {
            lines.push(Line::Orphan { shard: n, op });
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
        if c.step == "closed" && c.sealed != c.round && activated_or_named(c, op) {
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
    if let Some(g) = grant {
        let source = names
            .shard_number(&g.source)
            .and_then(|n| seen(n).map(|v| (n, v)));
        let held = source.is_some_and(|(_, v)| {
            v.change
                .as_ref()
                .is_some_and(|c| c.source && c.op.is_none_or(|op| op == g.op))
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
/// The shards of an SDK before 0.18 beside others of 0.18 or later: a held
/// target of 0.18 deletes nothing at their request, since they cannot say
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
            "An SDK before 0.18 runs {}, one of 0.18 or later {}: while the map is held, the \
             later ones delete nothing for the older ones, and a repair between them does not \
             end. Finish the deployment of the class, so that every shard runs one version, \
             then run repair again.",
            old.join(", "),
            new.join(", ")
        )
    })
}
/// What to do about a report, in words, for what a line alone does not say
/// (`advice-vectors.txt`): see [`Admin::advice`].
pub(crate) fn advice(names: &Names, report: &Report) -> Vec<String> {
    let mut out: Vec<String> = older(names, report).into_iter().collect();
    let highest = report.highest.unwrap_or(0);
    let count = |v: Option<u64>| v.map_or("an unknown number of".into(), |v| v.to_string());
    let latest = |r: &RangeView| {
        r.latest
            .map_or("no version known".into(), |v| format!("latest version {v}"))
    };
    let held = report.shards.iter().flatten().any(|v| v.held);
    // Whether a repair would take a step now, past the keeper's counters.
    let repairs = repair_plan(names, report)
        .is_ok_and(|p| p.iter().any(|s| !matches!(s, RepairStep::Raise { .. })));
    for (n, v) in report.shards.iter().enumerate() {
        let Some((v, c)) = v.as_ref().and_then(|v| Some((v, v.change.as_ref()?))) else {
            continue;
        };
        if !c.kept {
            continue;
        }
        let what = v.ranges.iter().find(|r| r.lo == c.lo).map_or_else(
            || "rows not counted".into(),
            |r| format!("{} rows, {}", count(r.rows), latest(r)),
        );
        let me = names.shard(n as u64);
        let ends = report
            .lines
            .iter()
            .any(|l| matches!(l, Line::Kept { shard, ends: true, .. } if *shard == n as u64));
        let gone = report.lines.iter().any(
            |l| matches!(l, Line::Lost { op, .. } | Line::Stale { op, .. } if Some(*op) == c.op),
        );
        let next = if gone {
            format!(
                "Its source is past its commit and no shard serves the range with its writes: no \
                 repair ends that. Hold the map (WASMKEEP_SHARD_HOLD={}), export both shards, and \
                 put {me} back to a point after it opened the range (wasmkeep actor restore).",
                names.map(),
            )
        } else if held && repairs {
            "The map is held: run repair.".into()
        } else if held && ends {
            "Its source has to end the change, and no shard moves while the map is held: \
             repair does nothing here. Lift the hold, then run check again."
                .into()
        } else if held {
            "The map is held: run repair.".into()
        } else if ends {
            "Its source ends the change by itself: run check again in a moment.".into()
        } else {
            format!(
                "Hold the map (WASMKEEP_SHARD_HOLD={}), then run repair.",
                names.map()
            )
        };
        out.push(format!(
            "{me} keeps its copy of change {} ({}, {what}): its source, {}, was put back by a \
             restore, and the copy may hold later writes. Nothing deletes it. {next}",
            c.op.unwrap_or(0),
            span(c.lo, c.hi),
            c.peer,
        ));
    }
    // Past its commit, and the shard the map names does not serve: only a
    // restore of that shard ends it. A kept copy's was told above.
    for l in &report.lines {
        let Line::Lost { shard, op, lo, hi } = l else {
            continue;
        };
        let told = report
            .lines
            .iter()
            .any(|k| matches!(k, Line::Kept { op: o, .. } if o == op));
        let Some(to) = report.map.as_ref().and_then(|m| m.lookup(*lo)) else {
            continue;
        };
        if told {
            continue;
        }
        let from = names.shard(*shard);
        let point = if to.target == from {
            "after the range last came back to it"
        } else {
            "after it opened the range"
        };
        out.push(format!(
            "{}: no shard serves it, and no repair ends that. {from} gave it away in change {op} \
             and deletes nothing more of it until a shard serves it. The map names {to}. Hold the \
             map (WASMKEEP_SHARD_HOLD={}), export {from}, and put {to} back to a point {point} \
             (wasmkeep actor restore).",
            span(*lo, *hi),
            names.map(),
            to = to.target,
        ));
    }
    // Not clean, and nothing a repair can do while a change waits for the
    // hold: it ends first. Not one whose target serves the range beside its
    // source, which is told below.
    let mut waits = false;
    if held && !repairs && !report.clean() && out.is_empty() {
        for l in &report.lines {
            let Line::Change { shard, op, step } = l else {
                continue;
            };
            let open = report.shards.iter().flatten().any(|v| {
                v.change
                    .as_ref()
                    .is_some_and(|c| !c.source && c.op == Some(*op) && c.step == "open")
            });
            if !open {
                waits = true;
                out.push(format!(
                    "{} is at `{step}` in change {op}, which has to end first, and no shard moves \
                     while the map is held: repair does nothing here. Lift the hold, then run \
                     check again.",
                    names.shard(*shard),
                ));
            }
        }
    }
    let views = || {
        let shards = report.shards.iter().enumerate();
        shards.filter_map(|(n, v)| Some((n as u64, v.as_ref()?)))
    };
    // A range aside beside a shard that serves all of it: a copy kept, or
    // the range of a source that gave way to its target (#919). Only once
    // the rest is over: `clear_aside` drops nothing from a map that is not
    // clean.
    let clean = report.clean();
    for l in report.lines.iter().filter(|_| clean) {
        let Line::Aside { shard, lo, hi, .. } = l else {
            continue;
        };
        let serving = |v: &ShardView| {
            v.ranges
                .iter()
                .find(|r| {
                    r.state == State::Serving
                        && r.lo <= *lo
                        && r.hi.is_none_or(|h| hi.is_some_and(|x| x <= h))
                })
                .cloned()
        };
        let (Some((n, by)), Some(own)) = (
            views().find_map(|(n, v)| Some((n, serving(v)?))),
            views()
                .find(|(n, _)| n == shard)
                .and_then(|(_, v)| v.ranges.iter().find(|r| r.lo == *lo)),
        ) else {
            continue;
        };
        // Served where the map does not say: half way out, below.
        if report
            .lines
            .iter()
            .any(|l| matches!(l, Line::Unnamed { shard, .. } if *shard == n))
        {
            continue;
        }
        let (me, other) = (names.shard(*shard), names.shard(n));
        out.push(format!(
            "{me} keeps {} rows of {} aside ({}), a range {other} serves ({}). They can hold \
             writes {other} does not have. Export {me} (wasmkeep actor export), compare, and write \
             again through the map each key it holds later. Then, with the map held, \
             Admin::clear_aside({highest}, {shard}, {lo}, AsideHow::Drop {{ rows: {} }}) deletes \
             them.",
            count(own.rows),
            span(*lo, *hi),
            latest(own),
            latest(&by),
            own.rows.unwrap_or(0),
        ));
    }
    // Under the hold no source moves: one that would give way cannot.
    for (n, v) in views() {
        let Some(c) = v.change.as_ref().filter(|c| c.source) else {
            continue;
        };
        let open = views().any(|(_, t)| {
            t.change
                .as_ref()
                .is_some_and(|t| !t.source && t.op == c.op && t.step == "open")
        });
        if held && open && c.step == "cancelling" {
            out.push(format!(
                "{me} cancels change {}, whose range {} opened: both serve it. Lift the hold: at \
                 its next step {me} sets its own rows aside and {} serves alone. Then run check \
                 again.",
                c.op.unwrap_or(0),
                c.peer,
                c.peer,
                me = names.shard(n),
            ));
        }
    }
    for l in &report.lines {
        let Line::Unserved { lo, hi } = l else {
            continue;
        };
        // Every copy of it, set aside: opened once (complete, as of its
        // shard's restore point), or a target's never opened.
        let copies: Vec<(u64, &RangeView)> = report
            .shards
            .iter()
            .enumerate()
            .filter_map(|(n, v)| Some((n as u64, v.as_ref()?)))
            .flat_map(|(n, v)| v.ranges.iter().map(move |r| (n, r)))
            .filter(|(_, r)| {
                r.state == State::Aside
                    && r.hi.is_none_or(|h| *lo < h)
                    && hi.is_none_or(|h| r.lo < h)
            })
            .collect();
        let (full, part): (Vec<_>, Vec<_>) = copies.into_iter().partition(|(_, r)| r.version > 0);
        let ([(a, x)], [(b, y)]) = (&full[..], &part[..]) else {
            continue;
        };
        let (from, to) = (names.shard(*a), names.shard(*b));
        let later = match (x.latest, y.latest) {
            (Some(x), Some(y)) if y > x => {
                format!("The copy of {to} holds later writes than {from} does.")
            }
            (Some(_), Some(_)) => format!(
                "Versions cannot tell whether the copy of {to} holds later writes, since a \
                 restore gives them again: compare the exports."
            ),
            _ => format!(
                "Nothing here tells whether the copy of {to} holds later writes: compare the \
                 exports."
            ),
        };
        out.push(format!(
            "{range}: no shard serves it. {from} holds {} rows of it ({}), complete at the point \
             it was put back to. {to} holds a copy that was never opened: {} rows ({}), not \
             complete. {later} Either put {to} back to a point after it opened the range, if its \
             history has one (wasmkeep actor restore), or serve the range from {from}: \
             1. export both shards (wasmkeep actor export); \
             2. Admin::clear_aside({highest}, {a}, {}, AsideHow::Reopen); \
             3. Admin::clear_aside({highest}, {b}, {}, AsideHow::Drop {{ rows: {} }}), which \
             deletes the copy; \
             4. Admin::repair({highest}), which moves the range to {to}, as the map says; \
             5. once the hold is lifted, write again through the map each key the export of {to} \
             holds later.",
            count(x.rows),
            latest(x),
            count(y.rows),
            latest(y),
            x.lo,
            y.lo,
            y.rows.unwrap_or(0),
            range = span(*lo, *hi),
        ));
    }
    // The steps above, half done: a range reopened beside the copy that was
    // never opened, then alone where the map does not name it.
    for l in &report.lines {
        let Line::Unnamed {
            shard,
            lo,
            hi,
            named,
            ..
        } = l
        else {
            continue;
        };
        let Some((n, Some(to))) = names
            .shard_number(named)
            .and_then(|n| Some((n, report.shards.get(n as usize)?)))
        else {
            continue;
        };
        let from = names.shard(*shard);
        let there: Vec<&RangeView> = to
            .ranges
            .iter()
            .filter(|r| r.hi.is_none_or(|h| *lo < h) && hi.is_none_or(|h| r.lo < h))
            .collect();
        let range = span(*lo, *hi);
        match there[..] {
            [r] if r.state == State::Aside && r.version == 0 => out.push(format!(
                "{range}: {from} serves it, the map names {named}, and {named} still has its copy \
                 that was never opened ({} rows, {}). Do not run repair yet: it would set {from}'s \
                 rows aside again. With {named} exported, next are \
                 Admin::clear_aside({highest}, {n}, {}, AsideHow::Drop {{ rows: {} }}), then \
                 Admin::repair({highest}).",
                count(r.rows),
                latest(r),
                r.lo,
                r.rows.unwrap_or(0),
            )),
            [] if held && !waits => out.push(format!(
                "{range}: {from} serves it, and the map names {named}, which holds nothing of it. \
                 Next is Admin::repair({highest}), which moves the range to {named}."
            )),
            _ => {}
        }
    }
    if held && report.clean() {
        out.push(
            "Clean. Lift the hold, then run check again: a shard put back in the middle of a \
             change can read as in progress until its peer hears from it, and the peer then \
             keeps its copy. If check says so, hold the map and run repair once more."
                .into(),
        );
    }
    out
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
pub(crate) use node_side::{RANGES_ONLY, inspect};
#[cfg(feature = "actor")]
mod node_side {
    use super::super::node::{Db, Env, Store, held_in, int, ranges_in, sql};
    use super::*;

    /// The body of an `inspect` that asks only what the shard serves: no
    /// row is counted (0.18; a shard before it ignores the body, and
    /// counts).
    pub(crate) const RANGES_ONLY: &[u8] = b"ranges";
    /// `inspect`: what `check` reads of a shard, served while the map is
    /// held. Reads only.
    pub(crate) fn inspect<E: Env, S: Store>(
        env: &mut E,
        store: &S,
        body: &[u8],
    ) -> Result<(u16, Vec<u8>), Error> {
        let count = body != RANGES_ONLY;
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
            let size = if count {
                store.size(env as &mut dyn Db, r.lo, r.hi)?
            } else {
                None
            };
            // Not on every reading of a map with a policy: a second scan.
            let latest = if held && count {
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
            kept: c.side == super::super::change::Side::Target
                && c.step == super::super::change::Step::Incoming
                && c.copy.kept,
        });
        let view = ShardView {
            held,
            version,
            seen,
            ended,
            ranges: views,
            change,
            marks: true,
        };
        Ok((200, view.encode()))
    }
}
