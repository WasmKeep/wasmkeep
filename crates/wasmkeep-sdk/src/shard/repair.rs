//! `repair` after a restore (ADR 0049, section 9): the record's one rule.
//! The directory decides who serves, rows travel only by the protocol, and
//! nothing is deleted outside it. A pure plan from what `check` read
//! (`plan`), and the shard's and the keeper's handlers of its steps.
use super::restore::{ChangeView, Line, Report, ShardView};
use super::*;

/// How a repair takes over a change the keeper does not hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Adopt {
    /// Before its seal and with its target not activated: cancelled by the
    /// protocol, the source serving. A copy the target has not opened is
    /// set aside first (#830), so the cancel's drop deletes nothing there.
    Cancel,
    /// The map names its target (or it is past its commit): it goes on from
    /// its commit, at the map's version.
    Commit,
    /// Its target activated under another history, or it never had its
    /// grant: the change row is forgotten and the source's range serves
    /// again, so that the next round sees two copies or one.
    Forget,
    /// [`Adopt::Forget`], the map not naming the source for the range:
    /// the range is set aside in the same step, never served again.
    ForgetAside,
}
/// One step of a repair, in the order [`plan`] gives them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RepairStep {
    /// The keeper's counters raised past every `op` a shard has seen and
    /// every shard number the bucket holds, so that a keeper put back
    /// never issues one twice.
    Raise { op: u64, shard: u64 },
    /// The keeper's grant whose source has no change: ended.
    Abandon { op: u64 },
    /// A target's change, `open` with no source: ended (its range is
    /// served and stays so).
    EndTarget { shard: u64, op: u64 },
    /// A source's change the keeper does not hold (`op` 0: one still
    /// asking for its grant), taken over by the repair so that it ends
    /// under the hold, as `how` says.
    Adopt {
        shard: u64,
        op: u64,
        how: Adopt,
        version: u64,
    },
    /// A range set aside: refused, kept, never deleted by the module.
    /// `op`: the orphan target change that held it `incoming`, ended with
    /// it (0: none).
    Aside {
        shard: u64,
        lo: u64,
        hi: Option<u64>,
        op: u64,
    },
    /// An `incoming` range sealed by its last page, which the map names
    /// this shard for and no other shard serves: opened, and its orphan
    /// change `op` ended.
    Open {
        shard: u64,
        lo: u64,
        hi: Option<u64>,
        op: u64,
        version: u64,
    },
    /// A range a shard serves that the map gives to another, with nothing
    /// of it on that shard: moved there by the protocol (a change without
    /// the directory's step).
    Move {
        shard: u64,
        lo: u64,
        hi: Option<u64>,
    },
}
impl std::fmt::Display for RepairStep {
    /// The step as `repair-vectors` writes it.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let span = |lo: &u64, hi: &Option<u64>| {
            format!("{lo:x}-{}", hi.map_or("max".into(), |h| format!("{h:x}")))
        };
        match self {
            Self::Raise { op, shard } => write!(f, "raise op={op} shard={shard}"),
            Self::Abandon { op } => write!(f, "abandon {op}"),
            Self::EndTarget { shard, op } => write!(f, "end-target {shard} {op}"),
            Self::Adopt {
                shard,
                op,
                how,
                version,
            } => match how {
                Adopt::Commit => write!(f, "adopt {shard} {op} committed {version}"),
                Adopt::Cancel => write!(f, "adopt {shard} {op} cancel"),
                Adopt::Forget => write!(f, "adopt {shard} {op} forget"),
                Adopt::ForgetAside => write!(f, "adopt {shard} {op} forget-aside"),
            },
            Self::Aside { shard, lo, hi, op } => {
                write!(f, "aside {shard} {}", span(lo, hi))?;
                if *op > 0 {
                    write!(f, " end {op}")?;
                }
                Ok(())
            }
            Self::Open {
                shard,
                lo,
                hi,
                op,
                version,
            } => write!(f, "open {shard} {} end {op} v{version}", span(lo, hi)),
            Self::Move { shard, lo, hi } => write!(f, "move {shard} {}", span(lo, hi)),
        }
    }
}

fn overlaps(a: (u64, Option<u64>), b: (u64, Option<u64>)) -> bool {
    a.1.is_none_or(|h| b.0 < h) && b.1.is_none_or(|h| a.0 < h)
}

/// The first line saying that `check` did not see the whole map, if any: a
/// copy such a report does not show may still exist.
pub(crate) fn incomplete(report: &Report) -> Option<&Line> {
    report.lines.iter().find(|l| {
        matches!(
            l,
            Line::NoNumber | Line::NoMap | Line::NoKeeper | Line::Silent(_) | Line::Beyond(_)
        )
    })
}

/// The plan of a repair (ADR 0049, section 9) from a complete report of
/// `check` with every shard held: a pure function, specified by
/// `repair-vectors.txt`. Refused when the report is incomplete or a shard
/// is not held. Empty when there is nothing the rule can do (the report
/// may still be unclean: what is left is the operator's).
pub fn plan(names: &Names, report: &Report) -> Result<Vec<RepairStep>, Error> {
    if let Some(l) = incomplete(report) {
        return Err(Error::Refused(format!(
            "check is not complete ({l}): repair needs every shard, the keeper and the map"
        )));
    }
    if let Some(n) = report.lines.iter().find_map(|l| match l {
        Line::NotHeld(n) => Some(*n),
        _ => None,
    }) {
        return Err(Error::Refused(format!(
            "shard {n} is not held: repair runs only while the hold names the map"
        )));
    }
    // A range lost or stale (#786) is the operator's: no rule brings its
    // writes back, and finishing its change would hide it.
    if let Some(l) = report
        .lines
        .iter()
        .find(|l| matches!(l, Line::Lost { .. } | Line::Stale { .. }))
    {
        return Err(Error::Refused(format!(
            "{l}: the range's writes are on no shard that serves it; restore its shards first (the target to after it opened the range, or the source to before its cleaning), then check again"
        )));
    }
    let (Some(highest), Some(map), Some(keeper)) = (report.highest, &report.map, &report.keeper)
    else {
        return Err(Error::Refused("check is not complete".into()));
    };
    let views: Vec<&ShardView> = report.shards.iter().flatten().collect();
    if views.len() as u64 != highest.saturating_add(1) {
        return Err(Error::Refused("check is not complete".into()));
    }
    let mut steps = Vec::new();
    // The keeper's counters, past what any shard or the keeper knows.
    let mut op = keeper
        .last_ended
        .max(keeper.changes.iter().map(|g| g.op).max().unwrap_or(0));
    if let Some(g) = &keeper.current {
        op = op.max(g.op);
    }
    for v in &views {
        op = op.max(v.seen).max(v.ended);
        if let Some(c) = &v.change {
            op = op.max(c.op.unwrap_or(0));
        }
    }
    steps.push(RepairStep::Raise {
        op,
        shard: highest.saturating_add(1),
    });
    for l in &report.lines {
        if let Line::Grant { op, .. } = l {
            steps.push(RepairStep::Abandon { op: *op });
        }
    }
    // A change still asking for its grant (no `op` yet), which the keeper
    // does not hold: forgotten, as a refusal would (nothing of it happened).
    for (n, v) in views.iter().enumerate() {
        let asking = v
            .change
            .as_ref()
            .is_some_and(|c| c.source && c.step == "asked" && c.op.is_none());
        let grant = keeper
            .current
            .as_ref()
            .filter(|g| g.source == names.shard(n as u64));
        // A grant whose target was already activated, under the history the
        // target came back from: the source would copy again onto it.
        let activated = grant.is_some_and(|g| {
            let span = v.change.as_ref().map_or((0, None), |c| (c.lo, c.hi));
            names.shard_number(&g.target).is_some_and(|t| {
                views.get(t as usize).is_some_and(|tv| {
                    tv.change
                        .as_ref()
                        .is_some_and(|tc| !tc.source && tc.op == Some(g.op) && tc.step == "open")
                        || tv
                            .ranges
                            .iter()
                            .any(|r| r.state == State::Serving && overlaps((r.lo, r.hi), span))
                })
            })
        });
        // The grant's target holding a copy of the grant's op (#835): the
        // source, put back to before it learnt the op, would find that copy
        // ahead of it once the hold is lifted, and the guard would empty it.
        // The copy is set aside, its change ended, and the ask forgotten.
        let copy = grant.and_then(|g| {
            let t = names.shard_number(&g.target)?;
            let tc = views.get(t as usize)?.change.as_ref()?;
            (!tc.source && tc.op == Some(g.op) && tc.step == "incoming").then_some((t, tc, g.op))
        });
        if asking && let Some((t, tc, op)) = copy {
            steps.push(RepairStep::Aside {
                shard: t,
                lo: tc.lo,
                hi: tc.hi,
                op,
            });
        }
        if asking && (grant.is_none() || activated || copy.is_some()) {
            steps.push(RepairStep::Adopt {
                shard: n as u64,
                op: 0,
                how: Adopt::Forget,
                version: map.version,
            });
        }
    }
    // A shard whose change holds part of `span`: nothing is set aside
    // there until that change has ended (a change the repair took over
    // ends under the hold, and the next round plans again).
    let moving = |n: u64, span: (u64, Option<u64>)| {
        views[n as usize]
            .change
            .as_ref()
            .is_some_and(|c| overlaps((c.lo, c.hi), span))
    };
    // Every entry of the map over `span` names `shard`.
    let all_named = |span: (u64, Option<u64>), shard: &str| {
        map.entries
            .iter()
            .filter(|e| overlaps((e.lo, e.hi), span))
            .all(|e| e.target == shard)
    };
    for l in &report.lines {
        if let Line::Orphan { shard, op } = l {
            let open = views[*shard as usize]
                .change
                .as_ref()
                .is_some_and(|c| !c.source && c.step == "open");
            if open {
                steps.push(RepairStep::EndTarget {
                    shard: *shard,
                    op: *op,
                });
            }
        }
    }
    // Every source's change with an `op`: the keeper may not hold it
    // (`ungranted`), it may be behind its target (`behind`, a reopening
    // would make two servers), its target may be activated.
    for (n, v) in views.iter().enumerate() {
        let Some(c) = v.change.as_ref().filter(|c| c.source) else {
            continue;
        };
        let Some(op) = c.op else { continue };
        let n = n as u64;
        let ungranted = report.lines.contains(&Line::Ungranted { shard: n, op });
        let behind = report.lines.contains(&Line::Behind { shard: n, op });
        // What the target holds of it: a change of this op (`knows`), one
        // it opened or ended (`opened`), the range served (`serves`) or
        // any row over it (`holds`, which refuses a copy).
        let tv = names
            .shard_number(&c.peer)
            .and_then(|t| views.get(t as usize));
        let span = (c.lo, c.hi);
        let tc = tv.and_then(|tv| {
            tv.change
                .as_ref()
                .filter(|tc| !tc.source && tc.op == Some(op))
        });
        let ended = tv.is_some_and(|tv| tv.ended >= op);
        let knows = tc.is_some();
        let serves = tv.is_some_and(|tv| {
            tv.ranges
                .iter()
                .any(|r| r.state == State::Serving && overlaps((r.lo, r.hi), span))
        });
        let holds = tv.is_some_and(|tv| tv.ranges.iter().any(|r| overlaps((r.lo, r.hi), span)));
        // Ended there is a watermark (a drop sets it too): it shows the
        // target opened this op only while it serves the range.
        let opened = tc.is_some_and(|tc| tc.step == "open") || (ended && serves);
        let named = all_named((c.lo, c.hi), &c.peer);
        let sealed = |tc: &ChangeView| tc.sealed != 0 && tc.sealed == c.round;
        let opens = ended || tc.is_some_and(|tc| tc.step == "open" || sealed(tc));
        // Set aside only when the map names this shard for none of the
        // range (#686): a range it names in part serves again, and the
        // next round sets aside, on each shard, only what the map gives
        // the other.
        let me = names.shard(n);
        let named_here = map
            .entries
            .iter()
            .any(|e| overlaps((e.lo, e.hi), (c.lo, c.hi)) && e.target == me);
        let astray = map
            .entries
            .iter()
            .any(|e| overlaps((e.lo, e.hi), (c.lo, c.hi)) && e.target != me && e.target != c.peer);
        let forget = if named_here {
            Adopt::Forget
        } else {
            Adopt::ForgetAside
        };
        // The target holds a copy of this op it has not opened (#835).
        let copy = tc.is_some_and(|tc| tc.step == "incoming");
        let how = match c.step.as_str() {
            // Past its commit and cleaning, a source asks its target until it
            // opens. One that holds nothing of the change never will (put
            // back, the range served by another shard, or it were lost): the
            // rows left go aside.
            "cleaning" | "finishing" if (ungranted || !named) && !opens => Some(Adopt::ForgetAside),
            // Past its commit, but the keeper or the map put back: it ends
            // under the hold, its target holding the range.
            "committed" | "cleaning" | "finishing" if ungranted || !named => Some(Adopt::Commit),
            "cancelling" if ungranted => Some(Adopt::Cancel),
            // Fenced, its target's copy of a later round (#835): the source
            // was put back past a reopening, and the copy holds rows of the
            // round it lost. Taken on from its commit, the target would
            // refuse its `open` as not sealed and the guard would empty the
            // copy: cancelled instead, the copy set aside first (below).
            "closed" | "sealed" if copy && tc.is_some_and(|tc| tc.round > c.round) => {
                Some(Adopt::Cancel)
            }
            // Fenced, its target activated or named by the map: on from its
            // commit (the target keeps the newest copy; a map put back then
            // has it moved back by the protocol).
            // Only onto a target that opened this op, or one the map names
            // that knows it or holds nothing of the range (one serving it
            // under another history refuses the copy: forgotten instead).
            "closed" | "sealed" if opened || (named && !ended && (knows || !holds)) => {
                Some(Adopt::Commit)
            }
            "closed" | "sealed" if serves => Some(forget),
            // Ungranted, or behind its target (`check`'s `behind`): cancelled
            // by the protocol, under the hold, the target's copy set aside
            // first (below). So is one whose range the map gives to a third
            // shard: it was put back since, and refuses the commit.
            "closed" | "sealed" if ungranted || behind || astray => Some(Adopt::Cancel),
            "copying" if opened || serves => Some(forget),
            // Ungranted, or its target holding a copy (#835): a source put
            // back inside its copy, the keeper still granting, would find
            // that copy ahead of it once the hold is lifted, and the guard
            // would empty it. Cancelled under the hold, the copy set aside
            // first (below). One whose target holds nothing is left alone.
            "copying" if ungranted || copy => Some(Adopt::Cancel),
            _ => None,
        };
        // A closed range that serves again, beside another shard that serves
        // it: at most one may. Not here if the map names this shard for none
        // of it; else the others' parts that it names here go aside first.
        // Not while one of them is in a change: the next round plans again.
        let closed = matches!(c.step.as_str(), "closed" | "sealed");
        let again = closed && matches!(how, Some(Adopt::Forget | Adopt::Cancel));
        let beside: Vec<_> = views
            .iter()
            .zip(0..)
            .filter(|(_, other)| again && *other != n)
            .flat_map(|(v, other)| {
                let serving = v.ranges.iter().filter(|r| r.state == State::Serving);
                serving.filter_map(move |r| Some((other, meet((r.lo, r.hi), span)?)))
            })
            .collect();
        let how = if beside.is_empty() || named_here {
            how
        } else {
            Some(Adopt::ForgetAside)
        };
        let here = map.entries.iter().filter(|e| e.target == me);
        let first: Vec<_> = here
            .flat_map(|e| {
                let part = |(other, r): &(u64, _)| Some((*other, meet((e.lo, e.hi), *r)?));
                beside.iter().filter_map(part)
            })
            .collect();
        if first.iter().any(|(other, part)| moving(*other, *part)) {
            continue;
        }
        for (other, (lo, hi)) in first {
            push_aside(&mut steps, other, lo, hi);
        }
        // A cancel drops the target's copy, which may hold rows newer than
        // what the source serves (#830): a source put back, even inside its
        // round, sent them from the history the restore took back, and no
        // line of `check` tells that apart from a keeper put back. A copy
        // it has not opened is set aside first, its change ended with it:
        // kept, reported, the operator's (the source's drop then finds the
        // op ended there and deletes nothing). One cancelling already sent
        // its target nothing past what it holds.
        if matches!(how, Some(Adopt::Cancel | Adopt::ForgetAside))
            && c.step != "cancelling"
            && let (Some(t), Some(tc)) = (names.shard_number(&c.peer), tc)
            && tc.step == "incoming"
        {
            steps.push(RepairStep::Aside {
                shard: t,
                lo: tc.lo,
                hi: tc.hi,
                op,
            });
        }
        if let Some(how) = how {
            steps.push(RepairStep::Adopt {
                shard: n,
                op,
                how,
                version: map.version,
            });
        }
    }
    // Incoming ranges no change brings: opened when sealed and the map
    // names their shard for all of them (any other shard serving some of
    // them is set aside first); otherwise kept aside.
    for l in &report.lines {
        let Line::Incoming {
            shard,
            lo,
            hi,
            sealed,
            ..
        } = l
        else {
            continue;
        };
        let span = (*lo, *hi);
        let me = names.shard(*shard);
        let row: Option<&ChangeView> = views[*shard as usize]
            .change
            .as_ref()
            .filter(|c| !c.source && c.lo == *lo && c.hi == *hi);
        let op = row.and_then(|c| c.op).unwrap_or(0);
        let others: Vec<(u64, u64, Option<u64>)> = views
            .iter()
            .enumerate()
            .filter(|(n, _)| *n as u64 != *shard)
            .flat_map(|(n, v)| {
                v.ranges
                    .iter()
                    .filter(|r| r.state == State::Serving)
                    .filter_map(move |r| meet((r.lo, r.hi), span).map(|(a, b)| (n as u64, a, b)))
            })
            .collect();
        // Nothing opens while another shard holds part of the range in a
        // change: it may reopen or serve it. Not one with no source, which
        // ends no more by itself: two such copies would wait for each other.
        let orphan = |n: u64| {
            let mut lines = report.lines.iter();
            lines.any(|l| matches!(l, Line::Orphan { shard, .. } if *shard == n))
        };
        if others.iter().any(|(n, a, b)| moving(*n, (*a, *b)))
            || (0..views.len() as u64).any(|n| n != *shard && !orphan(n) && moving(n, span))
        {
            continue;
        }
        if *sealed > 0 && op > 0 && all_named(span, &me) {
            for (n, v) in views.iter().enumerate() {
                if n as u64 == *shard {
                    continue;
                }
                for r in v.ranges.iter().filter(|r| r.state == State::Serving) {
                    if let Some((a, b)) = meet((r.lo, r.hi), span) {
                        push_aside(&mut steps, n as u64, a, b);
                    }
                }
            }
            steps.push(RepairStep::Open {
                shard: *shard,
                lo: *lo,
                hi: *hi,
                op,
                version: map.version,
            });
        } else {
            steps.push(RepairStep::Aside {
                shard: *shard,
                lo: *lo,
                hi: *hi,
                op,
            });
        }
    }
    // Served by two: every shard the map does not name is set aside.
    for l in &report.lines {
        let Line::Two { lo, hi, shards } = l else {
            continue;
        };
        for n in shards {
            for e in map.entries.iter().filter(|e| e.target != names.shard(*n)) {
                if let Some((a, b)) = meet((e.lo, e.hi), (*lo, *hi))
                    && !moving(*n, (a, b))
                {
                    push_aside(&mut steps, *n, a, b);
                }
            }
        }
    }
    // Served by one shard the map does not name: moved to the shard it
    // names when that shard holds nothing of the range; set aside when it
    // holds some (no rule can bring rows onto it); left for later while
    // that shard is in a change.
    for (n, v) in views.iter().enumerate() {
        for r in v.ranges.iter().filter(|r| r.state == State::Serving) {
            for e in map
                .entries
                .iter()
                .filter(|e| e.target != names.shard(n as u64))
            {
                let Some((lo, hi)) = meet((e.lo, e.hi), (r.lo, r.hi)) else {
                    continue;
                };
                let aside = steps.iter().any(|s| {
                    matches!(s, RepairStep::Aside { shard, lo: a, hi: b, .. }
                        if *shard == n as u64 && overlaps((*a, *b), (lo, hi)))
                });
                // A range two shards serve is the rule above's.
                let two = report.lines.iter().any(
                    |l| matches!(l, Line::Two { lo: a, hi: b, .. } if overlaps((*a, *b), (lo, hi))),
                );
                if aside || two || moving(n as u64, (lo, hi)) {
                    continue;
                }
                let Some(t) = names.shard_number(&e.target) else {
                    continue;
                };
                let Some(tv) = views.get(t as usize) else {
                    continue;
                };
                // Fenced, and deleting nothing yet, a source brings the
                // same range there: what it holds came after what an
                // unnamed shard was put back to (#943).
                let brought = views.iter().any(|v| {
                    v.change.as_ref().is_some_and(|c| {
                        let whole = matches!(&*c.step, "closed" | "sealed" | "committed");
                        c.source && whole && c.peer == e.target && overlaps((c.lo, c.hi), (lo, hi))
                    })
                });
                if brought || tv.ranges.iter().any(|x| overlaps((x.lo, x.hi), (lo, hi))) {
                    push_aside(&mut steps, n as u64, lo, hi);
                } else if tv.change.is_none() && v.change.is_none() {
                    steps.push(RepairStep::Move {
                        shard: n as u64,
                        lo,
                        hi,
                    });
                }
            }
        }
    }
    Ok(steps)
}
/// The part two ranges share, if any.
fn meet(a: (u64, Option<u64>), b: (u64, Option<u64>)) -> Option<(u64, Option<u64>)> {
    if !overlaps(a, b) {
        return None;
    }
    let hi = match (a.1, b.1) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (x, y) => x.or(y),
    };
    Some((a.0.max(b.0), hi))
}
fn push_aside(steps: &mut Vec<RepairStep>, shard: u64, lo: u64, hi: Option<u64>) {
    let step = RepairStep::Aside {
        shard,
        lo,
        hi,
        op: 0,
    };
    if !steps.contains(&step) {
        steps.push(step);
    }
}

/// The body of a shard's `repair` call for a step, and what the shard reads
/// from it. `None` for a step that is the keeper's.
pub(crate) fn encode_step(step: &RepairStep) -> Option<Vec<u8>> {
    let mut w = Writer::default();
    let hi = |w: &mut Writer, h: Option<u64>| {
        w.u64(u64::from(h.is_some())).u64(h.unwrap_or(0));
    };
    match step {
        RepairStep::Raise { .. } | RepairStep::Abandon { .. } => return None,
        RepairStep::Aside { lo, hi: h, op, .. } => {
            w.u64(0).u64(*lo);
            hi(&mut w, *h);
            w.u64(*op);
        }
        RepairStep::Open {
            lo,
            hi: h,
            op,
            version,
            ..
        } => {
            w.u64(1).u64(*lo);
            hi(&mut w, *h);
            w.u64(*op).u64(*version);
        }
        RepairStep::EndTarget { op, .. } => {
            w.u64(2).u64(*op);
        }
        RepairStep::Move { lo, hi: h, .. } => {
            w.u64(3).u64(*lo);
            hi(&mut w, *h);
        }
        RepairStep::Adopt {
            op, how, version, ..
        } => {
            let how = match how {
                Adopt::Cancel => 0,
                Adopt::Commit => 1,
                Adopt::Forget => 2,
                Adopt::ForgetAside => 3,
            };
            w.u64(4).u64(*op).u64(how).u64(*version);
        }
    }
    Some(w.finish())
}
/// The shard a step is sent to.
pub(crate) fn step_shard(step: &RepairStep) -> Option<u64> {
    match step {
        RepairStep::Raise { .. } | RepairStep::Abandon { .. } => None,
        RepairStep::Aside { shard, .. }
        | RepairStep::Open { shard, .. }
        | RepairStep::EndTarget { shard, .. }
        | RepairStep::Move { shard, .. }
        | RepairStep::Adopt { shard, .. } => Some(*shard),
    }
}
/// What a shard reads from a `repair` call (the shard number is its own).
pub(crate) fn decode_step(body: &[u8], shard: u64) -> Result<RepairStep, Error> {
    let mut r = Reader::new(body);
    let n = |r: &mut Reader<'_>| r.u64().ok_or_else(invalid);
    let hi = |r: &mut Reader<'_>, lo: u64| match (r.u64(), r.u64()) {
        (Some(0), Some(0)) => Ok(None),
        (Some(1), Some(h)) if h > lo => Ok(Some(h)),
        _ => Err(invalid()),
    };
    let step = match n(&mut r)? {
        0 => {
            let lo = n(&mut r)?;
            let hi = hi(&mut r, lo)?;
            RepairStep::Aside {
                shard,
                lo,
                hi,
                op: n(&mut r)?,
            }
        }
        1 => {
            let lo = n(&mut r)?;
            let hi = hi(&mut r, lo)?;
            RepairStep::Open {
                shard,
                lo,
                hi,
                op: n(&mut r)?,
                version: n(&mut r)?,
            }
        }
        2 => RepairStep::EndTarget {
            shard,
            op: n(&mut r)?,
        },
        3 => {
            let lo = n(&mut r)?;
            let hi = hi(&mut r, lo)?;
            RepairStep::Move { shard, lo, hi }
        }
        4 => RepairStep::Adopt {
            shard,
            op: n(&mut r)?,
            how: match n(&mut r)? {
                0 => Adopt::Cancel,
                1 => Adopt::Commit,
                2 => Adopt::Forget,
                3 => Adopt::ForgetAside,
                _ => return Err(invalid()),
            },
            version: n(&mut r)?,
        },
        _ => return Err(invalid()),
    };
    super::change::end(&r);
    Ok(step)
}

#[cfg(feature = "actor")]
pub(crate) use node_side::serve;
#[cfg(feature = "actor")]
mod node_side {
    use super::super::change::{
        self, ChangeRow, Kind, Side, Step as Phase, cancel_now, delete_row, load, save, set_ended,
    };
    use super::super::node::{
        Db, Env, coalesce, corrupt, flush, held_in, i, int, opt_pt, pt, ranges_in, sql, transaction,
    };
    use super::*;
    use crate::Value;

    fn reply(status: u16, s: &str) -> Result<(u16, Vec<u8>), Error> {
        Ok((status, format!("{s}\n").into_bytes()))
    }
    /// Answers once the bucket holds what the step wrote.
    fn flushed(env: &mut impl Env, s: &str) -> Result<(u16, Vec<u8>), Error> {
        if flush(env)? {
            reply(200, s)
        } else {
            reply(503, "not durable: still uploading")
        }
    }
    /// Makes `[lo, hi)` a row of its own, cut out of the row that holds it
    /// in one of `states`: the pieces before and after keep that row's
    /// state, version and mark. Returns the row it was cut from.
    fn isolate(
        db: &mut dyn Db,
        lo: u64,
        hi: Option<u64>,
        states: &[State],
    ) -> Result<Option<Range>, Error> {
        let (ranges, _) = ranges_in(db)?;
        let Some(r) = ranges.into_iter().find(|r| {
            states.contains(&r.state)
                && r.lo <= lo
                && match (hi, r.hi) {
                    (_, None) => true,
                    (None, Some(_)) => false,
                    (Some(a), Some(b)) => a <= b,
                }
        }) else {
            return Ok(None);
        };
        if r.lo == lo && r.hi == hi {
            return Ok(Some(r));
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
                "INSERT INTO wasmkeep_shard_ranges (lo, hi, state, version, held) VALUES (?1, ?2, ?3, ?4, ?5)",
                &[
                    pt(a),
                    opt_pt(b),
                    Value::Text(r.state.as_str().into()),
                    i(r.version),
                    i(u64::from(r.held)),
                ],
            )
            .map_err(sql)?;
        }
        Ok(Some(r))
    }
    fn overlaps_row(row: &ChangeRow, lo: u64, hi: Option<u64>) -> bool {
        overlaps((row.lo, row.hi), (lo, hi))
    }

    /// A step of a repair at this shard, served only while the hold names
    /// its map. Each answers once the bucket holds what it wrote.
    pub(crate) fn serve<E: Env>(env: &mut E, body: &[u8]) -> Result<(u16, Vec<u8>), Error> {
        if !held_in(env) {
            return reply(409, "refused: repair runs only while the map is held");
        }
        let me = env.me();
        let shard = match Role::parse(&me.name)? {
            Role::Shard { number, .. } => number,
            Role::Keeper { .. } => return Err(invalid()),
        };
        let step = decode_step(body, shard)?;
        let row = load(env)?;
        let now = env.now_ms();
        match step {
            RepairStep::Aside { lo, hi, op, .. } => {
                let ends = op > 0
                    && row.as_ref().is_some_and(|c| {
                        c.side == Side::Target && c.op == Some(op) && c.lo == lo && c.hi == hi
                    });
                if !ends && row.as_ref().is_some_and(|c| overlaps_row(c, lo, hi)) {
                    return reply(409, "busy: a change holds that range");
                }
                let done = transaction(env, false, |db| {
                    let states = [State::Serving, State::Incoming, State::Aside];
                    if isolate(db, lo, hi, &states)?.is_none() {
                        return Err(Error::Refused("no such range here".into()));
                    }
                    db.exec(
                        "UPDATE wasmkeep_shard_ranges SET state = 'aside', held = 0 WHERE lo = ?1",
                        &[pt(lo)],
                    )
                    .map_err(sql)?;
                    if ends {
                        delete_row(db)?;
                        set_ended(db, op)?;
                    }
                    Ok(())
                });
                match done {
                    Ok(()) => flushed(env, "aside"),
                    Err(Error::Refused(m)) => reply(409, &format!("refused: {m}")),
                    Err(e) => Err(e),
                }
            }
            RepairStep::Open {
                lo,
                hi,
                op,
                version,
                ..
            } => {
                let ok = row.as_ref().is_some_and(|c| {
                    c.side == Side::Target
                        && c.op == Some(op)
                        && c.step == Phase::Incoming
                        && c.sealed > 0
                        && c.lo == lo
                        && c.hi == hi
                });
                if !ok {
                    return reply(409, "refused: no sealed incoming change of that op");
                }
                transaction(env, false, |db| {
                    let n = db
                        .exec(
                            "UPDATE wasmkeep_shard_ranges SET state = 'serving', held = 0, version = ?1 WHERE lo = ?2 AND hi IS ?3 AND state = 'incoming'",
                            &[i(version), pt(lo), opt_pt(hi)],
                        )
                        .map_err(sql)?;
                    if n != 1 {
                        return Err(corrupt());
                    }
                    db.exec(
                        "UPDATE wasmkeep_shard_meta SET version = max(version, ?1) WHERE id = 1",
                        &[i(version)],
                    )
                    .map_err(sql)?;
                    coalesce(db)?;
                    delete_row(db)?;
                    set_ended(db, op)
                })?;
                // Its rows' expiry is this shard's alarm from now on.
                if env.alarm().is_none_or(|t| t > now) {
                    env.set_alarm(Some(now));
                }
                flushed(env, "open")
            }
            RepairStep::EndTarget { op, .. } => {
                let ok = row.as_ref().is_some_and(|c| {
                    c.side == Side::Target && c.op == Some(op) && c.step == Phase::Open
                });
                if !ok {
                    return reply(409, "refused: no open target change of that op");
                }
                transaction(env, false, |db| {
                    delete_row(db)?;
                    set_ended(db, op)
                })?;
                flushed(env, "ended")
            }
            RepairStep::Move { lo, hi, .. } => {
                if let Some(c) = &row {
                    return reply(
                        409,
                        &format!("busy: a change is in progress (step {})", c.step.as_str()),
                    );
                }
                let (ranges, _) = ranges_in(env)?;
                let served = ranges.iter().any(|r| {
                    r.state == State::Serving
                        && !r.held
                        && r.lo <= lo
                        && match (hi, r.hi) {
                            (_, None) => true,
                            (None, Some(_)) => false,
                            (Some(a), Some(b)) => a <= b,
                        }
                });
                if !served {
                    return reply(409, "refused: this shard does not serve that range");
                }
                let mut c = ChangeRow::new(Side::Source, Phase::Asked, lo, hi, now);
                env.exec(
                    "UPDATE wasmkeep_shard_meta SET asks = max(asks + 1, ?1) WHERE id = 1",
                    &[i(now)],
                )
                .map_err(sql)?;
                let asks = env
                    .query("SELECT asks FROM wasmkeep_shard_meta WHERE id = 1", &[])
                    .map_err(sql)?;
                c.request = int(asks.first().and_then(|r| r.first()))
                    .ok_or_else(corrupt)?
                    .to_be_bytes()
                    .to_vec();
                c.kind = Some(Kind::Move);
                save(env, &c)?;
                if !flush(env)? {
                    env.set_alarm(Some(now + 50));
                    return reply(503, "not durable: still uploading");
                }
                env.set_alarm(Some(now));
                let mut w = Writer::default();
                w.bytes(&c.request);
                Ok((200, w.finish()))
            }
            RepairStep::Adopt {
                op,
                how: how @ (Adopt::Forget | Adopt::ForgetAside),
                ..
            } => {
                let ok = row.as_ref().is_some_and(|c| {
                    c.side == Side::Source
                        && c.op == (op > 0).then_some(op)
                        && (matches!(
                            c.step,
                            Phase::Asked | Phase::Copying | Phase::Closed | Phase::Sealed
                        ) || how == Adopt::ForgetAside
                            && matches!(c.step, Phase::Cleaning | Phase::Finishing))
                });
                let Some(c) = row.filter(|_| ok) else {
                    return reply(409, "refused: no such change to forget here");
                };
                transaction(env, false, |db| {
                    if how == Adopt::ForgetAside {
                        // The map does not name this shard for it: never
                        // served again, kept.
                        let n = db
                            .exec(
                                "UPDATE wasmkeep_shard_ranges SET state = 'aside', held = 0 WHERE lo = ?1 AND hi IS ?2 AND state IN ('serving', 'closed')",
                                &[pt(c.lo), opt_pt(c.hi)],
                            )
                            .map_err(sql)?;
                        if n != 1 {
                            return Err(corrupt());
                        }
                    } else {
                        // Its range serves again, as before the change; the
                        // next round sees what the other shards hold of it.
                        db.exec(
                            "UPDATE wasmkeep_shard_ranges SET state = 'serving', held = 0 WHERE lo = ?1 AND state = 'closed'",
                            &[pt(c.lo)],
                        )
                        .map_err(sql)?;
                    }
                    db.exec("DELETE FROM wasmkeep_shard_delta", &[])
                        .map_err(sql)?;
                    delete_row(db)?;
                    if op > 0 {
                        set_ended(db, op)?;
                    }
                    coalesce(db)?;
                    change::outcome(db, &c.request, c.op, "refused: forgotten by a repair", now)
                })?;
                flushed(env, "forgotten")
            }
            RepairStep::Adopt {
                op, how, version, ..
            } => {
                let Some(mut c) = row.filter(|c| c.side == Side::Source && c.op == Some(op)) else {
                    return reply(409, "refused: no change of that op here");
                };
                let after = matches!(
                    c.step,
                    Phase::Committed | Phase::Cleaning | Phase::Finishing | Phase::Cancelling
                );
                match how {
                    _ if after => {}
                    Adopt::Commit if matches!(c.step, Phase::Closed | Phase::Sealed) => {
                        // Fenced, the map names the target: on from the
                        // commit (an open the target refuses as not sealed
                        // sends the copy again, the guard).
                        c.step = Phase::Committed;
                        c.version = Some(version);
                        // Past the seal from now on: a copy sent again
                        // (the guard) never reopens the range.
                        c.sealed = c.round;
                    }
                    Adopt::Cancel => cancel_now(env, &mut c, now, "repair")?,
                    _ => return reply(409, "refused: that change cannot be taken over so"),
                }
                c.kind = Some(Kind::Move);
                c.retry_at = 0;
                c.backoff = 0;
                save(env, &c)?;
                env.set_alarm(Some(now));
                flushed(env, "adopted")
            }
            RepairStep::Raise { .. } | RepairStep::Abandon { .. } => Err(invalid()),
        }
    }
}

/// What a repair's loop reaches: `check`, a step's call, and a wait.
pub(crate) trait RepairIo {
    fn report(&mut self) -> Result<Report, Error>;
    fn apply(&mut self, step: &RepairStep) -> Result<(), Error>;
    /// Waits a little; `false` once the repair's time is out.
    fn wait(&mut self) -> bool;
    /// The plan of a report: [`plan`] (a test replaces it).
    fn plan(&mut self, names: &Names, report: &Report) -> Result<Vec<RepairStep>, Error> {
        plan(names, report)
    }
}
/// Whether a change the repair started or took over is still running: a
/// source's change of the kind `move`.
fn repairing(report: &Report) -> bool {
    report.shards.iter().flatten().any(|v| {
        v.change
            .as_ref()
            .is_some_and(|c| c.source && c.kind == "move")
    })
}
/// The repair's loop (ADR 0049, section 9): `check`, the plan, its steps
/// (one move at a time, waited for), then `check` again, until the report
/// is clean with nothing to end (#835) or a plan repeats (what is left is
/// the operator's). Returns the last report; [`Error::NotBuilt`] when its
/// time ran out while a move was running.
pub(crate) fn run(names: &Names, io: &mut impl RepairIo) -> Result<Report, Error> {
    let mut last: Option<Vec<RepairStep>> = None;
    loop {
        let report = io.report()?;
        if repairing(&report) {
            if !io.wait() {
                return Err(Error::NotBuilt(
                    match super::restore::older(names, &report) {
                        Some(why) => format!("repair is moving a range, and cannot end: {why}"),
                        None => "repair is moving a range; run repair again".into(),
                    },
                ));
            }
            continue;
        }
        // A clean report may still hold a change the hold must end (#835:
        // a source put back inside its copy, the keeper still granting,
        // its target holding a copy the guard would empty once the hold is
        // lifted). Its plan runs when it has a step past the counters. A
        // refused plan (a shard not held) leaves it as it is; any other
        // error is raised (#850).
        let steps = if report.clean() {
            match io.plan(names, &report) {
                Ok(s) if s.iter().any(|s| !matches!(s, RepairStep::Raise { .. })) => s,
                Ok(_) | Err(Error::Refused(_)) => return Ok(report),
                Err(e) => return Err(e),
            }
        } else {
            io.plan(names, &report)?
        };
        if last.as_ref() == Some(&steps) {
            return Ok(report);
        }
        let busy = report.keeper.as_ref().is_some_and(|k| k.current.is_some())
            && !steps
                .iter()
                .any(|s| matches!(s, RepairStep::Abandon { .. }));
        for step in &steps {
            if let RepairStep::Move { .. } = step {
                if busy {
                    continue;
                }
                io.apply(step)?;
                break;
            }
            io.apply(step)?;
        }
        last = Some(steps);
    }
}
