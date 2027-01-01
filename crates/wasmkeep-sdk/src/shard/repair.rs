//! `repair` after a restore (ADR 0049, section 9): the record's one rule.
//! The directory decides who serves, rows travel only by the protocol, and
//! nothing is deleted outside it. A pure plan from what `check` read
//! (`plan`), and the shard's and the keeper's handlers of its steps.
use super::node::{Note, Open};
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
    /// `read`: what this repair read, which confirms the keeper.
    Raise {
        op: u64,
        shard: u64,
        read: Option<Read>,
    },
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
            Self::Raise { op, shard, .. } => write!(f, "raise op={op} shard={shard}"),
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
    // The change that a shard is in, by either of its two: the map's note stays
    // for that one alone.
    let runs = views.iter().zip(0..).filter_map(|(v, n)| {
        let c = v.change.as_ref()?;
        let (me, peer) = (names.shard(n), c.peer.clone());
        let (source, target) = if c.source { (me, peer) } else { (peer, me) };
        Some(Open {
            op: c.op?,
            lo: c.lo,
            hi: c.hi,
            source,
            target,
        })
    });
    let runs = runs.max_by_key(|o| o.op);
    // One that the map holds and that its source still drives, with every row behind its
    // fence: a keeper that was put back takes it for its own again. Else it would grant
    // others beside it, and the end of one of those ends this one too.
    let driven = |o: &Open| {
        let source = names.shard_number(&o.source)?;
        let v = views.get(usize::try_from(source).ok()?)?;
        let c = v
            .change
            .as_ref()
            .filter(|c| c.source && c.op == Some(o.op))?;
        let mut over = map
            .entries
            .iter()
            .filter(|e| overlaps((e.lo, e.hi), (o.lo, o.hi)));
        let fenced = matches!(&*c.step, "closed" | "sealed" | "committed");
        (fenced && over.all(|e| e.target == o.target)).then(|| {
            // Whose it is in that life: put back, the source is in it no more.
            v.incarnation.clone().unwrap_or_default()
        })
    };
    let takes = runs.as_ref().and_then(driven);
    // A highest number that is too low does not show, unless the map names a
    // shard above it. Its note does: both shards of that change must be read.
    if let Note::Open(o) = &keeper.note {
        let unread = |s: &String| names.shard_number(s).is_none_or(|s| s > highest);
        if [&o.source, &o.target].into_iter().any(unread) {
            return Err(Error::Refused(format!(
                "the map's change {} is between {} and {}: read them too",
                o.op, o.source, o.target
            )));
        }
    }
    steps.push(RepairStep::Raise {
        op,
        shard: highest.saturating_add(1),
        read: Some(Read {
            map: map.version,
            directory: keeper.directory.clone(),
            keeper: keeper.incarnation.clone(),
            runs,
            takes,
        }),
    });
    // The shards that were put back wait for this first.
    // And it speaks for this map only once no shard serves what the map
    // gives another: those that were not put back serve under a later one.
    if keeper.unconfirmed {
        let mut first = Vec::new();
        for (v, n) in views.iter().zip(0..) {
            let me = names.shard(n);
            let others = map.entries.iter().filter(|e| e.target != me);
            let serving = v.ranges.iter().filter(|r| r.state == State::Serving);
            let parts: Vec<_> = serving
                .flat_map(|r| {
                    let part = |e: &directory::Entry| meet((e.lo, e.hi), (r.lo, r.hi));
                    others.clone().filter_map(part)
                })
                .collect();
            if parts.is_empty() {
                continue;
            }
            for (lo, hi) in parts {
                let in_change = v
                    .change
                    .as_ref()
                    .filter(|c| overlaps((c.lo, c.hi), (lo, hi)));
                match in_change {
                    None => push_aside(&mut first, n, lo, hi),
                    Some(c) if c.source => first.push(RepairStep::Adopt {
                        shard: n,
                        op: c.op.unwrap_or(0),
                        how: match c.op {
                            None => Adopt::Forget,
                            // An SDK before 0.19 forgets no change that late.
                            Some(_) if !v.marks && c.step == "cancelling" => Adopt::Cancel,
                            Some(_) => Adopt::ForgetAside,
                        },
                        version: map.version,
                    }),
                    Some(c) => first.push(RepairStep::EndTarget {
                        shard: n,
                        op: c.op.unwrap_or(0),
                    }),
                }
            }
        }
        first.dedup();
        if first.is_empty() {
            first = ends(names, report)?;
        }
        return Ok(if first.is_empty() { steps } else { first });
    }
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
        // The ask is forgotten, then the copy set aside, its change ended.
        let copy = grant.and_then(|g| {
            let t = names.shard_number(&g.target)?;
            let tc = views.get(t as usize)?.change.as_ref()?;
            (!tc.source && tc.op == Some(g.op) && tc.step == "incoming").then_some((t, tc, g.op))
        });
        if asking && (grant.is_none() || activated || copy.is_some()) {
            steps.push(RepairStep::Adopt {
                shard: n as u64,
                op: 0,
                how: Adopt::Forget,
                version: map.version,
            });
        }
        if asking && let Some((t, tc, op)) = copy {
            steps.push(RepairStep::Aside {
                shard: t,
                lo: tc.lo,
                hi: tc.hi,
                op,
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
        // One that the keeper has taken over from a repair is the repair's to end still.
        let taken = |g: &super::Granted| g.op == op && g.state == super::keeper::TAKEN;
        let ungranted = report.lines.contains(&Line::Ungranted { shard: n, op })
            || keeper.current.as_ref().is_some_and(taken);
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
        // Nothing but rows that it keeps aside, from before the change. They keep the
        // copy out until the operator has cleared them (`blocked`), and the source stays
        // behind its fence until then: its rows may be the only good ones. One before
        // 0.19 is cancelled: it would take its target's refusal for an end. So is one
        // whose keeper is before 0.20: put back, it does not know the change, and the
        // next that it grants would end this one.
        let blocked = v.marks
            && keeper.sdk > 0
            && holds
            && tv.is_some_and(|tv| {
                let mut over = tv.ranges.iter().filter(|r| overlaps((r.lo, r.hi), span));
                over.all(|r| r.state == State::Aside)
            });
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
        let to_target = map
            .entries
            .iter()
            .any(|e| overlaps((e.lo, e.hi), (c.lo, c.hi)) && e.target == c.peer);
        let forget = if named_here {
            Adopt::Forget
        } else {
            Adopt::ForgetAside
        };
        // The target holds a copy of this op it has not opened (#835).
        let copy = tc.is_some_and(|tc| tc.step == "incoming");
        let dead = super::restore::never_opens(c, op, names, &report.shards);
        let awaited = views.iter().any(|v| {
            let waits = |c: &ChangeView| c.source && c.peer == me;
            v.change.as_ref().is_some_and(waits)
        });
        // Its cancel goes on once the target has dropped its copy, and one that has opened
        // refuses. The map gives the range to this source: the target's rows go aside, and
        // that ends the change there.
        if keeps_open(names, report, n, map)
            && let Some(t) = names.shard_number(&c.peer)
        {
            let (lo, hi) = span;
            steps.push(RepairStep::Aside {
                shard: t,
                lo,
                hi,
                op,
            });
            continue;
        }
        let how = match c.step.as_str() {
            // The directory was put back, and the map gives the range to this source
            // again. Its target takes no copy, so it would not hear that; and it need not
            // wait for those rows. A shard before 0.20 cancels no change that late.
            "closed" | "sealed" | "committed"
                if blocked && !ended && v.sdk > 0 && all_named(span, &me) =>
            {
                Some(Adopt::Cancel)
            }
            // Taken on by a repair before, and waiting for the rows aside: there is no
            // step for it, and the operator has one.
            "closed" | "sealed" | "committed" if blocked && named && !ended && c.kind == "move" => {
                None
            }
            // Past its commit and cleaning, a source asks its target until it
            // opens. One that holds nothing of the change never will (put
            // back, the range served by another shard, or it were lost): the
            // rows left go aside. An SDK before 0.19 refuses that, and goes on
            // asking as it always did.
            "cleaning" | "finishing" if v.marks && (ungranted || !named) && !opens => {
                Some(Adopt::ForgetAside)
            }
            // At its commit, with every row still, and the map gives none of the range
            // to it or to its target, which holds no copy that it could open. Taken on,
            // it would send the copy again, to a shard that never opens it: rows moved
            // after the keeper is confirmed, which the list then shows a second time, on
            // another shard. They go aside here, where the list had them.
            "committed" if v.marks && !named_here && !to_target && !opens => {
                Some(Adopt::ForgetAside)
            }
            // Past its commit, but the keeper or the map put back: it ends
            // under the hold, its target holding the range. Or its target
            // keeps the copy, and empties it for no source: this one opens
            // it, or sets its own rows aside.
            "committed" | "cleaning" | "finishing" if ungranted || !named => Some(Adopt::Commit),
            // Granted, it goes on by itself, but not while the map is held:
            // taken over if another shard's change waits for this one's end.
            "cancelling" if ungranted || awaited => Some(Adopt::Cancel),
            // Its target has ended the change, and holds nothing of it: it
            // never opens the range. Served here again if the map says so.
            "closed" | "sealed" if dead && named_here => Some(Adopt::Cancel),
            "closed" | "sealed" if dead => Some(Adopt::ForgetAside),
            "committed" if dead => Some(Adopt::Commit),
            // Fenced, its target's copy of a later round (#835): the source
            // was put back past a reopening, and the copy holds rows of the
            // round it lost. Taken on from its commit, the target would
            // refuse its `open` as not sealed and the guard would empty the
            // copy: ended instead, the copy kept aside (below).
            "closed" | "sealed" if copy && tc.is_some_and(|tc| tc.round > c.round) => {
                Some(Adopt::Cancel)
            }
            // Fenced, its target activated or named by the map: on from its
            // commit (the target keeps the newest copy; a map put back then
            // has it moved back by the protocol).
            // Only onto a target that opened this op, or one the map names
            // that knows it or holds nothing of the range but rows aside (one
            // serving it under another history refuses the copy: forgotten instead).
            "closed" | "sealed" if opened || (named && !ended && (knows || !holds || blocked)) => {
                Some(Adopt::Commit)
            }
            "closed" | "sealed" if serves => Some(forget),
            // Ungranted, or behind its target (`check`'s `behind`): cancelled
            // by the protocol, under the hold, or, with a copy at its target,
            // forgotten (below). So is one whose range the map gives to a third
            // shard: it was put back since, and refuses the commit.
            "closed" | "sealed" if ungranted || behind || astray => Some(Adopt::Cancel),
            // Its target has ended the change and keeps rows aside: a repair was
            // cut off between the two. Left so, one before 0.19 would commit
            // once the hold is lifted, take "ended" for opened, and delete the
            // only rows that anybody serves.
            "closed" | "sealed" if ended && !knows => Some(if named_here {
                Adopt::Cancel
            } else {
                Adopt::ForgetAside
            }),
            "copying" if opened || serves => Some(forget),
            // Ungranted, or its target holding a copy (#835): a source put
            // back inside its copy, the keeper still granting, would find
            // that copy ahead of it once the hold is lifted, and the guard
            // would empty it. Forgotten under the hold, the copy set aside
            // (below). One whose target holds nothing is left alone.
            // One whose target has ended the change copies to nobody: a
            // repair was cut off between the two.
            "copying" if ungranted || copy || (ended && !knows) => Some(Adopt::Cancel),
            _ => None,
        };
        // A copy at the target: forgotten here, never cancelled (below).
        let past = matches!(c.step.as_str(), "cancelling" | "cleaning" | "finishing");
        let parted = how == Some(Adopt::Cancel) && copy && !past;
        // A range that serves again after a reopening is held until the bucket has
        // it. A shard before 0.18.6 that forgets its change there never releases it,
        // if its store is the app's own. So that one is cancelled, after its target's
        // copy is aside: it still copies, so nothing is committed if a repair stops
        // between the two.
        let held = |r: &RangeView| r.held && overlaps((r.lo, r.hi), span);
        let held = parted && forget == Adopt::Forget && v.ranges.iter().any(held);
        let how = if parted && !held { Some(forget) } else { how };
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
        // Taken on to its commit, a change has its target open the range,
        // where a shard put back into a change of its own can serve it still.
        // One that only asked, forgotten above, is no longer in a change:
        // what it serves there goes aside in this plan.
        let asked = |n: u64| {
            let ask =
                |s: &RepairStep| matches!(s, RepairStep::Adopt { shard, op: 0, .. } if *shard == n);
            steps.iter().any(ask)
        };
        let mut old = Vec::new();
        for (v, other) in views.iter().zip(0..) {
            let target = names.shard(other) == c.peer;
            if how != Some(Adopt::Commit) || other == n || target {
                continue;
            }
            // Only what the map gives another shard: it can be the target.
            for e in map
                .entries
                .iter()
                .filter(|e| e.target != names.shard(other))
            {
                let serving = v.ranges.iter().filter(|r| r.state == State::Serving);
                let parts = serving.filter_map(|r| meet((r.lo, r.hi), span));
                old.extend(parts.filter_map(|r| Some((other, meet((e.lo, e.hi), r)?))));
            }
        }
        // One in a change that began has to leave it first, by a step of
        // this plan or by itself: the next plan sees which.
        let busy = |other: u64, part| !asked(other) && moving(other, part);
        if old.iter().any(|(other, part)| busy(*other, *part)) {
            continue;
        }
        for (other, (lo, hi)) in old {
            push_aside(&mut steps, other, lo, hi);
        }
        if first.iter().any(|(other, part)| moving(*other, *part)) {
            continue;
        }
        for (other, (lo, hi)) in first {
            push_aside(&mut steps, other, lo, hi);
        }
        // The source first, with `forget`: it asks the target nothing, so the copy
        // stays, which may hold rows newer than what the source serves (#830; no
        // line of `check` tells a source put back from a keeper put back). A cancel
        // would drop it. Then the copy goes aside, its change ended with it: kept,
        // reported, the operator's. The next round ends the grant that nobody is in.
        // The target first, and a repair cut off between the two, a source of an SDK
        // before 0.19 took "ended" for opened, and deleted its rows. One cancelling
        // already sent its target nothing past what it holds.
        let mut own = how.map(|how| RepairStep::Adopt {
            shard: n,
            op,
            how,
            version: map.version,
        });
        if !held {
            steps.extend(own.take());
        }
        if (parted || how == Some(Adopt::ForgetAside) && !past)
            && let (Some(t), Some(tc)) = (names.shard_number(&c.peer), tc.filter(|_| copy))
        {
            steps.push(RepairStep::Aside {
                shard: t,
                lo: tc.lo,
                hi: tc.hi,
                op,
            });
        }
        steps.extend(own);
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
/// The changes that are left over while the keeper is not confirmed, ended at their
/// source, and then their target's copy set aside. This only takes away, and deletes
/// nothing: no cancel, whose `drop` deletes the copy. Not one past its commit, nor one
/// whose target the map names or has opened the range: that is for the confirmed keeper,
/// or the shard that has to serve would lose it.
fn ends(names: &Names, report: &Report) -> Result<Vec<RepairStep>, Error> {
    let mut sure = report.clone();
    if let Some(k) = &mut sure.keeper {
        k.unconfirmed = false;
    }
    let view = |n: u64| report.shards.get(n as usize).and_then(Option::as_ref);
    let entries = report.map.iter().flat_map(|m| &m.entries);
    // The changes that stay: their target's copy stays too.
    let mut stay = Vec::new();
    let mut out = Vec::new();
    for step in plan(names, &sure)? {
        match step {
            RepairStep::Adopt {
                shard,
                op,
                how,
                version,
            } => {
                let Some((v, c)) = view(shard).and_then(|v| Some((v, v.change.as_ref()?))) else {
                    continue;
                };
                let span = (c.lo, c.hi);
                let over = |e: &&directory::Entry| overlaps((e.lo, e.hi), span);
                let named = |who: &str| entries.clone().filter(over).any(|e| e.target == who);
                let early = matches!(&*c.step, "asked" | "copying" | "closed" | "sealed");
                let peer = names.shard_number(&c.peer).and_then(view);
                let opened = peer
                    .and_then(|t| t.change.as_ref())
                    .is_some_and(|t| !t.source && t.op == c.op && t.step == "open");
                let how = match how {
                    Adopt::Cancel if named(&names.shard(shard)) => Adopt::Forget,
                    Adopt::Cancel => Adopt::ForgetAside,
                    how => how,
                };
                // An SDK before 0.20 asks the keeper before it leaves a range that is
                // closed, or serves it at once: later, then.
                let waits = |r: &RangeView| {
                    (r.state == State::Closed || r.held) && overlaps((r.lo, r.hi), span)
                };
                let asks = matches!(how, Adopt::Forget) && v.sdk == 0 && v.ranges.iter().any(waits);
                if !early || opened || asks || named(&c.peer) || matches!(how, Adopt::Commit) {
                    stay.push(op);
                } else {
                    out.push(RepairStep::Adopt {
                        shard,
                        op,
                        how,
                        version,
                    });
                }
            }
            RepairStep::Aside { op, .. } if op > 0 && stay.contains(&op) => {}
            RepairStep::Aside { .. } => out.push(step),
            _ => {}
        }
    }
    Ok(out)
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

/// What a repair read, as it confirms the keeper: the map's version, and the
/// change that some shard is in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Read {
    pub map: u64,
    /// The incarnation of the directory that gave it.
    pub directory: Option<String>,
    /// The incarnation of the keeper that answered.
    pub keeper: Option<String>,
    pub runs: Option<Open>,
    /// Its source's life, if the keeper is to take that change for its own (0.20).
    pub takes: Option<String>,
}
/// The body of the keeper's `raise`: written by [`Raise::encode`] alone, for
/// the host's repair and the model's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Raise {
    pub op: u64,
    pub shard: u64,
    /// `None`: from a repair of before the confirmation.
    pub read: Option<Read>,
}
impl Raise {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut w = Writer::default();
        w.u64(self.op).u64(self.shard);
        if let Some(read) = &self.read {
            w.u64(read.map).u64(u64::from(read.runs.is_some()));
            if let Some(o) = &read.runs {
                o.put(&mut w);
            }
            w.bytes(read.directory.as_deref().unwrap_or_default().as_bytes());
            w.bytes(read.keeper.as_deref().unwrap_or_default().as_bytes());
            // Not read by a keeper of 0.19, which does the rest.
            if let Some(life) = &read.takes {
                w.bytes(life.as_bytes());
            }
        }
        w.finish()
    }
    pub(crate) fn decode(body: &[u8]) -> Option<Self> {
        let mut r = Reader::new(body);
        let (op, shard) = (r.u64()?, r.u64()?);
        if r.is_empty() {
            return Some(Self {
                op,
                shard,
                read: None,
            });
        }
        let map = r.u64()?;
        let runs = match r.u64()? {
            0 => None,
            _ => Some(Open::get(&mut r)?),
        };
        let directory = String::from_utf8(r.bytes()?.to_vec()).ok()?;
        let directory = Some(directory).filter(|d| !d.is_empty());
        let keeper = String::from_utf8(r.bytes()?.to_vec()).ok()?;
        let keeper = Some(keeper).filter(|d| !d.is_empty());
        let takes = r.bytes().and_then(|b| String::from_utf8(b.to_vec()).ok());
        Some(Self {
            op,
            shard,
            read: Some(Read {
                map,
                directory,
                keeper,
                runs,
                takes,
            }),
        })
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
#[cfg(test)]
pub(crate) fn decode_step(body: &[u8], shard: u64) -> Result<RepairStep, Error> {
    decode_step_of(body, shard).map(|s| s.0)
}
/// The call's body: the step, then the incarnation that the plan has read.
pub(crate) fn encode_step_of(step: &RepairStep, of: Option<&str>) -> Option<Vec<u8>> {
    let mut body = encode_step(step)?;
    if let Some(of) = of {
        let mut w = Writer::default();
        w.bytes(of.as_bytes());
        body.extend(w.finish());
    }
    Some(body)
}
/// Said of a step or a call for another incarnation than this one.
pub(crate) const PUT_BACK: &str = "this shard was put back since it was read";
fn decode_step_of(body: &[u8], shard: u64) -> Result<(RepairStep, Option<String>), Error> {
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
    let of = r.bytes().and_then(|b| String::from_utf8(b.to_vec()).ok());
    super::change::end(&r);
    Ok((step, of))
}

pub(crate) use node_side::serve;
mod node_side {
    use super::super::change::{
        self, ChangeRow, Kind, Side, Step as Phase, cancel_closed, delete_row, load, save,
        set_ended,
    };
    use super::super::node::{
        Db, Env, coalesce, corrupt, flush, held_in, i, int, opt_pt, pt, ranges_in, sql, transaction,
    };
    use super::super::serve::{Says, To, ask, ask_for_repair, lay};
    use super::*;
    use crate::Value;

    const NO_KEEPER: &str = "the keeper does not say whom the map names";
    fn reply(status: u16, s: &str) -> Result<(u16, Vec<u8>), Error> {
        Ok((status, format!("{s}\n").into_bytes()))
    }
    /// Whether the change `op` that a step ends was made since the repair read the map, at
    /// version `read`: the next plan takes it on.
    fn made_since(says: &Says, op: u64, read: u64) -> bool {
        matches!(says, Says::Pending { change, mine: false, .. } if change.0 == op && change.1 != read)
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
        let (step, of) = decode_step_of(body, shard)?;
        if of.is_some() && of != env.incarnation() {
            return reply(409, &format!("refused: {PUT_BACK}"));
        }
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
                // The step names a change that the plan read here. Gone since, the
                // report was of an earlier moment (its shards are not read at once):
                // the change may have ended with this shard serving the range, alone.
                // Then nothing that serves goes aside, and the next plan reads again.
                let gone = op > 0 && !ends;
                let done = transaction(env, false, |db| {
                    let all = [State::Serving, State::Incoming, State::Aside];
                    let states = if gone { &all[1..] } else { &all[..] };
                    if isolate(db, lo, hi, states)?.is_none() {
                        if gone {
                            return Err(Error::Refused(format!(
                                "the change {op} is not here any more: what it left is not \
                                 set aside"
                            )));
                        }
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
                // The plan's map is an answer given before: asked again.
                let word = match ask(env, lo, hi)? {
                    Says::Mine(word) => word,
                    Says::Unknown | Says::Pending { .. } => return reply(503, NO_KEEPER),
                    Says::Part(_) | Says::Others(_) => {
                        return reply(409, "refused: the map does not name this shard for it");
                    }
                };
                let version = version.max(word.version);
                transaction(env, false, |db| {
                    let to = To::Served {
                        by: &word,
                        held: false,
                    };
                    lay(db, lo, hi, to, version)?;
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
                version,
                ..
            } => {
                let ok = row.as_ref().is_some_and(|c| {
                    c.side == Side::Source
                        && c.op == (op > 0).then_some(op)
                        && (matches!(
                            c.step,
                            Phase::Asked | Phase::Copying | Phase::Closed | Phase::Sealed
                        ) || how == Adopt::ForgetAside
                            && matches!(
                                c.step,
                                Phase::Committed
                                    | Phase::Cleaning
                                    | Phase::Finishing
                                    | Phase::Cancelling
                            ))
                });
                let Some(c) = row.filter(|_| ok) else {
                    return reply(409, "refused: no such change to forget here");
                };
                // Its range, closed, serves again, as before the change: what
                // the map gives this shard of it, asked now.
                let (ranges, _) = ranges_in(env)?;
                // So does one that serves again after a reopening, and is held.
                let closed = |r: &Range| r.lo == c.lo && (r.state == State::Closed || r.held);
                let says = match how {
                    Adopt::Forget if ranges.iter().any(closed) => {
                        Some(ask_for_repair(env, (c.lo, c.hi), c.op)?)
                    }
                    _ => None,
                };
                let unsure = |(s, unconfirmed): &(Says, bool)| {
                    matches!(s, Says::Unknown) && !unconfirmed || made_since(s, op, version)
                };
                if says.as_ref().is_some_and(unsure) {
                    return reply(503, NO_KEEPER);
                }
                let says = says.map(|s| s.0);
                // Nobody can say yet, before the keeper is confirmed: the range is closed,
                // and waits for the map's word as after a restore.
                let waits = matches!(says, Some(Says::Unknown | Says::Pending { .. }));
                transaction(env, false, |db| {
                    match &says {
                        // The map does not name this shard for it: never
                        // served again, kept. Cleaned, an empty range says
                        // what it had.
                        None if how == Adopt::ForgetAside => {
                            lay(db, c.lo, c.hi, To::Aside, 0)?;
                        }
                        Some(Says::Mine(by)) => {
                            lay(db, c.lo, c.hi, To::Served { by, held: false }, 0)?;
                        }
                        Some(Says::Part(s) | Says::Others(s)) => {
                            lay(db, c.lo, c.hi, To::Shared(s), 0)?;
                        }
                        _ if waits => lay(db, c.lo, c.hi, To::Closed, 0)?,
                        _ => {}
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
                if waits && env.alarm().is_none_or(|t| t > now) {
                    env.set_alarm(Some(now));
                }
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
                    // It has deleted nothing yet. On the map's word alone, asked now; a
                    // commit made again since the map was put back is shut out first.
                    Adopt::Cancel if c.step == Phase::Committed => {
                        match ask_for_repair(env, (c.lo, c.hi), c.op)?.0 {
                            Says::Mine(_) => cancel_closed(env, &mut c, now, "repair")?,
                            Says::Unknown | Says::Pending { .. } => return reply(503, NO_KEEPER),
                            // Another's: it goes on as it was.
                            Says::Part(_) | Says::Others(_) => return flushed(env, "adopted"),
                        }
                    }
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
                    // Its commit can be on its way still. Shut out before the target
                    // drops its copy: made after that, nobody would serve the range.
                    Adopt::Cancel => {
                        let fenced = matches!(c.step, Phase::Closed | Phase::Sealed);
                        if fenced && c.kind != Some(Kind::Move) {
                            let (says, unconfirmed) = ask_for_repair(env, (c.lo, c.hi), c.op)?;
                            let silent = matches!(says, Says::Unknown) && !unconfirmed;
                            if silent || made_since(&says, op, version) {
                                return reply(503, NO_KEEPER);
                            }
                        }
                        cancel_closed(env, &mut c, now, "repair")?;
                    }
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
    /// `of`: the incarnation of the step's shard that the plan has read.
    fn apply(&mut self, step: &RepairStep, of: Option<&str>) -> Result<(), Error>;
    /// The keeper keeps what the operator accepted.
    fn accept(&mut self, _: &[newer::Newer]) -> Result<(), Error> {
        Ok(())
    }
    /// The rows that the map leaves behind, as the shards say now: for the moment of
    /// what is known of a range, or of now.
    fn newer(
        &mut self,
        _: &Report,
        _: Option<&[RepairStep]>,
        _known: &[newer::Newer],
    ) -> Result<Vec<newer::Newer>, Error> {
        Ok(Vec::new())
    }
    /// What the first of two shards has in a range that the second lacks or has
    /// otherwise, now. `None`: they cannot say.
    fn between(
        &mut self,
        _: &Report,
        _shards: (u64, u64),
        _range: (u64, Option<u64>),
    ) -> Result<Option<newer::Newer>, Error> {
        Ok(None)
    }
    /// Waits a little; `false` once the repair's time is out.
    fn wait(&mut self) -> bool;
    /// Whether there is time for one more step.
    fn time(&mut self) -> bool {
        true
    }
    /// The plan of a report: [`plan`] (a test replaces it).
    fn plan(&mut self, names: &Names, report: &Report) -> Result<Vec<RepairStep>, Error> {
        plan(names, report)
    }
}
/// Whether shard `n` cancels a change whose target has opened the range and serves it,
/// though the map gives all of it to `n`. Or keeps it aside, and is of an SDK before
/// 0.20: that one refuses the cancel for good, since it does not say that it serves none
/// of it.
fn keeps_open(names: &Names, report: &Report, n: u64, map: &Map) -> bool {
    let view = |n: u64| report.shards.get(n as usize).and_then(Option::as_ref);
    let change = view(n).and_then(|v| v.change.as_ref());
    let Some(c) = change.filter(|c| c.source && c.step == "cancelling") else {
        return false;
    };
    let target = names.shard_number(&c.peer).and_then(view);
    let (me, span) = (names.shard(n), (c.lo, c.hi));
    let mut over = map.entries.iter().filter(|e| overlaps((e.lo, e.hi), span));
    over.all(|e| e.target == me)
        && target.is_some_and(|t| {
            let row = t.change.as_ref();
            let open = |t: &ChangeView| !t.source && t.op == c.op && t.step == "open";
            let refuses = |r: &RangeView| {
                let aside = r.state == State::Aside && t.sdk == 0;
                (r.state == State::Serving || aside) && overlaps((r.lo, r.hi), span)
            };
            row.is_some_and(open) && t.ranges.iter().any(refuses)
        })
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
/// Whether the keeper grants a change that this plan does not end: it starts
/// no move then.
fn busy(report: &Report, steps: &[RepairStep]) -> bool {
    let granted = report.keeper.as_ref().is_some_and(|k| k.current.is_some());
    let ended = |s: &RepairStep| matches!(s, RepairStep::Abandon { .. });
    granted && !steps.iter().any(ended)
}
/// Whether a repair would do more now than raise the keeper's counters, which it
/// does in any case.
pub(crate) fn acts(report: &Report, steps: &[RepairStep]) -> bool {
    let busy = busy(report, steps);
    steps.iter().any(|s| match s {
        // It confirms a keeper that was put back.
        // Or has it take a change over that it does not know.
        RepairStep::Raise { read, .. } => {
            let foreign = |l: &Line| matches!(l, Line::Ungranted { .. });
            let takes = read.as_ref().is_some_and(|r| r.takes.is_some());
            takes && report.lines.iter().any(foreign)
                || report.keeper.as_ref().is_some_and(|k| k.unconfirmed)
                || report.lines.iter().any(|l| matches!(l, Line::Noted { .. }))
        }
        RepairStep::Move { .. } => !busy,
        _ => true,
    })
}
/// How a call's part of a repair ends.
pub(crate) enum End {
    Done(Box<Report>),
    /// Its time is out: `after` for the next call, which goes on; and what it waits
    /// for, in words.
    Again {
        after: Vec<u8>,
        waits: String,
    },
}
/// A restored target has not resolved the map's word yet. Its old rows may
/// go aside and block the source, which the final report must show.
fn waiting_target(names: &Names, report: &Report) -> bool {
    report.lines.iter().any(|line| {
        let Line::Waits { shard, lo, hi } = line else {
            return false;
        };
        let target = names.shard(*shard);
        report.shards.iter().flatten().any(|view| {
            view.change.as_ref().is_some_and(|change| {
                change.source
                    && change.peer == target
                    && matches!(change.step.as_str(), "closed" | "sealed" | "committed")
                    && overlaps((*lo, *hi), (change.lo, change.hi))
            })
        })
    })
}

const WAITING_TARGET: &str =
    "a restored target is waiting for the map: keep the map held, and run repair again";

/// Names a plan that was applied: the same again changes nothing more.
fn mark(steps: &[RepairStep]) -> [u8; MARK] {
    mark_of(&format!("{steps:?}"))
}
/// Names a step, for the incarnation that it was planned for.
fn mark_step(step: &RepairStep, of: Option<&str>) -> [u8; MARK] {
    mark_of(&format!("{step:?} for {of:?}"))
}
const MARK: usize = 16;
fn mark_of(text: &str) -> [u8; MARK] {
    let lane = |basis: u64| {
        let step = |h: u64, b: u8| (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
        text.bytes().fold(basis, step).to_be_bytes()
    };
    let mut out = [0; MARK];
    out[..8].copy_from_slice(&lane(0xcbf2_9ce4_8422_2325));
    out[8..].copy_from_slice(&lane(0x9e37_79b9_7f4a_7c15));
    out
}
/// What one call tells the next: the plan applied last, if any, and the steps of a
/// plan that it had no time to finish.
#[derive(Default)]
struct Told {
    last: Option<[u8; MARK]>,
    done: Vec<[u8; MARK]>,
}
impl Told {
    fn encode(&self) -> Vec<u8> {
        let last = self.last.unwrap_or_default();
        std::iter::once(&last)
            .chain(&self.done)
            .flatten()
            .copied()
            .collect()
    }
    fn decode(after: &[u8]) -> Self {
        let mut all = after.as_chunks::<MARK>().0.iter().copied();
        Self {
            last: all.next().filter(|m| *m != [0; MARK]),
            done: all.collect(),
        }
    }
}
/// [`run_on`] in one call.
#[cfg(test)]
pub(crate) fn run(
    names: &Names,
    io: &mut impl RepairIo,
    accepted: &[newer::Newer],
) -> Result<Report, Error> {
    match run_on(names, io, accepted, &[])? {
        End::Done(report) => Ok(*report),
        End::Again { waits, .. } => Err(Error::NotBuilt(waits)),
    }
}
/// The repair's loop (ADR 0049, section 9): `check`, the plan, its steps
/// (one move at a time, waited for), then `check` again, until the report
/// is clean with nothing to end (#835) or a plan repeats (what is left is
/// the operator's). Returns the last report; or [`End::Again`] when its time ran
/// out, and the next call goes on with `after`. It names the plan that was applied
/// last, or the steps of one that is not finished: without it each call could take the
/// same first steps for ever. No step starts once the time is out.
///
/// Before its first step, before each later plan and at its end it asks which rows
/// the map leaves behind: what `accepted` does not speak of ends it.
pub(crate) fn run_on(
    names: &Names,
    io: &mut impl RepairIo,
    accepted: &[newer::Newer],
    after: &[u8],
) -> Result<End, Error> {
    // The one way out: however the loop ends, clean or not, held or not, what the
    // map leaves behind is told. The loop answers nobody but this.
    let mut report = match rounds(names, io, accepted, after)? {
        End::Done(report) => report,
        again @ End::Again { .. } => return Ok(again),
    };
    // Held, that ends the repair. Not held, clients write, and by the time that a list is
    // accepted it is another one: then it is information, and lines say it.
    let held = !report.lines.iter().any(|l| matches!(l, Line::NotHeld(_)));
    let mut compared = true;
    if held {
        told(names, io, (&report, &[]), accepted)?;
    } else if let Ok((list, _)) = unseen(io, (&report, &[]), accepted) {
        report
            .lines
            .extend(list.iter().filter_map(newer::Newer::line));
    } else {
        // A map in full run may not answer in time: its shard uploads first. The report
        // is no worse for it.
        compared = false;
    }
    // Nor does an empty list pass for one that says that nothing is newer.
    let not = newer::lines_not_compared(names, &report, compared);
    report.lines.extend(not);
    Ok(End::Done(report))
}
/// The steps that can bring rows to the shard that the map names. Not before the keeper
/// is confirmed: nothing is planned for what comes after that.
fn brings<'a>(report: &Report, steps: &'a [RepairStep]) -> Option<&'a [RepairStep]> {
    let confirmed = !report.keeper.as_ref().is_some_and(|k| k.unconfirmed);
    confirmed.then_some(steps)
}
/// Ends a repair with those of a list that nobody has accepted yet, if any; else the
/// list.
fn told(
    names: &Names,
    io: &mut impl RepairIo,
    (report, steps): (&Report, &[RepairStep]),
    accepted: &[newer::Newer],
) -> Result<Vec<newer::Newer>, Error> {
    let (new, list) = unseen(io, (report, steps), accepted)?;
    if new.is_empty() {
        return Ok(list);
    }
    let first = super::advice::before_a_repair(names, report);
    let said: Vec<_> = first
        .into_iter()
        .chain(newer::not_compared(names, report))
        .collect();
    let said = (!said.is_empty()).then(|| said.join(" "));
    Err(Error::Newer(new, said))
}
/// The rows that the map leaves behind and that nobody has accepted, as they are now;
/// and the whole list.
fn unseen(
    io: &mut impl RepairIo,
    (report, steps): (&Report, &[RepairStep]),
    accepted: &[newer::Newer],
) -> Result<(Vec<newer::Newer>, Vec<newer::Newer>), Error> {
    let before = report.keeper.as_ref().map_or(&[][..], |k| &k.accepted);
    let known = [accepted, before].concat();
    let steps = brings(report, steps);
    let list = io.newer(report, steps, &known)?;
    let mut new = newer::not_accepted(&list, accepted, before);
    if !new.is_empty() && !known.is_empty() {
        // Shown as they are now, not as of the moment of an earlier list.
        let same = |a: &newer::Newer, b: &newer::Newer| {
            (a.shard, a.named, a.lo, a.hi) == (b.shard, b.named, b.lo, b.hi)
        };
        let now = io.newer(report, steps, &[])?;
        new = now
            .into_iter()
            .filter(|n| new.iter().any(|o| same(o, n)))
            .collect();
    }
    Ok((new, list))
}
/// A change is not taken on from its commit where its target is ahead: has a row that is
/// newer than the source's, or another of the same version. The commit has the source send
/// its own over it, so that copy goes aside first. A target that only lacks rows gets
/// them, which is what the commit is for, and the source is never set aside here: its
/// rows may be the only ones. Nor is a target that has opened the change, which no commit
/// writes over. Two that cannot compare go on, as they always did.
///
/// A guard: no history is known that needs it, since the plan ends each such change
/// earlier. The comparison can find no answer in time (a shard uploads first). Then the
/// repair ends with that error, before this step, and is called again.
fn kept_apart(
    names: &Names,
    io: &mut impl RepairIo,
    report: &Report,
    steps: Vec<RepairStep>,
) -> Result<Vec<RepairStep>, Error> {
    let view = |n: u64| report.shards.get(n as usize).and_then(Option::as_ref);
    let mut out = Vec::new();
    for step in steps {
        let RepairStep::Adopt {
            shard,
            op,
            how: Adopt::Commit,
            ..
        } = step
        else {
            out.push(step);
            continue;
        };
        let change = view(shard).and_then(|v| v.change.as_ref());
        let peer = change.and_then(|c| names.shard_number(&c.peer));
        let (Some(c), Some(peer)) = (change, peer) else {
            out.push(step);
            continue;
        };
        let (lo, hi) = (c.lo, c.hi);
        // A source that cleans has its target's word that it has opened.
        let sends = matches!(&*c.step, "closed" | "sealed" | "committed");
        let open = |t: &ChangeView| !t.source && t.op == c.op && t.step == "open";
        let opened =
            view(peer).is_some_and(|t| t.ended >= op || t.change.as_ref().is_some_and(open));
        let ahead = sends
            && !opened
            && io
                .between(report, (peer, shard), (lo, hi))?
                .is_some_and(|n| n.older + n.other > 0);
        out.push(if ahead {
            RepairStep::Aside {
                shard: peer,
                lo,
                hi,
                op,
            }
        } else {
            step
        });
    }
    Ok(out)
}
/// [`kept_apart`] of a report's plan, for accepted-vectors.txt.
#[cfg(test)]
pub(crate) fn planned_apart(names: &Names, io: &mut impl RepairIo, report: &Report) -> String {
    let steps = plan(names, report).unwrap();
    let steps = kept_apart(names, io, report, steps).unwrap();
    let all: Vec<_> = steps.iter().map(ToString::to_string).collect();
    all.join(";")
}
/// The ranges that are compared before the first step, for accepted-vectors.txt.
#[cfg(test)]
pub(crate) fn compared_first(names: &Names, report: &Report) -> String {
    let steps = plan(names, report).unwrap();
    newer::pairs_text(names, report, brings(report, &steps))
}
/// The rounds of [`run`]: report, plan, steps. Its report is not the answer yet.
fn rounds(
    names: &Names,
    io: &mut impl RepairIo,
    accepted: &[newer::Newer],
    after: &[u8],
) -> Result<End, Error> {
    // The plan applied last, here or in the call before.
    let Told { mut last, mut done } = Told::decode(after);
    // Whether this call has applied one.
    let mut applied = false;
    let mut kept = accepted.is_empty();
    let again = |last, done, waits: &str| {
        Ok(End::Again {
            after: Told { last, done }.encode(),
            waits: waits.into(),
        })
    };
    const TIME: &str = "the repair has more to do than one call has time for: keep the map held, and run repair again";
    loop {
        if applied && !io.time() {
            return again(last, done, TIME);
        }
        let report = io.report()?;
        if let Some(why) = super::restore::newer_sdk(names, &report) {
            return Err(Error::Refused(why));
        }
        // A move is waited for only while nothing in the report says that no
        // wait brings it on: rows aside in its way are the operator's to clear;
        // a range lost or stale is refused by the plan, which says what mends
        // it; and a keeper that is not confirmed comes first.
        let confirmed = !report.keeper.as_ref().is_some_and(|k| k.unconfirmed);
        let has = |f: fn(&Line) -> bool| report.lines.iter().any(f);
        let hopeless = has(|l| matches!(l, Line::Lost { .. } | Line::Stale { .. }));
        let blocked = has(|l| matches!(l, Line::Blocked { .. }));
        // Not yet while the keeper has still to take that change over: it was in an
        // older one, which this repair has ended since.
        let knows = report.keeper.as_ref().is_some_and(|k| k.sdk > 0);
        let foreign = blocked && knows && has(|l| matches!(l, Line::Ungranted { .. }));
        // No wait brings it on. What else there is to do is done, and then it ends.
        let stuck = confirmed && repairing(&report) && blocked && !foreign;
        if stuck {
            match io.plan(names, &report) {
                Ok(steps) if acts(&report, &steps) => {}
                Ok(_) if waiting_target(names, &report) => {
                    if io.wait() {
                        continue;
                    }
                    return again(last, done, WAITING_TARGET);
                }
                Ok(_) | Err(Error::Refused(_)) => return Ok(End::Done(report.into())),
                Err(e) => return Err(e),
            }
        }
        // Nor on a cancel whose target serves the range still: the plan has a step for that.
        let refused = report.map.as_ref().is_some_and(|map| {
            let mut all = 0..report.shards.len() as u64;
            all.any(|n| keeps_open(names, &report, n, map))
        });
        let waits = !foreign && !stuck && !refused;
        if confirmed && !hopeless && repairing(&report) && waits {
            if !io.wait() {
                let waits = match super::restore::older(names, &report) {
                    Some(why) => format!("repair is moving a range, and cannot end: {why}"),
                    None => {
                        "repair is moving a range: keep the map held, and run repair again".into()
                    }
                };
                return again(last, done, &waits);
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
                Ok(s) if acts(&report, &s) => s,
                // Nothing else to do, but for the keeper's counters: one of an SDK before
                // 0.19, or in TypeScript, does not notice that it was put back, and would give
                // a number a second time. The counters alone, which change nothing if they
                // are high enough.
                // Then the report is read again: a part can be put back meanwhile, and
                // the answer, with its list, is from after the last step.
                // One raised by the call before is over only if it was this very plan.
                Ok(s) if last.is_some() && (applied || last == Some(mark(&s))) => {
                    if waiting_target(names, &report) {
                        if io.wait() {
                            continue;
                        }
                        return again(last, done, WAITING_TARGET);
                    }
                    return Ok(End::Done(report.into()));
                }
                Ok(s) => {
                    let list = told(names, io, (&report, &s), accepted)?;
                    if !kept {
                        // Or the next repair of a map that is clean asks again.
                        io.accept(&list)?;
                        kept = true;
                    }
                    if !io.time() {
                        return again(None, done, TIME);
                    }
                    for step in &s {
                        if let RepairStep::Raise { op, shard, .. } = *step {
                            let read = None;
                            io.apply(&RepairStep::Raise { op, shard, read }, None)?;
                        }
                    }
                    last = Some(mark(&s));
                    applied = true;
                    continue;
                }
                // The hold was lifted under it, or never set.
                Err(Error::Refused(_)) => return Ok(End::Done(report.into())),
                Err(e) => return Err(e),
            }
        } else {
            io.plan(names, &report)?
        };
        let steps = kept_apart(names, io, &report, steps)?;
        // Before the first step, and before each plan: the one that confirms the keeper
        // too, with nothing between the two.
        let list = told(names, io, (&report, &steps), accepted)?;
        if !kept {
            // As they were read just now, which is what was accepted.
            io.accept(&list)?;
            kept = true;
        }
        if last == Some(mark(&steps)) {
            // A restored target can still be waiting for the keeper's word. Once
            // it gets that word its old range may go aside and block this copy.
            // Do not finish with a report that says only that the source runs:
            // wait for the target to resolve its range, or return a continuation.
            if waiting_target(names, &report) {
                if io.wait() {
                    continue;
                }
                return again(last, done, WAITING_TARGET);
            }
            // Another change can still run, whose end the keeper waits for.
            if foreign && io.wait() {
                continue;
            }
            return Ok(End::Done(report.into()));
        }
        let busy = busy(&report, &steps);
        let mut put_back = false;
        for step in &steps {
            let read = step_shard(step).and_then(|n| report.shards.get(n as usize));
            let of = read
                .and_then(|v| v.as_ref())
                .and_then(|v| v.incarnation.as_deref());
            // Taken by the call before, and planned still: it changes nothing more.
            let this = mark_step(step, of);
            if done.contains(&this) {
                continue;
            }
            if !matches!(step, RepairStep::Move { .. } if busy) && !io.time() {
                return again(None, done, TIME);
            }
            if let RepairStep::Move { .. } = step {
                if busy {
                    continue;
                }
                match io.apply(step, of) {
                    Err(e) if e.to_string().contains(PUT_BACK) => put_back = true,
                    r => r?,
                }
                break;
            }
            match io.apply(step, of) {
                // The plan was for another one: read again, and plan again.
                Err(e) if e.to_string().contains(PUT_BACK) => {
                    put_back = true;
                    break;
                }
                r => r?,
            }
            done.push(this);
        }
        done.clear();
        last = (!put_back).then(|| mark(&steps));
        applied = true;
    }
}
