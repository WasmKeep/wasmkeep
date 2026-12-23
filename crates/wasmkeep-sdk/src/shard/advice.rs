//! What an operator does next about a report of `check` or `repair`
//! ([`Admin::advice`], `advice-vectors.txt`): what the lines do not say of
//! the rows at stake, then one instruction.
//!
//! An instruction that does nothing is worse than none. So the last text is
//! chosen by what a repair would do now, and a call is named only if it
//! would be accepted now ([`aside_decision`]). A test follows it to the
//! letter from every moment of the random histories.
use super::auto::AsideHow;
use super::restore::{Line, RangeView, Report, ShardView, older, span};
use super::*;

fn count(rows: Option<u64>) -> String {
    rows.map_or("an unknown number of".into(), |v| v.to_string())
}
fn latest(r: &RangeView) -> String {
    r.latest
        .map_or("no version known".into(), |v| format!("latest version {v}"))
}
fn meets(r: &RangeView, lo: u64, hi: Option<u64>) -> bool {
    r.hi.is_none_or(|h| lo < h) && hi.is_none_or(|h| r.lo < h)
}

struct Advisor<'a> {
    names: &'a Names,
    report: &'a Report,
    highest: u64,
}
impl<'a> Advisor<'a> {
    fn views(&self) -> impl Iterator<Item = (u64, &'a ShardView)> {
        let shards = self.report.shards.iter().enumerate();
        shards.filter_map(|(n, v)| Some((n as u64, v.as_ref()?)))
    }
    fn hold(&self) -> String {
        format!(
            "hold the map (WASMKEEP_SHARD_HOLD={}), wait 30 s,",
            self.names.map()
        )
    }
    /// The call that clears an aside range, if it would be accepted.
    fn clear(&self, shard: u64, r: &RangeView, reopen: bool) -> Option<String> {
        let how = if reopen {
            AsideHow::Reopen
        } else {
            AsideHow::Drop { rows: 0 }
        };
        let (_, how) = aside_decision(self.names, self.report, shard, r.lo, how).ok()?;
        let how = match how {
            AsideHow::Reopen => "AsideHow::Reopen".to_owned(),
            AsideHow::Drop { rows } => format!("AsideHow::Drop {{ rows: {rows} }}"),
        };
        let (highest, lo) = (self.highest, r.lo);
        Some(format!(
            "Admin::clear_aside({highest}, {shard}, {lo}, {how})"
        ))
    }
    /// The aside ranges over a span: the shard, and the range.
    fn asides(&self, lo: u64, hi: Option<u64>) -> Vec<(u64, &'a RangeView)> {
        let all = self
            .views()
            .flat_map(|(n, v)| v.ranges.iter().map(move |r| (n, r)));
        all.filter(|(_, r)| r.state == State::Aside && meets(r, lo, hi))
            .collect()
    }
    /// The shards the map names over a span.
    fn named(&self, lo: u64, hi: Option<u64>) -> Vec<String> {
        let entries = self.report.map.iter().flat_map(|m| &m.entries);
        let mut all: Vec<String> = entries
            .filter(|e| e.hi.is_none_or(|h| lo < h) && hi.is_none_or(|h| e.lo < h))
            .map(|e| e.target.clone())
            .collect();
        all.dedup();
        all
    }

    /// What the lines do not say: whose rows are where.
    fn facts(&self, out: &mut Vec<String>) {
        for (n, v) in self.views() {
            let me = self.names.shard(n);
            for r in v.ranges.iter().filter(|r| r.state == State::Aside) {
                out.push(format!(
                    "{me} keeps {} rows of {} aside ({}), which it does not serve. They can hold \
                     writes that no shard serves.",
                    count(r.rows),
                    span(r.lo, r.hi),
                    latest(r),
                ));
            }
            let Some(c) = v.change.as_ref().filter(|c| c.kept) else {
                continue;
            };
            let what = v.ranges.iter().find(|r| r.lo == c.lo).map_or_else(
                || "rows not counted".into(),
                |r| format!("{} rows, {}", count(r.rows), latest(r)),
            );
            out.push(format!(
                "{me} keeps its copy of change {} ({}, {what}): its source, {}, was put back by a \
                 restore, and the copy may hold later writes. Nothing deletes it.",
                c.op.unwrap_or(0),
                span(c.lo, c.hi),
                c.peer,
            ));
        }
    }

    /// A range whose writes are on no shard that serves it: only a restore
    /// of the shard the map names brings them back.
    fn restore(&self, held: bool) -> Option<String> {
        let hold = if held {
            String::new()
        } else {
            format!("{} ", self.hold())
        };
        self.report.lines.iter().find_map(|l| {
            let (shard, op, lo, hi, lost) = match l {
                Line::Lost { shard, op, lo, hi } => (*shard, op, *lo, *hi, true),
                Line::Stale { shard, op, lo, hi } => (*shard, op, *lo, *hi, false),
                _ => return None,
            };
            let from = self.names.shard(shard);
            let to = self.named(lo, hi).first()?.clone();
            let why = if lost {
                format!(
                    "No shard serves {}, which {from} gave away in",
                    span(lo, hi)
                )
            } else {
                format!(
                    "{to} serves {} from before the change that brings it later rows from {from},",
                    span(lo, hi)
                )
            };
            let point = if to == from {
                "after the range last came back to it"
            } else {
                "after it opened the range"
            };
            Some(format!(
                "{why} change {op}, and no repair ends that. Next: {hold}export {from}, and put \
                 {to} back to a point {point} (wasmkeep actor restore)."
            ))
        })
    }
    /// A range reopened for lack of a better copy, where the map does not
    /// name it: the other copies go first, or a repair would set it aside
    /// again.
    fn half_way(&self) -> Option<String> {
        self.report.lines.iter().find_map(|l| {
            let Line::Unnamed { shard, lo, hi, .. } = l else {
                return None;
            };
            let asides = self.asides(*lo, *hi).into_iter();
            let others: Vec<_> = asides.filter(|(n, _)| n != shard).collect();
            let calls: Option<Vec<String>> = others
                .iter()
                .map(|(n, r)| self.clear(*n, r, false))
                .collect();
            let calls = calls.filter(|c| !c.is_empty())?;
            Some(format!(
                "{} serves {}, which the map gives to {}. A repair now would set its rows aside. \
                 Next, with the other copies exported: {}, then Admin::repair({}), which moves \
                 the range to where the map says.",
                self.names.shard(*shard),
                span(*lo, *hi),
                self.named(*lo, *hi).join(", "),
                calls.join(", "),
                self.highest,
            ))
        })
    }
    /// A range nobody serves, which no repair can give a server.
    fn unserved(&self) -> Option<String> {
        self.report.lines.iter().find_map(|l| {
            let Line::Unserved { lo, hi } = l else {
                return None;
            };
            let (range, to) = (span(*lo, *hi), self.named(*lo, *hi).join(", "));
            let back = format!(
                "put {to} back to a point where it served the range, if its history has one \
                 (wasmkeep actor restore)"
            );
            let copies = self.asides(*lo, *hi);
            // Served once: complete, as of the point its shard was put back
            // to. One never opened may lack rows.
            let whole = copies.iter().filter(|(_, r)| r.version > 0);
            let mut whole = whole.filter_map(|(n, r)| Some((*n, self.clear(*n, r, true)?)));
            let Some((from, call)) = whole.next() else {
                return Some(format!(
                    "No shard serves {range}, and no copy of it here is known to be complete. \
                     Next: export the copies, and {back}."
                ));
            };
            let from = self.names.shard(from);
            Some(format!(
                "No shard serves {range}. The rows of {from} are complete as of the point it was \
                 put back to; versions do not tell whether another copy holds later writes, since \
                 a restore gives them again: compare the exports. Next, export every copy, then \
                 one of two: {back}; or serve the range from {from}: {call}, then run check \
                 again. Once the hold is lifted, write again through the map each key that \
                 another export holds later."
            ))
        })
    }
    /// Rows aside that keep out the change which brings the range there.
    fn blocked(&self, held: bool) -> Option<String> {
        self.report.lines.iter().find_map(|l| {
            let Line::Blocked { shard, op } = l else {
                return None;
            };
            let asides = self.asides(0, None).into_iter();
            let calls: Vec<String> = asides
                .filter(|(n, _)| n == shard)
                .filter_map(|(n, r)| self.clear(n, r, false))
                .collect();
            if calls.is_empty() {
                return None;
            }
            let me = self.names.shard(*shard);
            let hold = if held {
                String::new()
            } else {
                format!("{} then ", self.hold())
            };
            Some(format!(
                "Change {op} brings {me} a range over which it keeps rows aside, and waits for \
                 them to go. Next: export {me} (wasmkeep actor export), and keep the export. Then \
                 {hold}{}, which deletes them; lift the hold, and run check again. Once the \
                 change has ended, compare, and write again through the map each key that the \
                 export holds later.",
                calls.join(", ")
            ))
        })
    }
    /// A change of a source that goes on by itself once no hold stops it.
    fn moves(&self) -> Option<(String, u64, String)> {
        let change = self.report.lines.iter().find_map(|l| match l {
            Line::Change { shard, op, step } => Some((self.names.shard(*shard), *op, step.clone())),
            _ => None,
        });
        change.or_else(|| self.asks())
    }
    /// A source put back to when it asked for its grant: it asks again, for
    /// the change that the keeper still grants it, and no line says so.
    fn asks(&self) -> Option<(String, u64, String)> {
        let grant = self.report.keeper.as_ref()?.current.as_ref()?;
        let asked = |v: &ShardView| {
            let change = v.change.as_ref();
            change.is_some_and(|c| c.source && c.step == "asked" && c.op.is_none())
        };
        let mut views = self.views();
        let found = views.find(|(n, v)| self.names.shard(*n) == grant.source && asked(v));
        found.map(|_| (grant.source.clone(), grant.op, "asked".into()))
    }

    fn next(&self, held: bool) -> Option<String> {
        let (report, highest) = (self.report, self.highest);
        if let Some(l) = repair::incomplete(report) {
            return Some(format!(
                "check is not complete ({l}). Next: run it again with every shard answering, the \
                 keeper and the directory too, and the highest number that wasmkeep actor list \
                 --map {} gives.",
                self.names.map(),
            ));
        }
        if let Some(text) = self.restore(held) {
            return Some(text);
        }
        if let Some(text) = self.blocked(held) {
            return Some(text);
        }
        if !report.clean() {
            if !held {
                return Some(format!(
                    "Next: {} then Admin::repair({highest}).",
                    self.hold()
                ));
            }
            if let Some(text) = self.half_way() {
                return Some(text);
            }
            // Past the keeper's counters, which change nothing else.
            let steps = repair::plan(self.names, report).unwrap_or_default();
            if steps
                .iter()
                .any(|s| !matches!(s, repair::RepairStep::Raise { .. }))
            {
                return Some(format!("Next: Admin::repair({highest})."));
            }
        }
        let clean = report.clean();
        let drops: Vec<String> = self
            .asides(0, None)
            .into_iter()
            .filter(|_| clean)
            .filter_map(|(n, r)| self.clear(n, r, false))
            .collect();
        if !drops.is_empty() {
            let hold = if held {
                String::new()
            } else {
                format!("{} then ", self.hold())
            };
            return Some(format!(
                "Next: export each shard that keeps rows aside (wasmkeep actor export), and keep \
                 the exports. Then {hold}{}, which deletes them. Once the hold is lifted, compare, \
                 and write again through the map each key that an export holds later.",
                drops.join(", ")
            ));
        }
        let ends = |l: &Line| matches!(l, Line::Kept { ends: true, .. });
        match (held, self.moves()) {
            (true, Some((source, op, step))) => Some(format!(
                "{source} is at `{step}` in change {op}, which goes on by itself, but not while \
                 the map is held. Next: lift the hold, then run check again."
            )),
            (true, None) if clean => Some(
                "Clean. Next: lift the hold, then run check again: a shard put back in the middle \
                 of a change can read as in progress until its peer hears from it. If check then \
                 says so, hold the map and run repair once more."
                    .into(),
            ),
            (false, Some((source, op, _))) if report.lines.iter().any(ends) => Some(format!(
                "Next: run check again in a moment: {source} ends change {op} by itself."
            )),
            (false, Some((source, op, _))) if self.asks().is_some() => Some(format!(
                "Next: run check again in a moment: {source} was put back to when it asked for \
                 change {op}, and asks again."
            )),
            (false, _) => None,
            (true, None) => self.unserved().or_else(|| {
                Some(
                    "A repair does nothing more here. Next: put back the shard, the keeper or the \
                     directory that a line names to a point where it agrees with the others: \
                     docs/deploy/backup-and-restore.md, \"What is left to you\"."
                        .into(),
                )
            }),
        }
    }
}

pub(crate) fn advice(names: &Names, report: &Report) -> Vec<String> {
    let mut out: Vec<String> = older(names, report).into_iter().collect();
    let held = report.shards.iter().flatten().any(|v| v.held);
    let of = Advisor {
        names,
        report,
        highest: report.highest.unwrap_or(0),
    };
    of.facts(&mut out);
    out.extend(of.next(held));
    out
}
