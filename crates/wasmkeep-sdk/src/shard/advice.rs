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
            "hold the map (WASMKEEP_SHARD_HOLD={}), wait 31 s,",
            self.names.map()
        )
    }
    /// The call that clears an aside range, if it would be accepted.
    fn clear(&self, shard: u64, r: &RangeView, reopen: bool) -> Option<String> {
        let how = if reopen {
            AsideHow::Reopen
        } else {
            let view = self.report.shards.get(shard as usize)?.as_ref()?;
            AsideHow::Drop {
                rows: r.rows.unwrap_or(0),
                of: view.incarnation.clone().unwrap_or_default(),
            }
        };
        let (_, how) = aside_decision(self.names, self.report, shard, r.lo, how).ok()?;
        let how = match how {
            AsideHow::Reopen => "AsideHow::Reopen".to_owned(),
            AsideHow::Drop { rows, of } => {
                format!("AsideHow::Drop {{ rows: {rows}, of: {of:?}.into() }}")
            }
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
        if self.report.lines.contains(&Line::OldDirectory) {
            out.push(format!(
                "No split or merge begins: the class of {} runs an SDK before 0.19, or is written in \
                 TypeScript, and cannot note a change. The shards serve as before. Build that class \
                 with the Rust SDK of 0.19; clients in every language can use it.",
                self.names.directory()
            ));
        }
        for (n, v) in self.views() {
            let me = self.names.shard(n);
            for r in v.ranges.iter().filter(|r| r.state == State::Aside) {
                if r.rows == Some(0) {
                    out.push(format!(
                        "{me} gave {} away, and has none of its rows left. Later writes can be in \
                         the history of the shard it gave it to, and nowhere else: export that one \
                         as it was when it served the range (wasmkeep actor export --at).",
                        span(r.lo, r.hi),
                    ));
                    continue;
                }
                out.push(format!(
                    "{me} keeps {} rows of {} aside ({}), which it does not serve. They can hold \
                     writes that no shard serves. Versions do not say which write came last: \
                     export them and compare before the hold is lifted.",
                    count(r.rows),
                    span(r.lo, r.hi),
                    latest(r),
                ));
            }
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
            // Its source is still in that change, and says whom it gave the range
            // to. A map that names another is from before it: that shard took no
            // part in it, and no moment of it brings the rows. Not said of a shard
            // before 0.19, which can have been put back into that change.
            let view = self.report.shards.get(shard as usize)?.as_ref();
            let view = view.filter(|v| v.incarnation.is_some());
            let change = view.and_then(|v| v.change.as_ref());
            let peer = change.filter(|c| c.source && c.op.as_ref() == Some(op));
            if let Some(peer) = peer.map(|c| &c.peer).filter(|p| **p != to) {
                return Some(format!(
                    "{from} gave {} to {peer} in change {op}, and the map gives it to {to}: the \
                     directory was put back to before that change. Next: {hold}put the directory \
                     forward to a point where it gave the range to {peer} (wasmkeep actor history \
                     {} shows what is left of its history), then run check again.",
                    span(lo, hi),
                    self.names.directory(),
                ));
            }
            // Hidden: another shard serves it, as it was before that change.
            let serves = |v: &ShardView| {
                let mut ranges = v.ranges.iter();
                ranges.any(|r| r.state == State::Serving && meets(r, lo, hi))
            };
            if lost && let Some((server, _)) = self.views().find(|(_, v)| serves(v)) {
                let server = self.names.shard(server);
                let range = span(lo, hi);
                return Some(format!(
                    "Only {server} serves {range}, with rows from before {from} gave it to {to} in \
                     change {op}: later writes are on no shard that serves, and no repair ends \
                     that. Next: {hold}export {from}, and put {to} back to the latest point at \
                     which it served the range (wasmkeep actor restore). Only if its history has none: put the \
                     directory back to a point where it gave the range to {server}, then \
                     Admin::repair({}), which sets aside what {from} still has of it.",
                    self.highest
                ));
            }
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
    /// The command that puts the directory forward again, to after its last change:
    /// `None` unless these shards show that the map is older than they are.
    ///
    /// A shard serves on a map's word only. One in no change that serves what this
    /// map gives another had it from a later one; so had one whose range a repair
    /// has set aside since, if it was never put back itself. The keeper lists the
    /// change that gave it: a moment after it is of a later map than this one.
    fn forward(&self) -> Option<String> {
        let keeper = self.report.keeper.as_ref()?;
        if keeper.current.is_some() {
            return None;
        }
        let ended = |c: &&Granted| c.state == "ended" && c.ended.is_some();
        let given = |n: u64| {
            let me = self.names.shard(n);
            let of = keeper.changes.iter().filter(ended);
            let last = of
                .filter(|c| c.source == me || c.target == me)
                .max_by_key(|c| c.op);
            last.is_some_and(|c| c.target == me)
        };
        let later = |l: &Line| match l {
            Line::Unnamed { shard, .. } => self.views().any(|(n, v)| {
                let quiet = n == *shard && v.change.is_none();
                quiet && given(n)
            }),
            Line::Unserved { lo, hi } => self.asides(*lo, *hi).iter().any(|(n, r)| {
                let view = self.report.shards[*n as usize].as_ref();
                let first = view.and_then(|v| v.incarnation.as_deref());
                let me = self.names.shard(*n);
                let other = !self.named(r.lo, r.hi).contains(&me);
                other && r.version > 0 && first.is_some_and(|i| i.ends_with(".0")) && given(*n)
            }),
            _ => false,
        };
        if !self.report.lines.iter().any(later) {
            return None;
        }
        let last = keeper.changes.iter().filter(ended);
        // Half a minute: until then a call of the change can be on its way, and
        // `actor restore` refuses such a moment.
        let at = last.filter_map(|c| c.ended).max()?.checked_add(31_000)?;
        Some(format!(
            "wasmkeep actor restore {} --app TENANT/APP --bucket BUCKET --at {}",
            self.names.directory(),
            rfc3339(at)
        ))
    }
    /// What `repair` says before it takes ranges out of service for an older map.
    pub(crate) fn older_map(&self, held: bool) -> Option<String> {
        let command = self.forward()?;
        let hold = if held {
            String::new()
        } else {
            format!("{} then ", self.hold())
        };
        let mut serving = Vec::new();
        for l in &self.report.lines {
            if let Line::Unnamed { shard, lo, hi, .. } = l {
                serving.push(format!(
                    "{} of {}",
                    span(*lo, *hi),
                    self.names.shard(*shard)
                ));
            }
        }
        let state = if serving.is_empty() {
            "Some ranges are served by nobody since".to_owned()
        } else {
            format!(
                "{} serve now, and nothing is wrong with them: a repair keeps the older map, and \
                 nobody serves them afterwards",
                serving.join(", ")
            )
        };
        Some(format!(
            "The map is older than the shards: its directory was put back to before a change that \
             they have made. {state}. Next, the way without a loss: {hold}put the directory \
             forward again, to after its last change: {command}. Then run check again. If it says \
             this once more, the directory was put back less than 31 s after that change: put it \
             forward to just before that restore instead, with --accept-lost-writes. That works \
             while the directory's history has the moment: for --history-retention-secs after \
             the restore, an hour by default. If the command says that the moment is older than \
             the retained history, it has changed nothing, and this way is gone. Only then, or to \
             keep the older map:"
        ))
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
            let view = self
                .report
                .shards
                .get(from as usize)
                .and_then(Option::as_ref);
            let first = view.and_then(|v| v.incarnation.as_deref());
            let as_of = if first.is_some_and(|i| i.ends_with(".0")) {
                "as of when it last served them"
            } else {
                "as of the point it was put back to"
            };
            let from = self.names.shard(from);
            Some(format!(
                "No shard serves {range}. The rows of {from} are complete {as_of}; versions do \
                 not tell whether another copy holds later writes, since \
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
            let source = self.views().find(|(_, v)| {
                let change = v.change.as_ref();
                change.is_some_and(|c| c.source && c.op == Some(*op) && c.peer == me)
            });
            let (source, v) = source?;
            let source = self.names.shard(source);
            let fenced = v.change.as_ref().is_some_and(|c| c.step != "copying");
            let nobody = if fenced {
                "no shard serves that range, and "
            } else {
                ""
            };
            // A keeper that has it for its own grants no other beside it.
            let current = self.report.keeper.as_ref().and_then(|k| k.current.as_ref());
            let others = if current.is_some_and(|g| g.op == *op) {
                "the map makes no other split or merge"
            } else {
                "other splits and merges of the map can wait too"
            };
            let hold = if held {
                String::new()
            } else {
                format!("{} then ", self.hold())
            };
            Some(format!(
                "Change {op} brings {me} a range over which it keeps rows aside, and waits for \
                 them to go. Until then {nobody}{others}. Those rows can hold writes that {source}, which brings the range, \
                 does not have, if a restore took them from it. Next: export {me} (wasmkeep actor export), and keep the export. Then \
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
        let report = self.report;
        if let Some(l) = repair::incomplete(report) {
            return Some(format!(
                "check is not complete ({l}). Next: run it again with every shard answering, the \
                 keeper and the directory too, and the highest number that wasmkeep actor list \
                 --map {} gives.",
                self.names.map(),
            ));
        }
        if report.keeper.as_ref().is_some_and(KeeperStatus::no_map) {
            let hold = if held {
                String::new()
            } else {
                format!("{} then ", self.hold())
            };
            return Some(format!(
                "{} does not know this map: it was put back to before the map was set up, or was \
                 deleted since. Next: {hold}Admin::setup(1), which makes it again and leaves the \
                 map as it is, then Admin::repair({}).",
                self.names.keeper(),
                self.highest,
            ));
        }
        if let Some(text) = self.restore(held) {
            return Some(text);
        }
        if let Some(text) = self.older_map(held) {
            let rest = self.beside_the_map(held).unwrap_or_default();
            let rest = rest.strip_prefix("Next: ").unwrap_or(&rest);
            return Some(format!("{text} {rest}").trim_end().to_owned());
        }
        self.beside_the_map(held)
    }
    /// The next step for the map as it is.
    fn beside_the_map(&self, held: bool) -> Option<String> {
        let (report, highest) = (self.report, self.highest);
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
            if repair::acts(report, &steps) {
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
        // Before a change that goes on by itself: it does not bring back a range
        // that nobody serves, and the map is not clean before that is mended.
        if held && let Some(text) = self.unserved() {
            return Some(text);
        }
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
            (false, Some((source, op, _))) if self.asks().is_some() => Some(format!(
                "Next: run check again in a moment: {source} was put back to when it asked for \
                 change {op}, and asks again."
            )),
            (false, _) => None,
            (true, None) => self.unserved().or_else(|| {
                Some(
                    "A repair does nothing more here. Next: put back the shard, the keeper or the \
                     directory that a line names to a point where it agrees with the others: \
                     docs/operate/backup-and-restore.md, \"What is left to you\"."
                        .into(),
                )
            }),
        }
    }
}

/// `ms` since 1970, as `--at` reads it.
pub(crate) fn rfc3339(ms: u64) -> String {
    let (days, of_day) = (ms / 86_400_000, ms % 86_400_000);
    // The civil date, counted from 1 March of the year 0.
    let days = days + 719_468;
    let (era, day) = (days / 146_097, days % 146_097);
    let year = (day - day / 1_460 + day / 36_524 - day / 146_096) / 365;
    let day = day - (365 * year + year / 4 - year / 100);
    let month = (5 * day + 2) / 153;
    let date = day - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    let year = year + era * 400 + u64::from(month <= 2);
    let (h, m) = (of_day / 3_600_000, of_day / 60_000 % 60);
    let (s, ms) = (of_day / 1000 % 60, of_day % 1000);
    format!("{year:04}-{month:02}-{date:02}T{h:02}:{m:02}:{s:02}.{ms:03}Z")
}
/// What an operator reads with `repair`'s list, before anything is accepted.
pub(crate) fn before_a_repair(names: &Names, report: &Report) -> Option<String> {
    let of = Advisor {
        names,
        report,
        highest: report.highest.unwrap_or(0),
    };
    let text = of.older_map(true)?;
    Some(format!("{text} run repair again with this list."))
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
    out.extend(super::newer::not_compared(names, report));
    out.extend(of.next(held));
    out
}
