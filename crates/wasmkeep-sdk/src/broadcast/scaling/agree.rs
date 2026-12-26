//! A group whose parts no longer agree (ADR 0040, amendment of 2026-12-26): the pusher,
//! the directory or an edge was put back or deleted by itself, or the whole app from a
//! backup, which copies each actor at its own moment. Clients follow the directory; an
//! edge refuses who is outside its own range, and gets no message if the pusher does not
//! list it. Nothing here is stored but the outcome, so a pass that was cut starts again.
use super::{Relay, ScaleChild, ScaleCommand, ScaleKind, ScaleState};
use crate::directory::{Change, Keep};

/// The directory's map: its version, and its ranges in order.
pub(super) type Map = (u64, Vec<ScaleChild>);

/// Whose list the group goes by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Rule {
    /// Both have the same.
    Same,
    /// The directory made changes that the pusher does not know.
    Directory,
    /// The directory lacks changes that the pusher made, or is gone: it is brought
    /// forward, so that no client loses its connection.
    Pusher,
}

/// What the group is to be.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Plan {
    pub(super) rule: Rule,
    pub(super) children: Vec<ScaleChild>,
    /// Edges that only the pusher knew.
    pub(super) end: Vec<ScaleChild>,
}

/// The pusher's list without the change that is under way. A split that the directory
/// did not take is given up: nobody was sent to its new edge. A merge is carried on: the
/// edge that it empties has no client.
fn settled(s: &ScaleState) -> (Vec<ScaleChild>, Vec<ScaleChild>) {
    let mut children = s.children.clone();
    let mut end = vec![];
    if let Some(o) = &s.op {
        match o.kind {
            ScaleKind::Boot => children = vec![o.a.clone()],
            ScaleKind::Split if o.step < 2 => {
                children.retain(|c| c.name != o.b.name);
                end.push(o.b.clone());
            }
            ScaleKind::Split => {
                for c in children.iter_mut().filter(|c| c.name == o.a.name) {
                    c.hi = Some(o.b.lo);
                }
            }
            ScaleKind::Merge => {
                children.retain(|c| c.name != o.a.name);
                for c in children.iter_mut().filter(|c| c.name == o.b.name) {
                    c.lo = o.a.lo.min(o.b.lo);
                    c.hi = o.a.hi.zip(o.b.hi).map(|(a, b)| a.max(b));
                }
                end.push(o.a.clone());
            }
        }
    }
    for c in children.iter_mut().chain(&mut end) {
        c.sockets = None;
    }
    children.sort_by_key(|c| c.lo);
    (children, end)
}

pub(super) fn plan(s: &ScaleState, map: Option<&Map>) -> Result<Plan, String> {
    let (own, end) = settled(s);
    let Some((version, entries)) = map else {
        return Ok(Plan {
            rule: Rule::Pusher,
            children: own,
            end,
        });
    };
    let rule = if *entries == own {
        Rule::Same
    } else if own.is_empty() || *version >= s.version {
        Rule::Directory
    } else {
        Rule::Pusher
    };
    if rule != Rule::Directory {
        return Ok(Plan {
            rule,
            children: own,
            end,
        });
    }
    let named = |c: &ScaleChild| entries.iter().any(|e| e.name == c.name);
    if entries
        .iter()
        .enumerate()
        .any(|(i, e)| entries[..i].iter().any(|before| before.name == e.name))
    {
        return Err("the directory names an edge twice".into());
    }
    let mut gone: Vec<_> = own.into_iter().chain(end).filter(|c| !named(c)).collect();
    gone.dedup_by(|a, b| a.name == b.name);
    Ok(Plan {
        rule,
        children: entries.clone(),
        end: gone,
    })
}

/// The next change that brings the directory's `map` nearer to `children`, which cover
/// the same space; `None` once it has them. First what is one too many goes, then what is
/// missing comes: so no edge is named twice.
pub(super) fn forward(map: &Map, children: &[ScaleChild], op: String) -> Option<Change> {
    let (expect, entries) = map;
    let expect = *expect;
    let of = |point: u64| children.iter().rev().find(|c| c.lo <= point);
    let right = |e: &ScaleChild| of(e.lo).is_some_and(|c| c.name == e.name);
    let starts = |lo: u64| children.iter().any(|c| c.lo == lo);
    if let Some(i) = (1..entries.len()).find(|i| !starts(entries[*i].lo)) {
        let keep = if right(&entries[i]) && !right(&entries[i - 1]) {
            Keep::Right
        } else {
            Keep::Left
        };
        return Some(Change::Merge {
            lo: entries[i].lo,
            keep,
            expect,
            op,
        });
    }
    let split = |lo: u64, at: u64, target: &ScaleChild| {
        Some(Change::Split {
            lo,
            at,
            target: target.name.clone(),
            meta: vec![],
            expect,
            op: op.clone(),
        })
    };
    if let Some(c) = children
        .iter()
        .find(|c| !entries.iter().any(|e| e.lo == c.lo))
    {
        let in_it = entries.iter().rev().find(|e| e.lo < c.lo)?;
        return split(in_it.lo, c.lo, c);
    }
    // The same ranges. One that has another edge gets the right one for its upper half,
    // and the lower half joins that: the cut is where no range of `children` starts.
    let wrong = entries.iter().find(|e| !right(e))?;
    let end = wrong.hi.map_or(1u128 << 64, u128::from);
    let middle = (u128::from(wrong.lo) + (end - u128::from(wrong.lo)) / 2) as u64;
    split(wrong.lo, middle, of(wrong.lo)?)
}

/// The relays for the edges `names`: those of `old` that still have one, and new ones of
/// at most 16, whose numbers `next` gives. None up to 12 edges; from 13 to 16 only if there
/// were some.
pub(super) fn relays(
    names: Vec<String>,
    old: &[Relay],
    prefix: &str,
    next: &mut u64,
) -> Result<Vec<Relay>, String> {
    let mut relays = old.to_vec();
    if names.len() <= 12 {
        relays.clear();
    } else if names.len() > 16 || !relays.is_empty() {
        for r in &mut relays {
            r.edges.retain(|n| names.contains(n));
        }
        relays.retain(|r| !r.edges.is_empty());
        for name in names {
            if relays.iter().any(|r| r.edges.contains(&name)) {
                continue;
            }
            let free = relays.iter_mut().filter(|r| r.edges.len() < 16);
            if let Some(r) = free.min_by_key(|r| r.edges.len()) {
                r.edges.push(name);
                continue;
            }
            let relay = format!("{prefix}.r{next}");
            *next = next.checked_add(1).ok_or("scale child counter exhausted")?;
            relays.push(Relay {
                name: relay,
                edges: vec![name],
            });
        }
    }
    Ok(relays)
}

/// What a pusher's instance keeps in memory of this: when it looks at the directory, and
/// how far a pass is.
#[derive(Debug, Default)]
pub(in crate::broadcast) struct Agreeing {
    /// When this instance last looked, or began.
    looked: Option<u64>,
    /// To look now: a change that the directory refused, a pusher that was put back, a
    /// pass that failed.
    pub(super) due: bool,
    pub(super) back: bool,
    pub(super) pass: Option<Pass>,
}
#[derive(Debug)]
pub(super) struct Pass {
    pub(super) plan: Plan,
    pub(super) relays: Vec<Relay>,
    pub(super) next: u64,
    pub(super) version: u64,
    /// The relays that are new, the edges' ranges, then the edges to end.
    pub(super) commands: Vec<ScaleCommand>,
    pub(super) done: usize,
    /// Both lists were the same: only edges that refused somebody get their range again.
    pub(super) again: bool,
}
/// Calls to edges in one event: a publish waits behind them.
pub(super) const AT_ONCE: usize = 8;

/// An idle room with clients has a round each minute, often by a new instance.
const EVERY: u64 = 600_000;
/// Clients that come just after a split are sent to the old edge for a moment.
const AFTER_CHANGE: u64 = 5_000;
const AFTER_LOOK: u64 = 30_000;

impl Agreeing {
    pub(super) fn began(&self) -> bool {
        self.looked.is_some()
    }
    pub(super) fn is_back(&mut self) {
        (self.back, self.due) = (true, true);
    }
    pub(super) fn due(&mut self) {
        self.due = true;
    }
    pub(super) fn goes_on(&self) -> bool {
        self.pass.is_some()
    }
    /// Whether to look, in the round at `now` that answered this: `empty`, no edge has a
    /// client; `told`, an edge refused one as outside its range, or a push as unknown.
    pub(super) fn is_due(&mut self, s: &ScaleState, now: u64, empty: bool, told: bool) -> bool {
        let first = self.looked.is_none();
        let looked = *self.looked.get_or_insert(now);
        let since = |t: Option<u64>| t.map_or(u64::MAX, |t| now.saturating_sub(t));
        let quiet = s.op.is_none() && since(s.split).min(since(s.merge)) >= AFTER_CHANGE;
        let due = self.due
            // Somebody came to an empty room: what if they do not get in?
            || (first && s.op.is_none() && (empty || (now / 60_000).is_multiple_of(EVERY / 60_000)))
            || (quiet && now.saturating_sub(looked) >= EVERY)
            || (quiet && told && (first || now.saturating_sub(looked) >= AFTER_LOOK));
        if due {
            self.looked = Some(now);
        }
        due
    }
}
#[cfg(test)]
mod tests;
