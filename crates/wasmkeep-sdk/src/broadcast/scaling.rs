//! Durable edge and relay scaling. All external effects are replayable.
use super::*;
use crate::directory::{Change, Keep};
mod agree;
mod typescript;
pub(super) use agree::Agreeing;
use agree::{Pass, Rule};
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScaleChild {
    pub name: String,
    pub lo: u64,
    pub hi: Option<u64>,
    pub sockets: Option<u64>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScaleKind {
    Boot,
    Split,
    Merge,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScaleOp {
    pub relays: Vec<Relay>,
    pub id: String,
    pub kind: ScaleKind,
    pub step: u64,
    pub a: ScaleChild,
    pub b: ScaleChild,
    pub expect: u64,
    pub started: u64,
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScaleState {
    pub relays: Vec<Relay>,
    pub refused: u64,
    pub children: Vec<ScaleChild>,
    pub next: u64,
    pub version: u64,
    pub split: Option<u64>,
    pub merge: Option<u64>,
    pub op: Option<ScaleOp>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScaleCommand {
    RelayInit(String),
    RelayEnd(String),
    Init(ScaleChild),
    Range(ScaleChild),
    Drain(ScaleChild),
    End(ScaleChild, bool),
    Create(ScaleChild),
    Change(Change),
}
pub trait ScaleIo {
    fn load(&self) -> Result<ScaleState, String>;
    fn save(&mut self, state: &ScaleState) -> Result<(), String>;
    fn execute(&mut self, command: ScaleCommand) -> Result<(), String>;
    /// The directory's map: its version, and its ranges in order. `None`: it has none.
    fn map(&self) -> Result<Option<(u64, Vec<ScaleChild>)>, String> {
        Err("this group's directory cannot be read".into())
    }
    /// Whether the pusher was put back, or made anew, since [`ScaleIo::settled`].
    fn put_back(&mut self) -> Result<bool, String> {
        Ok(false)
    }
    /// The group was made to agree in this life of the pusher.
    fn settled(&mut self) -> Result<(), String> {
        Ok(())
    }
    /// What the pusher counts goes on from `next`: an edge ignores a range that was given
    /// under a lower number, by a pusher that has moved since.
    fn counts_from(&mut self, _next: u64) {}
    /// The highest number that an edge answered since the last time, instead of taking
    /// what it was given under a lower one.
    fn later(&mut self) -> Option<u64> {
        None
    }
}
/// One layer only; assignments survive wakes and operation replay.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Relay {
    pub name: String,
    pub edges: Vec<String>,
}
/// The scale pass's decision with the default minute, each child's
/// `sockets` taken as the highest count it held over that minute.
pub fn scale_decision(
    c: &[ScaleChild],
    cap: u64,
    now: u64,
    split: Option<u64>,
    merge: Option<u64>,
) -> Option<(ScaleKind, usize, usize)> {
    decision(c, None, cap, now, split, merge, 60000)
}
/// ADR 0040, section 7 (amendment of 2026-11-28). A split is judged on the
/// count of this round; it waits for the window after a merge, unless the
/// edge is at `cap` (it refuses clients). A merge is judged on `held`, the
/// highest count each child answered over the whole window (`None`: not
/// answered for that long; without `held`, `sockets` stands for it), and
/// waits for the window after a split or a merge. Only an edge that held
/// no socket over the whole window drains into its neighbour (amendment
/// of 2026-12-14): a drain closes its sockets with 4801, and an edge low
/// but not empty keeps its clients rather than send them to reconnect.
fn decision(
    c: &[ScaleChild],
    held: Option<&[Option<u64>]>,
    cap: u64,
    now: u64,
    split: Option<u64>,
    merge: Option<u64>,
    hysteresis: u64,
) -> Option<(ScaleKind, usize, usize)> {
    let within = |t: Option<u64>| t.is_some_and(|t| now.saturating_sub(t) < hysteresis);
    for (i, a) in c.iter().enumerate() {
        if a.sockets
            .is_some_and(|n| n * 100 >= cap * 80 && (!within(merge) || n >= cap))
            && a.hi.map_or(1u128 << 64, u128::from) - u128::from(a.lo) > 1
        {
            return Some((ScaleKind::Split, i, i));
        }
    }
    if within(split) || within(merge) {
        return None;
    }
    let count = |i: usize| held.map_or(c[i].sockets, |h| h.get(i).copied().flatten());
    for i in 0..c.len() {
        if count(i) != Some(0) {
            continue;
        }
        let neighbor = [i.checked_sub(1), (i + 1 < c.len()).then_some(i + 1)]
            .into_iter()
            .flatten()
            .filter(|j| count(*j).is_some())
            .min_by_key(|j| count(*j));
        if let Some(j) = neighbor
            && count(j).is_some_and(|m| m * 100 <= cap * 60)
        {
            return Some((ScaleKind::Merge, i, j));
        }
    }
    None
}
/// The counts one child answered over the scale window, for the merge
/// rule (ADR 0040, section 7, amendments of 2026-11-28). The pusher's
/// [`Round`] keeps it, and [`Scaling::run`] keeps a copy in the pusher's
/// own storage (`wasmkeep_room_windows`), so a pusher that hibernates
/// between idle rounds, or moves, goes on with it. A range that changed,
/// or a round in which the child was asked and gave no count, starts it
/// again. The counts are kept per quarter of the window, the highest of
/// each, so at most 6 entries a child; a count above what any merge
/// allows is kept as that bound, so a count rising past it changes
/// nothing to keep.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct ScaleWindow {
    range: (u64, Option<u64>),
    since: Option<u64>,
    /// (slice, first answer in it, highest count in it), oldest first.
    slices: std::collections::VecDeque<(u64, u64, u64)>,
    /// Changed since it was last kept.
    pub(super) dirty: bool,
}
impl ScaleWindow {
    /// Takes this round's `count` (`asked`: the child was asked this round
    /// or is a suspect, so no count is a missed answer; otherwise it was
    /// left out, and nothing is taken) and answers the highest count the
    /// child held over the whole `window`, at least: from its last answer
    /// at or before the window's start to now. `None` until it answered
    /// for that long.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn observe(
        &mut self,
        lo: u64,
        hi: Option<u64>,
        count: Option<u64>,
        asked: bool,
        now: u64,
        window: u64,
        cap: u64,
    ) -> Option<u64> {
        // A newest count older than two windows (a long gap, an earlier
        // build that ran meanwhile and did not keep it) or from the future
        // (a clock that went back) is no window to go on with.
        let stale = self
            .slices
            .back()
            .is_some_and(|s| now < s.1 || now - s.1 > window.saturating_mul(2));
        if self.range != (lo, hi) || (count.is_none() && asked) || stale {
            let fresh = Self {
                range: (lo, hi),
                ..Self::default()
            };
            if *self != fresh {
                *self = Self {
                    dirty: true,
                    ..fresh
                };
            }
        }
        if let Some(n) = count {
            // Above 60 % of cap no merge is allowed, whatever the neighbour.
            let n = n.min(cap * 60 / 100 + 1);
            if self.since.is_none() {
                self.since = Some(now);
                self.dirty = true;
            }
            let slice = now / (window / 4).max(1);
            match self.slices.back_mut() {
                Some(s) if s.0 == slice => {
                    if n > s.2 {
                        s.2 = n;
                        self.dirty = true;
                    }
                }
                _ => {
                    self.slices.push_back((slice, now, n));
                    self.dirty = true;
                }
            }
        }
        let start = now.saturating_sub(window);
        while self.slices.get(1).is_some_and(|s| s.1 <= start) {
            self.slices.pop_front();
            self.dirty = true;
        }
        if now.saturating_sub(self.since?) < window {
            return None;
        }
        self.slices.iter().map(|s| s.2).max()
    }
    /// The kept form: `lo hi since` (`-` for none), then `slice first
    /// highest` per slice, in decimal, separated by spaces.
    pub(super) fn encode(&self) -> String {
        let opt = |v: Option<u64>| v.map_or("-".to_owned(), |v| v.to_string());
        let mut s = format!("{} {} {}", self.range.0, opt(self.range.1), opt(self.since));
        for (slice, first, high) in &self.slices {
            s.push_str(&format!(" {slice} {first} {high}"));
        }
        s
    }
    /// [`ScaleWindow::encode`]'s form read back; `None` if it is not one.
    pub(super) fn decode(s: &str) -> Option<Self> {
        let parts: Vec<&str> = s.split(' ').collect();
        // Decimal digits only, as the TypeScript SDK reads them (no `+`).
        let num = |p: &str| -> Option<u64> {
            if p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            p.parse().ok()
        };
        let opt = |p: &str| -> Option<Option<u64>> {
            if p == "-" {
                Some(None)
            } else {
                num(p).map(Some)
            }
        };
        if parts.len() < 3 || !(parts.len() - 3).is_multiple_of(3) {
            return None;
        }
        let mut slices = std::collections::VecDeque::new();
        for t in parts[3..].chunks(3) {
            slices.push_back((num(t[0])?, num(t[1])?, num(t[2])?));
        }
        Some(Self {
            range: (num(parts[0])?, opt(parts[1])?),
            since: opt(parts[2])?,
            slices,
            dirty: false,
        })
    }
}
#[derive(Debug)]
pub struct Scaling<B: ScaleIo = ScaleHost> {
    pub io: B,
    prefix: String,
    capacity: u64,
    hysteresis: u64,
    relay_prefix: String,
    /// The highest count of each child over the window, by name, as the
    /// round in [`Scaling::run`] saw them; `None` outside a run (each
    /// child's `sockets` stands for it then).
    held: Option<std::collections::BTreeMap<String, u64>>,
}
impl<B: ScaleIo> Scaling<B> {
    pub fn new(io: B, prefix: impl Into<String>, capacity: u64) -> Result<Self, String> {
        if capacity == 0 || capacity > 500 {
            return Err("invalid edge capacity".into());
        }
        let prefix = prefix.into();
        let relay_prefix = format!(
            "relay/{}",
            prefix.split_once('/').map_or(prefix.as_str(), |(_, n)| n)
        );
        Ok(Self {
            io,
            prefix,
            capacity,
            hysteresis: 60000,
            relay_prefix,
            held: None,
        })
    }
    /// Override the one-minute default for deterministic, paced tests.
    pub fn with_hysteresis(mut self, millis: u64) -> Self {
        self.hysteresis = millis;
        self
    }
    /// The relays' class, `relay` by default.
    pub fn with_relay_class(mut self, class: &str) -> Self {
        RELAY_CLASS.set(class.into());
        let name = self
            .relay_prefix
            .split_once('/')
            .map_or("", |(_, name)| name);
        self.relay_prefix = format!("{class}/{name}");
        self
    }
    pub fn state(&self) -> Result<ScaleState, String> {
        self.io.load()
    }
    pub fn begin(&mut self, s: &mut ScaleState, now: u64) -> Result<bool, String> {
        if s.op.is_some() {
            return Ok(true);
        }
        let held: Option<Vec<Option<u64>>> = self
            .held
            .as_ref()
            .map(|h| s.children.iter().map(|c| h.get(&c.name).copied()).collect());
        let d = decision(
            &s.children,
            held.as_deref(),
            self.capacity,
            now,
            s.split,
            s.merge,
            self.hysteresis,
        );
        if d.is_some_and(|d| d.0 == ScaleKind::Split) && s.children.len() >= 256 {
            s.refused = s.refused.saturating_add(1);
            self.io.save(s)?;
            return Err("room edge ceiling: 256".into());
        }
        if !s.children.is_empty() && d.is_none() {
            return Ok(false);
        }
        if s.next > u64::MAX - 2 {
            return Err("scale child counter exhausted".into());
        }
        let id = format!("{}.op{}", self.prefix, s.next);
        s.next += 1;
        let mut a = if let Some((_, i, _)) = d {
            s.children[i].clone()
        } else {
            let name = format!("{}.e{}", self.prefix, s.next);
            s.next += 1;
            ScaleChild {
                name,
                lo: 0,
                hi: None,
                sockets: None,
            }
        };
        a.sockets = None;
        let mut b = match d {
            Some((ScaleKind::Split, _, _)) => {
                let name = format!("{}.e{}", self.prefix, s.next);
                s.next += 1;
                ScaleChild {
                    name,
                    lo: (u128::from(a.lo)
                        + (a.hi.map_or(1u128 << 64, u128::from) - u128::from(a.lo)) / 2)
                        as u64,
                    hi: a.hi,
                    sockets: None,
                }
            }
            Some((_, _, j)) => s.children[j].clone(),
            None => a.clone(),
        };
        b.sockets = None;
        let names: Vec<String> = match d {
            Some((ScaleKind::Split, _, _)) => s
                .children
                .iter()
                .map(|c| c.name.clone())
                .chain(std::iter::once(b.name.clone()))
                .collect(),
            Some((ScaleKind::Merge, _, _)) => s
                .children
                .iter()
                .filter(|c| c.name != a.name)
                .map(|c| c.name.clone())
                .collect(),
            _ => vec![a.name.clone()],
        };
        let relays = agree::relays(names, &s.relays, &self.relay_prefix, &mut s.next)?;
        s.op = Some(ScaleOp {
            relays,
            id,
            kind: d.map_or(ScaleKind::Boot, |d| d.0),
            step: 0,
            a,
            b,
            expect: s.version,
            started: now,
        });
        self.io.save(s)?;
        Ok(true)
    }
    pub fn step(&mut self, s: &mut ScaleState, now: u64) -> Result<(), String> {
        let o = s.op.clone().ok_or("no pending scale operation")?;
        match (o.kind, o.step) {
            (ScaleKind::Boot, 0) => {
                self.io.execute(ScaleCommand::Init(o.a.clone()))?;
                s.children = vec![o.a.clone()];
            }
            (ScaleKind::Boot, _) => {
                self.io.execute(ScaleCommand::Create(o.a.clone()))?;
                s.version = 1;
                s.op = None;
            }
            (ScaleKind::Split, 0) => {
                for r in &o.relays {
                    if !s.relays.iter().any(|old| old.name == r.name) {
                        self.io.execute(ScaleCommand::RelayInit(r.name.clone()))?;
                    }
                }
                // Upgrade existing R4 edge authorization before activating relays.
                if s.relays.is_empty() && !o.relays.is_empty() {
                    for c in &s.children {
                        self.io.execute(ScaleCommand::Range(c.clone()))?;
                    }
                }
                self.io.execute(ScaleCommand::Init(o.b.clone()))?;
                s.relays = o.relays.clone();
                if !s.children.iter().any(|c| c.name == o.b.name) {
                    s.children.push(o.b.clone());
                }
            }
            (ScaleKind::Split, 1) => {
                self.io.execute(ScaleCommand::Change(Change::Split {
                    lo: o.a.lo,
                    at: o.b.lo,
                    target: o.b.name.clone(),
                    meta: vec![],
                    expect: o.expect,
                    op: o.id.clone(),
                }))?;
                s.version = o.expect + 1;
            }
            (ScaleKind::Split, _) => {
                let a = ScaleChild {
                    hi: Some(o.b.lo),
                    ..o.a.clone()
                };
                self.io.execute(ScaleCommand::Range(a.clone()))?;
                for c in &mut s.children {
                    if c.name == a.name {
                        *c = a.clone();
                    }
                }
                s.split = Some(now);
                s.op = None;
            }
            (ScaleKind::Merge, 0) => {
                let b = ScaleChild {
                    lo: o.a.lo.min(o.b.lo),
                    hi: o.a.hi.zip(o.b.hi).map(|(a, b)| a.max(b)),
                    ..o.b.clone()
                };
                self.io.execute(ScaleCommand::Range(b.clone()))?;
                for c in &mut s.children {
                    if c.name == b.name {
                        *c = b.clone();
                    }
                }
            }
            (ScaleKind::Merge, 1) => {
                self.io.execute(ScaleCommand::Change(Change::Merge {
                    lo: o.a.lo.max(o.b.lo),
                    keep: if o.b.lo < o.a.lo {
                        Keep::Left
                    } else {
                        Keep::Right
                    },
                    expect: o.expect,
                    op: o.id.clone(),
                }))?;
                s.version = o.expect + 1;
            }
            (ScaleKind::Merge, 2) => self.io.execute(ScaleCommand::Drain(o.a.clone()))?,
            (ScaleKind::Merge, _) => {
                self.io.execute(ScaleCommand::End(
                    o.a.clone(),
                    now.saturating_sub(o.started) >= 30000,
                ))?;
                for r in &s.relays {
                    if !o.relays.iter().any(|next| next.name == r.name) {
                        self.io.execute(ScaleCommand::RelayEnd(r.name.clone()))?;
                    }
                }
                s.relays = o.relays.clone();
                s.children.retain(|c| c.name != o.a.name);
                s.merge = Some(now);
                s.op = None;
            }
        }
        for c in &mut s.children {
            c.sockets = None;
        }
        s.children.sort_by_key(|c| c.lo);
        if let Some(o) = &mut s.op {
            o.step += 1;
        }
        self.io.save(s)
    }
    /// One piece of a pass that makes the group agree (ADR 0040, amendment of
    /// 2026-12-26), begun if none is under way: false if there is nothing to do. The edges
    /// get their range, those that nobody names are ended, a directory that is behind is
    /// brought forward, and only then the outcome is stored. `told`: the edges that
    /// refused somebody.
    pub(super) fn agree(
        &mut self,
        a: &mut Agreeing,
        s: &mut ScaleState,
        now: u64,
        told: &[String],
    ) -> Result<bool, String> {
        let did = self.agree_once(a, s, now, told);
        // Asked in any case: a pass over a group that agrees goes on without an edge.
        if self.goes_above(s, now)? {
            a.pass = None;
            a.due = true;
            return Ok(true);
        }
        did
    }
    fn agree_once(
        &mut self,
        a: &mut Agreeing,
        s: &mut ScaleState,
        now: u64,
        told: &[String],
    ) -> Result<bool, String> {
        // Whatever fails, the next try reads the directory again.
        a.due = true;
        let pass = match a.pass.take() {
            Some(pass) => pass,
            None => match self.pass(a.back, s, now, told)? {
                Some(pass) => pass,
                None => {
                    if a.back {
                        self.io.settled()?;
                    }
                    (a.due, a.back) = (false, false);
                    return Ok(false);
                }
            },
        };
        let Some(pass) = self.go_on(pass, s, now)? else {
            if a.back {
                self.io.settled()?;
            }
            (a.due, a.back) = (false, false);
            return Ok(true);
        };
        a.pass = Some(pass);
        Ok(true)
    }
    /// An edge has a range from a later number than this pusher counts: the counter goes on
    /// from above that, and from the clock, and is stored. False if none said so.
    pub(super) fn goes_above(&mut self, s: &mut ScaleState, now: u64) -> Result<bool, String> {
        let Some(has) = self.io.later() else {
            return Ok(false);
        };
        let mut stored = self.io.load()?;
        let next = has.saturating_add(1).max(crate::life::clock(now));
        stored.next = stored.next.max(next);
        self.io.save(&stored)?;
        s.next = stored.next;
        eprintln!("room group: an edge has number {has}, the pusher goes on from {next}");
        Ok(true)
    }
    fn pass(
        &mut self,
        back: bool,
        s: &mut ScaleState,
        now: u64,
        told: &[String],
    ) -> Result<Option<Pass>, String> {
        let map = self.io.map()?;
        let plan = agree::plan(s, map.as_ref())?;
        let version = map.map_or(0, |m| m.0);
        // Nothing yet: the group boots.
        if plan.children.is_empty() {
            return Ok(None);
        }
        let same = plan.rule == Rule::Same && s.op.is_none() && !back;
        if same && told.is_empty() {
            if s.version != version {
                s.version = version;
                self.io.save(s)?;
            }
            return Ok(None);
        }
        // A counter that was put back would give names and numbers again.
        let mut next = if same {
            s.next
        } else {
            s.next.max(crate::life::clock(now))
        };
        let names = plan.children.iter().map(|c| c.name.clone()).collect();
        let relays = agree::relays(names, &s.relays, &self.relay_prefix, &mut next)?;
        self.io.counts_from(next);
        let known = |r: &Relay| s.relays.iter().any(|old| old.name == r.name);
        let mut commands: Vec<ScaleCommand> = relays
            .iter()
            .filter(|r| !known(r))
            .map(|r| ScaleCommand::RelayInit(r.name.clone()))
            .collect();
        commands.extend(
            plan.children
                .iter()
                .filter(|c| !same || told.contains(&c.name))
                .map(|c| ScaleCommand::Range(c.clone())),
        );
        for c in &plan.end {
            commands.push(ScaleCommand::Drain(c.clone()));
            commands.push(ScaleCommand::End(c.clone(), true));
        }
        eprintln!(
            "room group: {:?} decides, {} edges, {} to end",
            plan.rule,
            plan.children.len(),
            plan.end.len()
        );
        Ok(Some(Pass {
            plan,
            relays,
            next,
            version,
            commands,
            done: 0,
            again: same,
        }))
    }
    /// `None` once the outcome is stored.
    fn go_on(
        &mut self,
        mut pass: Pass,
        s: &mut ScaleState,
        now: u64,
    ) -> Result<Option<Pass>, String> {
        self.io.counts_from(pass.next);
        let some = pass.commands.iter().skip(pass.done).take(agree::AT_ONCE);
        let mut did = 0;
        for command in some {
            match self.io.execute(command.clone()) {
                // The lists agree: this edge is asked again after its next refusal.
                Err(e) if pass.again => eprintln!("room group: an edge has no range yet: {e}"),
                done => done?,
            }
            did += 1;
        }
        pass.done += did;
        if pass.done < pass.commands.len() {
            return Ok(Some(pass));
        }
        if pass.plan.rule == Rule::Pusher {
            if did > 0 {
                return Ok(Some(pass));
            }
            let Some(map) = self.io.map()? else {
                let first = pass.plan.children[0].clone();
                self.io.execute(ScaleCommand::Create(first))?;
                return Ok(Some(pass));
            };
            let op = format!("{}.agree{now}.{}", self.prefix, map.0);
            if let Some(change) = agree::forward(&map, &pass.plan.children, op) {
                self.io.execute(ScaleCommand::Change(change))?;
                return Ok(Some(pass));
            }
            pass.version = map.0;
        }
        let old = std::mem::replace(&mut s.relays, pass.relays);
        s.children = pass.plan.children;
        s.next = pass.next;
        s.version = pass.version;
        s.op = None;
        self.io.save(s)?;
        // A relay keeps nothing: one that stays does no harm.
        for r in old {
            if !s.relays.iter().any(|new| new.name == r.name) {
                let _ = self.io.execute(ScaleCommand::RelayEnd(r.name));
            }
        }
        Ok(None)
    }
}
#[cfg(test)]
mod tests;

use crate::{
    storage,
    wire::{Reader, Writer},
};
#[derive(Debug)]
pub struct ScaleHost {
    pub directory: String,
    /// The controller's own address, which edges accept and which owns the
    /// map: since 0.7.0 the pusher's (ADR 0040, section 13).
    pub room: String,
    pub capacity: u64,
    pub head: Position,
}
thread_local! {
    /// The pusher's counter, which goes into each range that an edge is given. Not in
    /// [`ScaleHost`], which apps build field by field.
    static NUMBER: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// [`Scaling::with_relay_class`]: which relays an edge takes pushes from.
    static RELAY_CLASS: std::cell::RefCell<String> = std::cell::RefCell::new("relay".into());
    /// The rows were TypeScript's until now: to look at the directory, which may have
    /// another name for this class.
    static TOOK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// [`ScaleIo::later`].
    static LATER: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}
fn put_child(w: &mut Writer, c: &ScaleChild) {
    w.bytes(c.name.as_bytes())
        .u64(c.lo)
        .u64(u64::from(c.hi.is_some()))
        .u64(c.hi.unwrap_or(0));
}
fn num(r: &mut Reader<'_>) -> Result<u64, String> {
    r.u64().ok_or("invalid scale row".into())
}
fn txt(r: &mut Reader<'_>) -> Result<String, String> {
    String::from_utf8(r.bytes().ok_or("invalid scale row")?.to_vec())
        .map_err(|_| "invalid scale row".into())
}
fn get_child(r: &mut Reader<'_>) -> Result<ScaleChild, String> {
    let name = txt(r)?;
    let lo = num(r)?;
    let has = num(r)?;
    let hi = num(r)?;
    Ok(ScaleChild {
        name,
        lo,
        hi: (has != 0).then_some(hi),
        sockets: None,
    })
}
fn encode_state(s: &ScaleState) -> Vec<u8> {
    let mut w = Writer::default();
    w.u64(s.next)
        .u64(s.version)
        .u64(u64::from(s.split.is_some()))
        .u64(s.split.unwrap_or(0))
        .u64(u64::from(s.merge.is_some()))
        .u64(s.merge.unwrap_or(0))
        .u64(s.children.len() as u64);
    for c in &s.children {
        put_child(&mut w, c);
    }
    put_relays(&mut w, &s.relays);
    w.u64(s.refused);
    w.finish()
}
fn decode_state(b: &[u8]) -> Result<ScaleState, String> {
    let mut r = Reader::new(b);
    let next = num(&mut r)?;
    let version = num(&mut r)?;
    let has = num(&mut r)?;
    let split = num(&mut r)?;
    let split = (has != 0).then_some(split);
    let has = num(&mut r)?;
    let merge = num(&mut r)?;
    let merge = (has != 0).then_some(merge);
    let n = num(&mut r)?;
    if n > 256 {
        return Err("invalid scale children".into());
    }
    let mut children = vec![];
    for _ in 0..n {
        children.push(get_child(&mut r)?);
    }
    let relays = get_relays(&mut r)?;
    let refused = r.u64().unwrap_or(0);
    Ok(ScaleState {
        relays,
        refused,
        children,
        next,
        version,
        split,
        merge,
        op: None,
    })
}
fn encode_op(o: &ScaleOp) -> Vec<u8> {
    let mut w = Writer::default();
    w.bytes(o.id.as_bytes())
        .u64(match o.kind {
            ScaleKind::Boot => 0,
            ScaleKind::Split => 1,
            ScaleKind::Merge => 2,
        })
        .u64(o.step)
        .u64(o.expect)
        .u64(o.started);
    put_child(&mut w, &o.a);
    put_child(&mut w, &o.b);
    put_relays(&mut w, &o.relays);
    w.finish()
}
fn decode_op(b: &[u8]) -> Result<ScaleOp, String> {
    let mut r = Reader::new(b);
    let id = txt(&mut r)?;
    let kind = match num(&mut r)? {
        0 => ScaleKind::Boot,
        1 => ScaleKind::Split,
        2 => ScaleKind::Merge,
        _ => return Err("invalid scale kind".into()),
    };
    Ok(ScaleOp {
        id,
        kind,
        step: num(&mut r)?,
        expect: num(&mut r)?,
        started: num(&mut r)?,
        a: get_child(&mut r)?,
        b: get_child(&mut r)?,
        relays: get_relays(&mut r)?,
    })
}
fn put_relays(w: &mut Writer, rs: &[Relay]) {
    w.u64(rs.len() as u64);
    for r in rs {
        w.bytes(r.name.as_bytes()).u64(r.edges.len() as u64);
        for n in &r.edges {
            w.bytes(n.as_bytes());
        }
    }
}
fn get_relays(r: &mut Reader<'_>) -> Result<Vec<Relay>, String> {
    let n = r.u64().unwrap_or(0);
    if n > 16 {
        return Err("invalid relay count".into());
    }
    let mut rs = vec![];
    for _ in 0..n {
        let name = txt(r)?;
        let count = num(r)?;
        if count > 16 {
            return Err("invalid relay fanout".into());
        }
        let mut edges = vec![];
        for _ in 0..count {
            edges.push(txt(r)?);
        }
        rs.push(Relay { name, edges });
    }
    Ok(rs)
}
/// A scaled pusher's tables, in the form `wasmkeep_schema` names. The
/// TypeScript SDK's form declares `data` and `args` TEXT
/// (`conformance/schema/patterns.json`).
pub(crate) const PATTERN: crate::schema::Pattern = crate::schema::Pattern {
    name: "room.scale",
    version: 1,
    tables: &[
        crate::schema::Table {
            name: "wasmkeep_room_scale",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_room_scale(id INTEGER PRIMARY KEY CHECK(id=1),data BLOB NOT NULL)",
            columns: &[("id", "INTEGER"), ("data", "BLOB")],
        },
        crate::schema::Table {
            name: "wasmkeep_room_ops",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_room_ops(id TEXT PRIMARY KEY,kind TEXT NOT NULL,step INTEGER NOT NULL,args BLOB NOT NULL)",
            columns: &[
                ("id", "TEXT"),
                ("kind", "TEXT"),
                ("step", "INTEGER"),
                ("args", "BLOB"),
            ],
        },
        crate::schema::Table {
            name: "wasmkeep_room_windows",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_room_windows(name TEXT PRIMARY KEY,data TEXT NOT NULL)",
            columns: &[("name", "TEXT"), ("data", "TEXT")],
        },
        crate::schema::Table {
            name: "wasmkeep_pusher_migration",
            ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_pusher_migration(id INTEGER PRIMARY KEY CHECK(id=1),step INTEGER NOT NULL)",
            columns: &[("id", "INTEGER"), ("step", "INTEGER")],
        },
    ],
};
/// [`ScaleHost::write`] over any [`super::Store`].
fn write(db: &mut impl super::Store, s: &ScaleState, adopted: bool) -> Result<(), String> {
    db.exec("BEGIN", &[], false)?;
    let result = (|| {
        if adopted {
            db.exec(
                "INSERT INTO wasmkeep_pusher_migration(id,step) VALUES(1,1) ON CONFLICT(id) DO UPDATE SET step=1",
                &[],
                false,
            )?;
        }
        db.exec(
            "INSERT INTO wasmkeep_room_scale(id,data) VALUES(1,?1) ON CONFLICT(id) DO UPDATE SET data=excluded.data",
            &[encode_state(s).into()],
            false,
        )?;
        db.exec("DELETE FROM wasmkeep_room_ops", &[], false)?;
        if let Some(o) = &s.op {
            db.exec(
                "INSERT INTO wasmkeep_room_ops(id,kind,step,args) VALUES(?1,?2,?3,?4)",
                &[
                    o.id.clone().into(),
                    format!("{:?}", o.kind).into(),
                    (o.step as i64).into(),
                    encode_op(o).into(),
                ],
                false,
            )?;
        }
        db.exec("COMMIT", &[], true)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = db.exec("ROLLBACK", &[], false);
    }
    result
}
impl ScaleHost {
    /// The state and its operation row, durably; with `adopted`, the
    /// migration row of section 13 in the same transaction.
    fn write(&self, s: &ScaleState, adopted: bool) -> Result<(), String> {
        write(&mut super::Host, s, adopted)
    }
    /// Creates the tables (but the migration row's, created by `migrate`).
    /// Runs before each round; the schema check runs once an instance.
    /// Rows of the TypeScript SDK's pusher are taken over. Fails when the
    /// tables are in a form this SDK does not read (`wasmkeep_schema`).
    pub fn init(&self) -> Result<(), String> {
        thread_local! {
            static CHECKED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        }
        if !CHECKED.get() {
            TOOK.set(typescript::take_over(&mut crate::schema::Host)?);
            crate::schema::ensure(&mut crate::schema::Host, &PATTERN)?;
            CHECKED.set(true);
        }
        // `wasmkeep_room_windows` since 0.10.0, beside the rows of the
        // first two: an earlier build ignores it.
        for t in &PATTERN.tables[..3] {
            storage::exec(t.ddl, &[]).map_err(|e| e.to_string())?;
        }
        Ok(())
    }
    /// The scale windows this pusher kept, of `children` only; the rows of
    /// other names (children merged away) are deleted. Best effort: a
    /// failed read is no window, which errs towards not merging.
    fn read_windows(&self, children: &[ScaleChild]) -> Vec<(String, ScaleWindow)> {
        let Ok(rows) = storage::query("SELECT name,data FROM wasmkeep_room_windows", &[]) else {
            return Vec::new();
        };
        let mut kept = Vec::new();
        for row in &rows.values {
            let (Some(name), Some(data)) = (
                row.first().and_then(|v| v.as_str()),
                row.get(1).and_then(|v| v.as_str()),
            ) else {
                continue;
            };
            if !children.iter().any(|c| c.name == name) {
                let _ = storage::exec(
                    "DELETE FROM wasmkeep_room_windows WHERE name=?1",
                    &[name.to_owned().into()],
                );
            } else if let Some(w) = ScaleWindow::decode(data) {
                kept.push((name.to_owned(), w));
            }
        }
        kept
    }
    /// Deletes the kept window of a child no longer in the group (best
    /// effort: a row left over is deleted when the rows are read back).
    fn forget_window(&self, name: &str) {
        let _ = storage::exec(
            "DELETE FROM wasmkeep_room_windows WHERE name=?1",
            &[name.to_owned().into()],
        );
    }
    /// Keeps one child's scale window (a plain write); false if it failed,
    /// so it is written again next round.
    fn keep_window(&self, name: &str, data: &str) -> bool {
        storage::exec(
            "INSERT INTO wasmkeep_room_windows(name,data) VALUES(?1,?2) ON CONFLICT(name) DO UPDATE SET data=excluded.data",
            &[name.to_owned().into(), data.to_owned().into()],
        )
        .is_ok()
    }
    fn config(&self, c: &ScaleChild, drain: bool) -> String {
        let mut b = "{\"room\":".to_owned();
        crate::json::write_str(&mut b, &self.room);
        b.push_str(",\"relayPrefix\":");
        let mut parts = self.room.splitn(3, '/');
        let tenant = parts.next().unwrap_or_default();
        let _ = parts.next();
        let name = parts.next().unwrap_or_default();
        let class = RELAY_CLASS.with_borrow(Clone::clone);
        crate::json::write_str(&mut b, &format!("{tenant}/{class}/{name}.r"));
        b.push_str(&format!(
            ",\"by\":{},\"lo\":\"{:016x}\",\"state\":\"{}\",\"cap\":{},\"e\":{},\"n\":{}",
            NUMBER.get(),
            c.lo,
            if drain { "draining" } else { "active" },
            self.capacity,
            self.head.e,
            self.head.n
        ));
        if let Some(hi) = c.hi {
            b.push_str(&format!(",\"hi\":\"{hi:016x}\""));
        }
        b.push('}');
        b
    }
}
/// Every child whose range has `point`, and the one the directory names for it.
pub(super) fn holders(children: &[ScaleChild], point: u64, named: Option<String>) -> Vec<String> {
    let has = |c: &&ScaleChild| c.lo <= point && c.hi.is_none_or(|hi| point < hi);
    let mut edges: Vec<String> = children
        .iter()
        .filter(has)
        .map(|c| c.name.clone())
        .collect();
    if let Some(named) = named.filter(|named| !edges.contains(named)) {
        edges.push(named);
    }
    edges
}
impl ScaleHost {
    /// The edges that may have a client, by the point of its name: every one whose range
    /// has it, which are two while a split or a merge is under way, and the one that the
    /// directory sends it to, if this pusher does not know of it.
    pub fn edges_at(&self, point: u64) -> Result<Vec<String>, String> {
        let state = self.peek()?;
        let named = match crate::directory::Client::new(&self.directory).lookup(point) {
            Ok((entry, _)) => Some(entry.target),
            // No map: nobody ever joined.
            Err(crate::directory::Error::NotFound(_)) => None,
            Err(e) => return Err(format!("{} was not reached: {e}", self.directory)),
        };
        Ok(holders(&state.children, point, named))
    }
    /// The pusher's state for somebody who only looks: nothing is created, and rows of
    /// the TypeScript SDK's pusher are read as they are.
    pub fn peek(&self) -> Result<ScaleState, String> {
        let there = "SELECT 1 FROM sqlite_master WHERE name='wasmkeep_room_ops'";
        let there = storage::query(there, &[]).map_err(|e| e.to_string())?;
        if there.is_empty() {
            return Ok(ScaleState::default());
        }
        match typescript::state(&mut crate::schema::Host)? {
            Some(state) => Ok(state),
            None => self.load(),
        }
    }
}
impl ScaleIo for ScaleHost {
    fn load(&self) -> Result<ScaleState, String> {
        let rows = storage::query("SELECT data FROM wasmkeep_room_scale WHERE id=1", &[])
            .map_err(|e| e.to_string())?;
        let mut s = rows
            .values
            .first()
            .map(|r| decode_state(r[0].as_bytes().ok_or("invalid scale row")?))
            .transpose()?
            .unwrap_or_default();
        let rows =
            storage::query("SELECT args FROM wasmkeep_room_ops", &[]).map_err(|e| e.to_string())?;
        s.op = rows
            .values
            .first()
            .map(|r| decode_op(r[0].as_bytes().ok_or("invalid scale op")?))
            .transpose()?;
        NUMBER.set(s.next);
        Ok(s)
    }
    fn save(&mut self, s: &ScaleState) -> Result<(), String> {
        NUMBER.set(s.next);
        self.write(s, false)
    }
    fn map(&self) -> Result<Option<(u64, Vec<ScaleChild>)>, String> {
        let map = match crate::directory::Client::new(&self.directory).entries() {
            Ok(map) => map,
            Err(crate::directory::Error::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e.to_string()),
        };
        let child = |e: crate::directory::Entry| ScaleChild {
            name: e.target,
            lo: e.lo,
            hi: e.hi,
            sockets: None,
        };
        let entries = map.entries.into_iter().map(child).collect();
        Ok(Some((map.version, entries)))
    }
    fn put_back(&mut self) -> Result<bool, String> {
        let Some(own) = crate::life::own() else {
            return Ok(false);
        };
        let db = &mut crate::schema::Host;
        crate::life::init(db)?;
        let stored = crate::life::stored(db, PATTERN.name)?;
        if crate::life::put_back(stored.as_deref(), &own) {
            return Ok(true);
        }
        if stored.is_none() {
            crate::life::is(db, PATTERN.name, &own)?;
        }
        Ok(false)
    }
    fn settled(&mut self) -> Result<(), String> {
        match crate::life::own() {
            Some(own) => crate::life::is(&mut crate::schema::Host, PATTERN.name, &own),
            None => Ok(()),
        }
    }
    fn counts_from(&mut self, next: u64) {
        NUMBER.set(next);
    }
    fn later(&mut self) -> Option<u64> {
        LATER.take()
    }
    fn execute(&mut self, c: ScaleCommand) -> Result<(), String> {
        if let ScaleCommand::RelayInit(name) | ScaleCommand::RelayEnd(name) = &c {
            let op = if matches!(&c, ScaleCommand::RelayInit(_)) {
                "init"
            } else {
                "end"
            };
            let reply = crate::wire::call(
                name,
                "POST",
                format!("/wasmkeep-relay/v1/{op}"),
                vec![],
                vec![],
            )?;
            return if reply.status == 200 {
                Ok(())
            } else {
                Err(format!("relay {op} answered {}", reply.status))
            };
        }
        // An edge that is given a range and knows of nothing was deleted, or put back to
        // before it was one.
        let anew = match &c {
            ScaleCommand::Range(c) => Some(ScaleCommand::Init(c.clone())),
            _ => None,
        };
        let drains = matches!(c, ScaleCommand::Drain(_));
        let (op, child, drain, force) = match c {
            ScaleCommand::RelayInit(name) | ScaleCommand::RelayEnd(name) => {
                return Err(format!("invalid relay command: {name}"));
            }
            ScaleCommand::Create(c) => {
                crate::directory::Client::new(&self.directory)
                    .create(&c.name, &[])
                    .map_err(|e| e.to_string())?;
                return Ok(());
            }
            ScaleCommand::Change(c) => {
                crate::directory::Client::new(&self.directory)
                    .change(&c)
                    .map_err(|e| e.to_string())?;
                return Ok(());
            }
            ScaleCommand::Init(c) => ("init", c, false, false),
            ScaleCommand::Range(c) => ("range", c, false, false),
            ScaleCommand::Drain(c) => ("drain", c, true, false),
            ScaleCommand::End(c, force) => ("end", c, true, force),
        };
        let body = if op == "end" {
            if force { "force".into() } else { String::new() }
        } else {
            self.config(&child, drain)
        };
        let r = crate::wire::call(
            &child.name,
            "POST",
            format!("/wasmkeep-edge/v1/{op}"),
            vec![],
            body.into_bytes(),
        )?;
        let answer = std::str::from_utf8(&r.body).ok();
        let answer = answer.and_then(crate::json::parse_unique);
        let has = answer.and_then(|a| super::edge::number(&a, "later").ok());
        if let Some(has) = has.filter(|_| r.status == 200) {
            LATER.set(LATER.get().max(Some(has)));
            return Err(format!(
                "scale {op}: the edge has a later range, number {has}"
            ));
        }
        // 400 from an edge of this SDK, 409 from one of the TypeScript SDK.
        let unknown = matches!(r.status, 400 | 409);
        match anew {
            Some(init) if unknown => self.execute(init),
            _ if r.status == 200 || (drains && unknown) => Ok(()),
            _ => Err(format!("scale {op} answered {}", r.status)),
        }
    }
}
impl Scaling<ScaleHost> {
    /// Called only by the pusher's alarm: one round, then at most one scale
    /// step. Answers the alarm that stands afterwards, for the idle pull.
    pub fn run(
        &mut self,
        round: &mut Round,
        source: &mut impl Source,
        now: u64,
    ) -> Result<RoundResult, String> {
        self.io.init()?;
        let mut s = self.state()?;
        let mut stepped = false;
        let mut failed = false;
        // A step that fails (a directory or an edge unreachable, the edge
        // ceiling) is retried 2 s later, its operation kept; it never keeps
        // the round from running or the pusher from saying it is idle, so
        // publishes still poke it (section 13).
        let refused = std::cell::Cell::new(false);
        let step = |scale: &mut Self, s: &mut ScaleState, failed: &mut bool| {
            scale.advance(s, now).unwrap_or_else(|e| {
                *failed = true;
                // The directory has another version, or no map.
                refused.set(
                    ["directory 409", "directory 404"]
                        .iter()
                        .any(|r| e.starts_with(r)),
                );
                eprintln!("room scale step failed, retried in 2 s: {e}");
                false
            })
        };
        // A change that was carried over ends first, step by step.
        if s.op.is_none() && TOOK.take() {
            round.agreeing.due();
        }
        let first = !round.agreeing.began();
        if first && self.io.put_back()? {
            round.agreeing.is_back();
        }
        // A group without children boots first, so this round reaches its edge; if there
        // is a directory already, the pusher was made anew, and goes by that.
        if s.children.is_empty() {
            let h = source.pull(None, 0, false, now)?;
            self.io.head = Position { e: h.e, n: h.head };
            let agreed = if s.op.is_none() {
                self.agree(&mut round.agreeing, &mut s, now, &[])
            } else {
                Ok(false)
            };
            stepped = match agreed {
                Ok(true) => true,
                // Nothing there; or not read: then the edge gets what is published all the
                // same, and the directory is asked again.
                Ok(false) | Err(_) => step(self, &mut s, &mut failed),
            };
        }
        round.sync_relays(&s.children, &s.relays);
        let result = round.run(source, now)?;
        if let Some(head) = result.delivered {
            self.io.head = head;
        }
        // The windows go on across a hibernation or a move: read back once
        // per instance, kept when they change (ADR 0040, section 7,
        // second amendment of 2026-11-28).
        if round.windows_unread() {
            round.read_windows(self.io.read_windows(&s.children));
        }
        let mut held = std::collections::BTreeMap::new();
        for c in &mut s.children {
            c.sockets = round.count(&c.name);
            if let Some(n) = round.held(&c.name, c.lo, c.hi, now, self.hysteresis, self.capacity) {
                held.insert(c.name.clone(), n);
            }
        }
        // Kept at most once a second, and always before the pusher goes
        // idle (it hibernates only after 30 s idle): a reconnect wave's
        // rising counts cost one write a child, not one a round.
        for name in round.gone_windows() {
            self.io.forget_window(&name);
        }
        let idle = result.next.is_none_or(|at| at > now.saturating_add(20));
        if round.windows_due(now, idle) {
            for (name, data) in round.changed_windows() {
                if self.io.keep_window(&name, &data) {
                    round.window_kept(&name);
                }
            }
        }
        self.held = Some(held);
        let told = round.told();
        let empty = !result.occupied;
        if !stepped && !failed && round.agreeing.is_due(&s, now, empty, !told.is_empty()) {
            match self.agree(&mut round.agreeing, &mut s, now, &told) {
                Ok(did) => stepped = did,
                Err(e) => {
                    failed = true;
                    eprintln!("room group: not agreed, again in 2 s: {e}");
                }
            }
        }
        if !stepped && !failed {
            stepped = step(self, &mut s, &mut failed);
        }
        if refused.get() {
            round.agreeing.due();
        }
        if failed && !stepped {
            let at = result
                .next
                .unwrap_or(u64::MAX)
                .min(now.saturating_add(2000));
            crate::alarms::set_alarm(at);
            return Ok(RoundResult {
                next: Some(at),
                ..result
            });
        }
        // The alarm the round set stands unless scaling has more to do.
        if stepped {
            let at = if s.op.is_some() || round.agreeing.goes_on() {
                // now + 1, not now: a host before 0.7.0 clears an alarm left at
                // the delivered time after on-alarm (ADR 0009, amendment of
                // 2026-11-20). Kept while the SDK supports such hosts.
                now.saturating_add(1)
            } else {
                now.saturating_add(20)
            };
            crate::alarms::set_alarm(at);
            return Ok(RoundResult {
                next: Some(at),
                ..result
            });
        }
        // Not get_alarm(): inside on-alarm a host before 0.7.0 answers the
        // alarm being delivered (none since, until the handler sets one).
        Ok(result)
    }
    /// Section 13: a 0.6.0 room's scale rows move to this pusher, one step
    /// per alarm. True once there is nothing (left) to move.
    pub fn migrate(&mut self, room: &Pulled, now: u64) -> Result<bool, String> {
        self.io.init()?;
        let sql = |s: &str, p: &[crate::Value]| storage::exec(s, p).map_err(|e| e.to_string());
        sql(PATTERN.tables[3].ddl, &[])?;
        let step = storage::query("SELECT step FROM wasmkeep_pusher_migration WHERE id=1", &[])
            .map_err(|e| e.to_string())?
            .values
            .first()
            .and_then(|r| r[0].as_i64());
        let finish = || {
            storage::exec_durable(
                "INSERT INTO wasmkeep_pusher_migration(id,step) VALUES(1,-1) ON CONFLICT(id) DO UPDATE SET step=-1",
                &[],
            )
            .map(|_| true)
            .map_err(|e| e.to_string())
        };
        if step == Some(-1) {
            return Ok(true);
        }
        let result = (|| -> Result<bool, String> {
            let Some(step) = step else {
                let have = storage::query("SELECT 1 FROM wasmkeep_room_scale WHERE id=1", &[])
                    .map_err(|e| e.to_string())?;
                if !have.values.is_empty() {
                    return finish(); // A pusher with its own state: nothing to move.
                }
                let answer = room.adopt(0, "", &[])?;
                let mut r = Reader::new(&answer);
                let data = (r.u64() == Some(1))
                    .then(|| r.bytes().map(<[u8]>::to_vec))
                    .flatten();
                let op = (r.u64() == Some(1))
                    .then(|| r.bytes().map(<[u8]>::to_vec))
                    .flatten();
                let Some(data) = data else {
                    return finish();
                };
                let mut legacy = decode_state(&data)?;
                legacy.op = op.as_deref().map(decode_op).transpose()?;
                // The adopted state and the migration row land together.
                self.io.write(&legacy, true)?;
                crate::alarms::set_alarm(now.saturating_add(1));
                return Ok(false);
            };
            let names: Vec<String> = self.state()?.children.into_iter().map(|c| c.name).collect();
            let steps = names.len().div_ceil(16).max(1) as i64;
            if step > steps {
                room.adopt(2, "", &[])?;
                return finish();
            }
            let at = ((step - 1) * 16) as usize;
            let slice = &names[at.min(names.len())..(at + 16).min(names.len())];
            room.adopt(1, if step == 1 { &self.io.directory } else { "" }, slice)?;
            storage::exec_durable(
                "UPDATE wasmkeep_pusher_migration SET step=?1 WHERE id=1",
                &[(step + 1).into()],
            )
            .map_err(|e| e.to_string())?;
            crate::alarms::set_alarm(now.saturating_add(1));
            Ok(false)
        })();
        match result {
            Ok(done) => Ok(done),
            Err(_) => {
                // Every step repeats after an unknown outcome.
                crate::alarms::set_alarm(now.saturating_add(2000));
                Ok(false)
            }
        }
    }
    /// One durable step of the pending operation, or of a new one the
    /// counts call for: never more per event, so publishes, pokes and
    /// history wait behind at most one step's calls and save (ADR 0040,
    /// section 7). False when there is nothing to do.
    fn advance(&mut self, s: &mut ScaleState, now: u64) -> Result<bool, String> {
        // A failed step (or the edge ceiling) leaves its operation for the
        // alarm 2 s later; with nothing to do the round's alarm stands.
        // Right on either host: before 0.7.0 `before` may be the delivered
        // time, which that host clears after on-alarm; since, it is none
        // or the round's own alarm.
        let before = crate::alarms::get_alarm();
        crate::alarms::set_alarm(now.saturating_add(2000));
        if !self.begin(s, now)? {
            match before {
                Some(at) => crate::alarms::set_alarm(at),
                None => crate::alarms::clear_alarm(),
            }
            return Ok(false);
        }
        let stepped = self.step(s, now);
        if stepped.is_err() {
            // The same step again, under a higher number.
            self.goes_above(s, now)?;
        }
        stepped.map(|()| true)
    }
}
