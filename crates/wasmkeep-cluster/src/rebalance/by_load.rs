//! Moving running actors by load (ADR 0057): the pure rule. No I/O, no
//! clock read: the caller passes the time on its own monotonic clock.
//!
//! A node whose resident fill for an app has stayed above the cluster's
//! fill, and more than 25 % above a peer's, for [`ABOVE_FOR`] moves actors
//! it holds to peers that stay at or under the cluster's fill and at 80 %
//! of its own or less, with the actor: one start per [`START_EVERY`] at
//! most, the rebalance's two moves in flight and its socket budget shared,
//! none taken here within [`REST`], none resident here for less than
//! [`RESIDENT_FOR`], never one in an event or otherwise held, and nothing
//! while the rebalance pass is paused, a node's load is unknown, or a move
//! home is due ([`decide`]).

use super::{Pause as RebalancePause, has_room, pause as rebalance_pause};
use crate::membership::DrainState;
use crate::placement::{RoomLoad, weight};
use std::time::Duration;

/// The capability word of heartbeat line 11 (ADR 0057, section 10): only
/// a node that announces it starts moves by load, and only such a node is
/// a target.
pub const WORD: &str = "load-moves";
/// A node under a fifth of its capacity gives nothing away.
pub const FLOOR: u64 = 200;
/// Time above, without a break, before the first move.
pub const ABOVE_FOR: Duration = Duration::from_secs(300);
/// How long an actor is resident here before it may move by load.
pub const RESIDENT_FOR: Duration = Duration::from_secs(300);
/// How long an actor taken here by a take call rests before it may move
/// by load.
pub const REST: Duration = Duration::from_secs(600);
/// The least time between two starts: 20 a minute, no burst.
pub const START_EVERY: Duration = Duration::from_secs(3);
/// How long `m` may be unknown before the time above starts again.
pub const UNKNOWN_FOR: Duration = Duration::from_secs(60);
/// Heartbeat periods a peer's last load stays usable for the trigger (it
/// stays fresh, for a target, three).
pub const TRIGGER_PERIODS: u32 = 5;
/// The most sockets an actor moved by load may have open.
pub const MAX_SOCKETS: u64 = 100;

/// The constants of the rule; tests shorten them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Settings {
    pub above_for: Duration,
    pub resident_for: Duration,
    pub rest: Duration,
    pub start_every: Duration,
    pub unknown_for: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            above_for: ABOVE_FOR,
            resident_for: RESIDENT_FOR,
            rest: REST,
            start_every: START_EVERY,
            unknown_for: UNKNOWN_FOR,
        }
    }
}

/// This node, as the rule sees it.
#[derive(Clone, Copy, Debug)]
pub struct Local<'a> {
    /// As the rebalance pass sees it, `on` meaning the setting, placement
    /// and rebalancing are all on.
    pub node: super::Local<'a>,
    /// This app's residents and their room here, read from memory.
    pub actors: u64,
    pub actor_room: Option<u64>,
    /// How many of `actors` this node is giving away: their moves by load
    /// are under way, or just ended and their state is still closing.
    pub leaving: u64,
    /// The rebalance pass has a move home to start now, or one in flight.
    pub homing: bool,
}

/// A live peer of the same app.
#[derive(Clone, Copy, Debug)]
pub struct Peer<'a> {
    /// As the rebalance pass sees it: its `load` is the fresh one (three
    /// periods), its `failed` says suspected or backed off.
    pub node: super::Peer<'a>,
    /// Its last load, while usable for the trigger ([`TRIGGER_PERIODS`]).
    pub usable: Option<RoomLoad>,
    /// It announces [`WORD`].
    pub word: bool,
    /// The moves by load this node started toward it since its current
    /// heartbeat was first seen (`k`).
    pub sent: u64,
    /// Its pool claims (ADR 0055, section 2), by binding.
    pub claims: &'a [(&'a str, u32)],
}

/// An actor this node holds resident.
#[derive(Clone, Copy, Debug)]
pub struct Held<'a> {
    /// The encoded address, as rendezvous takes it.
    pub key: &'a str,
    /// How long it has been resident here.
    pub resident_for: Duration,
    /// Since this node acquired it through a take call, if within the
    /// time it remembers takes.
    pub taken: Option<Duration>,
    /// Its class spreads, or is one of a pair kept apart: never chosen.
    pub fixed: bool,
    /// A move, an operator's request, a restore, a delete, a hold parked
    /// for its sockets or a backoff after a failed move holds it.
    pub busy: bool,
    /// An event of it runs, or waits in its mailbox.
    pub in_event: bool,
    /// Its open sockets.
    pub sockets: u64,
    /// The bindings with a pool total its class uses.
    pub pools: &'a [&'a str],
}

/// What the pass may still start, shared with the rebalance's moves home.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Budget {
    /// Moves of this node under way, home and by load.
    pub in_flight: usize,
    /// The most in flight at once ([`super::IN_FLIGHT`]).
    pub in_flight_max: usize,
    /// Sockets left to close this period.
    pub sockets_left: i64,
    /// Since the last move by load this node started, if any.
    pub since_start: Option<Duration>,
}

/// Why no move by load starts at all (ADR 0057, section 6).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pause {
    /// One of the rebalance pass's own pauses: each starts the time above
    /// again.
    Rebalance(RebalancePause),
    /// A node that counts has no load usable for the trigger.
    Unknown,
    /// The rebalance pass has a move home to start, or in flight.
    Homing,
}

impl Pause {
    /// The word for metrics and `cluster status`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Rebalance(p) => p.as_str(),
            Self::Unknown => "unknown",
            Self::Homing => "homing",
        }
    }

    /// Every reason, for metrics.
    pub const ALL: [Self; 7] = [
        Self::Rebalance(RebalancePause::Off),
        Self::Rebalance(RebalancePause::Draining),
        Self::Rebalance(RebalancePause::NotServing),
        Self::Rebalance(RebalancePause::Versions),
        Self::Rebalance(RebalancePause::Lease),
        Self::Unknown,
        Self::Homing,
    ];
}

/// Why an actor, or the node, was held back in a pass above (ADR 0057,
/// section 11).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kept {
    /// Less than [`Settings::start_every`] since the last start.
    Rate,
    /// The moves in flight are used up, or take the node out of above.
    InFlight,
    /// The period's sockets are used up, or the actor has more than
    /// [`MAX_SOCKETS`].
    Sockets,
    /// No peer may receive it.
    NoTarget,
    /// A peer could, but this node's share of its gap is used up.
    Share,
    /// Taken here less than [`Settings::rest`] ago.
    Rest,
    /// Resident here less than [`Settings::resident_for`].
    Young,
    /// An event runs or waits.
    Event,
    /// Held otherwise.
    Held,
    /// No peer with a claim for a binding with a total of its class.
    Pool,
}

impl Kept {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Rate => "rate",
            Self::InFlight => "in_flight",
            Self::Sockets => "sockets",
            Self::NoTarget => "no_target",
            Self::Share => "share",
            Self::Rest => "rest",
            Self::Young => "young",
            Self::Event => "event",
            Self::Held => "held",
            Self::Pool => "pool",
        }
    }

    pub const ALL: [Self; 10] = [
        Self::Rate,
        Self::InFlight,
        Self::Sockets,
        Self::NoTarget,
        Self::Share,
        Self::Rest,
        Self::Young,
        Self::Event,
        Self::Held,
        Self::Pool,
    ];
}

/// The time above, counted on the node's monotonic clock (ADR 0057,
/// section 2). Kept in memory: a process that restarts starts again.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Trigger {
    /// When the node was first seen above in this run of looks.
    above_since: Option<Duration>,
    /// When `m` was first seen unknown in this run of looks.
    unknown_since: Option<Duration>,
}

impl Trigger {
    /// How long the node has been above, as of the last look.
    pub fn above_for(&self, now: Duration) -> Option<Duration> {
        self.above_since.map(|s| now.saturating_sub(s))
    }
}

/// One move to start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Move<'a> {
    pub key: &'a str,
    pub target: &'a str,
    /// The target's estimated fill before the move, in thousandths.
    pub target_fill: u64,
}

/// The pass's answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Verdict<'a> {
    /// This node's fill, in thousandths; `None` without a room.
    pub s: Option<u64>,
    /// The cluster's fill; `None` when unknown.
    pub m: Option<u64>,
    /// Why nothing moves, if so.
    pub paused: Option<Pause>,
    /// For how long the node has been above; `None` when it is not.
    pub above_for: Option<Duration>,
    /// The move to start, at most one a pass.
    pub start: Option<Move<'a>>,
    /// The reasons something was held back in this pass, each once.
    pub kept: Vec<Kept>,
}

/// A fill in thousandths of `count` out of `capacity`, rounded down; 1000
/// with no capacity.
fn ratio(count: u128, capacity: u128) -> u128 {
    (count * 1000).checked_div(capacity).unwrap_or(1000)
}

fn fill_of(l: &RoomLoad) -> Option<(u64, u64)> {
    Some((l.load.actors, l.actor_room?))
}

/// The cluster fill `m` over this node (`actors`, `room`) and the peers'
/// `(actors, room)`: `1000 * Σ actors / Σ (actors + room)`, rounded down.
pub fn cluster_fill(local: (u64, u64), peers: &[(u64, u64)]) -> u64 {
    let (a, c) = peers
        .iter()
        .chain([&local])
        .fold((0u128, 0u128), |(a, c), (x, r)| {
            (a + u128::from(*x), c + u128::from(*x) + u128::from(*r))
        });
    u64::try_from(ratio(a, c)).unwrap_or(1000)
}

/// Whether a node at fill `s` is above (ADR 0057, section 2): at the floor
/// or more, above `m`, and more than 25 % above one of `peers`' fills.
pub fn above(s: u64, m: u64, peers: impl IntoIterator<Item = u64>) -> bool {
    s >= FLOOR
        && s > m
        && peers
            .into_iter()
            .any(|c| u128::from(s) * 4 > u128::from(c) * 5)
}

/// Whether a peer with `actors` and `room`, `k` moves already started
/// toward it, stays at or under `g` (thousandths) with one more, and this
/// node's share of its gap over `n` nodes is not used up: `(target ok,
/// share ok)`.
pub fn room_for_one(actors: u64, room: u64, k: u64, g: u64, n: u64) -> (bool, bool) {
    let cap = u128::from(actors) + u128::from(room);
    let (actors, k, g) = (u128::from(actors), u128::from(k), u128::from(g));
    let fits = (actors + k + 1) * 1000 <= g * cap;
    let t = g * cap / 1000;
    let share = t.saturating_sub(actors) / u128::from(n.saturating_sub(1).max(1));
    (fits, k < share)
}

/// The decision of one pass, for one app. `peers` are the live peers of
/// this node's app; `now` is this node's monotonic clock, `trigger` the
/// time above kept between passes. The caller charges the budget and `k`
/// for the move it starts, and asks again when one ends.
#[allow(clippy::too_many_arguments)]
pub fn decide<'a>(
    local: Local<'_>,
    peers: &[Peer<'a>],
    held: &[Held<'a>],
    budget: Budget,
    trigger: &mut Trigger,
    now: Duration,
    rebalance: super::Settings,
    settings: Settings,
) -> Verdict<'a> {
    let s = local.actor_room.map(|r| {
        u64::try_from(ratio(
            u128::from(local.actors),
            u128::from(local.actors) + u128::from(r),
        ))
        .unwrap_or(1000)
    });
    let mut verdict = Verdict {
        s,
        m: None,
        paused: None,
        above_for: None,
        start: None,
        kept: Vec::new(),
    };
    let view: Vec<super::Peer<'a>> = peers.iter().map(|p| p.node).collect();
    if let Some(why) = rebalance_pause(&local.node, &view, rebalance) {
        *trigger = Trigger::default();
        verdict.paused = Some(Pause::Rebalance(why));
        return verdict;
    }
    // The nodes that count: this one and every live peer of the app.
    let loads: Option<Vec<(u64, u64)>> = peers
        .iter()
        .map(|p| p.usable.as_ref().and_then(fill_of))
        .collect();
    let (Some(s), Some(room), Some(loads)) = (s, local.actor_room, loads) else {
        let since = *trigger.unknown_since.get_or_insert(now);
        if now.saturating_sub(since) >= settings.unknown_for {
            trigger.above_since = None;
        }
        verdict.paused = Some(Pause::Unknown);
        verdict.above_for = trigger.above_for(now);
        return verdict;
    };
    trigger.unknown_since = None;
    let m = cluster_fill((local.actors, room), &loads);
    verdict.m = Some(m);
    let fills = || {
        loads.iter().map(|(a, r)| {
            u64::try_from(ratio(u128::from(*a), u128::from(*a) + u128::from(*r))).unwrap_or(1000)
        })
    };
    if !above(s, m, fills()) {
        trigger.above_since = None;
        return verdict;
    }
    let since = *trigger.above_since.get_or_insert(now);
    let above_for = now.saturating_sub(since);
    verdict.above_for = Some(above_for);
    if local.homing {
        verdict.paused = Some(Pause::Homing);
        return verdict;
    }
    if above_for < settings.above_for {
        return verdict;
    }
    // The node's own limits.
    let node_kept = if budget.in_flight >= budget.in_flight_max {
        Some(Kept::InFlight)
    } else if budget.since_start.is_some_and(|t| t < settings.start_every) {
        Some(Kept::Rate)
    } else if budget.sockets_left <= 0 {
        Some(Kept::Sockets)
    } else {
        None
    };
    if let Some(why) = node_kept {
        verdict.kept.push(why);
        return verdict;
    }
    // What the node keeps once its moves under way are done: those actors
    // are given already, and only what it holds above without them may
    // still go (section 3). They stay in `m`, resident here until then, and
    // in the time above, so a move that fails loses neither.
    let s = u64::try_from(ratio(
        u128::from(local.actors.saturating_sub(local.leaving)),
        u128::from(local.actors) + u128::from(room),
    ))
    .unwrap_or(1000);
    if !above(s, m, fills()) {
        verdict.kept.push(Kept::InFlight);
        return verdict;
    }
    let n = peers.len() as u64 + 1;
    let g = m.min(s * 4 / 5);
    // The peers that may receive an actor of any class, with the estimate
    // and the share, before an actor's own pools.
    struct Target<'a> {
        node: &'a str,
        estimate: u64,
        fits: bool,
        share: bool,
        claims: &'a [(&'a str, u32)],
    }
    let targets: Vec<Target<'a>> = peers
        .iter()
        .filter(|p| {
            let n = &p.node;
            p.word
                && n.drain == Some(DrainState::Serving)
                && !n.drain_requested
                && n.reachable
                && n.can_take
                && n.serving_for.is_some_and(|t| t >= rebalance.settle)
                && has_room(n.load)
                && !n.failed
        })
        .filter_map(|p| {
            let (actors, room) = p.node.load.as_ref().and_then(fill_of)?;
            let (fits, share) = room_for_one(actors, room, p.sent, g, n);
            let estimate = ratio(
                u128::from(actors) + u128::from(p.sent),
                u128::from(actors) + u128::from(room),
            );
            Some(Target {
                node: p.node.node,
                estimate: u64::try_from(estimate).unwrap_or(1000),
                fits,
                share,
                claims: p.claims,
            })
        })
        .collect();
    let mut order: Vec<&Held<'a>> = held.iter().filter(|h| !h.fixed).collect();
    order.sort_unstable_by_key(|h| (h.sockets, h.key));
    let mut kept: Vec<Kept> = Vec::new();
    for h in order {
        let why = if h.busy {
            Some(Kept::Held)
        } else if h.in_event {
            Some(Kept::Event)
        } else if h.resident_for < settings.resident_for {
            Some(Kept::Young)
        } else if h.taken.is_some_and(|t| t < settings.rest) {
            Some(Kept::Rest)
        } else if h.sockets > MAX_SOCKETS {
            Some(Kept::Sockets)
        } else {
            None
        };
        if let Some(why) = why {
            kept.push(why);
            continue;
        }
        let pooled = |t: &&Target<'_>| {
            h.pools
                .iter()
                .all(|b| t.claims.iter().any(|(c, n)| c == b && *n > 0))
        };
        let fitting: Vec<&Target<'a>> = targets.iter().filter(|t| t.fits).collect();
        let shared: Vec<&Target<'a>> = fitting.iter().copied().filter(|t| t.share).collect();
        let mut able: Vec<&Target<'a>> = shared.iter().copied().filter(pooled).collect();
        if able.is_empty() {
            kept.push(if fitting.is_empty() {
                Kept::NoTarget
            } else if shared.is_empty() {
                Kept::Share
            } else {
                Kept::Pool
            });
            continue;
        }
        // Placement's choice: the two highest weights, then the lower
        // estimated fill, then the higher weight.
        able.sort_unstable_by(|a, b| {
            (weight(h.key, b.node), b.node).cmp(&(weight(h.key, a.node), a.node))
        });
        able.truncate(2);
        let Some(t) = able.iter().min_by(|a, b| {
            a.estimate
                .cmp(&b.estimate)
                .then_with(|| (weight(h.key, b.node), b.node).cmp(&(weight(h.key, a.node), a.node)))
        }) else {
            continue;
        };
        verdict.start = Some(Move {
            key: h.key,
            target: t.node,
            target_fill: t.estimate,
        });
        break;
    }
    kept.sort_unstable();
    kept.dedup();
    verdict.kept = kept;
    verdict
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests;
