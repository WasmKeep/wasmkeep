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
    /// The moves in flight are used up.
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
    let fills = loads.iter().map(|(a, r)| {
        u64::try_from(ratio(u128::from(*a), u128::from(*a) + u128::from(*r))).unwrap_or(1000)
    });
    if !above(s, m, fills) {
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
mod tests {
    use super::*;
    use crate::membership::Load;

    const S: Duration = Duration::from_secs(1);
    const MIN5: Duration = Duration::from_secs(300);

    fn rsettings() -> super::super::Settings {
        super::super::Settings::for_period(Duration::from_secs(3))
    }
    fn local(actors: u64, cap: u64) -> Local<'static> {
        Local {
            node: super::super::Local {
                node: "a",
                version: "0.17.0",
                on: true,
                draining: false,
                lease_valid: true,
                away: &[],
            },
            actors,
            actor_room: Some(cap - actors),
            homing: false,
        }
    }
    fn room(actors: u64, cap: u64) -> RoomLoad {
        RoomLoad {
            load: Load {
                actors,
                ..Load::default()
            },
            actor_room: Some(cap - actors),
            socket_room: Some(1000),
        }
    }
    fn peer(node: &'static str, actors: u64, cap: u64) -> Peer<'static> {
        Peer {
            node: super::super::Peer {
                node,
                version: "0.17.0",
                drain: Some(DrainState::Serving),
                drain_requested: false,
                reachable: true,
                serving_for: Some(S * 600),
                can_take: true,
                load: Some(room(actors, cap)),
                failed: false,
            },
            usable: Some(room(actors, cap)),
            word: true,
            sent: 0,
            claims: &[],
        }
    }
    fn held(key: &'static str) -> Held<'static> {
        Held {
            key,
            resident_for: S * 600,
            taken: None,
            fixed: false,
            busy: false,
            in_event: false,
            sockets: 0,
            pools: &[],
        }
    }
    fn budget() -> Budget {
        Budget {
            in_flight: 0,
            in_flight_max: super::super::IN_FLIGHT,
            sockets_left: super::super::SOCKETS_PER_PERIOD,
            since_start: None,
        }
    }
    /// One pass at `now` with a trigger already above since 0.
    fn run_at(
        l: Local<'static>,
        peers: &[Peer<'static>],
        held: &[Held<'static>],
        b: Budget,
        now: Duration,
    ) -> Verdict<'static> {
        let mut t = Trigger::default();
        let _ = decide(
            l,
            peers,
            held,
            b,
            &mut t,
            Duration::ZERO,
            rsettings(),
            Settings::default(),
        );
        decide(
            l,
            peers,
            held,
            b,
            &mut t,
            now,
            rsettings(),
            Settings::default(),
        )
    }
    fn run(l: Local<'static>, peers: &[Peer<'static>], held: &[Held<'static>]) -> Verdict<'static> {
        run_at(l, peers, held, budget(), MIN5)
    }

    #[test]
    fn the_floor_the_mean_and_the_margin_at_their_integer_edges() {
        // Floor: 199 never, 200 may.
        assert!(!above(199, 0, [0]));
        assert!(above(200, 0, [0]));
        // Above the mean, strictly.
        assert!(!above(500, 500, [0]));
        assert!(above(501, 500, [0]));
        // The margin: s*4 > c*5. 500 vs 400: 2000 > 2000 is false.
        assert!(!above(500, 450, [400]));
        assert!(above(501, 450, [400]));
        // Against any one peer, the lightest decides.
        assert!(above(600, 500, [590, 100]));
        assert!(!above(600, 500, [590, 480]));
    }

    #[test]
    fn the_cluster_fill_weighs_unequal_capacities() {
        // 900 of 1000 and 100 of 100: 1000 / 1100.
        assert_eq!(cluster_fill((900, 100), &[(100, 0)]), 909);
        // Rounded down.
        assert_eq!(cluster_fill((1, 2), &[]), 333);
        assert_eq!(cluster_fill((0, 0), &[]), 1000);
        // N - 1 equal nodes and an empty joiner: (N-1)/N of their fill.
        for n in 2u64..=8 {
            let peers: Vec<(u64, u64)> = (0..n - 2).map(|_| (600, 400)).collect();
            let mut all = peers.clone();
            all.push((0, 1000));
            assert_eq!(cluster_fill((600, 400), &all), 600 * (n - 1) / n);
            // Every full node is above against the joiner, whatever N.
            assert!(above(600, 600 * (n - 1) / n, [0]));
        }
    }

    #[test]
    fn the_estimate_and_the_share_round_down_and_a_share_of_zero_moves_nothing() {
        // g 500 of a 1000 target at 400, N = 2: t 500, share 100.
        assert_eq!(room_for_one(400, 600, 0, 500, 2), (true, true));
        assert_eq!(room_for_one(400, 600, 99, 500, 2), (true, true));
        assert_eq!(room_for_one(400, 600, 100, 500, 2), (false, false));
        // N = 3: the share is half the gap.
        assert_eq!(room_for_one(400, 600, 49, 500, 3), (true, true));
        assert_eq!(room_for_one(400, 600, 50, 500, 3), (true, false));
        // A gap under N - 1 residents: fits, share 0.
        assert_eq!(room_for_one(499, 501, 0, 500, 3), (true, false));
        // At g already: neither.
        assert_eq!(room_for_one(500, 500, 0, 500, 2), (false, false));
    }

    #[test]
    fn a_full_node_moves_its_actors_to_the_light_peer_after_five_minutes() {
        let l = local(600, 1000);
        let peers = [peer("b", 600, 1000), peer("c", 0, 1000)];
        let v = run(l, &peers, &[held("t/a/k/x")]);
        assert_eq!((v.s, v.m), (Some(600), Some(400)));
        assert_eq!(v.paused, None);
        assert_eq!(v.start.map(|m| m.target), Some("c"));
        // Before the 300 s: above, nothing started.
        let v = run_at(l, &peers, &[held("t/a/k/x")], budget(), MIN5 - S);
        assert_eq!(v.above_for, Some(MIN5 - S));
        assert_eq!(v.start, None);
    }

    #[test]
    fn the_time_above_is_broken_by_one_look_not_above_and_kept_through_a_late_heartbeat() {
        let l = local(600, 1000);
        let peers = [peer("b", 0, 1000)];
        let (rs, ls) = (rsettings(), Settings::default());
        let mut t = Trigger::default();
        let held = [held("t/a/k/x")];
        decide(l, &peers, &held, budget(), &mut t, Duration::ZERO, rs, ls);
        // A peer's heartbeat late, still usable, its fresh load gone: the
        // count goes on (no target, though).
        let mut late = peers;
        late[0].node.load = None;
        let v = decide(l, &late, &held, budget(), &mut t, S * 200, rs, ls);
        assert_eq!(v.above_for, Some(S * 200));
        // A suspected peer: no pause, no new count.
        let mut sus = peers;
        sus[0].node.failed = true;
        let v = decide(l, &sus, &held, budget(), &mut t, S * 300, rs, ls);
        assert_eq!(
            (v.paused, v.start, v.kept.as_slice()),
            (None, None, &[Kept::NoTarget][..])
        );
        let v = decide(l, &peers, &held, budget(), &mut t, S * 301, rs, ls);
        assert!(v.start.is_some());
        // One look not above starts it again.
        let even = [peer("b", 600, 1000)];
        let v = decide(l, &even, &held, budget(), &mut t, S * 302, rs, ls);
        assert_eq!(v.above_for, None);
        let v = decide(l, &peers, &held, budget(), &mut t, S * 303, rs, ls);
        assert_eq!((v.above_for, v.start), (Some(Duration::ZERO), None));
    }

    #[test]
    fn unknown_pauses_and_restarts_the_count_only_after_sixty_seconds() {
        let l = local(600, 1000);
        let peers = [peer("b", 0, 1000)];
        let mut stale = peers;
        stale[0].usable = None;
        let (rs, ls) = (rsettings(), Settings::default());
        let held = [held("t/a/k/x")];
        let mut t = Trigger::default();
        decide(l, &peers, &held, budget(), &mut t, Duration::ZERO, rs, ls);
        let v = decide(l, &stale, &held, budget(), &mut t, S * 100, rs, ls);
        assert_eq!(v.paused, Some(Pause::Unknown));
        let v = decide(l, &stale, &held, budget(), &mut t, S * 159, rs, ls);
        assert_eq!(v.above_for, Some(S * 159));
        let v = decide(l, &peers, &held, budget(), &mut t, S * 300, rs, ls);
        assert!(v.start.is_some(), "59 s unknown kept the count");
        // 60 s unknown: started again.
        let mut t = Trigger::default();
        decide(l, &peers, &held, budget(), &mut t, Duration::ZERO, rs, ls);
        decide(l, &stale, &held, budget(), &mut t, S * 100, rs, ls);
        decide(l, &stale, &held, budget(), &mut t, S * 160, rs, ls);
        let v = decide(l, &peers, &held, budget(), &mut t, S * 300, rs, ls);
        assert_eq!((v.above_for, v.start), (Some(Duration::ZERO), None));
        // No room of its own: unknown too.
        let mut l2 = l;
        l2.actor_room = None;
        assert_eq!(run(l2, &peers, &held).paused, Some(Pause::Unknown));
    }

    #[test]
    fn each_rebalance_pause_restarts_the_count_and_homing_does_not() {
        let peers = [peer("b", 0, 1000)];
        let held = [held("t/a/k/x")];
        let (rs, ls) = (rsettings(), Settings::default());
        static AWAY: [(&str, Duration); 1] = [("c", Duration::from_secs(5))];
        type Change = fn(&mut Local<'static>, &mut Peer<'static>);
        let cases: [(&str, Change); 5] = [
            ("off", |l, _| l.node.on = false),
            ("draining", |_, p| p.node.drain_requested = true),
            ("not_serving", |_, p| {
                p.node.drain = Some(DrainState::Draining)
            }),
            ("versions", |_, p| p.node.version = "0.16.1"),
            ("lease", |l, _| l.node.lease_valid = false),
        ];
        for (word, change) in cases {
            let (mut l, mut p) = (local(600, 1000), peers[0]);
            change(&mut l, &mut p);
            let mut t = Trigger::default();
            decide(
                local(600, 1000),
                &peers,
                &held,
                budget(),
                &mut t,
                Duration::ZERO,
                rs,
                ls,
            );
            let v = decide(l, &[p], &held, budget(), &mut t, S * 200, rs, ls);
            assert_eq!(v.paused.map(Pause::as_str), Some(word));
            let v = decide(
                local(600, 1000),
                &peers,
                &held,
                budget(),
                &mut t,
                S * 400,
                rs,
                ls,
            );
            assert_eq!(
                (v.above_for, v.start),
                (Some(Duration::ZERO), None),
                "{word}"
            );
        }
        // A node stopped a moment ago.
        let mut l = local(600, 1000);
        l.node.away = &AWAY;
        let v = run(l, &peers, &held);
        assert_eq!(v.paused.map(Pause::as_str), Some("not_serving"));
        // Homing: paused, the count kept.
        let mut t = Trigger::default();
        decide(
            local(600, 1000),
            &peers,
            &held,
            budget(),
            &mut t,
            Duration::ZERO,
            rs,
            ls,
        );
        let mut l = local(600, 1000);
        l.homing = true;
        let v = decide(l, &peers, &held, budget(), &mut t, S * 400, rs, ls);
        assert_eq!((v.paused, v.start), (Some(Pause::Homing), None));
        let v = decide(
            local(600, 1000),
            &peers,
            &held,
            budget(),
            &mut t,
            S * 401,
            rs,
            ls,
        );
        assert!(v.start.is_some());
    }

    #[test]
    fn each_condition_on_the_actor() {
        let l = local(600, 1000);
        let peers = [peer("b", 0, 1000)];
        let one = |h: Held<'static>| {
            let v = run(l, &peers, &[h]);
            v.start.map(|m| m.target).ok_or(v.kept)
        };
        assert_eq!(one(held("k")), Ok("b"));
        let mut h = held("k");
        h.fixed = true;
        assert_eq!(
            one(h),
            Err(vec![]),
            "a spread or kept-apart class is never looked at"
        );
        let mut h = held("k");
        h.busy = true;
        assert_eq!(one(h), Err(vec![Kept::Held]));
        let mut h = held("k");
        h.in_event = true;
        assert_eq!(one(h), Err(vec![Kept::Event]));
        let mut h = held("k");
        h.resident_for = MIN5 - Duration::from_millis(1);
        assert_eq!(one(h), Err(vec![Kept::Young]));
        h.resident_for = MIN5;
        assert_eq!(one(h), Ok("b"));
        let mut h = held("k");
        h.taken = Some(REST - Duration::from_millis(1));
        assert_eq!(one(h), Err(vec![Kept::Rest]));
        h.taken = Some(REST);
        assert_eq!(one(h), Ok("b"));
        let mut h = held("k");
        h.sockets = 101;
        assert_eq!(one(h), Err(vec![Kept::Sockets]));
        h.sockets = 100;
        assert_eq!(one(h), Ok("b"));
    }

    #[test]
    fn each_condition_on_the_target() {
        let l = local(600, 1000);
        let one = |p: Peer<'static>| {
            let v = run(l, &[p, peer("c", 600, 1000)], &[held("k")]);
            v.start.map(|m| m.target).ok_or(v.kept)
        };
        assert_eq!(one(peer("b", 0, 1000)), Ok("b"));
        let changes: [fn(&mut Peer<'static>); 8] = [
            |p| p.word = false,
            |p| p.node.reachable = false,
            |p| p.node.can_take = false,
            |p| p.node.serving_for = Some(Duration::from_secs(8)),
            |p| p.node.failed = true,
            |p| p.node.load = None,
            |p| {
                p.node.load = Some(RoomLoad {
                    socket_room: Some(0),
                    ..room(0, 1000)
                })
            },
            |p| p.node.load = Some(room(1000, 1000)),
        ];
        for (i, change) in changes.into_iter().enumerate() {
            let mut p = peer("b", 0, 1000);
            change(&mut p);
            assert_eq!(one(p), Err(vec![Kept::NoTarget]), "change {i}");
        }
    }

    #[test]
    fn a_target_stays_at_or_under_the_mean_and_eighty_percent_with_k() {
        // s 600, peers b at 600, c at 0: m 400, g min(400, 480) = 400; c
        // of 1000 takes up to 400, its share over N = 3 is 200.
        let l = local(600, 1000);
        let mut c = peer("c", 0, 1000);
        c.sent = 199;
        let v = run(l, &[peer("b", 600, 1000), c], &[held("k")]);
        assert_eq!(v.start.map(|m| m.target), Some("c"));
        c.sent = 200;
        let v = run(l, &[peer("b", 600, 1000), c], &[held("k")]);
        assert_eq!((v.start, v.kept.as_slice()), (None, &[Kept::Share][..]));
        // A peer at 399 of 1000 when g is 400, N = 2: fits one, share 0.
        let l = local(401, 1000);
        let v = run(l, &[peer("b", 399, 1000)], &[held("k")]);
        assert_eq!(v.m, Some(400));
        assert!(!above(401, 400, [399]));
        assert_eq!(v.start, None);
    }

    #[test]
    fn the_node_limits_on_the_clock() {
        let l = local(600, 1000);
        let peers = [peer("b", 0, 1000)];
        let h = [held("k")];
        let mut b = budget();
        b.since_start = Some(START_EVERY - Duration::from_millis(1));
        let v = run_at(l, &peers, &h, b, MIN5);
        assert_eq!((v.start, v.kept.as_slice()), (None, &[Kept::Rate][..]));
        b.since_start = Some(START_EVERY);
        assert!(run_at(l, &peers, &h, b, MIN5).start.is_some());
        let mut b = budget();
        b.in_flight = 2;
        assert_eq!(run_at(l, &peers, &h, b, MIN5).kept, vec![Kept::InFlight]);
        let mut b = budget();
        b.sockets_left = 0;
        assert_eq!(run_at(l, &peers, &h, b, MIN5).kept, vec![Kept::Sockets]);
        // Run many times within 3 s after a start: one start in all.
        let mut t = Trigger::default();
        let (rs, ls) = (rsettings(), Settings::default());
        decide(l, &peers, &h, budget(), &mut t, Duration::ZERO, rs, ls);
        let mut last: Option<Duration> = None;
        let mut starts = 0;
        for ms in (300_000..309_000).step_by(100) {
            let now = Duration::from_millis(ms);
            let b = Budget {
                since_start: last.map(|l| now - l),
                ..budget()
            };
            if decide(l, &peers, &h, b, &mut t, now, rs, ls)
                .start
                .is_some()
            {
                starts += 1;
                last = Some(now);
            }
        }
        assert_eq!(starts, 3, "9 s, one start per 3 s");
    }

    #[test]
    fn no_socket_first_then_by_socket_count_then_by_address() {
        let l = local(600, 1000);
        let peers = [peer("b", 0, 1000)];
        let mut x = held("t/a/k/a");
        x.sockets = 3;
        let mut y = held("t/a/k/b");
        y.sockets = 1;
        let z = held("t/a/k/z");
        let v = run(l, &peers, &[x, y, z]);
        assert_eq!(v.start.map(|m| m.key), Some("t/a/k/z"));
        let v = run(l, &peers, &[x, y]);
        assert_eq!(v.start.map(|m| m.key), Some("t/a/k/b"));
        let mut x2 = x;
        x2.sockets = 1;
        let v = run(l, &peers, &[y, x2]);
        assert_eq!(v.start.map(|m| m.key), Some("t/a/k/a"));
    }

    #[test]
    fn a_pool_with_a_total_needs_a_claim_on_the_target() {
        let l = local(600, 1000);
        let pools: &'static [&'static str] = &["db"];
        let mut h = held("k");
        h.pools = pools;
        let v = run(l, &[peer("b", 0, 1000)], &[h]);
        assert_eq!((v.start, v.kept.as_slice()), (None, &[Kept::Pool][..]));
        let zero: &'static [(&'static str, u32)] = &[("db", 0)];
        let mut b = peer("b", 0, 1000);
        b.claims = zero;
        assert_eq!(run(l, &[b], &[h]).kept, vec![Kept::Pool]);
        let one: &'static [(&'static str, u32)] = &[("db", 1)];
        b.claims = one;
        assert_eq!(run(l, &[b], &[h]).start.map(|m| m.target), Some("b"));
        // A class with no such binding goes anywhere.
        assert!(run(l, &[peer("b", 0, 1000)], &[held("k")]).start.is_some());
    }

    #[test]
    fn the_target_is_placements_choice_among_the_two_highest_weights() {
        let l = local(800, 1000);
        let peers = [
            peer("b", 100, 1000),
            peer("c", 200, 1000),
            peer("d", 0, 1000),
        ];
        for k in 0..100 {
            let key: &'static str = Box::leak(format!("t/a/k/x{k}").into_boxed_str());
            let v = run(l, &peers, &[held(key)]);
            let to = v.start.unwrap().target;
            let mut top: Vec<&str> = vec!["b", "c", "d"];
            top.sort_by_key(|n| std::cmp::Reverse((weight(key, n), *n)));
            top.truncate(2);
            let fill = |n: &str| match n {
                "b" => 100,
                "c" => 200,
                _ => 0,
            };
            let want = *top.iter().min_by_key(|n| fill(n)).unwrap();
            assert_eq!(to, want, "{key}");
        }
    }

    #[test]
    fn a_node_at_or_under_the_mean_never_gives() {
        let l = local(300, 1000);
        let v = run(l, &[peer("b", 900, 1000), peer("c", 0, 1000)], &[held("k")]);
        assert_eq!((v.above_for, v.start), (None, None));
    }
}
