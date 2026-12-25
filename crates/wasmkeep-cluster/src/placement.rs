//! Pure ADR 0041 placement policy: the rooms a node publishes, the
//! sender's decision and the receiver's arrival check. No I/O.

use crate::membership::{DrainState, Load};
use std::{collections::BTreeMap, time::Duration};

/// P1's room fields alongside the existing heartbeat load. Rooms are per
/// app, already bounded by the process; this module never recomputes them.
#[derive(Clone, Copy, Debug)]
pub struct RoomLoad {
    pub load: Load,
    pub actor_room: Option<u64>,
    pub socket_room: Option<u64>,
}

impl From<Load> for RoomLoad {
    fn from(load: Load) -> Self {
        Self {
            load,
            actor_room: load.actor_room,
            socket_room: load.socket_room,
        }
    }
}

/// `actor_room` (ADR 0041, section 2): how many more residents an app may
/// have on this node now. `cap` is its own `max-resident` (the process
/// limit if unset), `floor` its `min-resident` in the process's pool (0
/// alone), `limit` the pool's limit and `process` the residents of every
/// app of the process: `min(cap - actors, max(floor - actors, limit -
/// process))`, each difference stopping at 0. An app below its floor may
/// evict another app's idle resident, so a full process is not full for it.
pub fn actor_room(actors: u64, cap: u64, floor: u64, limit: u64, process: u64) -> u64 {
    cap.saturating_sub(actors).min(
        floor
            .saturating_sub(actors)
            .max(limit.saturating_sub(process)),
    )
}

/// `socket_room` (ADR 0041, section 2): `min(app ceiling - app sockets,
/// node ceiling - process sockets)`, stopping at 0.
pub fn socket_room(app_ceiling: u64, app_sockets: u64, node_ceiling: u64, process: u64) -> u64 {
    app_ceiling
        .saturating_sub(app_sockets)
        .min(node_ceiling.saturating_sub(process))
}

/// A fill in thousandths, rounded down: `count * 1000 / (count + room)`,
/// 1000 when there is no room at all (ADR 0041, section 2).
pub fn fill(count: u64, room: u64) -> u64 {
    u64::try_from(ratio(u128::from(count), capacity(count, room))).unwrap_or(1000)
}

#[derive(Clone, Copy, Debug)]
pub struct Local<'a> {
    pub node: &'a str,
    pub app: &'a str,
    pub place: bool,
    /// Read from memory for this decision, not from a heartbeat.
    pub load: RoomLoad,
}

#[derive(Clone, Copy, Debug)]
pub struct Peer<'a> {
    pub node: &'a str,
    pub app: &'a str,
    pub live: bool,
    pub drain: Option<DrainState>,
    pub drain_requested: bool,
    pub suspected: bool,
    pub reachable: bool,
    pub place: bool,
    pub load: Option<RoomLoad>,
    /// Identity of the heartbeat (not its wall-clock timestamp).
    pub heartbeat: &'a str,
    /// Elapsed on the sender's monotonic clock since FIRST observation.
    pub age: Duration,
    pub backoff_remaining: Duration,
    /// Elapsed locally since accepting a placement from this peer.
    pub accepted_age: Option<Duration>,
}

/// One sender's credit ledger, independent of every other sender.
/// The view supplies the current heartbeat identity; a repeated read does
/// not reset credit. A new identity starts at zero, even with identical load.
#[derive(Clone, Debug, Default)]
pub struct Budget(BTreeMap<String, (String, u64)>);

impl Budget {
    pub fn sent(&self, node: &str, heartbeat: &str) -> u64 {
        self.0
            .get(node)
            .filter(|(h, _)| h == heartbeat)
            .map_or(0, |(_, k)| *k)
    }

    /// Charge a chosen attempt, including refused/unsent/ambiguous attempts.
    /// Callers serialize decision + charge and supply only their current
    /// observed heartbeat, never a historical heartbeat replay.
    pub fn charge(&mut self, node: &str, heartbeat: &str) {
        let k = self.sent(node, heartbeat).saturating_add(1);
        self.0.insert(node.into(), (heartbeat.into(), k));
    }

    /// Keeps the credit of the nodes `keep` names, forgetting the others
    /// (nodes gone from the view): a node seen again has a new heartbeat,
    /// whose credit starts at zero anyway.
    pub fn retain(&mut self, mut keep: impl FnMut(&str) -> bool) {
        self.0.retain(|node, _| keep(node));
    }

    /// The nodes with credit kept.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    Floor,
    Band,
    Budget,
    NoCandidate,
    Disabled,
    Lighter,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision<'a> {
    Keep(Reason),
    Forward { node: &'a str, reason: Reason },
}

/// The caller has established an unforwarded, placeable wake of an unowned
/// actor and can sign its hop (ADR sections 1 and 8). `key` is the encoded
/// actor address. `peers` contains one entry per node id in the app's view.
/// No I/O, clock read or credit mutation; charge a Forward before sending.
pub fn decide<'a>(
    local: Local<'_>,
    peers: &[Peer<'a>],
    key: &str,
    period: Duration,
    budget: &Budget,
) -> Decision<'a> {
    if !local.place {
        return Decision::Keep(Reason::Disabled);
    }
    let Some(room) = local.load.actor_room else {
        return Decision::Keep(Reason::NoCandidate);
    };
    let s = ratio(
        u128::from(local.load.load.actors),
        capacity(local.load.load.actors, room),
    );
    if s < 200 {
        return Decision::Keep(Reason::Floor);
    }

    // N includes every same-app node announcing place, even one currently
    // ineligible as a destination. Count this sender exactly once.
    let others: std::collections::BTreeSet<_> = peers
        .iter()
        .filter(|p| p.node != local.node && p.app == local.app && p.place)
        .map(|p| p.node)
        .collect();
    let mut candidates: Vec<_> = peers
        .iter()
        .filter_map(|p| {
            if p.node == local.node
                || p.app != local.app
                || !p.live
                || p.drain != Some(DrainState::Serving)
                || p.drain_requested
                || p.suspected
                || !p.reachable
                || !p.place
                || p.age >= period.saturating_mul(3)
                || !p.backoff_remaining.is_zero()
                || p.accepted_age
                    .is_some_and(|age| age < period.saturating_mul(3))
            {
                return None;
            }
            let l = p.load?;
            let cap = capacity(l.load.actors, l.actor_room?);
            if ratio(
                u128::from(l.load.sockets),
                capacity(l.load.sockets, l.socket_room?),
            ) >= 800
            {
                return None;
            }
            let k = u128::from(budget.sent(p.node, p.heartbeat));
            let estimate = ratio(u128::from(l.load.actors) + k, cap);
            Some((
                p,
                weight(key, p.node),
                estimate,
                cap,
                k,
                u128::from(l.load.actors),
            ))
        })
        .collect();
    // Same total ordering as [`best`], including the
    // node-id fallback for hash collisions. The third peer is never tried.
    candidates.sort_unstable_by(|a, b| (b.1, b.0.node).cmp(&(a.1, a.0.node)));
    candidates.truncate(2);
    let Some(&(p, _, c, cap, k, actors)) = candidates.iter().min_by(|a, b| {
        a.2.cmp(&b.2)
            .then_with(|| (b.1, b.0.node).cmp(&(a.1, a.0.node)))
    }) else {
        return Decision::Keep(Reason::NoCandidate);
    };
    if s * 4 <= c * 5 {
        return Decision::Keep(Reason::Band);
    }
    let t = s * 4 * cap / 5000;
    // A candidate implies N-1 >= 1. max(1) also makes malformed caller
    // input harmless; all arithmetic uses u128 to preserve u64 load counts.
    let limit = t.saturating_sub(actors) / (others.len() as u128).max(1);
    if k >= limit {
        return Decision::Keep(Reason::Budget);
    }
    Decision::Forward {
        node: p.node,
        reason: Reason::Lighter,
    }
}

/// The pure receiver policy; other admission gates remain the caller's job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arrival {
    Accept,
    InvalidMark,
    NoReturn,
    Capacity,
}

/// `sender_fill` is the parsed whole-number placed mark. `verified` means
/// the hop signature checked AND covered that value and sender identity.
/// No signature verification or request-path wiring happens here (P4).
/// Read `load` live and serialize this check with reserving the actor slot.
/// `sent_age` is elapsed on this receiver's monotonic clock since its last
/// send to this sender, regardless of that send's answer.
pub fn receive(
    load: RoomLoad,
    sender_fill: u64,
    verified: bool,
    sent_age: Option<Duration>,
    period: Duration,
) -> Arrival {
    if !verified || !(200..=1000).contains(&sender_fill) {
        return Arrival::InvalidMark;
    }
    if sent_age.is_some_and(|age| age < period.saturating_mul(3)) {
        return Arrival::NoReturn;
    }
    let Some(room) = load.actor_room else {
        return Arrival::Capacity;
    };
    let t = u128::from(sender_fill) * 4 * capacity(load.load.actors, room) / 5000;
    if u128::from(load.load.actors) + 1 > t {
        Arrival::Capacity
    } else {
        Arrival::Accept
    }
}

/// The pair kept apart by default (ADR 0041, amendment of 2026-11-22):
/// the broadcast SDKs' pusher and room, under their default class names
/// (ADR 0040, section 13). The room `room/lobby` has the pusher
/// `pusher/lobby`.
pub const DEFAULT_APART: (&str, &str) = ("pusher", "room");

/// The class whose actor of the same name `class`'s actor is kept apart
/// from (ADR 0041, amendment of 2026-11-22), if any: the other class of
/// [`DEFAULT_APART`], when `classes` (the version's) has both. Symmetric:
/// `room/x` and `pusher/x` are kept apart from each other. The built-in
/// pair alone: [`Asked::companion`] is the rule with a version's own
/// entries.
pub fn companion(classes: &[&str], class: &str) -> Option<&'static str> {
    let (a, b) = DEFAULT_APART;
    if !(classes.contains(&a) && classes.contains(&b)) {
        return None;
    }
    match class {
        c if c == a => Some(b),
        c if c == b => Some(a),
        _ => None,
    }
}

/// Where a wake-up of an actor kept apart from a companion goes instead
/// of here (ADR 0041, amendment of 2026-11-22). `companion_here`: this
/// node holds the companion now. `eligible`: the peers a drain chooses
/// from (ADR 0014; never this node). `None` means wake here as usual: the
/// companion is not held here, or no peer can take it (one node alive,
/// every peer draining or suspected). It never refuses a wake-up.
pub fn apart<'a>(companion_here: bool, eligible: &[&'a str], key: &str) -> Option<&'a str> {
    if !companion_here {
        return None;
    }
    best(key, eligible.iter().copied())
}

/// The drain's choice (ADR 0014) for an actor kept apart from companions
/// held by the nodes `avoid`: the rendezvous choice among `eligible`
/// without them, or among all of them when that leaves none (fall back,
/// never refuse). With nothing to avoid, the drain's plain choice.
pub fn peer_apart<'a>(eligible: &[&'a str], key: &str, avoid: &[&str]) -> Option<&'a str> {
    best(key, eligible.iter().copied().filter(|p| !avoid.contains(p)))
        .or_else(|| best(key, eligible.iter().copied()))
}

/// The class whose actors wake spread over the live nodes by default (ADR
/// 0040, amendment of 2026-11-22): the broadcast SDKs' edge, under its
/// default class name, in a version that also has the pair of
/// [`DEFAULT_APART`]. Edges are named `<room>.e<k>`, so each edge of a
/// room has its own address and its own rendezvous choice.
pub const DEFAULT_SPREAD: &str = "edge";

/// Whether `class`'s actors wake spread over the live nodes (ADR 0040,
/// amendment of 2026-11-22): [`DEFAULT_SPREAD`], when `classes` (the
/// version's) also has the room and its pusher. The built-in class alone:
/// [`Asked::spreads`] is the rule with a version's own entries.
pub fn spreads(classes: &[&str], class: &str) -> bool {
    let (a, b) = DEFAULT_APART;
    class == DEFAULT_SPREAD
        && classes.contains(&DEFAULT_SPREAD)
        && classes.contains(&a)
        && classes.contains(&b)
}

/// Where a wake-up of a spread actor goes instead of here (ADR 0040,
/// amendment of 2026-11-22): the rendezvous choice for `key` over this node
/// (`here`) and the peers a drain chooses from (`eligible`, ADR 0014, never
/// this node). The same set gives the same node from whichever node wakes
/// the actor. `None` means wake here: this node is the choice, or no peer
/// can take it. It never refuses a wake-up.
pub fn spread<'a>(here: &str, eligible: &[&'a str], key: &str) -> Option<&'a str> {
    let chosen = best(key, eligible.iter().copied().chain([here]))?;
    if chosen == here {
        return None;
    }
    eligible.iter().copied().find(|p| *p == chosen)
}

/// An `apart` entry naming no class: the class is kept apart from nothing,
/// which also turns the built-in pair off for it. Never a class name (a
/// class starts with a letter).
pub const APART_NONE: &str = "-";

/// What a version asks of placement for its own class names (ADR 0043,
/// section 2; manifest format 8): the per-class keys `apart-from` and
/// `spread` of `wasmkeep.toml`. Empty, the built-in rules alone apply
/// ([`companion`], [`spreads`]), and the version keeps its older format.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Asked {
    /// A class, and the class whose actor of the same name its actor is
    /// kept apart from, or [`APART_NONE`]. The relation is symmetric, so
    /// one entry is enough for a pair.
    pub apart: BTreeMap<String, String>,
    /// A class, and whether its actors wake spread over the live nodes.
    pub spread: BTreeMap<String, bool>,
}

impl Asked {
    /// Nothing asked: the built-in rules alone.
    pub fn is_empty(&self) -> bool {
        self.apart.is_empty() && self.spread.is_empty()
    }

    /// Whether the entries make sense for a version whose classes `has`
    /// answers for. Every entry is for a class of the version. An `apart`
    /// entry names another class of it, or [`APART_NONE`]. A class is in
    /// one pair at most: a wake-up looks for one companion.
    ///
    /// # Errors
    /// The class of the first entry that does not, and why.
    pub fn check(&self, has: impl Fn(&str) -> bool) -> Result<(), (String, String)> {
        let mut partner: BTreeMap<&str, &str> = BTreeMap::new();
        for (class, other) in &self.apart {
            let refuse = |why: String| Err((class.clone(), why));
            if !has(class) {
                return refuse(
                    "a class to keep apart from, for a class this version does not have".into(),
                );
            }
            if other == APART_NONE {
                continue;
            }
            if other == class || !has(other) {
                return refuse(format!(
                    "apart from {other:?}: not another class of this version"
                ));
            }
            for (a, b) in [
                (class.as_str(), other.as_str()),
                (other.as_str(), class.as_str()),
            ] {
                if let Some(was) = partner.insert(a, b)
                    && was != b
                {
                    return refuse(format!(
                        "apart from {other:?}: {a} is already kept apart from {was}, and a class \
                         is kept apart from one class at most"
                    ));
                }
            }
        }
        for (class, other) in &self.apart {
            if other == APART_NONE
                && let Some(by) = partner.get(class.as_str())
            {
                return Err((
                    class.clone(),
                    format!("apart from no class, while {by} is kept apart from it"),
                ));
            }
        }
        if let Some(class) = self.spread.keys().find(|class| !has(class)) {
            return Err((
                class.clone(),
                "spread, for a class this version does not have".into(),
            ));
        }
        // Not both rules for one class: the spread choice could be the
        // node that holds the companion. The built-in pair counts.
        let (a, b) = DEFAULT_APART;
        let said = |c: &str| self.apart.iter().any(|(k, o)| k == c || o == c);
        let built_in = has(a) && has(b) && !said(a) && !said(b);
        for (class, on) in &self.spread {
            let other = partner
                .get(class.as_str())
                .copied()
                .or_else(|| match class.as_str() {
                    c if built_in && c == a => Some(b),
                    c if built_in && c == b => Some(a),
                    _ => None,
                });
            if let (true, Some(other)) = (*on, other) {
                return Err((
                    class.clone(),
                    format!(
                        "spread, and kept apart from {other}: a class takes one of the two rules"
                    ),
                ));
            }
        }
        Ok(())
    }

    /// The entries whose classes `has` still answers for: what a deploy
    /// that changes the class table keeps of the version before.
    #[must_use]
    pub fn kept(&self, has: impl Fn(&str) -> bool) -> Self {
        Self {
            apart: self
                .apart
                .iter()
                .filter(|(c, o)| has(c) && (o.as_str() == APART_NONE || has(o)))
                .map(|(c, o)| (c.clone(), o.clone()))
                .collect(),
            spread: self
                .spread
                .iter()
                .filter(|(c, _)| has(c))
                .map(|(c, on)| (c.clone(), *on))
                .collect(),
        }
    }

    /// The class whose actor of the same name `class`'s actor is kept
    /// apart from, in a version with the classes `classes`: the other
    /// class of the pair an entry names, in either direction. Without
    /// one, the built-in pair ([`companion`]), unless an entry is for
    /// either of its classes or names one: an entry replaces the built-in
    /// pair for both. An entry naming a class the version lacks names
    /// nothing.
    pub fn companion(&self, classes: &[&str], class: &str) -> Option<String> {
        let has = |c: &str| classes.contains(&c);
        let named = self
            .apart
            .iter()
            .filter(|(c, o)| c != o && o.as_str() != APART_NONE && has(c) && has(o))
            .find_map(|(c, o)| match () {
                () if c == class => Some(o.clone()),
                () if o == class => Some(c.clone()),
                () => None,
            });
        if named.is_some() {
            return named;
        }
        let other = companion(classes, class)?;
        let said = |c: &str| self.apart.iter().any(|(k, o)| k == c || o == c);
        (!said(class) && !said(other)).then(|| other.to_owned())
    }

    /// Whether `class`'s actors wake spread over the live nodes, in a
    /// version with the classes `classes`: what its entry says, or the
    /// built-in rule ([`spreads`]) without one. Never for a class kept
    /// apart from another ([`Self::companion`]): its spread choice could
    /// be the node that holds its companion. [`Self::check`] refuses the
    /// two keys on one class; this covers an `edge` an entry pairs.
    pub fn spreads(&self, classes: &[&str], class: &str) -> bool {
        let on = match self.spread.get(class) {
            Some(on) => *on && classes.contains(&class),
            None => spreads(classes, class),
        };
        on && self.companion(classes, class).is_none()
    }
}

/// Rendezvous (highest random weight) choice among `nodes` for `key`: every
/// node picks the same one for the same key, and keys spread evenly; when a
/// candidate leaves, only its keys move (ADR 0014). Ties by node id.
pub fn best<'a>(key: &str, nodes: impl Iterator<Item = &'a str>) -> Option<&'a str> {
    nodes.max_by_key(|node| (weight(key, node), *node))
}

fn capacity(count: u64, room: u64) -> u128 {
    u128::from(count) + u128::from(room)
}
fn ratio(count: u128, capacity: u128) -> u128 {
    (count * 1000).checked_div(capacity).unwrap_or(1000)
}

/// FNV-1a (stable across processes and Rust versions), then SplitMix64's
/// finalizer so similar ids still spread. Golden unit vectors hold it.
pub(crate) fn weight(key: &str, node: &str) -> u64 {
    let mut h = key
        .bytes()
        .chain([0])
        .chain(node.bytes())
        .fold(0xcbf2_9ce4_8422_2325_u64, |h, b| {
            (h ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3)
        });
    h = (h ^ (h >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h = (h ^ (h >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests;
