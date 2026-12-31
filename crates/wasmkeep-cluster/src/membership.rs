//! Node discovery through the bucket: each node writes a heartbeat object,
//! `nodes/<node-id>`, every few seconds; everyone lists them to know which
//! nodes are alive and where to forward requests.
//!
//! A heartbeat's own fields are advisory: they drive placement and
//! forwarding, never ownership. Ownership is decided only by ownership
//! records and node leases (`crate::node_lease`), so a stale or missing
//! listing can cause a wasted forward, not two owners.
//!
//! Format 3 ([ADR 0020]) makes the heartbeat a node lease: its first three
//! lines are the lease (`crate::node_lease`: state, instance, `written_at`),
//! written conditionally, and the heartbeat's own fields follow from the id
//! line on ([`NodeInfo::payload`]). Every reader decodes it. The server
//! writes format 3 through its node lease (`crate::node_lease::NodeLease`),
//! with this module's [`Membership::lease_payload`] after the lease lines;
//! this module only reads. Formats 1 and 2 are read, never written: the
//! writers are kept for tests only.
//!
//! [ADR 0020]: ../../../docs/adr/0020-one-lease-per-node.md

use crate::lease::{BucketError, Clock};
use crate::node_lease::{NodeLeaseObject, NodeState};
use crate::sealed_state::SealedState;
use crate::witness::beat::{self, Says};

/// Build activation gate for scheduled jobs (ADR 0062). Membership additionally
/// needs the app service's readiness source; this constant alone advertises nothing.
pub const RUNS_JOBS: bool = true;

/// Listing heartbeats (and, in tests, writing them unconditionally).
#[allow(async_fn_in_trait)]
pub trait Directory {
    /// Writes `key` unconditionally (tests only: nodes write their
    /// heartbeat as a node lease, conditionally).
    #[cfg(test)]
    async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError>;
    /// Every object under `prefix`, with its body.
    async fn list(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>, BucketError>;
    /// The bodies of `keys` that exist, one read each, in order: a key
    /// with no object is left out.
    async fn read(&self, keys: &[String]) -> Result<Vec<(String, Vec<u8>)>, BucketError>;
}

/// Key prefix of heartbeat objects.
pub const NODES_PREFIX: &str = "nodes/";

/// Heartbeat periods between two listings of [`NODES_PREFIX`] (ADR 0020,
/// amendment of 2026-11-14): 30 s at the default 3 s period. In between, a
/// node reads the objects of the nodes it already knows, one GET each, the
/// same bodies a listing gives; a node it does not know yet is found by
/// the next listing, or sooner by a hello (ADR 0011, amendment of the
/// same day).
pub const FULL_LISTING_EVERY: u32 = 10;

/// The capability word that every node says, whatever its configuration. No version
/// from 0.20 on reads it. **It is for a process of 0.19 that serves several apps** and
/// is left under this prefix for another app: it asks every live node of the prefix
/// for the word, and reports itself not ready while one lacks it. It goes in a later
/// version: such a process does not follow this app's. The
/// 23 others that 0.19 read, before a deploy or an `actor restore` of an app that it
/// shares, went in 0.22: no node of 0.19 serves an app beside this version
/// ([`crate::upgrade::too_old`]).
pub const MULTI_APP: &str = "multi-app";

/// The capability word of a node that runs a class with
/// `writes = "gated"` (ADR 0067): a version with such a class (manifest 12)
/// is deployed only while every live node of the app says it.
pub const GATED_WORD: &str = "gated";

/// What a node publishes about itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeInfo {
    /// Stable node id, `[a-z0-9-]{1,64}`.
    pub id: String,
    /// Where other nodes reach it over plain HTTP (its advertised base URL).
    pub address: String,
    /// WasmKeep version it runs.
    pub version: String,
    /// When it wrote this heartbeat, on its own clock (ms).
    pub written_at_ms: u64,
    /// What it serves: `tenant/app`, `default/default` for classes given
    /// on the command line (the implicit app, ADR 0022); `tenant/` from
    /// nodes of the version before it, empty from nodes that predate both.
    pub app: String,
    /// Its cluster listener (`https://host:port`), when it has one
    /// ([ADR 0011](../../../docs/adr/0011-node-to-node-mtls.md)).
    pub cluster_address: Option<String>,
    /// SHA-256 fingerprints of the certificates it presents there (one, or
    /// two while it changes); empty without a cluster listener.
    pub tls_pins: Vec<[u8; 32]>,
    /// Whether it takes actors ([ADR 0014](../../../docs/adr/0014-draining-a-node-and-moving-an-actor.md));
    /// `None` from nodes that predate draining, which never receive a
    /// drained node's actors.
    pub drain: Option<DrainState>,
    /// It reads the app's secrets from the bucket (heartbeat line 10, ADR
    /// 0016); `false` from nodes that predate it.
    pub reads_secrets: bool,
    /// It publishes the room fields, reads the placed mark and has
    /// placement on (heartbeat line 11, `place`, ADR 0041, section 9):
    /// only such a node is a candidate, or counts in `N`. `false` from
    /// nodes that predate it, and from a process with placement off.
    pub can_place: bool,
    /// It has moves by load on (heartbeat line 11, `load-moves`, ADR 0057,
    /// section 10): only such a node starts them, and only such a node is
    /// a target. `false` from nodes that predate it, and with the setting
    /// off.
    pub can_load_moves: bool,
    /// It opens and seals the history of an encrypted app, and has a secrets
    /// key for it (capability word `sealed-state`, ADR 0051, section 9).
    pub can_sealed_state: bool,
    /// It reads ownership records of version 3 and answers the witness
    /// calls (heartbeat line 11, `witness`, ADR 0046): a record that names
    /// a witness or carries a tail is written only while every live node
    /// of the app announces it, and so is a version with a `peer-held`
    /// class (manifest format 9). Announced by every node of 0.12 or later
    /// with a cluster listener, unless its configuration withholds it.
    pub can_witness: bool,
    /// It runs components built for WASI 0.3, an experimental world its
    /// operator opted into (heartbeat line 11, `wasi3`, ADR 0048,
    /// amendment of 2026-12-05, section 6): a version holding such a
    /// component is deployed only while every live node of the app
    /// announces it. Withheld by a node without the opt-in.
    pub can_wasi3: bool,
    /// The peer runs scheduled jobs (ADR 0062). Reading the manifest alone
    /// does not qualify a node.
    pub can_run_jobs: bool,
    /// It runs a class whose answers wait for their write to be durable
    /// (capability word [`GATED_WORD`], `writes = "gated"`, ADR 0067). Said by
    /// every build that has the mode, from its release on.
    pub can_gate: bool,
    /// It decides which history is an actor's by the ownership record too, and
    /// writes the record as the anchor of what it restored (capability word
    /// `history-by-record`, ADR 0068). Until every live node of an app says so,
    /// none does it ([`crate::upgrade::history_by_record`]). `false` from nodes
    /// that predate it.
    pub can_history_by_record: bool,
    /// Its claims, by binding (heartbeat line 11, `pool:<binding>=<claim>`,
    /// ADR 0055, section 2): the most connections it may hold for each
    /// binding with a total in the version it runs. Empty from a node that
    /// runs no such version, and from nodes that predate it.
    pub pool_claims: std::collections::BTreeMap<String, u32>,
    /// Durable store identity, independent of the capability gate.
    pub witness_store: Option<crate::witness::StoreId>,
    /// What tells an older copy of that store from it (heartbeat line 11,
    /// `witness-beat`, `witness-past`, `witness-older`; ADR 0046, amendment of
    /// 2026-12-27). Empty from nodes that predate it.
    pub witness_says: Says,
    /// When the first certificate of its HTTPS port ends, in seconds since 1970
    /// (heartbeat line 11, `https-ends=<seconds>`). `None` from a node without that port,
    /// and from nodes that predate it. Shown by `cluster status`, and nothing else reads it.
    pub https_ends: Option<u64>,
    /// It has tracing on, so every hop it sends carries a `traceparent` it
    /// set itself, or none (heartbeat line 11, `traces`, ADR 0044, section
    /// 4): only such a sender's sampled flag is followed. `false` from
    /// nodes that predate it and from a process with tracing off, whose
    /// hops carry whatever a client or a guest put there.
    pub can_trace: bool,
    /// The process that runs it (heartbeat line 11, `process=<id>`, ADR
    /// 0038): the node ids of one process share its address and
    /// certificate. `None` from nodes that predate it or name none.
    pub process: Option<String>,
    /// How far its clock is ahead of the bucket's, in ms, as it measured it
    /// ([`crate::clock_check`]); `None` from a node that did not, or is older.
    pub clock_ms: Option<i64>,
    /// A token random per process (heartbeat line 11, `instance=<hex>`):
    /// two processes writing this id's heartbeat show two tokens, which
    /// each notices in its next listing. `None` from nodes that predate it.
    /// In format 3 it is the node lease's instance (its second line).
    pub instance: Option<String>,
    /// The node lease's state (format 3); `None` in formats 1 and 2, whose
    /// liveness is their age alone. A `released` or `fenced` node is not
    /// live whatever its age.
    pub lease: Option<NodeState>,
    /// What it runs (format 3, payload line 10, `load ...`); `None` from
    /// nodes that predate it, or when that line is missing or malformed.
    /// Only a live node's says anything: a `released` or `fenced` object
    /// keeps the last payload its node wrote.
    pub load: Option<Load>,
    /// Which keys of an encrypted app it has, and how it stands (format 3, a
    /// payload line after the load, `sealed-state ...`, ADR 0051); `None`
    /// from a node that writes none, or when that line is malformed.
    pub sealed_state: Option<SealedState>,
}

/// Payload line 10 (format 3): how much a node runs, as of its last
/// heartbeat. Shown by `cluster status`; placement (ADR 0041) reads a
/// fresh one's rooms to choose candidates, never to decide ownership.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Load {
    /// Actors resident in memory.
    pub actors: u64,
    /// WebSockets open to its actors.
    pub sockets: u64,
    /// Events run per minute over the last minute or more (every node of
    /// the process counted); `None` until a minute of samples exists.
    pub events_per_min: Option<u64>,
    /// Front requests (ADR 0023) per minute, measured as `events_per_min`
    /// is; `None` until a minute of samples exists, and from a node of a
    /// version before it (which writes no `front_per_min`).
    pub front_per_min: Option<u64>,
    /// How many more residents its app could have on this node now, its
    /// cap, its floor and the process's limit counted (ADR 0041, section
    /// 2); `None` from a node of a version before placement.
    pub actor_room: Option<u64>,
    /// How many more socket sessions its app could open on this node now,
    /// its ceiling and the process's counted; `None` as `actor_room`.
    pub socket_room: Option<u64>,
    /// The spread actors it holds whose home is another node (ADR 0040,
    /// section 14, amendment of 2026-11-26), counted whether or not its
    /// rebalance pass may run; `None` from a node of a version before it.
    pub misplaced: Option<u64>,
    /// For how long this node has been above for moves by load (ADR 0057,
    /// section 10), in seconds: written `above=<seconds|->` by a node with
    /// the setting on, `Some(None)` for `-` (not above, or cannot tell);
    /// `None` when not written. For `cluster status` only.
    pub above: Option<Option<u64>>,
}

impl Load {
    /// The line: `load actors=<n> sockets=<n> events_per_min=<n|->
    /// front_per_min=<n|-> actor_room=<n> socket_room=<n>
    /// misplaced=<n>`, each room and the misplaced count only when known.
    fn line(&self) -> String {
        let rate = |r: Option<u64>| r.map_or_else(|| "-".to_owned(), |n| n.to_string());
        let mut line = format!(
            "load actors={} sockets={} events_per_min={} front_per_min={}",
            self.actors,
            self.sockets,
            rate(self.events_per_min),
            rate(self.front_per_min)
        );
        // ADR 0041, section 2: after the four fields, so an older reader,
        // which skips unknown keys, reads the line as before.
        for (key, room) in [
            ("actor_room", self.actor_room),
            ("socket_room", self.socket_room),
            ("misplaced", self.misplaced),
        ] {
            if let Some(n) = room {
                line.push_str(&format!(" {key}={n}"));
            }
        }
        if let Some(above) = self.above {
            line.push_str(&format!(" above={}", rate(above)));
        }
        line
    }

    /// Reads the line: the word `load`, then `key=value` words in any
    /// order. `actors` and `sockets` are required; `events_per_min` and
    /// `front_per_min` may be `-` or absent (unknown), `actor_room` and
    /// `socket_room` absent (a node before placement). Unknown keys and words without `=` are
    /// skipped, for later versions; a known key repeated or with a value
    /// that is not a count is `None`.
    fn parse(line: &str) -> Option<Self> {
        let mut words = line.split_whitespace();
        if words.next()? != "load" {
            return None;
        }
        let (mut actors, mut sockets, mut events, mut front) = (None, None, None, None);
        let (mut actor_room, mut socket_room, mut misplaced) = (None, None, None);
        let mut above = None;
        for word in words {
            let Some((key, value)) = word.split_once('=') else {
                continue;
            };
            let slot = match key {
                "actors" => &mut actors,
                "sockets" => &mut sockets,
                "events_per_min" => &mut events,
                "front_per_min" => &mut front,
                "actor_room" => &mut actor_room,
                "socket_room" => &mut socket_room,
                "misplaced" => &mut misplaced,
                "above" => &mut above,
                _ => continue,
            };
            if slot.is_some() {
                return None;
            }
            let rate = key == "events_per_min" || key == "front_per_min" || key == "above";
            *slot = Some(if rate && value == "-" {
                None
            } else {
                Some(number(value)?)
            });
        }
        Some(Self {
            actors: actors??,
            sockets: sockets??,
            events_per_min: events.flatten(),
            front_per_min: front.flatten(),
            actor_room: actor_room.flatten(),
            socket_room: socket_room.flatten(),
            misplaced: misplaced.flatten(),
            above,
        })
    }
}

/// A count as heartbeats write it: decimal digits only.
fn number(s: &str) -> Option<u64> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

/// Heartbeat line 9: whether a node takes actors (ADR 0014).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DrainState {
    /// Takes actors as usual.
    #[default]
    Serving,
    /// Handing its actors over; claims none.
    Draining,
    /// Draining, and holds no actors any more.
    Drained,
    /// Draining, with actors left and no node to hand them to.
    Stuck,
}

impl DrainState {
    /// The word heartbeats and `cluster status` use.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Serving => "serving",
            Self::Draining => "draining",
            Self::Drained => "drained",
            Self::Stuck => "stuck",
        }
    }

    fn parse(line: &str) -> Option<Self> {
        Some(match line {
            "serving" => Self::Serving,
            "draining" => Self::Draining,
            "drained" => Self::Drained,
            "stuck" => Self::Stuck,
            _ => return None,
        })
    }
}

/// Most pins a heartbeat may carry.
pub const MAX_PINS: usize = 2;

/// A node id that cannot be used as an object key segment.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid node id {0:?}: use 1 to 64 of [a-z0-9-]")]
pub struct InvalidNodeId(pub String);

/// Checks a node id: `[a-z0-9-]{1,64}`.
pub fn validate_node_id(id: &str) -> Result<(), InvalidNodeId> {
    let ok = !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    if ok {
        Ok(())
    } else {
        Err(InvalidNodeId(id.to_owned()))
    }
}

impl NodeInfo {
    #[cfg(test)]
    fn encode(&self) -> Vec<u8> {
        NodeLeaseObject {
            state: self.lease.unwrap_or(NodeState::Live),
            instance: self.instance.clone().or_else(|| Some("test".into())),
            written_at_ms: self.written_at_ms,
        }
        .encode_with(&self.payload())
    }

    /// The node lease and heartbeat payload (format 3). Retired heartbeat
    /// formats are unreadable objects, watched by the version-skew check.
    pub fn decode(body: &[u8]) -> Option<Self> {
        Self::decode_lease(body)
    }

    /// The heartbeat's fields as format 3 carries them after the node
    /// lease's three lines: id, address, version, app, cluster address,
    /// pins, drain state, `secrets`, capability words, one per line, every
    /// line written (empty if need be), then the load (line 10) once known.
    /// `written_at` and the instance are not in it: the lease lines carry
    /// them. Readers from before line 10 read 9 lines and stop, so it is
    /// invisible to them.
    pub fn payload(&self) -> Vec<u8> {
        let pins: Vec<String> = self.tls_pins.iter().map(hex).collect();
        let mut words = vec![MULTI_APP.to_owned()];
        words.extend(self.capabilities().map(str::to_owned));
        // ADR 0055, section 2: among the capability words, which every
        // reader skips when it does not know them.
        words.extend(
            self.pool_claims
                .iter()
                .map(|(binding, claim)| crate::pool_total::claim_word(binding, *claim)),
        );
        if let Some(process) = &self.process {
            words.push(format!("process={process}"));
        }
        if let Some(ms) = self.clock_ms {
            words.push(format!("clock={ms}"));
        }
        let mut out = format!(
            "{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n",
            self.id,
            self.address,
            self.version,
            self.app,
            self.cluster_address.as_deref().unwrap_or(""),
            pins.join(" "),
            self.drain.unwrap_or_default().as_str(),
            if self.reads_secrets { "secrets" } else { "" },
            self.store_word(words).join(" "),
        );
        if let Some(load) = &self.load {
            out.push_str(&load.line());
            out.push('\n');
        }
        // Found by its first word, wherever it is after the capability words:
        // a reader of before takes one line there, and only a load's.
        if let Some(sealed) = &self.sealed_state {
            out.push_str(&sealed.line());
            out.push('\n');
        }
        out.into_bytes()
    }

    /// Format 3: the node lease's lines, then [`NodeInfo::payload`]; a
    /// missing or malformed load line reads as no load. A body
    /// with no payload (an operator's fence over an absent object) names no
    /// node and reads as `None`.
    fn decode_lease(body: &[u8]) -> Option<Self> {
        let lease = NodeLeaseObject::decode(body)?;
        let text = std::str::from_utf8(crate::node_lease::tail(body)).ok()?;
        let mut lines = text.lines();
        let id = lines.next()?.to_owned();
        let address = lines.next()?.to_owned();
        let version = lines.next()?.to_owned();
        let app = lines.next()?.to_owned();
        let cluster_address = lines.next().and_then(cluster_address);
        let tls_pins = lines.next().map(pins).unwrap_or_default();
        let drain = lines.next().and_then(DrainState::parse);
        let reads_secrets = lines.next() == Some("secrets");
        let words = Self::words(lines.next());
        let rest: Vec<&str> = lines.collect();
        let load = rest.first().copied().and_then(Load::parse);
        let sealed_state = rest.iter().copied().find_map(SealedState::parse);
        Some(Self {
            id,
            address,
            version,
            written_at_ms: lease.written_at_ms,
            app,
            cluster_address,
            tls_pins,
            drain,
            reads_secrets,
            can_place: words.can_place,
            can_load_moves: words.can_load_moves,
            can_sealed_state: words.can_sealed_state,
            can_witness: words.can_witness,
            can_wasi3: words.can_wasi3,
            can_run_jobs: words.can_run_jobs,
            can_gate: words.can_gate,
            can_history_by_record: words.can_history_by_record,
            pool_claims: words.pool_claims,
            witness_store: words.witness_store,
            witness_says: words.witness_says,
            https_ends: words.https_ends,
            can_trace: words.can_trace,
            process: words.process,
            clock_ms: words.clock_ms,
            instance: lease.instance,
            lease: Some(lease.state),
            load,
            sealed_state,
        })
    }
}

impl NodeInfo {
    fn store_word(&self, mut words: Vec<String>) -> Vec<String> {
        if let Some(id) = self.witness_store {
            words.push(format!("witness-store={}", beat::hex(id)));
        }
        words.extend(self.witness_says.words());
        words.extend(self.https_ends.map(|at| format!("https-ends={at}")));
        words
    }

    /// The capability words that not every node says, of those this node
    /// announces on line 11: a setting, a missing listener or a key withholds
    /// them. [`MULTI_APP`] is not one. Readers ignore words they do not
    /// know.
    pub fn capabilities(&self) -> impl Iterator<Item = &'static str> {
        [
            (self.can_place, "place"),
            (self.can_witness, "witness"),
            (self.can_trace, "traces"),
            (self.can_wasi3, "wasi3"),
            (self.can_run_jobs, "jobs"),
            (self.can_gate, GATED_WORD),
            (self.can_history_by_record, crate::ancestry::WORD),
            (self.can_load_moves, crate::rebalance::by_load::WORD),
            (self.can_sealed_state, crate::sealed_state::WORD),
        ]
        .into_iter()
        .filter_map(|(has, word)| has.then_some(word))
    }

    /// Whether this node announces the capability word `word`, one of
    /// [`Self::capabilities`].
    pub fn announces(&self, word: &str) -> bool {
        self.capabilities().any(|w| w == word)
    }

    /// What line 11 says: capability words (`take`, `front`) and the process's
    /// token (`instance=<hex>`, 1 to 64 lowercase hex digits; anything else
    /// is ignored). Every other field is empty.
    fn words(line: Option<&str>) -> Self {
        let words: Vec<&str> = line
            .map(|l| l.split_whitespace().collect())
            .unwrap_or_default();
        Self {
            id: String::new(),
            address: String::new(),
            version: String::new(),
            written_at_ms: 0,
            app: String::new(),
            cluster_address: None,
            tls_pins: Vec::new(),
            drain: None,
            reads_secrets: false,
            lease: None,
            load: None,
            sealed_state: None,
            can_place: words.contains(&"place"),
            can_load_moves: words.contains(&crate::rebalance::by_load::WORD),
            can_sealed_state: words.contains(&crate::sealed_state::WORD),
            can_witness: words.contains(&"witness"),
            can_wasi3: words.contains(&"wasi3"),
            can_run_jobs: words.contains(&"jobs"),
            can_gate: words.contains(&GATED_WORD),
            can_history_by_record: words.contains(&crate::ancestry::WORD),
            pool_claims: crate::pool_total::claims(words.iter().copied()),
            witness_store: words
                .iter()
                .find_map(|w| beat::unhex(w.strip_prefix("witness-store=")?)),
            witness_says: Says::of(words.iter().copied()),
            https_ends: words
                .iter()
                .find_map(|w| number(w.strip_prefix("https-ends=")?)),
            can_trace: words.contains(&"traces"),
            clock_ms: words
                .iter()
                .find_map(|w| w.strip_prefix("clock=")?.parse().ok()),
            process: words.iter().find_map(|w| {
                let id = w.strip_prefix("process=")?;
                validate_node_id(id).is_ok().then(|| id.to_owned())
            }),
            instance: words.iter().find_map(|w| {
                let token = w.strip_prefix("instance=")?;
                let ok = !token.is_empty()
                    && token.len() <= 64
                    && token
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
                ok.then(|| token.to_owned())
            }),
        }
    }
}

/// A cluster address as published: `https://` and no whitespace.
fn cluster_address(line: &str) -> Option<String> {
    let ok = line.len() > "https://".len()
        && line.starts_with("https://")
        && !line.chars().any(char::is_whitespace);
    ok.then(|| line.to_owned())
}

/// Pins as published: up to [`MAX_PINS`] of 64 lowercase hex, separated by
/// one space. Anything else yields none.
fn pins(line: &str) -> Vec<[u8; 32]> {
    if line.is_empty() {
        return Vec::new();
    }
    let parsed: Option<Vec<[u8; 32]>> = line.split(' ').map(unhex).collect();
    match parsed {
        Some(p) if p.len() <= MAX_PINS => p,
        _ => Vec::new(),
    }
}

fn hex(bytes: &[u8; 32]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(64);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn unhex(s: &str) -> Option<[u8; 32]> {
    let b = s.as_bytes();
    if b.len() != 64 {
        return None;
    }
    let digit = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        _ => None,
    };
    let mut out = [0u8; 32];
    for (i, pair) in b.as_chunks::<2>().0.iter().enumerate() {
        out[i] = digit(pair[0])? << 4 | digit(pair[1])?;
    }
    Some(out)
}

/// Whether this app service has prepared its scheduler and live controller.
/// No source means unsupported, independently of the binary's build gate.
pub type JobsSource = Box<dyn Fn() -> bool + Send + Sync>;

struct JobsFn(JobsSource);

impl std::fmt::Debug for JobsFn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("JobsFn")
    }
}

/// Reads this node's load as a heartbeat is built
/// ([`Membership::set_load_source`]).
pub type LoadSource = Box<dyn Fn() -> Load + Send + Sync>;

/// A [`LoadSource`], printable.
struct LoadFn(LoadSource);

impl std::fmt::Debug for LoadFn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LoadFn")
    }
}

/// Reads, as a heartbeat is built, whether the node announces `sealed-state`
/// and what it says of an encrypted app ([`Membership::set_sealed_source`]).
pub type SealedSource = Box<dyn Fn() -> (bool, Option<SealedState>) + Send + Sync>;

/// A [`SealedSource`], printable.
struct SealedFn(SealedSource);

impl std::fmt::Debug for SealedFn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SealedFn")
    }
}

/// Reads, as a heartbeat is built, the id of the node's witness store and what
/// is said of its disk ([`Membership::set_witness_source`]). The two of one moment.
pub type WitnessSource = Box<dyn Fn() -> (Option<crate::witness::StoreId>, Says) + Send + Sync>;

/// Gives this node's [`NodeInfo::clock_ms`] ([`Membership::set_clock_source`]).
pub type ClockSource = Box<dyn Fn() -> Option<i64> + Send + Sync>;

/// A [`ClockSource`], printable.
struct ClockFn(ClockSource);

impl std::fmt::Debug for ClockFn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ClockFn")
    }
}

/// Whether nothing keeps this node from going by the ownership records alone
/// ([`Membership::set_heads_source`]).
pub type HeadsSource = Box<dyn Fn() -> bool + Send + Sync>;

/// A [`HeadsSource`], printable.
struct HeadsFn(HeadsSource);

impl std::fmt::Debug for HeadsFn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HeadsFn")
    }
}

/// A [`WitnessSource`], printable.
struct WitnessFn(WitnessSource);

impl std::fmt::Debug for WitnessFn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WitnessFn")
    }
}

/// Heartbeats for one node, and the view of the others.
#[derive(Debug)]
pub struct Membership<D, C> {
    directory: D,
    clock: C,
    id: String,
    address: String,
    version: String,
    app: String,
    cluster_address: Option<String>,
    tls_pins: Vec<[u8; 32]>,
    /// Published on line 9 with every heartbeat; set by the drain logic.
    drain: std::sync::Mutex<DrainState>,
    /// Published on line 10 (ADR 0016).
    reads_secrets: bool,
    /// Published on line 11: this process's token.
    instance: Option<String>,
    /// Published on line 11: the process's id (ADR 0038).
    process: Option<String>,
    /// Published on payload line 10 (format 3); set by the server, or read
    /// from `load_source` as each payload is built (the last read kept).
    load: std::sync::Mutex<Option<Load>>,
    load_source: std::sync::OnceLock<LoadFn>,
    jobs_source: std::sync::OnceLock<JobsFn>,
    /// The word and the payload line `sealed-state` (ADR 0051), as read.
    sealed_source: std::sync::OnceLock<SealedFn>,
    /// Published on line 11 as `place` (ADR 0041, section 9).
    place: bool,
    /// Published on line 11 as `load-moves` (ADR 0057, section 10).
    load_moves: bool,
    /// Published on line 11 as `wasi3` (ADR 0048, amendment, section 6).
    wasi3: bool,
    /// Published on line 11 as `traces` (ADR 0044, section 4).
    traces: bool,
    witness_source: std::sync::OnceLock<WitnessFn>,
    https_ends_source: std::sync::OnceLock<fn() -> Option<u64>>,
    clock_source: std::sync::OnceLock<ClockFn>,
    heads_source: std::sync::OnceLock<HeadsFn>,
    witness: std::sync::atomic::AtomicBool,
    /// Published on line 11 as `pool:<binding>=<claim>` (ADR 0055), with
    /// the number of the last change ([`Self::set_pool_claims`]).
    pool_claims: std::sync::Mutex<(u64, std::collections::BTreeMap<String, u32>)>,
    /// A heartbeat older than this (plus `max_skew_ms`) means the node is gone.
    ttl_ms: u64,
    max_skew_ms: u64,
}

impl<D: Directory, C: Clock> Membership<D, C> {
    /// Membership for node `id`, reachable at `address`.
    pub fn new(
        directory: D,
        clock: C,
        id: &str,
        address: impl Into<String>,
        ttl_ms: u64,
        max_skew_ms: u64,
    ) -> Result<Self, InvalidNodeId> {
        validate_node_id(id)?;
        Ok(Self {
            directory,
            clock,
            id: id.to_owned(),
            address: address.into(),
            version: crate::VERSION.to_owned(),
            app: String::new(),
            cluster_address: None,
            tls_pins: Vec::new(),
            drain: std::sync::Mutex::new(DrainState::Serving),
            reads_secrets: true,
            instance: None,
            process: None,
            load: std::sync::Mutex::new(None),
            load_source: std::sync::OnceLock::new(),
            jobs_source: std::sync::OnceLock::new(),
            sealed_source: std::sync::OnceLock::new(),
            pool_claims: std::sync::Mutex::default(),
            place: false,
            load_moves: false,
            wasi3: false,
            traces: false,
            witness_source: std::sync::OnceLock::new(),
            https_ends_source: std::sync::OnceLock::new(),
            clock_source: std::sync::OnceLock::new(),
            heads_source: std::sync::OnceLock::new(),
            witness: std::sync::atomic::AtomicBool::new(false),
            ttl_ms,
            max_skew_ms,
        })
    }

    /// Read this app service's scheduler readiness for each lease payload.
    /// The first source set stays. Until then, the node never announces jobs.
    pub fn set_jobs_source(&self, source: JobsSource) {
        let _ = self.jobs_source.set(JobsFn(source));
    }

    /// Reads from `source`, as each heartbeat is built, when the first certificate of this
    /// node's HTTPS port ends ([`NodeInfo::https_ends`]). The first source set stays.
    pub fn set_https_ends_source(&self, source: fn() -> Option<u64>) {
        let _ = self.https_ends_source.set(source);
    }

    /// Reads from `source`, as each heartbeat is built, the store's identity and
    /// what is said of its disk: the store can be replaced while the node runs.
    /// It does not announce the witness capability. The first source set stays.
    pub fn set_witness_source(&self, source: WitnessSource) {
        let _ = self.witness_source.set(WitnessFn(source));
    }

    /// The process this node says it belongs to, if it says one.
    pub fn process(&self) -> Option<&str> {
        self.process.as_deref()
    }

    /// Reads from `source`, as each heartbeat is built, how far this node's clock is
    /// from the bucket's. The first source set stays.
    pub fn set_clock_source(&self, source: ClockSource) {
        let _ = self.clock_source.set(ClockFn(source));
    }

    /// Asks `source`, as each heartbeat is built, whether nothing keeps this node from going
    /// by the ownership records alone ([`NodeInfo::can_history_by_record`]). The first
    /// source set stays.
    pub fn set_heads_source(&self, source: HeadsSource) {
        let _ = self.heads_source.set(HeadsFn(source));
    }

    /// Whether this node announces the witness capability.
    pub fn witness_enabled(&self) -> bool {
        self.witness.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Announce `witness` or not (ADR 0046): the server announces it with a
    /// cluster listener unless its configuration withholds it.
    pub fn set_witness_enabled(&self, enabled: bool) {
        self.witness
            .store(enabled, std::sync::atomic::Ordering::Release);
    }

    /// Whether line 10 says this node reads the app's secrets from the
    /// bucket (ADR 0016): not for a node run with `--no-secrets`.
    #[must_use]
    pub fn with_reads_secrets(mut self, reads: bool) -> Self {
        self.reads_secrets = reads;
        self
    }

    /// Publishes `token` (random per process) with every heartbeat, so a
    /// second process writing this id is seen ([`NodeInfo::instance`]).
    #[must_use]
    pub fn with_instance(mut self, token: impl Into<String>) -> Self {
        self.instance = Some(token.into());
        self
    }

    /// Publishes the process's id (`process=<id>`, ADR 0038) on line 11.
    pub fn with_process(mut self, id: impl Into<String>) -> Self {
        self.process = Some(id.into());
        self
    }

    /// Announces `place` on line 11 (ADR 0041, section 9): this node
    /// publishes the room fields, reads the placed mark and has placement
    /// on.
    #[must_use]
    pub fn with_place(mut self, place: bool) -> Self {
        self.place = place;
        self
    }

    /// Announces `load-moves` on line 11 (ADR 0057, section 10): this
    /// node has moves by load on.
    #[must_use]
    pub fn with_load_moves(mut self, on: bool) -> Self {
        self.load_moves = on;
        self
    }

    /// Announces `wasi3` on line 11 (ADR 0048, amendment of 2026-12-05,
    /// section 6): this process links components built for WASI 0.3, its
    /// operator having opted in.
    #[must_use]
    pub fn with_wasi3(mut self, wasi3: bool) -> Self {
        self.wasi3 = wasi3;
        self
    }

    /// Announces `traces` on line 11 (ADR 0044, section 4): this node has
    /// tracing on and sets `traceparent` itself on the hops it sends.
    #[must_use]
    pub fn with_traces(mut self, traces: bool) -> Self {
        self.traces = traces;
        self
    }

    /// The version this node announces (default: this build's,
    /// [`crate::VERSION`]). Tests set it to stand for a node of another
    /// version.
    pub fn with_version(mut self, version: impl Into<String>) -> Self {
        self.version = version.into();
        self
    }

    /// This process's token, as published.
    pub fn instance(&self) -> Option<&str> {
        self.instance.as_deref()
    }

    /// Names what this node serves, published with its heartbeat (see
    /// [`NodeInfo::app`]).
    #[must_use]
    pub fn with_app(mut self, app: impl Into<String>) -> Self {
        self.app = app.into();
        self
    }

    /// Publishes a cluster listener and the pins of its certificates with
    /// every heartbeat ([`NodeInfo::cluster_address`]). At most
    /// [`MAX_PINS`] pins are kept.
    #[must_use]
    pub fn with_cluster_tls(mut self, address: impl Into<String>, mut pins: Vec<[u8; 32]>) -> Self {
        pins.truncate(MAX_PINS);
        self.cluster_address = Some(address.into());
        self.tls_pins = pins;
        self
    }

    /// Sets what the next heartbeats say on line 9 (ADR 0014).
    pub fn set_drain_state(&self, state: DrainState) {
        *self.drain.lock().unwrap_or_else(|p| p.into_inner()) = state;
    }

    /// What this node's heartbeats say on line 9.
    pub fn drain_state(&self) -> DrainState {
        *self.drain.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Sets what the next node lease writes say on payload line 10.
    pub fn set_load(&self, load: Load) {
        *self.load.lock().unwrap_or_else(|p| p.into_inner()) = Some(load);
    }

    /// Reads the load from `source` each time a heartbeat is built, instead
    /// of what [`Self::set_load`] last set: each node lease write then
    /// carries the load as of that write (a takeover shows at the next
    /// one, no later), read just after the drain state, so a `drained`
    /// node never shows actors counted before it handed them over. The
    /// first source set stays.
    pub fn set_load_source(&self, source: LoadSource) {
        let _ = self.load_source.set(LoadFn(source));
    }

    /// Reads from `source`, as each heartbeat is built, what it says of an
    /// encrypted app. Without one, or while it gives nothing, a heartbeat is
    /// what it was before there was such a line. The first source set stays.
    pub fn set_sealed_source(&self, source: SealedSource) {
        let _ = self.sealed_source.set(SealedFn(source));
    }

    /// What this node's next heartbeats say on payload line 10, if set (as
    /// last read, with a source).
    pub fn load(&self) -> Option<Load> {
        *self.load.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The load for a heartbeat built now: read from the source if there
    /// is one (and kept), else as last set.
    fn load_now(&self) -> Option<Load> {
        let Some(source) = self.load_source.get() else {
            return self.load();
        };
        let load = (source.0)();
        *self.load.lock().unwrap_or_else(|p| p.into_inner()) = Some(load);
        Some(load)
    }

    /// Writes this node's heartbeat in format 2 (tests only).
    #[cfg(test)]
    pub(crate) async fn heartbeat(&self) -> Result<(), BucketError> {
        let info = self.info();
        self.directory
            .put(&format!("{NODES_PREFIX}{}", self.id), info.encode())
            .await
    }

    /// What the node lease writes after its three lines (format 3): this
    /// node's fields as of now ([`NodeInfo::payload`]), drain state
    /// included. The lease task sets it before each write.
    pub fn lease_payload(&self) -> Vec<u8> {
        self.info().payload()
    }

    /// [`Self::lease_payload`], and the number of the claims it carries
    /// ([`Self::set_pool_claims`]): once a write of this payload is
    /// acknowledged, every claim set up to that number is on the lease.
    pub fn lease_payload_numbered(&self) -> (Vec<u8>, u64) {
        let number = self.pool_claims.lock().unwrap_or_else(|p| p.into_inner()).0;
        // Built after the number is read: it carries that change or a
        // later one.
        (self.info().payload(), number)
    }

    /// Sets the claims the next node lease writes carry (ADR 0055, section
    /// 2), by binding; returns the number of this change, which
    /// [`Self::lease_payload_numbered`] gives with each payload.
    pub fn set_pool_claims(&self, claims: std::collections::BTreeMap<String, u32>) -> u64 {
        let mut c = self.pool_claims.lock().unwrap_or_else(|p| p.into_inner());
        if c.1 != claims {
            c.0 += 1;
            c.1 = claims;
        }
        c.0
    }

    /// The claims the next node lease writes carry.
    pub fn pool_claims(&self) -> std::collections::BTreeMap<String, u32> {
        self.pool_claims
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .1
            .clone()
    }

    /// This node's heartbeat as of now: the drain state read first, then
    /// the load, so the load is never older than the state.
    fn info(&self) -> NodeInfo {
        let drain = Some(self.drain_state());
        let load = self.load_now();
        let sealed = self.sealed_source.get().map(|source| (source.0)());
        let (can_sealed_state, sealed_state) = sealed.unwrap_or_default();
        let witness = self.witness_source.get().map(|source| (source.0)());
        let (witness_store, witness_says) = witness.unwrap_or_default();
        NodeInfo {
            id: self.id.clone(),
            address: self.address.clone(),
            version: self.version.clone(),
            written_at_ms: self.clock.now_ms(),
            app: self.app.clone(),
            cluster_address: self.cluster_address.clone(),
            tls_pins: self.tls_pins.clone(),
            drain,
            reads_secrets: self.reads_secrets,
            can_place: self.place,
            can_load_moves: self.load_moves,
            can_sealed_state,
            // ADR 0046: announced once the whole feature is built.
            can_witness: self.witness_enabled(),
            can_wasi3: self.wasi3,
            can_run_jobs: self.jobs_source.get().is_some_and(|source| (source.0)()),
            // ADR 0067: every build that has the mode says so, from its release on, as
            // for the word below.
            can_gate: crate::app_format::floor::Minor::of_node_version(&self.version)
                .is_some_and(|this| this >= crate::upgrade::GATED_RELEASE),
            // Every build that has it says so, from its release on: what a node writes of
            // itself does not change before that. But for one whose app has just begun to
            // record heads, until it has let go of what it took without.
            can_history_by_record: crate::app_format::floor::Minor::of_node_version(&self.version)
                .is_some_and(|this| this >= crate::upgrade::HISTORY_BY_RECORD_RELEASE)
                && self.heads_source.get().is_none_or(|source| (source.0)()),
            pool_claims: self.pool_claims(),
            witness_store,
            witness_says,
            https_ends: self.https_ends_source.get().and_then(|source| source()),
            can_trace: self.traces,
            process: self.process.clone(),
            clock_ms: self.clock_source.get().and_then(|source| (source.0)()),
            instance: self.instance.clone(),
            lease: None,
            load,
            sealed_state,
        }
    }

    /// Nodes with a fresh heartbeat (this one included), sorted by id.
    /// Unreadable heartbeat objects are skipped.
    pub async fn live_nodes(&self) -> Result<Vec<NodeInfo>, BucketError> {
        Ok(self.live(all_heartbeats(&self.directory).await?))
    }

    /// Every readable heartbeat, live or not (one listing), for callers that
    /// also need the stale ones; [`Membership::live`] filters them.
    pub async fn heartbeats(&self) -> Result<Vec<NodeInfo>, BucketError> {
        all_heartbeats(&self.directory).await
    }

    /// The live ones of `nodes` (see [`Membership::live_nodes`]).
    pub fn live(&self, mut nodes: Vec<NodeInfo>) -> Vec<NodeInfo> {
        let now = self.clock.now_ms();
        let horizon = self.ttl_ms.saturating_add(self.max_skew_ms);
        nodes.retain(|n| is_live(n, now, horizon));
        nodes
    }
}

/// Every readable heartbeat under [`NODES_PREFIX`], live or not, sorted by
/// id: what [`Membership::live_nodes`] filters, for tools that show stale
/// nodes too (`wasmkeep cluster status`). Unreadable objects are skipped.
pub async fn all_heartbeats<D: Directory>(directory: &D) -> Result<Vec<NodeInfo>, BucketError> {
    Ok(decoded(directory.list(NODES_PREFIX).await?))
}

/// The heartbeats of the nodes `ids` names, read one by one (no listing),
/// sorted by id: those whose object is gone are left out. What
/// [`all_heartbeats`] would give for them.
pub async fn heartbeats_of<D: Directory>(
    directory: &D,
    ids: &[String],
) -> Result<Vec<NodeInfo>, BucketError> {
    let keys: Vec<String> = ids.iter().map(|id| format!("{NODES_PREFIX}{id}")).collect();
    Ok(decoded(directory.read(&keys).await?))
}

/// The heartbeats among `objects` (key, body), sorted by id.
fn decoded(objects: Vec<(String, Vec<u8>)>) -> Vec<NodeInfo> {
    let mut nodes: Vec<NodeInfo> = objects
        .into_iter()
        .filter_map(|(key, body)| {
            // A heartbeat speaks for the node its key names, with a valid
            // id: a stray or forged object cannot pose as another node.
            let node = NodeInfo::decode(&body)?;
            // The listing is recursive: `nodes/x/a` must not pass for `a`.
            let named = key == format!("{NODES_PREFIX}{}", node.id);
            (named && validate_node_id(&node.id).is_ok()).then_some(node)
        })
        .collect();
    nodes.sort_by(|a, b| a.id.cmp(&b.id));
    nodes
}

/// Whether `node`'s heartbeat is still live at `now_ms`: written at most
/// `horizon_ms` (heartbeat ttl plus the tolerated clock skew) ago. A
/// heartbeat from a clock ahead of `now_ms` counts as just written.
/// A `released` or `fenced` node lease (format 3) is never live.
pub fn is_live(node: &NodeInfo, now_ms: u64, horizon_ms: u64) -> bool {
    !matches!(node.lease, Some(NodeState::Released | NodeState::Fenced))
        && now_ms.saturating_sub(node.written_at_ms) <= horizon_ms
}

/// Whether `node` may serve the app `served` (`tenant/app`): its heartbeat
/// names it (every node of this version writes its state root's
/// `tenant/app`, the implicit app's included), or names no app, as a
/// heartbeat in format 1 from an older binary does: such a node counts
/// for any app named `default`, conservatively, its tenant not being in
/// the heartbeat.
pub fn serves(node: &NodeInfo, served: &str) -> bool {
    node.app == served || (node.app.is_empty() && served.ends_with("/default"))
}

/// Which peers to read again before the next round of heartbeat reads,
/// and when (ADR 0020, amendment of 2026-11-20). `claims`: each peer and
/// when this node's trust in it ends (its heartbeat's `written_at` plus
/// the horizon, ms on this clock). `next_ms`: when the next round is
/// issued; `lead_ms`: how long one read may take. A peer whose trust ends
/// before the next round could land (`next_ms + lead_ms`) is read
/// `lead_ms` before it ends, at once if that passed; every peer so due is
/// read with the earliest. `None` when the next round lands in time for
/// all (a healthy bucket: no extra read).
///
/// So the trust in a peer that keeps writing does not lapse for want of a
/// read: one issued `lead_ms` before the end returns a heartbeat at most
/// one write period plus that write's latency old, which renews it as
/// long as that and `lead_ms` fit in the horizon. Nothing is extended: the
/// trust still ends at the date of the newest heartbeat read.
pub fn early_reads<'a>(
    claims: impl IntoIterator<Item = (&'a str, u64)>,
    now_ms: u64,
    next_ms: u64,
    lead_ms: u64,
) -> Option<(u64, Vec<&'a str>)> {
    let landed_by = next_ms.saturating_add(lead_ms);
    let mut due: Vec<(&str, u64)> = claims
        .into_iter()
        .filter(|(_, ends)| *ends < landed_by)
        .map(|(id, ends)| (id, ends.saturating_sub(lead_ms).max(now_ms)))
        .collect();
    let at = due.iter().map(|(_, at)| *at).min()?;
    due.sort_unstable();
    due.dedup_by_key(|(id, _)| *id);
    Some((at, due.into_iter().map(|(id, _)| id).collect()))
}

/// When this node first read each peer's current heartbeat, so that one
/// dated ahead of this clock counts as written then, not at its date
/// (ADR 0020, amendment of 2026-11-20): a peer whose clock is fast is not
/// trusted past one horizon after this node first saw its last write,
/// however far ahead its clock is.
#[derive(Debug, Default)]
pub struct FirstSeen(std::collections::HashMap<String, (u64, u64)>);

impl FirstSeen {
    /// The date to judge `id`'s heartbeat written at `written_at_ms` by,
    /// read at `now_ms`: its own, or when this node first read that same
    /// heartbeat if that is earlier. Reading it again changes nothing.
    pub fn written_at(&mut self, id: &str, written_at_ms: u64, now_ms: u64) -> u64 {
        let first = match self.0.get(id) {
            Some((w, first)) if *w == written_at_ms => *first,
            _ => {
                self.0.insert(id.to_owned(), (written_at_ms, now_ms));
                now_ms
            }
        };
        written_at_ms.min(first)
    }

    /// Forgets the nodes `keep` does not keep.
    pub fn retain(&mut self, mut keep: impl FnMut(&str) -> bool) {
        self.0.retain(|id, _| keep(id));
    }
}

/// The rounds of heartbeat reads a process shares between its runtimes
/// (ADR 0020, amendment of 2026-12-18; ADR 0038): a runtime joins once
/// past its start check, and one task of the process reads each node once
/// a round, whatever the number of runtimes, where each runtime used to
/// read every node itself (apps² × nodes reads a round). Each runtime
/// applies every read as it lands and keeps its own verdicts; the reads
/// belong to the process, so a runtime that stops (or never joined) stops
/// none of them. Bookkeeping only, no I/O: the caller reads and delivers.
///
/// `H` is the caller's handle on a runtime (a weak reference): a runtime
/// whose handle `alive` refuses is dropped at the next round, as if it
/// had left.
#[derive(Debug)]
pub struct SharedReads<H> {
    inner: std::sync::Mutex<Rounds<H>>,
    fault: ReaderFault,
}

/// A rule [`SharedReads`] may break, for the simulations' broken variants
/// (`None`: the server's rule).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ReaderFault {
    /// None.
    #[default]
    None,
    /// The reads end once the first runtime that joined has gone, as if
    /// that runtime owned the reading task.
    EndsWithFirst,
    /// A runtime never reads the nodes itself, however long the rounds
    /// are quiet ([`SharedReads::rounds_stalled`]): their task ending
    /// stops every runtime's reads.
    NoFallback,
}

/// An early read already under way for the process, or landed
/// ([`SharedReads::read_early`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Early {
    InFlight,
    Landed,
}

/// What a runtime due to read nodes early does
/// ([`SharedReads::read_early`]).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct EarlyReads {
    /// Read them now, then report with [`SharedReads::early_reads_ended`].
    pub read: Vec<String>,
    /// Another runtime of the process is reading them for the same
    /// heartbeat: wait for that read to end, then plan again.
    pub pending: Vec<String>,
}

#[derive(Debug)]
struct Rounds<H> {
    /// The runtimes joined, by token, in the order they joined.
    joined: std::collections::BTreeMap<u64, Joiner<H>>,
    next: u64,
    /// The token of the first runtime that ever joined.
    first: Option<u64>,
    /// [`ReaderFault::EndsWithFirst`] fired.
    ended: bool,
    /// Each node read early, with the `written_at` it was read early for,
    /// and whether that read is under way or landed.
    early: std::collections::HashMap<String, (u64, Early)>,
}

#[derive(Debug)]
struct Joiner<H> {
    node: String,
    period_ms: u64,
    handle: H,
}

/// One round to read ([`SharedReads::round`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Round<H> {
    /// Each node to read once, sorted: every node that may still write
    /// (`writers`), and every runtime's own node id (the twin check reads
    /// it).
    pub ids: Vec<String>,
    /// Until the next round: the shortest period of the runtimes joined,
    /// so no runtime reads less often than it did alone.
    pub period_ms: u64,
    /// The runtimes to apply every read to, in the order they joined.
    pub runtimes: Vec<H>,
}

/// What the process's reader does next ([`SharedReads::round`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Next<H> {
    /// Read this round.
    Read(Round<H>),
    /// No runtime is joined: read nothing until one joins.
    Idle,
    /// The reads ended ([`ReaderFault::EndsWithFirst`] only).
    Ended,
}

impl<H: Clone> Default for SharedReads<H> {
    fn default() -> Self {
        Self::new()
    }
}

impl<H: Clone> SharedReads<H> {
    /// No runtime joined yet.
    pub fn new() -> Self {
        Self::with_fault(ReaderFault::None)
    }

    /// [`Self::new`], breaking `fault` (simulations).
    pub fn with_fault(fault: ReaderFault) -> Self {
        Self {
            inner: std::sync::Mutex::new(Rounds {
                joined: std::collections::BTreeMap::new(),
                next: 0,
                first: None,
                ended: false,
                early: std::collections::HashMap::new(),
            }),
            fault,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Rounds<H>> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Node `node`'s runtime joins, read for every `period_ms`: from the
    /// next round on, every read is applied to it. The token to leave with.
    pub fn join(&self, node: &str, period_ms: u64, handle: H) -> u64 {
        let mut r = self.lock();
        let token = r.next;
        r.next += 1;
        r.first.get_or_insert(token);
        r.joined.insert(
            token,
            Joiner {
                node: node.to_owned(),
                period_ms: period_ms.max(1),
                handle,
            },
        );
        token
    }

    /// The runtime of `token` leaves (it stopped): nothing more is applied
    /// to it, and the reads go on for the others.
    pub fn leave(&self, token: u64) {
        self.lock().joined.remove(&token);
    }

    /// The runtimes joined that `alive` keeps, in the order they joined;
    /// the others leave.
    pub fn runtimes(&self, alive: impl Fn(&H) -> bool) -> Vec<H> {
        let mut r = self.lock();
        r.joined.retain(|_, j| alive(&j.handle));
        r.joined.values().map(|j| j.handle.clone()).collect()
    }

    /// The next round: the runtimes `alive` keeps (the others leave), and
    /// each node to read once for all of them.
    pub fn round(
        &self,
        writers: impl IntoIterator<Item = String>,
        alive: impl Fn(&H) -> bool,
    ) -> Next<H> {
        let mut r = self.lock();
        r.joined.retain(|_, j| alive(&j.handle));
        if self.fault == ReaderFault::EndsWithFirst
            && r.first.is_some_and(|first| !r.joined.contains_key(&first))
        {
            r.ended = true;
        }
        if r.ended {
            return Next::Ended;
        }
        let Some(period_ms) = r.joined.values().map(|j| j.period_ms).min() else {
            return Next::Idle;
        };
        let mut ids: Vec<String> = writers
            .into_iter()
            .chain(r.joined.values().map(|j| j.node.clone()))
            .collect();
        ids.sort_unstable();
        ids.dedup();
        r.early.retain(|id, _| ids.binary_search(id).is_ok());
        let runtimes = r.joined.values().map(|j| j.handle.clone()).collect();
        Next::Read(Round {
            ids,
            period_ms,
            runtimes,
        })
    }

    /// Of the nodes a runtime would read early (each with the `written_at`
    /// of the heartbeat its trust ends with, [`early_reads`]): those no
    /// runtime of the process has read early for that heartbeat yet, to
    /// read now (noted as under way), and those another runtime is reading
    /// for it now, to wait for. One early read that lands per heartbeat
    /// for the process, applied to every runtime as it lands; one that
    /// failed is no read ([`Self::early_reads_ended`]).
    pub fn read_early(&self, due: impl IntoIterator<Item = (String, u64)>) -> EarlyReads {
        let mut r = self.lock();
        let mut out = EarlyReads::default();
        for (id, written_at) in due {
            match r.early.get(&id) {
                Some((w, Early::InFlight)) if *w == written_at => out.pending.push(id),
                Some((w, Early::Landed)) if *w == written_at => {}
                _ => {
                    r.early.insert(id.clone(), (written_at, Early::InFlight));
                    out.read.push(id);
                }
            }
        }
        out
    }

    /// The early reads of `read` ([`Self::read_early`]) ended: those in
    /// `failed` (failed or timed out) may be read early again, by any
    /// runtime; the others landed.
    pub fn early_reads_ended(&self, read: &[String], failed: &[String]) {
        let mut r = self.lock();
        for id in read {
            let Some((_, state)) = r.early.get_mut(id) else {
                continue;
            };
            if *state != Early::InFlight {
                continue;
            }
            if failed.contains(id) {
                r.early.remove(id);
            } else {
                *state = Early::Landed;
            }
        }
    }

    /// The shortest period of the runtimes joined, if any.
    pub fn period_ms(&self) -> Option<u64> {
        self.lock().joined.values().map(|j| j.period_ms).min()
    }

    /// A runtime reads alone after a period and a quarter without progress
    /// while joined. Issuing a round, receiving a batch of reads or finishing
    /// a round resets `quiet_ms` (`None` if there has been no progress).
    /// This covers a stuck or ended reader task (ADR 0038, section 3).
    pub fn rounds_stalled(&self, quiet_ms: Option<u64>, period_ms: u64) -> bool {
        if self.fault == ReaderFault::NoFallback {
            return false;
        }
        quiet_ms.is_none_or(|q| q > period_ms.saturating_add(period_ms / 4))
    }
}

/// Hex of a pin, as heartbeats publish it.
pub fn pin_hex(pin: &[u8; 32]) -> String {
    hex(pin)
}

#[cfg(test)]
mod pool_claim_tests;

#[cfg(test)]
mod shared_reads_tests;

#[cfg(test)]
mod tests;
