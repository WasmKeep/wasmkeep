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
    /// It answers take calls, so it can be a move's target (heartbeat line
    /// 11, `take`, ADR 0017); `false` from nodes that predate it.
    pub can_take: bool,
    /// It runs a version's front and reads manifest format 3 and the
    /// `_front` secrets scope (heartbeat line 11, `front`, ADR 0023);
    /// `false` from nodes that predate it, which cannot read such a
    /// version or set.
    pub can_front: bool,
    /// It opens sockets the front hands over, from a signed relay
    /// (heartbeat line 11, `handoff`, ADR 0027); `false` from nodes that
    /// predate it, which take such a relay for an outside upgrade.
    pub can_handoff: bool,
    /// It reads manifest format 4 (`expire` lines) and honours an app's
    /// tombstone (heartbeat line 11, `ends`, ADR 0028); `false` from nodes
    /// that predate it, which cannot read such a version and would keep
    /// serving a deleted app.
    pub can_end: bool,
    /// It has `storage.flush` and reads manifest format 5 (`writes`
    /// lines, ADR 0034, section 15) (heartbeat line 11, `flush`); `false`
    /// from nodes that predate it, which cannot link a component that
    /// imports `storage.flush` nor read such a version. Announced from the
    /// binary alone. Until batched writes are built (ADR 0034, slice S9), a
    /// node announcing it runs a batched class's events as strict ones,
    /// which keeps every promise a batched class makes.
    pub can_flush: bool,
    /// Reads manifest format 6 and enforces ingress admission.
    pub can_rate_limits: bool,
    /// Reads format 7 and serves static assets. Announced only from A4.
    pub can_assets: bool,
    /// It keeps actors' and the front's files, ends them with their actor
    /// and carries an incarnation through a restore (ADR 0030, section 11).
    pub can_blobs: bool,
    /// Honours whole-app restore fences (capability word `restore`).
    pub can_restore: bool,
    /// Supports live actor restores and delete supersession markers.
    pub can_actor_restore: bool,
    /// Reads, preserves and enforces the recorded-head ownership format
    /// (ADR 0035, section 5; capability word `recorded-head`): an app
    /// that enables it may be served only by nodes announcing it.
    pub can_recorded_head: bool,
    /// It can serve several apps in one process, and sends the sender and
    /// the forward proof on every hop (ADR 0038, section 10; capability
    /// word `multi-app`): a process serving several apps refuses to start,
    /// and reports not ready, while a live node lacks it.
    pub can_multi_app: bool,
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
    /// It sends the caller's and the callee's incarnation on calls between
    /// actors, and `actor restore` on it counts (capability word
    /// `incarnations`, ADR 0049, amendment of 2026-12-22).
    pub can_incarnations: bool,
    /// It starts no event for a call sent too long ago, and has an actor
    /// that was restored wait before it runs (capability word
    /// `restore-wait`, ADR 0058, section 1.2).
    pub can_restore_wait: bool,
    /// Whether it keeps what became of a restore request in one object, which it
    /// claims before it replaces anything (`restore-state`, ADR 0033, amendment of
    /// 2026-12-24).
    pub can_restore_state: bool,
    /// It opens and seals the history of an encrypted app, and has a secrets
    /// key for it (capability word `sealed-state`, ADR 0051, section 9).
    pub can_sealed_state: bool,
    /// It reads manifest format 8, the per-class placement keys `apart` and
    /// `spread` (heartbeat line 11, `apart`, ADR 0043, section 2): a deploy
    /// that writes one is refused while a live node lacks it. `false` from
    /// nodes that predate it.
    pub can_apart: bool,
    /// It reads an app's generation floor (heartbeat line 11, `genfloor`,
    /// ADR 0045, section 5): a restore or `cluster markers clean` (up to
    /// 0.14) that writes one is refused while a live node of the app lacks
    /// it.
    /// `false` from nodes that predate it.
    pub can_genfloor: bool,
    /// It reads ownership records of version 3 and answers the witness
    /// calls (heartbeat line 11, `witness`, ADR 0046): a record that names
    /// a witness or carries a tail is written only while every live node
    /// of the app announces it, and so is a version with a `peer-held`
    /// class (manifest format 9). Announced by every node of 0.12 or later
    /// with a cluster listener, unless its configuration withholds it.
    pub can_witness: bool,
    /// Its witness store takes a landing told outside the level: after the
    /// level ended, and once more when the hold ends (heartbeat line 11,
    /// `witness-landings`). An owner sends those only to a witness that
    /// announces it: the store of 0.12.0 could record such a landing at
    /// its tenure's base and then refuse to open. Announced with
    /// `witness` by every node whose store answers one without storing it.
    pub can_witness_landings: bool,
    /// Its witness store answers `landed` at a position of an earlier
    /// generation than the tenure's, which a hold that has landed nothing
    /// of its own generation yet sends when it takes its level back or
    /// names that store in a second write of its record (heartbeat line
    /// 11, `witness-open`). A holder sends such a position only to a store
    /// whose node announces it now: the store of 0.13.0 refuses it.
    /// Announced with `witness` and `witness-landings`, from 0.13.1: only
    /// by a node with a cluster listener whose configuration does not
    /// withhold the witness.
    pub can_witness_open: bool,
    /// It reads manifest format 10 (`connection` lines), opens a secrets
    /// set with a `_connection` scope and links `wasmkeep:connect`
    /// (heartbeat line 11, `connect`, ADR 0032, section 15): a version
    /// with a connection, a set that gains its first `_connection` entry
    /// and a component that imports the package are written only while
    /// every live node of the app announces it. Announced only by a build
    /// that carries the connector ([`crate::upgrade::CONNECTIONS_BUILT`]).
    pub can_connect: bool,
    /// It carries the Redis connector: it reads a `connection` line of
    /// kind `redis` and links `wasmkeep:connect/redis` (heartbeat line 11,
    /// `connect-redis`, ADR 0032, section 4). A version with such a line
    /// and a component that imports the interface are written only while
    /// every live node of the app announces it
    /// ([`crate::upgrade::CONNECT_REDIS`]).
    pub can_connect_redis: bool,
    /// It carries the MySQL connector: it reads a `connection` line of
    /// kind `mysql` and links `wasmkeep:connect/mysql` (`connect-mysql`,
    /// ADR 0032, section 4). A version with such a line and a component
    /// that imports the interface are written only while every live node
    /// of the app announces it ([`crate::upgrade::CONNECT_MYSQL`]).
    pub can_connect_mysql: bool,
    /// It carries the NATS connector: it reads a `connection` line of
    /// kind `nats` and links `wasmkeep:connect/nats` (`connect-nats`,
    /// ADR 0032, section 4). A version with such a line and a component
    /// that imports the interface are written only while every live node
    /// of the app announces it ([`crate::upgrade::CONNECT_NATS`]).
    pub can_connect_nats: bool,
    /// It carries PostgreSQL transactions across calls: it links
    /// `wasmkeep:connect/postgres-transactions`
    /// (`connect-postgres-transactions`, ADR 0032, section 6). A component
    /// that imports the interface is written only while every live node of
    /// the app announces it
    /// ([`crate::upgrade::CONNECT_POSTGRES_TRANSACTIONS`]).
    pub can_connect_postgres_transactions: bool,
    /// It knows the removal of ended actors' records (heartbeat line 11,
    /// `records-removed`, ADR 0054, section 7): it reads the mark
    /// `wasmkeep-owner-removed 1` under `owners/` and the ended index. The
    /// mark, the index and a node's raise of the generation floor are
    /// written only while every live node of the app announces it
    /// ([`crate::upgrade::RECORDS_REMOVED`]).
    pub can_remove_records: bool,
    /// It runs components built for WASI 0.3, an experimental world its
    /// operator opted into (heartbeat line 11, `wasi3`, ADR 0048,
    /// amendment of 2026-12-05, section 6): a version holding such a
    /// component is deployed only while every live node of the app
    /// announces it. Withheld by a node without the opt-in.
    pub can_wasi3: bool,
    /// It keeps claims for a binding's pool total (heartbeat line 11,
    /// `pool-total`, ADR 0055, section 10): the gate of the `connection
    /// total` format. `false` from nodes that predate it.
    pub can_pool_total: bool,
    /// Its claims, by binding (heartbeat line 11, `pool:<binding>=<claim>`,
    /// ADR 0055, section 2): the most connections it may hold for each
    /// binding with a total in the version it runs. Empty from a node that
    /// runs no such version, and from nodes that predate it.
    pub pool_claims: std::collections::BTreeMap<String, u32>,
    /// Durable store identity, independent of the capability gate.
    pub witness_store: Option<crate::witness::StoreId>,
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
        let mut words: Vec<String> = self.capabilities().map(str::to_owned).collect();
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
            can_take: words.can_take,
            can_front: words.can_front,
            can_handoff: words.can_handoff,
            can_end: words.can_end,
            can_flush: words.can_flush,
            can_rate_limits: words.can_rate_limits,
            can_assets: words.can_assets,
            can_blobs: words.can_blobs,
            can_restore: words.can_restore,
            can_actor_restore: words.can_actor_restore,
            can_recorded_head: words.can_recorded_head,
            can_multi_app: words.can_multi_app,
            can_place: words.can_place,
            can_load_moves: words.can_load_moves,
            can_incarnations: words.can_incarnations,
            can_restore_wait: words.can_restore_wait,
            can_restore_state: words.can_restore_state,
            can_sealed_state: words.can_sealed_state,
            can_apart: words.can_apart,
            can_genfloor: words.can_genfloor,
            can_witness: words.can_witness,
            can_witness_landings: words.can_witness_landings,
            can_witness_open: words.can_witness_open,
            can_connect: words.can_connect,
            can_connect_redis: words.can_connect_redis,
            can_connect_mysql: words.can_connect_mysql,
            can_connect_nats: words.can_connect_nats,
            can_connect_postgres_transactions: words.can_connect_postgres_transactions,
            can_remove_records: words.can_remove_records,
            can_wasi3: words.can_wasi3,
            can_pool_total: words.can_pool_total,
            pool_claims: words.pool_claims,
            witness_store: words.witness_store,
            can_trace: words.can_trace,
            process: words.process,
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
            let hex: String = id.0.iter().map(|b| format!("{b:02x}")).collect();
            words.push(format!("witness-store={hex}"));
        }
        words
    }

    /// The capability words this node announces on line 11, in order
    /// (`take`, `front`, `handoff`, `ends`, `flush`, `rate_limits`, `restore`,
    /// `actor-restore`, `recorded-head`, `multi-app`, `assets`, `blobs`,
    /// `place`, `apart`, `genfloor`, `witness`, `witness-landings`,
    /// `witness-open`, `connect`, `connect-redis`, `connect-mysql`, `connect-nats`,
    /// `connect-postgres-transactions`,
    /// `records-removed`, `traces`, `wasi3`, `pool-total`, `load-moves`, `incarnations`,
    /// `restore-wait`, `restore-state`, `sealed-state`).
    /// Readers ignore words they do not know.
    pub fn capabilities(&self) -> impl Iterator<Item = &'static str> {
        [
            (self.can_take, "take"),
            (self.can_front, "front"),
            (self.can_handoff, "handoff"),
            (self.can_end, "ends"),
            (self.can_flush, "flush"),
            (self.can_rate_limits, "rate_limits"),
            (self.can_restore, "restore"),
            (self.can_actor_restore, "actor-restore"),
            (self.can_recorded_head, "recorded-head"),
            (self.can_multi_app, "multi-app"),
            (self.can_assets, "assets"),
            (self.can_blobs, "blobs"),
            (self.can_place, "place"),
            (self.can_apart, "apart"),
            (self.can_genfloor, "genfloor"),
            (self.can_witness, "witness"),
            (self.can_witness_landings, "witness-landings"),
            (self.can_witness_open, "witness-open"),
            (self.can_connect, "connect"),
            (self.can_connect_redis, "connect-redis"),
            (self.can_connect_mysql, "connect-mysql"),
            (self.can_connect_nats, "connect-nats"),
            (
                self.can_connect_postgres_transactions,
                "connect-postgres-transactions",
            ),
            (self.can_remove_records, crate::removal::WORD),
            (self.can_trace, "traces"),
            (self.can_wasi3, "wasi3"),
            (self.can_pool_total, crate::pool_total::WORD),
            (self.can_load_moves, crate::rebalance::by_load::WORD),
            (self.can_incarnations, crate::incarnation::WORD),
            (self.can_restore_wait, crate::restore_wait::WORD),
            (self.can_restore_state, crate::restore_state::WORD),
            (self.can_sealed_state, crate::sealed_state::WORD),
        ]
        .into_iter()
        .filter_map(|(has, word)| has.then_some(word))
    }

    /// Whether this node announces the capability word `word`. A word
    /// this version does not know is announced by no node it reads.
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
            can_take: words.contains(&"take"),
            can_front: words.contains(&"front"),
            can_handoff: words.contains(&"handoff"),
            can_end: words.contains(&"ends"),
            can_flush: words.contains(&"flush"),
            can_rate_limits: words.contains(&"rate_limits"),
            can_assets: words.contains(&"assets"),
            can_blobs: words.contains(&"blobs"),
            can_restore: words.contains(&"restore"),
            can_actor_restore: words.contains(&"actor-restore"),
            can_recorded_head: words.contains(&"recorded-head"),
            can_multi_app: words.contains(&"multi-app"),
            can_place: words.contains(&"place"),
            can_load_moves: words.contains(&crate::rebalance::by_load::WORD),
            can_incarnations: words.contains(&crate::incarnation::WORD),
            can_restore_wait: words.contains(&crate::restore_wait::WORD),
            can_restore_state: words.contains(&crate::restore_state::WORD),
            can_sealed_state: words.contains(&crate::sealed_state::WORD),
            can_apart: words.contains(&"apart"),
            can_genfloor: words.contains(&"genfloor"),
            can_witness: words.contains(&"witness"),
            can_witness_landings: words.contains(&"witness-landings"),
            can_witness_open: words.contains(&"witness-open"),
            can_connect: words.contains(&"connect"),
            can_connect_redis: words.contains(&"connect-redis"),
            can_connect_mysql: words.contains(&"connect-mysql"),
            can_connect_nats: words.contains(&"connect-nats"),
            can_connect_postgres_transactions: words.contains(&"connect-postgres-transactions"),
            can_remove_records: words.contains(&crate::removal::WORD),
            can_wasi3: words.contains(&"wasi3"),
            can_pool_total: words.contains(&crate::pool_total::WORD),
            pool_claims: crate::pool_total::claims(words.iter().copied()),
            witness_store: words.iter().find_map(|w| {
                let value = w.strip_prefix("witness-store=")?;
                if value.len() != 32
                    || !value
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                {
                    return None;
                }
                let mut id = [0; 16];
                for (i, byte) in id.iter_mut().enumerate() {
                    *byte = u8::from_str_radix(&value[i * 2..i * 2 + 2], 16).ok()?;
                }
                Some(crate::witness::StoreId(id))
            }),
            can_trace: words.contains(&"traces"),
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
    witness_store: std::sync::OnceLock<crate::witness::StoreId>,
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
            sealed_source: std::sync::OnceLock::new(),
            pool_claims: std::sync::Mutex::default(),
            place: false,
            load_moves: false,
            wasi3: false,
            traces: false,
            witness_store: std::sync::OnceLock::new(),
            witness: std::sync::atomic::AtomicBool::new(false),
            ttl_ms,
            max_skew_ms,
        })
    }

    /// Publish the store identity without announcing the witness capability.
    pub fn set_witness_store(&self, id: crate::witness::StoreId) {
        let _ = self.witness_store.set(id);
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
            can_take: true,
            can_front: true,
            can_handoff: true,
            can_end: true,
            can_flush: true,
            can_rate_limits: true,
            can_assets: true,
            can_blobs: true,
            can_restore: true,
            can_actor_restore: true,
            can_recorded_head: true,
            can_multi_app: true,
            can_place: self.place,
            can_load_moves: self.load_moves,
            can_incarnations: true,
            can_restore_wait: true,
            can_restore_state: true,
            can_sealed_state,
            can_apart: true,
            // Only a node of the version that reads the generation floor
            // (ADR 0045, section 5): one of an older version, or one whose
            // version does not parse, does not announce it.
            can_genfloor: crate::app_format::floor::Minor::of_node_version(&self.version)
                .is_some_and(|v| v >= crate::generation_floor::SINCE),
            // ADR 0046: announced once the whole feature is built.
            can_witness: self.witness_enabled(),
            can_witness_landings: self.witness_enabled(),
            can_witness_open: self.witness_enabled(),
            // ADR 0032, section 15: announced only by a build that carries
            // the connector itself, never by one that only reads its
            // manifest lines and secrets scope.
            can_connect: crate::upgrade::CONNECTIONS_BUILT,
            can_connect_redis: crate::upgrade::CONNECT_REDIS_BUILT,
            can_connect_mysql: crate::upgrade::CONNECT_MYSQL_BUILT,
            can_connect_nats: crate::upgrade::CONNECT_NATS_BUILT,
            can_connect_postgres_transactions: crate::upgrade::CONNECT_POSTGRES_TRANSACTIONS_BUILT,
            // ADR 0054, section 7: every node of this version knows the
            // mark and the ended index.
            can_remove_records: true,
            can_wasi3: self.wasi3,
            // ADR 0055, section 10: every node of this version keeps
            // claims for a binding with a total.
            can_pool_total: true,
            pool_claims: self.pool_claims(),
            witness_store: self.witness_store.get().copied(),
            can_trace: self.traces,
            process: self.process.clone(),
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

/// The live nodes serving `served` (`tenant/app`) that do not announce
/// `recorded-head` (ADR 0035, section 5): an app that enabled the format
/// refuses service while any is found.
pub fn without_recorded_head<'a>(
    nodes: &'a [NodeInfo],
    served: &str,
    now_ms: u64,
    horizon_ms: u64,
) -> Vec<&'a str> {
    nodes
        .iter()
        .filter(|n| serves(n, served) && !n.can_recorded_head && is_live(n, now_ms, horizon_ms))
        .map(|n| n.id.as_str())
        .collect()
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
