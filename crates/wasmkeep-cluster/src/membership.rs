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
        let load = lines.next().and_then(Load::parse);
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
    /// `records-removed`, `traces`, `wasi3`, `pool-total`, `load-moves`).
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

    /// Whether a runtime read every `period_ms` reads the nodes itself
    /// this period: the process's rounds have been quiet (no round issued
    /// or landed, and the runtime joined) for `quiet_ms` (`None`: no round
    /// ever was), more than its period and a quarter, as when their task ended (a panic). Its view,
    /// failovers and twin check are then no later than when it read
    /// alone (ADR 0038, section 3).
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
mod pool_claim_tests {
    use super::*;

    /// ADR 0055, sections 2 and 10: the claims ride line 11 among the
    /// capability words, read back by binding; a reader that does not
    /// know them (0.15's) reads the rest of the line as before, and a
    /// node with no total writes none.
    #[test]
    fn claims_ride_line_11_and_an_older_reader_skips_them() {
        let m = Membership::new(Dir, Fixed(1_000), "a", "http://a", 10_000, 1_000).unwrap();
        let bare = m.lease_payload();
        assert!(!String::from_utf8_lossy(&bare).contains("pool:"));
        let n = m.set_pool_claims(std::collections::BTreeMap::from([
            ("main".to_owned(), 4),
            ("cache".to_owned(), 0),
        ]));
        assert_eq!(
            m.set_pool_claims(m.pool_claims()),
            n,
            "unchanged: same number"
        );
        let (payload, number) = m.lease_payload_numbered();
        assert_eq!(number, n);
        let text = String::from_utf8(payload.clone()).unwrap();
        let line = text.lines().nth(8).unwrap();
        assert!(
            line.contains("pool-total") && line.contains("pool:cache=0 pool:main=4"),
            "{line}"
        );
        let body = NodeLeaseObject {
            state: NodeState::Live,
            instance: Some("i".into()),
            written_at_ms: 1_000,
        }
        .encode_with(&payload);
        let info = NodeInfo::decode(&body).unwrap();
        assert!(info.can_pool_total);
        assert_eq!(info.pool_claims.get("main"), Some(&4));
        assert_eq!(info.pool_claims.get("cache"), Some(&0));
        // Every other capability reads as it did without the claims.
        let without = NodeInfo::decode(
            &NodeLeaseObject {
                state: NodeState::Live,
                instance: Some("i".into()),
                written_at_ms: 1_000,
            }
            .encode_with(&bare),
        )
        .unwrap();
        assert_eq!(
            info.capabilities().collect::<Vec<_>>(),
            without.capabilities().collect::<Vec<_>>()
        );
    }

    struct Dir;
    impl Directory for Dir {
        #[cfg(test)]
        async fn put(&self, _: &str, _: Vec<u8>) -> Result<(), BucketError> {
            Ok(())
        }
        async fn list(&self, _: &str) -> Result<Vec<(String, Vec<u8>)>, BucketError> {
            Ok(Vec::new())
        }
        async fn read(&self, _: &[String]) -> Result<Vec<(String, Vec<u8>)>, BucketError> {
            Ok(Vec::new())
        }
    }

    struct Fixed(u64);
    impl Clock for Fixed {
        fn now_ms(&self) -> u64 {
            self.0
        }
    }
}

#[cfg(test)]
mod shared_reads_tests {
    use super::*;

    fn ids(n: &Next<&'static str>) -> Vec<String> {
        match n {
            Next::Read(r) => r.ids.clone(),
            other => panic!("{other:?}"),
        }
    }

    /// Each node once a round for every runtime of the process: the nodes
    /// that may still write and each runtime's own id, at the shortest
    /// period; nothing while no runtime is joined.
    #[test]
    fn one_round_reads_each_node_once_for_every_runtime() {
        let s: SharedReads<&'static str> = SharedReads::new();
        assert_eq!(s.round(["c".to_owned()], |_| true), Next::Idle);
        let shop = s.join("shop-1", 3_000, "shop");
        s.join("blog-1", 1_000, "blog");
        let writers = || ["blog-1", "c", "shop-1", "d"].map(str::to_owned);
        let Next::Read(r) = s.round(writers(), |_| true) else {
            panic!()
        };
        assert_eq!(r.ids, ["blog-1", "c", "d", "shop-1"]);
        assert_eq!(r.period_ms, 1_000);
        assert_eq!(s.period_ms(), Some(1_000));
        assert_eq!(r.runtimes, ["shop", "blog"]);
        // The first runtime leaves: the reads go on for the other.
        s.leave(shop);
        assert_eq!(
            ids(&s.round(writers(), |_| true)),
            ["blog-1", "c", "d", "shop-1"]
        );
        // A runtime `alive` refuses is dropped as if it had left.
        assert_eq!(s.round(writers(), |h| *h != "blog"), Next::Idle);
        assert!(s.runtimes(|_| true).is_empty());
        // One joins again: the reads resume.
        s.join("shop-1", 3_000, "shop");
        assert_eq!(ids(&s.round(["c".to_owned()], |_| true)), ["c", "shop-1"]);
    }

    /// The broken variant the simulations check: the reads end with the
    /// first runtime that joined, whoever else is joined.
    #[test]
    fn the_broken_reader_ends_with_its_first_runtime() {
        let s: SharedReads<&'static str> = SharedReads::with_fault(ReaderFault::EndsWithFirst);
        let shop = s.join("shop-1", 1_000, "shop");
        s.join("blog-1", 1_000, "blog");
        assert!(matches!(s.round(Vec::new(), |_| true), Next::Read(_)));
        s.leave(shop);
        assert_eq!(s.round(Vec::new(), |_| true), Next::Ended);
    }

    /// One early read per heartbeat for the process: a second runtime due
    /// to read the same node early for the same heartbeat waits for the
    /// first one's read while it is under way, and does not read once it
    /// landed; a newer heartbeat may be read early again.
    #[test]
    fn a_node_is_read_early_once_a_heartbeat_for_the_process() {
        let s: SharedReads<&'static str> = SharedReads::new();
        s.join("shop-1", 1_000, "shop");
        let due = |w: u64| [("c".to_owned(), w), ("d".to_owned(), 7)];
        let reads = |read: &[&str], pending: &[&str]| EarlyReads {
            read: read.iter().map(|id| (*id).to_owned()).collect(),
            pending: pending.iter().map(|id| (*id).to_owned()).collect(),
        };
        assert_eq!(s.read_early(due(5)), reads(&["c", "d"], &[]));
        assert_eq!(s.read_early(due(5)), reads(&[], &["c", "d"]));
        s.early_reads_ended(&["c".to_owned(), "d".to_owned()], &[]);
        assert_eq!(s.read_early(due(5)), reads(&[], &[]));
        assert_eq!(s.read_early(due(6)), reads(&["c"], &[]));
        // A node no longer read by the rounds is forgotten.
        let _ = s.round(["c".to_owned()], |_| true);
        assert_eq!(s.read_early(due(6)), reads(&["d"], &["c"]));
    }

    /// An early read that failed or timed out was no read: another
    /// runtime due to read that node early for the same heartbeat reads it
    /// (the trust in a live peer must not lapse until the next round).
    #[test]
    fn an_early_read_that_failed_is_read_by_another_runtime() {
        let s: SharedReads<&'static str> = SharedReads::new();
        s.join("shop-1", 1_000, "shop");
        let due = || [("c".to_owned(), 5)];
        assert_eq!(s.read_early(due()).read, ["c"]);
        assert_eq!(s.read_early(due()).pending, ["c"]);
        s.early_reads_ended(&["c".to_owned()], &["c".to_owned()]);
        assert_eq!(s.read_early(due()).read, ["c"]);
    }

    /// A runtime reads the nodes itself when the process's rounds have
    /// been quiet (no round issued or landed) for more than its period and
    /// a quarter, as when the task of the rounds ended; the broken variant
    /// never does.
    #[test]
    fn a_runtime_reads_itself_once_the_rounds_are_quiet_past_its_period() {
        let s: SharedReads<&'static str> = SharedReads::new();
        assert!(!s.rounds_stalled(Some(1_000), 1_000));
        assert!(!s.rounds_stalled(Some(1_250), 1_000));
        assert!(s.rounds_stalled(Some(1_251), 1_000));
        assert!(s.rounds_stalled(None, 1_000));
        let broken: SharedReads<&'static str> = SharedReads::with_fault(ReaderFault::NoFallback);
        assert!(!broken.rounds_stalled(Some(60_000), 1_000));
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::collections::BTreeMap;
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    use super::*;

    #[derive(Default)]
    struct Mem(RefCell<BTreeMap<String, Vec<u8>>>);

    /// ADR 0020, amendment of 2026-11-20: a peer whose trust would end
    /// before the next round of reads could land is read again early,
    /// `lead` before its trust ends (at once if that passed); peers with
    /// room are left to the round.
    #[test]
    fn a_trust_about_to_end_before_the_next_round_lands_is_read_early() {
        let (now, next, lead) = (100_000, 103_000, 2_670);
        // A healthy bucket: every trust ends well after the next round.
        assert_eq!(
            early_reads([("b", 107_500), ("c", 105_700)], now, next, lead),
            None
        );
        // One whose trust ends before `next + lead`: read `lead` ahead.
        assert_eq!(
            early_reads([("b", 107_500), ("c", 105_000)], now, next, lead),
            Some((102_330, vec!["c"]))
        );
        // Already within `lead` of its end, or past it: at once. Every peer
        // due before the round is read with the earliest.
        assert_eq!(
            early_reads(
                [("b", 101_000), ("c", 105_000), ("d", 99_000)],
                now,
                next,
                lead
            ),
            Some((now, vec!["b", "c", "d"]))
        );
    }

    /// The clamp at first sight (ADR 0020, amendment of 2026-11-20): a
    /// heartbeat dated ahead of this clock counts as written when this
    /// node first read it, never later, and reading it again does not move
    /// that.
    #[test]
    fn a_heartbeat_dated_ahead_counts_from_its_first_read() {
        let mut seen = FirstSeen::default();
        assert_eq!(seen.written_at("b", 5_000, 1_000), 1_000);
        assert_eq!(seen.written_at("b", 5_000, 3_000), 1_000);
        // Not ahead: its own date.
        assert_eq!(seen.written_at("c", 900, 1_000), 900);
        // A new write is a new first sight.
        assert_eq!(seen.written_at("b", 6_000, 4_000), 4_000);
        assert_eq!(seen.written_at("b", 3_500, 4_100), 3_500);
        // Nodes no longer read are forgotten.
        seen.retain(|id| id == "c");
        assert_eq!(seen.written_at("b", 6_000, 9_000), 6_000);
    }

    impl Directory for &Mem {
        async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
            self.0.borrow_mut().insert(key.into(), body);
            Ok(())
        }
        async fn list(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>, BucketError> {
            Ok(self
                .0
                .borrow()
                .iter()
                .filter(|(k, _)| k.starts_with(prefix))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect())
        }
        async fn read(&self, keys: &[String]) -> Result<Vec<(String, Vec<u8>)>, BucketError> {
            Ok(keys
                .iter()
                .filter_map(|k| Some((k.clone(), self.0.borrow().get(k)?.clone())))
                .collect())
        }
    }

    struct At<'a>(&'a Cell<u64>);
    impl Clock for At<'_> {
        fn now_ms(&self) -> u64 {
            self.0.get()
        }
    }

    fn run<F: Future>(f: F) -> F::Output {
        let mut f = std::pin::pin!(f);
        match f.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(v) => v,
            Poll::Pending => unreachable!("in-memory futures never suspend"),
        }
    }

    #[test]
    fn reading_the_known_nodes_gives_what_a_listing_gives_for_them() {
        let mem = Mem::default();
        let t = Cell::new(10_000);
        let a = Membership::new(&mem, At(&t), "node-a", "10.0.0.1:7443", 3_000, 500).unwrap();
        let b = Membership::new(&mem, At(&t), "node-b", "10.0.0.2:7443", 3_000, 500).unwrap();
        run(a.heartbeat()).unwrap();
        run(b.heartbeat()).unwrap();
        let listed = run(a.heartbeats()).unwrap();
        let ids = ["node-b".to_owned(), "node-a".to_owned(), "gone".to_owned()];
        // Sorted, the gone one left out, the bodies the same.
        assert_eq!(run(heartbeats_of(&a.directory, &ids)).unwrap(), listed);
        // A node it does not know is not read.
        assert_eq!(
            run(heartbeats_of(&a.directory, &ids[1..2])).unwrap(),
            listed[..1].to_vec()
        );
    }

    #[test]
    fn nodes_appear_and_expire() {
        let mem = Mem::default();
        let (ta, tb) = (Cell::new(1_000), Cell::new(1_000));
        let a = Membership::new(&mem, At(&ta), "node-a", "10.0.0.1:7443", 3_000, 500).unwrap();
        let b = Membership::new(&mem, At(&tb), "node-b", "10.0.0.2:7443", 3_000, 500).unwrap();
        run(a.heartbeat()).unwrap();
        run(b.heartbeat()).unwrap();
        let ids = |m: &Membership<&Mem, At<'_>>| {
            run(m.live_nodes())
                .unwrap()
                .into_iter()
                .map(|n| n.id)
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(&a), ["node-a", "node-b"]);
        assert_eq!(run(a.live_nodes()).unwrap()[1].address, "10.0.0.2:7443");

        // b stops; a keeps beating. After ttl + skew, b is gone.
        ta.set(1_000 + 3_500);
        run(a.heartbeat()).unwrap();
        assert_eq!(ids(&a), ["node-a", "node-b"]);
        ta.set(1_000 + 3_501);
        assert_eq!(ids(&a), ["node-a"]);
    }

    #[test]
    fn junk_under_the_prefix_is_ignored() {
        let mem = Mem::default();
        let t = Cell::new(0);
        mem.0
            .borrow_mut()
            .insert("nodes/garbage".into(), b"not a heartbeat".to_vec());
        let a = Membership::new(&mem, At(&t), "a", "x:1", 3_000, 0).unwrap();
        run(a.heartbeat()).unwrap();
        assert_eq!(run(a.live_nodes()).unwrap().len(), 1);
    }

    #[test]
    fn a_heartbeat_under_another_key_cannot_pose_as_a_node() {
        // `nodes/x` claiming to be node `a` (to receive calls meant for a),
        // and one with an invalid id: both ignored.
        let mem = Mem::default();
        let t = Cell::new(0);
        let a = Membership::new(&mem, At(&t), "a", "real:1", 3_000, 0).unwrap();
        run(a.heartbeat()).unwrap();
        let forged = NodeInfo {
            id: "a".into(),
            address: "attacker:1".into(),
            version: "0".into(),
            written_at_ms: 0,
            app: String::new(),
            cluster_address: None,
            tls_pins: Vec::new(),
            drain: Some(DrainState::Serving),
            reads_secrets: false,
            can_take: false,
            can_front: false,
            can_handoff: false,
            can_end: false,
            can_flush: false,
            can_rate_limits: false,
            can_assets: false,
            can_blobs: false,
            can_restore: false,
            can_actor_restore: false,
            instance: Some("test".into()),
            lease: Some(NodeState::Live),
            load: None,
            can_recorded_head: false,
            can_multi_app: false,
            can_place: false,
            can_apart: false,
            can_genfloor: false,
            can_witness: false,
            can_witness_landings: false,
            can_witness_open: false,
            can_connect: false,
            can_connect_redis: false,
            can_connect_mysql: false,
            can_connect_nats: false,
            can_connect_postgres_transactions: false,
            can_remove_records: false,
            can_wasi3: false,
            can_pool_total: false,
            can_load_moves: false,
            pool_claims: Default::default(),
            witness_store: None,
            can_trace: false,
            process: None,
        };
        mem.0.borrow_mut().insert("nodes/x".into(), forged.encode());
        mem.0
            .borrow_mut()
            .insert("nodes/x/a".into(), forged.encode());
        let bad_id = NodeInfo {
            id: "Not Valid".into(),
            ..forged.clone()
        };
        mem.0
            .borrow_mut()
            .insert("nodes/Not Valid".into(), bad_id.encode());
        let live = run(a.live_nodes()).unwrap();
        assert_eq!(live.len(), 1, "{live:?}");
        assert_eq!(live[0].address, "real:1");
    }

    #[test]
    fn retired_heartbeat_headers_do_not_decode() {
        for body in [
            b"wasmkeep-node 1\na\nhttp://a\n0.1.0\n5\n".as_slice(),
            b"wasmkeep-node 2\na\nhttp://a\n0.3.0\n5\nt/a\n".as_slice(),
        ] {
            assert_eq!(NodeInfo::decode(body), None);
        }
    }

    fn tls_node() -> NodeInfo {
        NodeInfo {
            id: "a".into(),
            address: "http://10.0.0.1:8080".into(),
            version: "1".into(),
            written_at_ms: 5,
            app: "acme/shop".into(),
            cluster_address: Some("https://10.0.0.1:8443".into()),
            tls_pins: vec![[0xab; 32], [0x01; 32]],
            drain: Some(DrainState::Serving),
            reads_secrets: false,
            can_take: false,
            can_front: false,
            can_handoff: false,
            can_end: false,
            can_flush: false,
            can_rate_limits: false,
            can_assets: false,
            can_blobs: false,
            can_restore: false,
            can_actor_restore: false,
            instance: Some("test".into()),
            lease: Some(NodeState::Live),
            load: None,
            can_recorded_head: false,
            can_multi_app: false,
            can_place: false,
            can_apart: false,
            can_genfloor: false,
            can_witness: false,
            can_witness_landings: false,
            can_witness_open: false,
            can_connect: false,
            can_connect_redis: false,
            can_connect_mysql: false,
            can_connect_nats: false,
            can_connect_postgres_transactions: false,
            can_remove_records: false,
            can_wasi3: false,
            can_pool_total: false,
            can_load_moves: false,
            pool_claims: Default::default(),
            witness_store: None,
            can_trace: false,
            process: None,
        }
    }

    #[test]
    fn line_10_says_the_node_reads_secrets_and_older_readers_ignore_it() {
        let node = NodeInfo {
            cluster_address: None,
            tls_pins: Vec::new(),
            drain: Some(DrainState::Serving),
            reads_secrets: true,
            ..tls_node()
        };
        let body = node.encode();
        assert!(body.ends_with(b"\n\n\nserving\nsecrets\n\n"), "{body:?}");
        assert_eq!(NodeInfo::decode(&body), Some(node.clone()));
        // Without line 10 (a node from before ADR 0016).
        let older = NodeInfo {
            reads_secrets: false,
            ..node
        };
        assert!(!NodeInfo::decode(&older.encode()).unwrap().reads_secrets);
        // Real heartbeats say it.
        let mem = Mem::default();
        let t = Cell::new(0);
        let a = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0).unwrap();
        run(a.heartbeat()).unwrap();
        assert!(run(a.live_nodes()).unwrap()[0].reads_secrets);
    }

    #[test]
    fn line_11_says_the_node_takes_actors_and_older_readers_ignore_it() {
        let node = NodeInfo {
            cluster_address: None,
            tls_pins: Vec::new(),
            drain: Some(DrainState::Serving),
            reads_secrets: false,
            can_take: true,
            can_front: false,
            can_handoff: false,
            can_end: false,
            instance: Some("test".into()),
            ..tls_node()
        };
        let body = node.encode();
        // Line 10 is written empty so line 11 stays line 11.
        assert!(body.ends_with(b"\n\n\nserving\n\ntake\n"), "{body:?}");
        let read = NodeInfo::decode(&body).unwrap();
        assert!(read.can_take && !read.reads_secrets);
        // A list of words: `take` among others counts.
        let words = String::from_utf8(body)
            .unwrap()
            .replace("\ntake\n", "\nlater take\n");
        assert!(NodeInfo::decode(words.as_bytes()).unwrap().can_take);
        let none = NodeInfo {
            can_take: false,
            can_front: false,
            can_handoff: false,
            can_end: false,
            instance: Some("test".into()),
            ..node
        };
        assert!(!NodeInfo::decode(&none.encode()).unwrap().can_take);
    }

    #[test]
    fn a_heartbeat_without_a_readable_drain_line_predates_draining() {
        let base = "wasmkeep-node 3\nlive test\n5\na\nhttp://x:1\n1\nt/\n";
        for body in [
            base.to_owned(),
            format!("{base}\n\n"),
            format!("{base}\n\nleaving\n"),
            format!("{base}\n\nDraining\n"),
        ] {
            let info = NodeInfo::decode(body.as_bytes()).unwrap();
            assert_eq!(info.drain, None, "{body:?}");
        }
    }

    #[test]
    fn a_node_publishes_its_drain_state() {
        let mem = Mem::default();
        let t = Cell::new(0);
        let a = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0).unwrap();
        run(a.heartbeat()).unwrap();
        assert_eq!(
            run(a.live_nodes()).unwrap()[0].drain,
            Some(DrainState::Serving)
        );
        a.set_drain_state(DrainState::Stuck);
        run(a.heartbeat()).unwrap();
        assert_eq!(
            run(a.live_nodes()).unwrap()[0].drain,
            Some(DrainState::Stuck)
        );
    }

    #[test]
    fn malformed_tls_lines_are_dropped() {
        let base = "wasmkeep-node 3\nlive test\n5\na\nhttp://x:1\n1\nt/\n";
        let pin = "ab".repeat(32);
        let cases = [
            // (line 7, line 8, address kept, pins kept)
            ("http://x:2", pin.as_str(), false, 1),
            ("https://x:2 y", pin.as_str(), false, 1),
            ("https://", pin.as_str(), false, 1),
            ("https://x:2", &pin[..63], true, 0),
            ("https://x:2", &"AB".repeat(32), true, 0),
            ("https://x:2", &format!("{pin} {pin} {pin}"), true, 0),
            ("https://x:2", &format!("{pin}  {pin}"), true, 0),
            ("https://x:2", &format!("{pin} {pin}"), true, 2),
        ];
        for (address, pins, address_kept, pins_kept) in cases {
            let body = format!("{base}{address}\n{pins}\n");
            let info = NodeInfo::decode(body.as_bytes()).unwrap();
            assert_eq!(info.cluster_address.is_some(), address_kept, "{body:?}");
            assert_eq!(info.tls_pins.len(), pins_kept, "{body:?}");
        }
    }

    #[test]
    fn pins_count_only_under_the_nodes_own_key() {
        let mem = Mem::default();
        let t = Cell::new(0);
        let a = Membership::new(&mem, At(&t), "a", "http://real:1", 3_000, 0)
            .unwrap()
            .with_cluster_tls("https://real:2", vec![[7; 32]]);
        run(a.heartbeat()).unwrap();
        // Another key claiming to be a, with the attacker's pin.
        let forged = NodeInfo {
            tls_pins: vec![[9; 32]],
            cluster_address: Some("https://attacker:2".into()),
            ..run(a.live_nodes()).unwrap()[0].clone()
        };
        mem.0.borrow_mut().insert("nodes/x".into(), forged.encode());
        let live = run(a.live_nodes()).unwrap();
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].tls_pins, vec![[7; 32]]);
        assert_eq!(live[0].cluster_address.as_deref(), Some("https://real:2"));
    }

    /// A node lease with `node`'s payload, as `NodeLease` writes it.
    fn format3(node: &NodeInfo, state: NodeState, instance: &str) -> Vec<u8> {
        NodeLeaseObject {
            state,
            instance: Some(instance.into()),
            written_at_ms: node.written_at_ms,
        }
        .encode_with(&node.payload())
    }

    #[test]
    fn a_node_lease_is_a_heartbeat_both_decoders_read() {
        let node = NodeInfo {
            drain: Some(DrainState::Draining),
            reads_secrets: true,
            can_take: true,
            can_front: true,
            can_handoff: true,
            can_end: true,
            // Ignored by the payload: the lease line names the process.
            instance: Some("dead".into()),
            ..tls_node()
        };
        let body = format3(&node, NodeState::Live, "beef");
        let read = NodeInfo::decode(&body).unwrap();
        assert_eq!(
            read,
            NodeInfo {
                instance: Some("beef".into()),
                lease: Some(NodeState::Live),
                ..node.clone()
            }
        );
        let o = NodeLeaseObject::decode(&body).unwrap();
        assert_eq!(o.instance.as_deref(), Some("beef"));
        assert_eq!(o.written_at_ms, node.written_at_ms);
        assert_eq!(crate::node_lease::tail(&body), &node.payload()[..]);
    }

    #[test]
    fn a_released_or_fenced_node_is_not_live_whatever_its_age() {
        let node = tls_node();
        for (state, live) in [
            (NodeState::Live, true),
            (NodeState::Released, false),
            (NodeState::Fenced, false),
        ] {
            let read = NodeInfo::decode(&format3(&node, state, "beef")).unwrap();
            assert_eq!(
                is_live(&read, node.written_at_ms, 10_000),
                live,
                "{state:?}"
            );
        }
    }

    #[test]
    fn the_listing_reads_node_leases_and_skips_a_bare_fence() {
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = Membership::new(&mem, At(&t), "a", "http://a:1", 3_000, 0)
            .unwrap()
            .with_instance("beef");
        let info = NodeInfo {
            written_at_ms: 1_000,
            ..a.info()
        };
        mem.0
            .borrow_mut()
            .insert("nodes/a".into(), format3(&info, NodeState::Live, "beef"));
        // An operator's fence over an absent object has no payload: it
        // frees records (`node_lease::frees`) but names no address.
        mem.0.borrow_mut().insert(
            "nodes/b".into(),
            NodeLeaseObject {
                state: NodeState::Fenced,
                instance: Some("test".into()),
                written_at_ms: 900,
            }
            .encode(),
        );
        let all = run(a.heartbeats()).unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].id, "a");
        assert_eq!(all[0].instance.as_deref(), Some("beef"));
        assert_eq!(run(a.live_nodes()).unwrap().len(), 1);
        // What the lease task writes after the lease lines.
        assert_eq!(a.lease_payload(), info.payload());
    }

    /// Format 3's decoder before payload line 10, frozen: what a node of
    /// the version before it runs. It reads 9 payload lines, no more.
    fn decode_before_load(body: &[u8]) -> Option<NodeInfo> {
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
        let words = NodeInfo::words(lines.next());
        Some(NodeInfo {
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
            can_front: false,
            can_handoff: false,
            can_end: false,
            can_flush: false,
            can_rate_limits: false,
            can_assets: false,
            can_blobs: false,
            can_restore: false,
            can_actor_restore: false,
            instance: lease.instance,
            lease: Some(lease.state),
            load: None,
            can_recorded_head: false,
            can_multi_app: false,
            can_place: false,
            can_apart: false,
            can_genfloor: false,
            can_witness: false,
            can_witness_landings: false,
            can_witness_open: false,
            can_connect: false,
            can_connect_redis: false,
            can_connect_mysql: false,
            can_connect_nats: false,
            can_connect_postgres_transactions: false,
            can_remove_records: false,
            can_wasi3: false,
            can_pool_total: false,
            can_load_moves: false,
            pool_claims: Default::default(),
            witness_store: None,
            can_trace: false,
            process: None,
        })
    }

    fn loaded_node() -> NodeInfo {
        NodeInfo {
            drain: Some(DrainState::Serving),
            reads_secrets: true,
            can_take: true,
            can_front: false,
            can_handoff: false,
            can_end: false,
            load: Some(Load {
                actors: 12,
                sockets: 3,
                events_per_min: Some(840),
                front_per_min: Some(90),
                actor_room: None,
                socket_room: None,
                misplaced: None,
                above: None,
            }),
            ..tls_node()
        }
    }

    #[test]
    fn payload_line_10_carries_the_load_and_older_readers_ignore_it() {
        let node = loaded_node();
        let payload = String::from_utf8(node.payload()).unwrap();
        let lines: Vec<&str> = payload.lines().collect();
        assert_eq!(lines.len(), 10, "{payload}");
        assert_eq!(lines[8], "take");
        assert_eq!(
            lines[9],
            "load actors=12 sockets=3 events_per_min=840 front_per_min=90"
        );
        let body = format3(&node, NodeState::Live, "beef");
        let read = NodeInfo::decode(&body).unwrap();
        assert_eq!(read.load, node.load);
        // A node of the version before reads every other field as before.
        assert_eq!(
            decode_before_load(&body),
            Some(NodeInfo {
                load: None,
                ..read.clone()
            })
        );
        // Unknown yet: `-`.
        let early = NodeInfo {
            load: Some(Load {
                events_per_min: None,
                front_per_min: None,
                ..node.load.unwrap()
            }),
            ..node.clone()
        };
        assert!(
            String::from_utf8(early.payload())
                .unwrap()
                .ends_with("\ntake\nload actors=12 sockets=3 events_per_min=- front_per_min=-\n")
        );
        let read = NodeInfo::decode(&format3(&early, NodeState::Live, "beef")).unwrap();
        assert_eq!(read.load, early.load);
        // No load yet: the 9 lines as before, byte for byte.
        let none = NodeInfo { load: None, ..node };
        assert_eq!(
            String::from_utf8(none.payload()).unwrap().lines().count(),
            9
        );
        assert!(none.payload().ends_with(b"\nsecrets\ntake\n"));
    }

    #[test]
    fn line_11_says_the_node_runs_fronts_and_older_readers_ignore_it() {
        // ADR 0023: `front` beside `take`, as a list of words.
        let node = NodeInfo {
            can_front: true,
            can_handoff: false,
            can_end: false,
            ..loaded_node()
        };
        let payload = String::from_utf8(node.payload()).unwrap();
        assert_eq!(payload.lines().nth(8), Some("take front"), "{payload}");
        let read = NodeInfo::decode(&format3(&node, NodeState::Live, "beef")).unwrap();
        assert!(read.can_take && read.can_front);
        assert_eq!(read.load, node.load);
        // Format 2 (line 11) carries it too.
        let read = NodeInfo::decode(&node.encode()).unwrap();
        assert!(read.can_take && read.can_front);
        // Without `take`, alone.
        let alone = NodeInfo {
            can_take: false,
            ..node.clone()
        };
        let read = NodeInfo::decode(&format3(&alone, NodeState::Live, "beef")).unwrap();
        assert!(!read.can_take && read.can_front);
        // A node of the version before reads `take` among the words, and
        // ignores `front`; one of this version ignores words it does not
        // know, and a node without the word lacks it.
        assert!(
            decode_before_load(&format3(&node, NodeState::Live, "beef"))
                .is_some_and(|n| n.can_take)
        );
        let body = "wasmkeep-node 3\nlive beef\n5\na\nhttp://a\n1\nacme/shop\n\n\nserving\n\nlater front take\n";
        let read = NodeInfo::decode(body.as_bytes()).unwrap();
        assert!(read.can_take && read.can_front);
        let body =
            "wasmkeep-node 3\nlive beef\n5\na\nhttp://a\n1\nacme/shop\n\n\nserving\n\ntake\n";
        assert!(!NodeInfo::decode(body.as_bytes()).unwrap().can_front);
        // Real heartbeats say it.
        let mem = Mem::default();
        let t = Cell::new(0);
        let a = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0).unwrap();
        let payload = String::from_utf8(a.lease_payload()).unwrap();
        assert_eq!(
            payload.lines().nth(8),
            Some(
                "take front handoff ends flush rate_limits restore actor-restore recorded-head multi-app assets blobs apart genfloor connect connect-redis connect-mysql connect-nats connect-postgres-transactions records-removed pool-total"
            ),
            "{payload}"
        );
    }

    /// ADR 0045, section 5: `genfloor` is announced by a node of 0.10 or
    /// later only, never by an older one or one whose version does not
    /// parse.
    #[test]
    fn genfloor_is_announced_from_0_10_only() {
        let mem = Mem::default();
        let t = Cell::new(0);
        for (version, announced) in [
            ("0.9.0", false),
            ("0.9.9+test.abc", false),
            ("0.10.0", true),
            ("0.10.0+test.abc", true),
            ("1.0.0", true),
            ("junk", false),
        ] {
            let m = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0)
                .unwrap()
                .with_version(version);
            assert_eq!(m.info().can_genfloor, announced, "{version}");
        }
    }

    /// ADR 0038: this binary announces `multi-app` and, when given, its
    /// process's id; older readers ignore both, and an id that is not one
    /// is ignored.
    #[test]
    fn multi_app_and_the_process_are_announced() {
        let mem = Mem::default();
        let t = Cell::new(0);
        let membership = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0)
            .unwrap()
            .with_process("edge-1");
        let decoded =
            NodeInfo::decode(&format3(&membership.info(), NodeState::Live, "beef")).unwrap();
        assert!(decoded.can_multi_app);
        assert_eq!(decoded.process.as_deref(), Some("edge-1"));
        let plain = Membership::new(&mem, At(&t), "b", "http://x:1", 3_000, 0).unwrap();
        let decoded = NodeInfo::decode(&format3(&plain.info(), NodeState::Live, "beef")).unwrap();
        assert!(decoded.can_multi_app);
        assert_eq!(decoded.process, None);
        let words = NodeInfo::words(Some("take process=Bad_Id multi-app"));
        assert!(words.can_multi_app);
        assert_eq!(words.process, None);
        let words = NodeInfo::words(Some("take process=edge-2"));
        assert!(!words.can_multi_app);
        assert_eq!(words.process.as_deref(), Some("edge-2"));
    }

    /// ADR 0035, section 5: this binary announces `recorded-head`; a live
    /// node of the app without it is found, a stopped one or another
    /// app's is not; an older reader ignores the word.
    #[test]
    fn recorded_head_capability_is_announced_and_checked() {
        let mem = Mem::default();
        let t = Cell::new(0);
        let membership = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0).unwrap();
        let mut node = membership.info();
        let decoded = NodeInfo::decode(&format3(&node, NodeState::Live, "beef")).unwrap();
        assert!(decoded.can_recorded_head);
        node.app = "acme/shop".into();
        node.written_at_ms = 10_000;
        let mut old = node.clone();
        old.id = "old".into();
        old.can_recorded_head = false;
        let mut stopped = old.clone();
        stopped.id = "stopped".into();
        stopped.lease = Some(NodeState::Released);
        let mut other = old.clone();
        other.id = "other".into();
        other.app = "acme/blog".into();
        let nodes = [node, old, stopped, other];
        assert_eq!(
            without_recorded_head(&nodes, "acme/shop", 10_500, 15_000),
            vec!["old"]
        );
        // A heartbeat naming no app (format 1) counts for a `default` app.
        let mut format1 = nodes[1].clone();
        format1.app = String::new();
        assert!(serves(&format1, "acme/default"));
        assert!(!serves(&format1, "acme/shop"));
        // Stale: no longer live.
        assert!(without_recorded_head(&nodes, "acme/shop", 99_000, 15_000).is_empty());
    }

    #[test]
    fn actor_restore_capability_is_announced_and_round_trips() {
        let mem = Mem::default();
        let t = Cell::new(0);
        let membership = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0).unwrap();
        let node = membership.info();
        for bytes in [node.encode(), format3(&node, NodeState::Live, "beef")] {
            let decoded = NodeInfo::decode(&bytes).unwrap();
            assert!(
                String::from_utf8(decoded.payload())
                    .unwrap()
                    .split_whitespace()
                    .any(|w| w == "actor-restore")
            );
        }
    }

    #[test]
    fn assets_capability_is_announced_and_round_trips() {
        let mem = Mem::default();
        let t = Cell::new(0);
        let membership = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0).unwrap();
        let node = membership.info();
        assert!(node.can_assets);
        assert!(node.capabilities().any(|w| w == "assets"));
        for bytes in [node.encode(), format3(&node, NodeState::Live, "beef")] {
            assert!(NodeInfo::decode(&bytes).unwrap().can_assets);
        }
    }

    #[test]
    fn rate_limits_capability_round_trips_and_defaults_to_absent() {
        let node = NodeInfo {
            can_rate_limits: true,
            can_assets: false,
            can_blobs: false,
            ..loaded_node()
        };
        assert!(NodeInfo::decode(&node.encode()).unwrap().can_rate_limits);
        assert!(
            NodeInfo::decode(&format3(&node, NodeState::Live, "beef"))
                .unwrap()
                .can_rate_limits
        );
        assert!(
            !NodeInfo::decode(&loaded_node().encode())
                .unwrap()
                .can_rate_limits
        );
        assert!(decode_before_load(&format3(&node, NodeState::Live, "beef")).is_some());
    }

    #[test]
    fn restore_capability_round_trips_without_changing_version() {
        let mem = Mem::default();
        let t = Cell::new(0);
        let membership = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0).unwrap();
        let node = membership.info();
        assert_eq!(node.version, crate::VERSION);
        assert!(node.can_restore);
        assert!(
            NodeInfo::decode(&format3(&node, NodeState::Live, "beef"))
                .unwrap()
                .can_restore
        );
        assert!(NodeInfo::decode(&node.encode()).unwrap().can_restore);
        let legacy = NodeInfo {
            version: "0.4.2+restore1".into(),
            can_restore: false,
            can_actor_restore: false,
            ..node
        };
        assert!(!NodeInfo::decode(&legacy.encode()).unwrap().can_restore);
    }

    /// ADR 0034, section 15: `flush`, last, from the binary alone; a node
    /// without it reads as unable, and the version before ignores it.
    #[test]
    fn line_11_says_the_node_has_flush_and_older_readers_ignore_it() {
        let node = NodeInfo {
            can_front: true,
            can_handoff: true,
            can_end: true,
            can_flush: true,
            can_rate_limits: false,
            can_assets: false,
            can_blobs: false,
            can_restore: true,
            can_actor_restore: false,
            ..loaded_node()
        };
        let payload = String::from_utf8(node.payload()).unwrap();
        assert_eq!(
            payload.lines().nth(8),
            Some("take front handoff ends flush restore")
        );
        let read = NodeInfo::decode(&format3(&node, NodeState::Live, "beef")).unwrap();
        assert!(read.can_end && read.can_flush);
        let read = NodeInfo::decode(&node.encode()).unwrap();
        assert!(read.can_end && read.can_flush);
        let body = "wasmkeep-node 3\nlive beef\n5\na\nhttp://a\n1\nacme/shop\n\n\nserving\n\ntake front handoff ends\n";
        let read = NodeInfo::decode(body.as_bytes()).unwrap();
        assert!(read.can_end && !read.can_flush);
        assert!(
            decode_before_load(&format3(&node, NodeState::Live, "beef"))
                .is_some_and(|n| n.can_take)
        );
        // Without `flush`, the line is as a node of 0.4.2 writes it.
        let before = NodeInfo {
            can_flush: false,
            can_rate_limits: false,
            can_assets: false,
            can_blobs: false,
            can_restore: false,
            can_actor_restore: false,
            ..node
        };
        let payload = String::from_utf8(before.payload()).unwrap();
        assert_eq!(payload.lines().nth(8), Some("take front handoff ends"));
    }

    #[test]
    fn line_11_says_the_node_takes_hand_offs_and_older_readers_ignore_it() {
        // ADR 0027: `handoff` after `front`.
        let node = NodeInfo {
            can_front: true,
            can_handoff: true,
            can_end: true,
            ..loaded_node()
        };
        let payload = String::from_utf8(node.payload()).unwrap();
        assert_eq!(payload.lines().nth(8), Some("take front handoff ends"));
        let read = NodeInfo::decode(&format3(&node, NodeState::Live, "beef")).unwrap();
        assert!(read.can_take && read.can_front && read.can_handoff && read.can_end);
        let read = NodeInfo::decode(&node.encode()).unwrap();
        assert!(read.can_handoff && read.can_end);
        // ADR 0028: `ends`, last; a node without it reads as unable.
        let body = "wasmkeep-node 3\nlive beef\n5\na\nhttp://a\n1\nacme/shop\n\n\nserving\n\ntake front handoff\n";
        assert!(!NodeInfo::decode(body.as_bytes()).unwrap().can_end);
        // The version before reads its own words and ignores this one.
        assert!(
            decode_before_load(&format3(&node, NodeState::Live, "beef"))
                .is_some_and(|n| n.can_take)
        );
        let body =
            "wasmkeep-node 3\nlive beef\n5\na\nhttp://a\n1\nacme/shop\n\n\nserving\n\ntake front\n";
        assert!(!NodeInfo::decode(body.as_bytes()).unwrap().can_handoff);
    }

    #[test]
    fn a_payload_without_line_10_has_no_load() {
        // A node of the version before: 9 payload lines.
        let body =
            "wasmkeep-node 3\nlive beef\n5\na\nhttp://a\n1\nacme/shop\n\n\nserving\n\ntake\n";
        let read = NodeInfo::decode(body.as_bytes()).unwrap();
        assert!(read.can_take);
        assert_eq!(read.load, None);
    }

    #[test]
    fn a_malformed_load_line_is_ignored() {
        let base =
            "wasmkeep-node 3\nlive beef\n5\na\nhttp://a\n1\nacme/shop\n\n\nserving\n\ntake\n";
        let read = |line: &str| {
            let info = NodeInfo::decode(format!("{base}{line}\n").as_bytes()).unwrap();
            // The other fields are unaffected.
            assert!(
                info.can_take && info.drain == Some(DrainState::Serving),
                "{line}"
            );
            info.load
        };
        for bad in [
            "",
            "load",
            "loads actors=1 sockets=2",
            "load actors=1",
            "load sockets=2",
            "load actors=-1 sockets=2",
            "load actors=+1 sockets=2",
            "load actors=1 sockets=x",
            "load actors=- sockets=2",
            "load actors=1 sockets=2 events_per_min=lots",
            "load actors=1 sockets=2 events_per_min=",
            "load actors=1 actors=2 sockets=2",
            "load actors=99999999999999999999 sockets=2",
            "actors=1 sockets=2",
        ] {
            assert_eq!(read(bad), None, "{bad:?}");
        }
        let ok = |actors, sockets, events_per_min| {
            Some(Load {
                actors,
                sockets,
                events_per_min,
                front_per_min: None,
                actor_room: None,
                socket_room: None,
                misplaced: None,
                above: None,
            })
        };
        assert_eq!(read("load actors=1 sockets=2"), ok(1, 2, None));
        assert_eq!(
            read("load sockets=2 actors=1 events_per_min=7"),
            ok(1, 2, Some(7))
        );
        // Front requests, and a line from before them (no key): unknown.
        assert_eq!(
            read("load actors=1 sockets=2 events_per_min=7 front_per_min=30"),
            Some(Load {
                front_per_min: Some(30),
                ..ok(1, 2, Some(7)).unwrap()
            })
        );
        assert_eq!(
            read("load actors=1 sockets=2 events_per_min=7 front_per_min=-"),
            ok(1, 2, Some(7))
        );
        for bad in [
            "load actors=1 sockets=2 front_per_min=lots",
            "load actors=1 sockets=2 front_per_min=1 front_per_min=2",
        ] {
            assert_eq!(read(bad), None, "{bad:?}");
        }
        // A later version's keys and words are skipped.
        assert_eq!(
            read("load actors=1 sockets=2 events_per_min=- queued=4 busy"),
            ok(1, 2, None)
        );
    }

    /// `Load::parse` of 0.5.x and of 0.6 before placement, verbatim but
    /// for its result (the four fields it knew): frozen, so a change to the
    /// line that an older reader cannot read fails here (ADR 0041,
    /// section 2).
    fn frozen_parse_before_rooms(line: &str) -> Option<(u64, u64, Option<u64>, Option<u64>)> {
        let mut words = line.split_whitespace();
        if words.next()? != "load" {
            return None;
        }
        let (mut actors, mut sockets, mut events, mut front) = (None, None, None, None);
        for word in words {
            let Some((key, value)) = word.split_once('=') else {
                continue;
            };
            let slot = match key {
                "actors" => &mut actors,
                "sockets" => &mut sockets,
                "events_per_min" => &mut events,
                "front_per_min" => &mut front,
                _ => continue,
            };
            if slot.is_some() {
                return None;
            }
            let rate = key == "events_per_min" || key == "front_per_min";
            *slot = Some(if rate && value == "-" {
                None
            } else {
                Some(number(value)?)
            });
        }
        Some((actors??, sockets??, events.flatten(), front.flatten()))
    }

    /// The load line as a 0.9 reader parses it (rooms, no `misplaced`):
    /// unknown keys skipped. Frozen; never update it.
    fn frozen_parse_0_9(line: &str) -> Option<(u64, u64, Option<u64>, Option<u64>)> {
        let mut words = line.split_whitespace();
        if words.next()? != "load" {
            return None;
        }
        let (mut actors, mut sockets, mut ar, mut sr) = (None, None, None, None);
        for word in words {
            let Some((key, value)) = word.split_once('=') else {
                continue;
            };
            let slot = match key {
                "actors" => &mut actors,
                "sockets" => &mut sockets,
                "actor_room" => &mut ar,
                "socket_room" => &mut sr,
                "events_per_min" | "front_per_min" => continue,
                _ => continue,
            };
            if slot.is_some() {
                return None;
            }
            *slot = Some(number(value)?);
        }
        Some((actors?, sockets?, ar, sr))
    }

    #[test]
    fn the_load_line_carries_misplaced_and_older_readers_skip_it() {
        let load = Load {
            actors: 5,
            sockets: 70,
            events_per_min: None,
            front_per_min: None,
            actor_room: Some(95),
            socket_room: Some(930),
            misplaced: Some(3),
            above: None,
        };
        let line = load.line();
        assert_eq!(
            line,
            "load actors=5 sockets=70 events_per_min=- front_per_min=- actor_room=95 socket_room=930 misplaced=3"
        );
        assert_eq!(Load::parse(&line), Some(load));
        assert_eq!(frozen_parse_0_9(&line), Some((5, 70, Some(95), Some(930))));
        assert_eq!(frozen_parse_before_rooms(&line), Some((5, 70, None, None)));
        // A node of an earlier version writes none: unknown, not 0.
        let old = "load actors=1 sockets=2 actor_room=3 socket_room=4";
        assert_eq!(Load::parse(old).map(|l| l.misplaced), Some(None));
        for bad in [
            "load actors=1 sockets=2 misplaced=x",
            "load actors=1 sockets=2 misplaced=1 misplaced=2",
        ] {
            assert_eq!(Load::parse(bad), None, "{bad:?}");
        }
    }

    /// ADR 0057, section 10: `above=<seconds|->` after the other keys,
    /// written only by a node with moves by load on; older readers skip
    /// it, and the word `load-moves` is a capability word like the others.
    #[test]
    fn the_load_line_carries_above_and_older_readers_skip_it() {
        let mut load = Load {
            actors: 5,
            sockets: 0,
            events_per_min: None,
            front_per_min: None,
            actor_room: Some(95),
            socket_room: Some(930),
            misplaced: Some(0),
            above: Some(Some(312)),
        };
        let line = load.line();
        assert_eq!(
            line,
            "load actors=5 sockets=0 events_per_min=- front_per_min=- actor_room=95 socket_room=930 misplaced=0 above=312"
        );
        assert_eq!(Load::parse(&line), Some(load));
        assert_eq!(frozen_parse_0_9(&line), Some((5, 0, Some(95), Some(930))));
        load.above = Some(None);
        assert!(load.line().ends_with(" above=-"));
        assert_eq!(Load::parse(&load.line()), Some(load));
        load.above = None;
        assert!(!load.line().contains("above"));
        assert_eq!(Load::parse(&load.line()).unwrap().above, None);
        assert_eq!(Load::parse("load actors=1 sockets=2 above=x"), None);
        assert_eq!(Load::parse("load actors=1 sockets=2 above=1 above=2"), None);
        assert!(NodeInfo::words(Some("take place load-moves")).can_load_moves);
        assert!(!NodeInfo::words(Some("take place")).can_load_moves);
        let on = NodeInfo {
            can_load_moves: true,
            ..loaded_node()
        };
        assert!(on.announces(crate::rebalance::by_load::WORD));
        assert!(!loaded_node().announces(crate::rebalance::by_load::WORD));
    }

    #[test]
    fn the_load_line_carries_the_rooms_and_older_readers_skip_them() {
        let load = Load {
            actors: 12,
            sockets: 3,
            events_per_min: Some(840),
            front_per_min: None,
            actor_room: Some(88),
            socket_room: Some(997),
            misplaced: None,
            above: None,
        };
        let line = load.line();
        assert_eq!(
            line,
            "load actors=12 sockets=3 events_per_min=840 front_per_min=- actor_room=88 socket_room=997"
        );
        assert_eq!(Load::parse(&line), Some(load));
        // A reader of 0.5.x, or of 0.6 before placement, reads the rest.
        assert_eq!(
            frozen_parse_before_rooms(&line),
            Some((12, 3, Some(840), None))
        );
        // Through the whole heartbeat too: line 10 as written.
        let node = NodeInfo {
            load: Some(load),
            can_place: true,
            can_apart: true,
            can_genfloor: true,
            can_witness: false,
            can_witness_landings: false,
            can_witness_open: false,
            can_connect: false,
            can_connect_redis: false,
            can_connect_mysql: false,
            can_connect_nats: false,
            can_connect_postgres_transactions: false,
            can_remove_records: false,
            can_wasi3: false,
            can_pool_total: false,
            can_load_moves: false,
            pool_claims: Default::default(),
            witness_store: None,
            can_trace: false,
            ..loaded_node()
        };
        let body = format3(&node, NodeState::Live, "beef");
        let read = NodeInfo::decode(&body).unwrap();
        assert_eq!(read.load, Some(load));
        assert!(read.can_place);
        let payload = String::from_utf8(node.payload()).unwrap();
        let line10 = payload.lines().nth(9).unwrap();
        assert_eq!(
            frozen_parse_before_rooms(line10),
            Some((12, 3, Some(840), None))
        );
        assert_eq!(
            decode_before_load(&body).map(|n| (n.id, n.can_take)),
            Some((read.id.clone(), true))
        );
        // Without rooms (a node of an earlier version): none read.
        let old = "load actors=1 sockets=2 events_per_min=- front_per_min=-";
        assert_eq!(
            Load::parse(old).map(|l| (l.actor_room, l.socket_room)),
            Some((None, None))
        );
        // Rooms are counts; one repeated or malformed spoils the line.
        for bad in [
            "load actors=1 sockets=2 actor_room=-",
            "load actors=1 sockets=2 actor_room=x",
            "load actors=1 sockets=2 socket_room=1 socket_room=2",
            "load actors=1 sockets=2 actor_room=-1",
        ] {
            assert_eq!(Load::parse(bad), None, "{bad:?}");
        }
        // One room alone is read as given.
        assert_eq!(
            Load::parse("load actors=1 sockets=2 actor_room=5").map(|l| l.actor_room),
            Some(Some(5))
        );
        // `wasi3` (ADR 0048): read like the others, announced only by a
        // node whose operator opted in, and unknown to older readers.
        assert!(NodeInfo::words(Some("take wasi3")).can_wasi3);
        assert!(!NodeInfo::words(Some("take traces")).can_wasi3);
        assert!(!loaded_node().announces("wasi3"));
        let opted_in = NodeInfo {
            can_wasi3: true,
            can_pool_total: false,
            can_load_moves: false,
            pool_claims: Default::default(),
            ..loaded_node()
        };
        assert!(opted_in.announces("wasi3"));
        assert!(
            NodeInfo::words(Some(&opted_in.capabilities().collect::<Vec<_>>().join(" "))).can_wasi3
        );
        // `place` is a capability word like the others, off by default.
        assert!(NodeInfo::words(Some("take place")).can_place);
        assert!(!NodeInfo::words(Some("take")).can_place);

        assert!(NodeInfo::words(Some("take apart")).can_apart);
        assert!(!NodeInfo::words(Some("take place")).can_apart);
        assert!(NodeInfo::words(Some("take genfloor")).can_genfloor);
        assert!(!NodeInfo::words(Some("take apart")).can_genfloor);
        assert!(node.capabilities().any(|w| w == "place"));
        assert!(!loaded_node().capabilities().any(|w| w == "place"));
        // `traces` likewise: announced only with tracing on, last on the
        // line, and unknown to a reader that predates it.
        assert!(NodeInfo::words(Some("take traces")).can_trace);
        assert!(!NodeInfo::words(Some("take apart")).can_trace);
        let traced = NodeInfo {
            can_trace: true,
            ..loaded_node()
        };
        assert_eq!(traced.capabilities().last(), Some("traces"));
        assert!(!loaded_node().announces("traces"));
        // `connect` (ADR 0032, section 15): read like the others, before
        // `traces` on the line.
        assert!(NodeInfo::words(Some("take connect")).can_connect);
        assert!(!NodeInfo::words(Some("take witness")).can_connect);
        let both = NodeInfo {
            can_connect: true,
            can_connect_redis: true,
            can_connect_mysql: true,
            can_connect_nats: true,
            can_connect_postgres_transactions: true,
            can_remove_records: false,
            can_wasi3: false,
            can_pool_total: false,
            can_load_moves: false,
            pool_claims: Default::default(),
            can_trace: true,
            ..loaded_node()
        };
        let words: Vec<&str> = both.capabilities().collect();
        assert_eq!(
            &words[words.len() - 6..],
            [
                "connect",
                "connect-redis",
                "connect-mysql",
                "connect-nats",
                "connect-postgres-transactions",
                "traces"
            ]
        );
        // `connect-redis` (ADR 0032, section 4): after `connect`, and
        // unknown to a heartbeat without it (a node of 0.13).
        assert!(NodeInfo::words(Some("take connect connect-redis")).can_connect_redis);
        assert!(!NodeInfo::words(Some("take connect")).can_connect_redis);
        // `connect-mysql` (0.15): unknown to a heartbeat of 0.14.
        assert!(NodeInfo::words(Some("take connect connect-mysql")).can_connect_mysql);
        assert!(!NodeInfo::words(Some("take connect connect-redis")).can_connect_mysql);
        // `connect-nats` (0.15): unknown to a heartbeat of 0.14.
        assert!(NodeInfo::words(Some("take connect connect-nats")).can_connect_nats);
        assert!(!NodeInfo::words(Some("take connect connect-mysql")).can_connect_nats);
        // `connect-postgres-transactions` (0.15): unknown to a heartbeat of
        // 0.14, and not implied by `connect`.
        assert!(
            NodeInfo::words(Some("take connect connect-postgres-transactions"))
                .can_connect_postgres_transactions
        );
        assert!(
            !NodeInfo::words(Some("take connect connect-nats")).can_connect_postgres_transactions
        );
    }

    /// The Redis connector's word is announced by a build that carries it,
    /// and read back from the heartbeat.
    #[test]
    fn connect_redis_is_announced_by_a_build_with_the_redis_connector() {
        let mem = Mem::default();
        let t = Cell::new(0);
        let a = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0).unwrap();
        assert_eq!(
            a.info().announces("connect-redis"),
            crate::upgrade::CONNECT_REDIS_BUILT
        );
        let decoded = NodeInfo::decode(&a.info().encode()).unwrap();
        assert_eq!(
            decoded.announces("connect-redis"),
            crate::upgrade::CONNECT_REDIS_BUILT
        );
    }

    /// ADR 0032, section 15: a build without the connector's host
    /// functions never announces `connect`, whatever else it reads, so no
    /// version with a connection can be written beside it.
    #[test]
    fn connect_is_announced_only_by_a_build_with_the_connector() {
        let mem = Mem::default();
        let t = Cell::new(0);
        let a = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0).unwrap();
        a.set_witness_enabled(true);
        assert_eq!(
            a.info().announces("connect"),
            crate::upgrade::CONNECTIONS_BUILT
        );
        let decoded = NodeInfo::decode(&a.info().encode()).unwrap();
        assert_eq!(
            decoded.announces("connect"),
            crate::upgrade::CONNECTIONS_BUILT
        );
    }

    /// `witness-open` (ADR 0046, amendment of 2026-12-08): announced with
    /// `witness-landings` by a node with the witness on, read back from
    /// its heartbeat, after `witness-landings` on the line; a heartbeat
    /// without the word (a node of 0.13.0) reads as not announcing it.
    #[test]
    fn witness_open_is_announced_with_witness_landings_and_reads_back() {
        let mem = Mem::default();
        let t = Cell::new(0);
        let a = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0).unwrap();
        assert!(!a.info().announces("witness-open"), "the witness is off");
        a.set_witness_enabled(true);
        let info = a.info();
        assert!(info.can_witness_landings && info.can_witness_open);
        let words: Vec<&str> = info.capabilities().collect();
        let at = |w: &str| words.iter().position(|x| *x == w).unwrap();
        assert_eq!(at("witness-open"), at("witness-landings") + 1);
        let decoded = NodeInfo::decode(&info.encode()).unwrap();
        assert!(decoded.can_witness_open);
        assert!(decoded.announces("witness-open"));
        assert!(
            NodeInfo::words(Some("take witness witness-landings witness-open")).can_witness_open
        );
        let old = NodeInfo::words(Some("take witness witness-landings"));
        assert!(old.can_witness_landings && !old.can_witness_open);
        assert!(!NodeInfo::words(Some("take witness-opens")).can_witness_open);
    }

    #[test]
    fn a_node_publishes_its_load_once_set() {
        let mem = Mem::default();
        let t = Cell::new(0);
        let a = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0).unwrap();
        assert_eq!(a.load(), None);
        assert_eq!(
            String::from_utf8(a.lease_payload())
                .unwrap()
                .lines()
                .count(),
            9
        );
        let load = Load {
            actors: 2,
            sockets: 1,
            events_per_min: None,
            front_per_min: None,
            actor_room: None,
            socket_room: None,
            misplaced: None,
            above: None,
        };
        a.set_load(load);
        let body = format3(
            &NodeInfo::decode(&format3(&a.info(), NodeState::Live, "beef")).unwrap(),
            NodeState::Live,
            "beef",
        );
        assert_eq!(NodeInfo::decode(&body).unwrap().load, Some(load));
        assert!(
            a.lease_payload()
                .ends_with(b"\nload actors=2 sockets=1 events_per_min=- front_per_min=-\n")
        );
    }

    /// With a source, each payload reads the load as it is built, with the
    /// drain state of the same moment: a takeover shows at the next lease
    /// write, and `drained` never comes with actors sampled before it.
    #[test]
    fn a_load_source_is_read_when_each_payload_is_built() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU64, Ordering};
        let mem = Mem::default();
        let t = Cell::new(0);
        let a = Membership::new(&mem, At(&t), "a", "http://x:1", 3_000, 0).unwrap();
        let actors = Arc::new(AtomicU64::new(0));
        let seen = Arc::clone(&actors);
        a.set_load_source(Box::new(move || Load {
            actors: seen.load(Ordering::SeqCst),
            sockets: 0,
            events_per_min: None,
            front_per_min: None,
            actor_room: None,
            socket_room: None,
            misplaced: None,
            above: None,
        }));
        let line = |a: &Membership<&Mem, At<'_>>| {
            String::from_utf8(a.lease_payload())
                .unwrap()
                .lines()
                .last()
                .unwrap()
                .to_owned()
        };
        assert_eq!(
            line(&a),
            "load actors=0 sockets=0 events_per_min=- front_per_min=-"
        );
        // An actor taken over: the very next payload has it.
        actors.store(1, Ordering::SeqCst);
        assert_eq!(
            line(&a),
            "load actors=1 sockets=0 events_per_min=- front_per_min=-"
        );
        // Handed over, then drained: both in the next payload.
        actors.store(0, Ordering::SeqCst);
        a.set_drain_state(DrainState::Drained);
        let info = NodeInfo::decode(&format3(&a.info(), NodeState::Live, "beef")).unwrap();
        assert_eq!(info.drain, Some(DrainState::Drained));
        assert_eq!(info.load.map(|l| l.actors), Some(0));
        assert_eq!(a.load().map(|l| l.actors), Some(0), "the last read kept");
    }

    #[test]
    fn node_ids_are_checked() {
        for ok in ["a", "node-1", &"x".repeat(64)] {
            assert!(validate_node_id(ok).is_ok(), "{ok}");
        }
        for bad in ["", "Node", "a/b", "a b", &"x".repeat(65)] {
            assert!(validate_node_id(bad).is_err(), "{bad}");
        }
    }

    /// The mark `cluster forget` leaves while it removes a released lease
    /// (ADR 0043) is not a node: no listing and no read by key gives one
    /// for it.
    #[test]
    fn a_forgotten_mark_is_not_a_node() {
        let mem = Mem::default();
        let t = Cell::new(1_000);
        let a = Membership::new(&mem, At(&t), "a", "x:1", 3_000, 0).unwrap();
        run(a.heartbeat()).unwrap();
        mem.0
            .borrow_mut()
            .insert("nodes/b".into(), crate::node_lease::encode_forgotten(900));
        let ids = |nodes: Vec<NodeInfo>| nodes.into_iter().map(|n| n.id).collect::<Vec<_>>();
        assert_eq!(ids(run(a.live_nodes()).unwrap()), ["a"]);
        assert_eq!(ids(run(a.heartbeats()).unwrap()), ["a"]);
        assert_eq!(ids(run(all_heartbeats(&&mem)).unwrap()), ["a"]);
        assert_eq!(
            ids(run(heartbeats_of(&&mem, &["a".to_owned(), "b".to_owned()])).unwrap()),
            ["a"]
        );
    }
    #[test]
    fn an_0_11_heartbeat_reader_ignores_the_appended_store_key() {
        let mut node = tls_node();
        node.load = Some(Load::default());
        let old_body = format3(&node, NodeState::Live, "beef");
        node.witness_store = Some(crate::witness::StoreId([0xab; 16]));
        let body = format3(&node, NodeState::Live, "beef");
        assert_eq!(
            NodeInfo::decode(&body).unwrap().witness_store,
            node.witness_store
        );
        assert!(!NodeInfo::decode(&body).unwrap().can_witness);
        // Frozen 0.11 payload reader: the lease, eight fixed fields,
        // its known capability words/keys, and the load line. It reads
        // past every unknown word without interpreting it.
        let old = |bytes: &[u8]| {
            let lease = NodeLeaseObject::decode(bytes).unwrap();
            let tail = std::str::from_utf8(crate::node_lease::tail(bytes)).unwrap();
            let mut lines = tail.lines();
            let fields: Vec<String> = lines.by_ref().take(8).map(str::to_owned).collect();
            let words: Vec<String> = lines
                .next()
                .unwrap()
                .split_whitespace()
                .filter(|word| {
                    matches!(
                        *word,
                        "take"
                            | "front"
                            | "handoff"
                            | "ends"
                            | "flush"
                            | "rate_limits"
                            | "assets"
                            | "blobs"
                            | "restore"
                            | "actor-restore"
                            | "recorded-head"
                            | "multi-app"
                            | "place"
                            | "apart"
                            | "genfloor"
                            | "traces"
                    ) || word.starts_with("process=")
                })
                .map(str::to_owned)
                .collect();
            let load = lines.next().and_then(Load::parse);
            (lease, fields, words, load)
        };
        assert_eq!(old(&body), old(&old_body));
        let bad = String::from_utf8(body)
            .unwrap()
            .replace(&"ab".repeat(16), "junk");
        assert_eq!(
            NodeInfo::decode(bad.as_bytes()).unwrap().witness_store,
            None
        );
    }
}
