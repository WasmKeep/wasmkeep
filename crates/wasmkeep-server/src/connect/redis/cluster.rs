//! Redis and Valkey in cluster mode (`mode = "cluster"` on a binding;
//! ADR 0032, section 4 and the amendment of 2026-12-12).
//!
//! A cluster spreads its keys over 16,384 slots and each slot over one
//! primary. This module keeps a binding's map of them and routes each call:
//!
//! - **The map.** Every new connection asks its node for the cluster's
//!   shards in its handshake (`CLUSTER SHARDS`, else `CLUSTER SLOTS` on a
//!   server before 7), read under a fixed budget of its own; the answer
//!   replaces the map ([`Topology`]). A `MOVED` naming a node of the map
//!   moves that one slot at once.
//! - **Routing.** A command goes to the primary of its keys' slot: its keys
//!   are found by the table of [`keys`], which knows where each allowed
//!   command holds them; a command it does not know is refused before
//!   anything is sent, never guessed. A command without a key (`PING`,
//!   `PUBLISH`) goes to any primary.
//! - **Redirects.** `MOVED` is followed and the slot moved in the map; `ASK`
//!   is followed once, with `ASKING`, without changing the map. A redirect
//!   can be retried when it proves the command did not run and no
//!   later command on the same slot may have run. At most [`MAX_HOPS`]
//!   rounds, then `unavailable` or a pipeline entry's `TRYAGAIN`.
//! - **Pipelines** are split by node and sent one part after another, each
//!   in order; the replies are put back in the guest's order. Commands on
//!   one slot keep their order.
//! - **Atomic blocks** run on one node, so every key of the block must hash
//!   to one slot (a hash tag, `{user1}:a` and `{user1}:b`, makes them):
//!   otherwise the block is refused with `not-allowed` before anything is
//!   sent. Redirected while queueing, it ran nowhere (`EXEC` aborts), and
//!   is sent again whole.
//!
//! **Every address a server names is checked.** A redirect or a topology
//! answer names nodes; the map keeps only those an answer to the node's
//! own `CLUSTER` question listed, so a script's error text cannot invent
//! one. Before a call goes to a node that is not a host of the URL, its
//! name is resolved and checked against the connection policy, and a node
//! outside it answers `not-allowed` and is never dialled; the pool's
//! connect checks the address it dials again, as for every connection.
//! No address reaches the guest, a log line or a metric: a redirect's text
//! is cut to its kind and slot as it is read (`super::Conn`), and the
//! guest never sees even that.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;
use wasmkeep_wit::wasmkeep::connect::redis::{Node, Reply};

use super::super::Failure;
use super::super::endpoints::{Endpoints, Fit};
use super::super::policy::{Admission, ConnectPolicy};
use super::super::pool::{Answer, Conn, Work};
use crate::secrets::{ConnectionUrl, Endpoint};

/// Slots in a cluster.
pub(crate) const SLOTS: usize = 16_384;
/// Rounds of redirects one call follows before it answers `unavailable`.
pub(crate) const MAX_HOPS: usize = 5;
/// Nodes a topology answer may list, at most: more is not a cluster this
/// node follows (Redis advises at most 1,000).
pub(crate) const MAX_NODES: usize = 1_024;
/// A topology answer's budget: nodes and bytes. A cluster of 1,000 nodes
/// answers `CLUSTER SHARDS` in about 30,000 nodes.
pub(crate) const TOPOLOGY_BUDGET: (u64, u64) = (200_000, 8 << 20);
/// The least time between two refreshes asked by a redirect naming a node
/// the map does not know: a redirect cannot make every call ask again.
const REFRESH_EVERY: Duration = Duration::from_secs(1);
/// How long the check of a node's name stays good for (a resolved name
/// can change): the pool's connect checks every address again anyway.
const CHECKED_FOR: Duration = Duration::from_secs(30);

/// What a guest reads for a redirect it was not sent to follow: outside
/// cluster mode, or nested in a reply (ADR 0032, section 9; no address).
pub(crate) const NOT_FOLLOWED: &str = "the server redirected the command to another node of a Redis cluster; \
     set mode = \"cluster\" on the binding to follow it";
/// What a script answers when its reply read as a redirect: a script's
/// own error can (`redis.error_reply`), after it wrote, so it is not sent
/// again, and the guest decides.
pub(crate) const SCRIPT_REDIRECTED: &str = "TRYAGAIN the cluster redirected a script, or the script answered an error that reads \
     as one: it may have run; the slot's node is updated, run it again only if that is safe";

/// Whether a command is sent again after a redirect: not a script or a
/// function, whose own error reply could read as one after it ran.
fn resendable(args: &[Vec<u8>]) -> bool {
    let name = args
        .first()
        .map(|n| n.to_ascii_uppercase())
        .unwrap_or_default();
    !matches!(
        name.as_slice(),
        b"EVAL" | b"EVALSHA" | b"EVAL_RO" | b"EVALSHA_RO" | b"FCALL" | b"FCALL_RO"
    )
}

/// What a command whose slot kept moving answers in a pipeline: it did
/// not run.
pub(crate) const STILL_MOVING: &str =
    "TRYAGAIN the key's slot is moving between nodes of the cluster: the command did not run";

// ---------------------------------------------------------------------
// Slots
// ---------------------------------------------------------------------

/// CRC16/XMODEM, as Redis Cluster hashes keys (polynomial 0x1021, no
/// reflection, initial value 0).
fn crc16(bytes: &[u8]) -> u16 {
    let mut crc: u16 = 0;
    for &b in bytes {
        crc ^= u16::from(b) << 8;
        for _ in 0..8 {
            crc = if crc & 0x8000 != 0 {
                (crc << 1) ^ 0x1021
            } else {
                crc << 1
            };
        }
    }
    crc
}

/// A key's slot: of the part between the first `{` and the next `}` when
/// that part is not empty (a hash tag), else of the whole key.
pub(crate) fn slot(key: &[u8]) -> u16 {
    let hashed = key
        .iter()
        .position(|&b| b == b'{')
        .and_then(|open| {
            let rest = &key[open + 1..];
            rest.iter()
                .position(|&b| b == b'}')
                .filter(|&close| close > 0)
                .map(|close| &rest[..close])
        })
        .unwrap_or(key);
    crc16(hashed) % SLOTS as u16
}

// ---------------------------------------------------------------------
// Keys
// ---------------------------------------------------------------------

/// Where a command holds its keys.
#[derive(Clone, Copy)]
enum Spec {
    /// No key: any primary answers.
    None,
    /// From argument `first` to `last` (negative: from the end, -1 the
    /// last argument) every `step`.
    Range(usize, isize, usize),
    /// A count at `at`, then that many keys.
    Counted(usize),
    /// A destination at 1, a count at 2, then that many keys
    /// (`ZUNIONSTORE`).
    StoreCounted,
    /// `EVAL`'s: the script or name at 1, a count at 2, then the keys.
    Script,
    /// After `STREAMS`, the first half of what follows (`XREAD`).
    Streams,
    /// A subcommand at 1 and its key at 2 (`OBJECT ENCODING k`), for the
    /// listed subcommands only.
    Sub(&'static [&'static str]),
}

/// Every command cluster mode routes, by name: a command not here is
/// refused in cluster mode before anything is sent (a guess could hide a
/// key the atomic check must see). The table follows Redis 7.4's and
/// Valkey 8's key specifications for their data commands.
const ONE: Spec = Spec::Range(1, 1, 1);
const TWO: Spec = Spec::Range(1, 2, 1);
const ALL: Spec = Spec::Range(1, -1, 1);
const COMMANDS: &[(&str, Spec)] = &[
    // No key.
    ("PING", Spec::None),
    ("ECHO", Spec::None),
    ("TIME", Spec::None),
    // A cluster carries a `PUBLISH` to every node.
    ("PUBLISH", Spec::None),
    // A shard channel is hashed as a key.
    ("SPUBLISH", ONE),
    // Strings.
    ("APPEND", ONE),
    ("DECR", ONE),
    ("DECRBY", ONE),
    ("GET", ONE),
    ("GETDEL", ONE),
    ("GETEX", ONE),
    ("GETRANGE", ONE),
    ("GETSET", ONE),
    ("INCR", ONE),
    ("INCRBY", ONE),
    ("INCRBYFLOAT", ONE),
    ("LCS", TWO),
    ("MGET", ALL),
    ("MSET", Spec::Range(1, -1, 2)),
    ("MSETNX", Spec::Range(1, -1, 2)),
    ("PSETEX", ONE),
    ("SET", ONE),
    ("SETEX", ONE),
    ("SETNX", ONE),
    ("SETRANGE", ONE),
    ("STRLEN", ONE),
    ("SUBSTR", ONE),
    // Keys.
    ("COPY", TWO),
    ("DEL", ALL),
    ("DUMP", ONE),
    ("EXISTS", ALL),
    ("EXPIRE", ONE),
    ("EXPIREAT", ONE),
    ("EXPIRETIME", ONE),
    ("PERSIST", ONE),
    ("PEXPIRE", ONE),
    ("PEXPIREAT", ONE),
    ("PEXPIRETIME", ONE),
    ("PTTL", ONE),
    ("RENAME", TWO),
    ("RENAMENX", TWO),
    ("RESTORE", ONE),
    ("SORT", ONE),
    ("SORT_RO", ONE),
    ("TOUCH", ALL),
    ("TTL", ONE),
    ("TYPE", ONE),
    ("UNLINK", ALL),
    (
        "OBJECT",
        Spec::Sub(&["ENCODING", "FREQ", "IDLETIME", "REFCOUNT"]),
    ),
    ("MEMORY", Spec::Sub(&["USAGE"])),
    // Hashes.
    ("HDEL", ONE),
    ("HEXISTS", ONE),
    ("HEXPIRE", ONE),
    ("HEXPIREAT", ONE),
    ("HEXPIRETIME", ONE),
    ("HGET", ONE),
    ("HGETALL", ONE),
    ("HGETDEL", ONE),
    ("HGETEX", ONE),
    ("HINCRBY", ONE),
    ("HINCRBYFLOAT", ONE),
    ("HKEYS", ONE),
    ("HLEN", ONE),
    ("HMGET", ONE),
    ("HMSET", ONE),
    ("HPERSIST", ONE),
    ("HPEXPIRE", ONE),
    ("HPEXPIREAT", ONE),
    ("HPEXPIRETIME", ONE),
    ("HPTTL", ONE),
    ("HRANDFIELD", ONE),
    ("HSCAN", ONE),
    ("HSET", ONE),
    ("HSETEX", ONE),
    ("HSETNX", ONE),
    ("HSTRLEN", ONE),
    ("HTTL", ONE),
    ("HVALS", ONE),
    // Lists.
    ("LINDEX", ONE),
    ("LINSERT", ONE),
    ("LLEN", ONE),
    ("LMOVE", TWO),
    ("LMPOP", Spec::Counted(1)),
    ("LPOP", ONE),
    ("LPOS", ONE),
    ("LPUSH", ONE),
    ("LPUSHX", ONE),
    ("LRANGE", ONE),
    ("LREM", ONE),
    ("LSET", ONE),
    ("LTRIM", ONE),
    ("RPOP", ONE),
    ("RPOPLPUSH", TWO),
    ("RPUSH", ONE),
    ("RPUSHX", ONE),
    // Sets.
    ("SADD", ONE),
    ("SCARD", ONE),
    ("SDIFF", ALL),
    ("SDIFFSTORE", ALL),
    ("SINTER", ALL),
    ("SINTERCARD", Spec::Counted(1)),
    ("SINTERSTORE", ALL),
    ("SISMEMBER", ONE),
    ("SMEMBERS", ONE),
    ("SMISMEMBER", ONE),
    ("SMOVE", TWO),
    ("SPOP", ONE),
    ("SRANDMEMBER", ONE),
    ("SREM", ONE),
    ("SSCAN", ONE),
    ("SUNION", ALL),
    ("SUNIONSTORE", ALL),
    // Sorted sets.
    ("ZADD", ONE),
    ("ZCARD", ONE),
    ("ZCOUNT", ONE),
    ("ZDIFF", Spec::Counted(1)),
    ("ZDIFFSTORE", Spec::StoreCounted),
    ("ZINCRBY", ONE),
    ("ZINTER", Spec::Counted(1)),
    ("ZINTERCARD", Spec::Counted(1)),
    ("ZINTERSTORE", Spec::StoreCounted),
    ("ZLEXCOUNT", ONE),
    ("ZMPOP", Spec::Counted(1)),
    ("ZMSCORE", ONE),
    ("ZPOPMAX", ONE),
    ("ZPOPMIN", ONE),
    ("ZRANDMEMBER", ONE),
    ("ZRANGE", ONE),
    ("ZRANGEBYLEX", ONE),
    ("ZRANGEBYSCORE", ONE),
    ("ZRANGESTORE", TWO),
    ("ZRANK", ONE),
    ("ZREM", ONE),
    ("ZREMRANGEBYLEX", ONE),
    ("ZREMRANGEBYRANK", ONE),
    ("ZREMRANGEBYSCORE", ONE),
    ("ZREVRANGE", ONE),
    ("ZREVRANGEBYLEX", ONE),
    ("ZREVRANGEBYSCORE", ONE),
    ("ZREVRANK", ONE),
    ("ZSCAN", ONE),
    ("ZSCORE", ONE),
    ("ZUNION", Spec::Counted(1)),
    ("ZUNIONSTORE", Spec::StoreCounted),
    // Streams.
    ("XACK", ONE),
    ("XADD", ONE),
    ("XAUTOCLAIM", ONE),
    ("XCLAIM", ONE),
    ("XDEL", ONE),
    (
        "XGROUP",
        Spec::Sub(&[
            "CREATE",
            "CREATECONSUMER",
            "DELCONSUMER",
            "DESTROY",
            "SETID",
        ]),
    ),
    ("XINFO", Spec::Sub(&["CONSUMERS", "GROUPS", "STREAM"])),
    ("XLEN", ONE),
    ("XPENDING", ONE),
    ("XRANGE", ONE),
    ("XREAD", Spec::Streams),
    ("XREADGROUP", Spec::Streams),
    ("XREVRANGE", ONE),
    ("XSETID", ONE),
    ("XTRIM", ONE),
    // Bitmaps.
    ("BITCOUNT", ONE),
    ("BITFIELD", ONE),
    ("BITFIELD_RO", ONE),
    ("BITOP", Spec::Range(2, -1, 1)),
    ("BITPOS", ONE),
    ("GETBIT", ONE),
    ("SETBIT", ONE),
    // HyperLogLog.
    ("PFADD", ONE),
    ("PFCOUNT", ALL),
    ("PFMERGE", ALL),
    // Geo. The `STORE` of `GEORADIUS` is a key the table does not see:
    // the server refuses it on another slot (`CROSSSLOT`).
    ("GEOADD", ONE),
    ("GEODIST", ONE),
    ("GEOHASH", ONE),
    ("GEOPOS", ONE),
    ("GEORADIUS", ONE),
    ("GEORADIUSBYMEMBER", ONE),
    ("GEORADIUSBYMEMBER_RO", ONE),
    ("GEORADIUS_RO", ONE),
    ("GEOSEARCH", ONE),
    ("GEOSEARCHSTORE", TWO),
    // Scripts and functions: their declared keys.
    ("EVAL", Spec::Script),
    ("EVALSHA", Spec::Script),
    ("EVALSHA_RO", Spec::Script),
    ("EVAL_RO", Spec::Script),
    ("FCALL", Spec::Script),
    ("FCALL_RO", Spec::Script),
];

/// A count argument, if it is one.
fn count(arg: Option<&Vec<u8>>) -> Option<usize> {
    std::str::from_utf8(arg?).ok()?.parse().ok()
}

/// The keys of one command, in cluster mode: every key the command names,
/// or why it is refused (a command cluster mode does not route).
pub(crate) fn keys(args: &[Vec<u8>]) -> Result<Vec<&[u8]>, String> {
    let Some(name) = args.first() else {
        return Err("an empty command is refused".into());
    };
    let upper = name.to_ascii_uppercase();
    let Some(&(named, spec)) = COMMANDS.iter().find(|(c, _)| c.as_bytes() == upper) else {
        return Err(format!(
            "{} is refused in cluster mode: the node does not know where it holds its keys, \
             or it reads or changes one node of the cluster only",
            String::from_utf8_lossy(&upper)
        ));
    };
    let n = args.len();
    let at = |i: usize| args.get(i).map(Vec::as_slice);
    let from = |first: usize, how_many: usize| -> Vec<&[u8]> {
        args.iter()
            .skip(first)
            .take(how_many)
            .map(Vec::as_slice)
            .collect()
    };
    Ok(match spec {
        Spec::None => Vec::new(),
        Spec::Range(first, last, step) => {
            let last = if last < 0 {
                n.checked_sub(last.unsigned_abs())
            } else {
                Some(last.unsigned_abs())
            };
            match last {
                Some(last) if first <= last => (first..=last.min(n.saturating_sub(1)))
                    .step_by(step)
                    .filter_map(at)
                    .collect(),
                _ => Vec::new(),
            }
        }
        Spec::Counted(i) => from(i + 1, count(args.get(i)).unwrap_or(0)),
        Spec::StoreCounted => {
            let mut keys: Vec<&[u8]> = at(1).into_iter().collect();
            keys.extend(from(3, count(args.get(2)).unwrap_or(0)));
            keys
        }
        Spec::Script => from(3, count(args.get(2)).unwrap_or(0)),
        Spec::Streams => {
            let streams = super::streams_at(args)?;
            from(streams, (n - streams.min(n)) / 2)
        }
        Spec::Sub(subs) => {
            let sub = args.get(1).map(|s| s.to_ascii_uppercase());
            match sub {
                Some(sub) if subs.iter().any(|s| s.as_bytes() == sub) => {
                    at(2).into_iter().collect()
                }
                _ => {
                    return Err(format!(
                        "{named} {} is refused in cluster mode",
                        String::from_utf8_lossy(sub.as_deref().unwrap_or(b""))
                    ));
                }
            }
        }
    })
}

/// The one slot every key of `commands` hashes to: `Ok(None)` when none
/// names a key, `Err` when they hash to several or a command is refused.
pub(crate) fn one_slot(commands: &[Vec<Vec<u8>>]) -> Result<Option<u16>, String> {
    let mut found: Option<u16> = None;
    for args in commands {
        for key in keys(args)? {
            let s = slot(key);
            if found.is_some_and(|f| f != s) {
                return Err(
                    "the keys of an atomic block must hash to one slot in cluster mode: \
                     give them one hash tag ({tag}:a, {tag}:b)"
                        .into(),
                );
            }
            found = Some(s);
        }
    }
    Ok(found)
}

/// The slot of a command's first key, if it names one. The command was
/// checked by [`keys`] first; a command the table does not know has none.
fn first_slot(args: &[Vec<u8>]) -> Option<u16> {
    keys(args).ok()?.first().map(|k| slot(k))
}

// ---------------------------------------------------------------------
// Redirects
// ---------------------------------------------------------------------

/// A `MOVED` or an `ASK` the server answered.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Redirect {
    pub(crate) ask: bool,
    pub(crate) slot: u16,
    /// The node it names; `None` for one this node cannot read.
    pub(crate) at: Option<Endpoint>,
}

impl std::fmt::Debug for Redirect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never the node: a `Debug` may reach a log line.
        write!(
            f,
            "{} {}",
            if self.ask { "ASK" } else { "MOVED" },
            self.slot
        )
    }
}

/// A host a server named, if it is a name or an IP literal as a URL's
/// host may be (`crate::secrets`), lower-cased.
fn host_of(text: &str) -> Option<String> {
    let text = text
        .strip_prefix('[')
        .and_then(|t| t.strip_suffix(']'))
        .unwrap_or(text);
    if text.is_empty() || text.len() > 253 {
        return None;
    }
    if text.parse::<std::net::IpAddr>().is_ok() {
        return Some(text.to_ascii_lowercase());
    }
    text.split('.')
        .all(|l| {
            !l.is_empty()
                && l.len() <= 63
                && l.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
        .then(|| text.to_ascii_lowercase())
}

/// `MOVED <slot> <host>:<port>` or `ASK ...`, as Redis writes them (an
/// IPv6 host without brackets, so the port is after the last `:`; an empty
/// host meaning the node that answered, `here`).
pub(crate) fn redirect(text: &str, here: Option<&Endpoint>) -> Option<Redirect> {
    let mut words = text.split(' ');
    let ask = match words.next()? {
        "MOVED" => false,
        "ASK" => true,
        _ => return None,
    };
    let slot: u16 = words
        .next()?
        .parse()
        .ok()
        .filter(|s| usize::from(*s) < SLOTS)?;
    let at = words.next().and_then(|addr| {
        let (host, port) = addr.rsplit_once(':')?;
        let port: u16 = port.parse().ok().filter(|p| *p > 0)?;
        let host = if host.is_empty() {
            here?.host.clone()
        } else {
            host_of(host)?
        };
        Some(Endpoint { host, port })
    });
    Some(Redirect { ask, slot, at })
}

/// Whether an error is a redirect by its code (`MOVED`, `ASK`), read or
/// not: such a text may name a node, so it is never passed on as sent.
pub(crate) fn is_redirect_code(text: &str) -> bool {
    matches!(text.split_whitespace().next(), Some("MOVED" | "ASK"))
}

/// Whether `text` is a redirect cut to its kind and slot (an answer read
/// in cluster mode).
pub(crate) fn is_cut_redirect(text: &str) -> bool {
    redirected(text).is_some()
}

/// Whether `text` is a redirect this module cut to its kind and slot.
fn redirected(text: &str) -> Option<(bool, u16)> {
    let (kind, slot) = text.split_once(' ')?;
    let slot: u16 = slot.parse().ok()?;
    match kind {
        "MOVED" => Some((false, slot)),
        "ASK" => Some((true, slot)),
        _ => None,
    }
}

// ---------------------------------------------------------------------
// The map
// ---------------------------------------------------------------------

/// A topology answer, read: the primaries, which slots each holds, and
/// every node it named (replicas too, which a failover promotes).
#[derive(Default)]
pub(crate) struct Shards {
    ranges: Vec<(u16, u16, usize)>,
    primaries: Vec<Endpoint>,
    known: Vec<Endpoint>,
    /// Each slot's primary, built from `ranges` by [`Shards::owned`].
    owner: Option<Box<[u16]>>,
}

impl Shards {
    /// The answer with each slot's primary, or `None` when two ranges
    /// overlap: built here, before the map's lock, in at most one pass
    /// over the 16,384 slots whatever the answer's size.
    fn owned(mut self) -> Option<Self> {
        let mut owner = vec![NO_OWNER; SLOTS].into_boxed_slice();
        for (start, end, i) in &self.ranges {
            let i = u16::try_from(*i).ok().filter(|i| *i != NO_OWNER)?;
            for s in usize::from(*start)..=usize::from(*end) {
                if owner[s] != NO_OWNER {
                    return None;
                }
                owner[s] = i;
            }
        }
        self.owner = Some(owner);
        Some(self)
    }
}

/// One binding's map of its cluster, shared by its pool's [`Endpoints`]
/// and its connections' handshakes.
pub(crate) struct Topology {
    plain: bool,
    map: Mutex<Map>,
    /// Answers that replaced a loaded map with a different one.
    replaced: std::sync::atomic::AtomicU64,
    /// `MOVED` redirects that moved a slot.
    moved: std::sync::atomic::AtomicU64,
}

struct Map {
    /// Each slot's primary, an index into `primaries`; `u16::MAX` for none.
    owner: Box<[u16]>,
    primaries: Vec<Endpoint>,
    known: HashSet<Endpoint>,
    /// `ASK` targets by slot, while a slot migrates.
    asks: HashMap<u16, Endpoint>,
    loaded: bool,
    /// When a redirect last asked for a refresh.
    refresh_asked: Option<Instant>,
    /// Nodes checked against the policy: allowed or not (and by which
    /// rule), and when.
    checked: HashMap<Endpoint, (Admission, Instant)>,
    /// Per node, whether its last connection opened found `MIGRATE` or
    /// `CLUSTER MEET` open to the binding's user (scripts refused there).
    scripts: HashMap<Endpoint, bool>,
}

const NO_OWNER: u16 = u16::MAX;

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Topology {
    pub(crate) fn new(plain: bool) -> Self {
        Self {
            plain,
            map: Mutex::new(Map {
                owner: vec![NO_OWNER; SLOTS].into_boxed_slice(),
                primaries: Vec::new(),
                known: HashSet::new(),
                asks: HashMap::new(),
                loaded: false,
                refresh_asked: None,
                checked: HashMap::new(),
                scripts: HashMap::new(),
            }),
            replaced: std::sync::atomic::AtomicU64::new(0),
            moved: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// The map's changes so far: answers that replaced it with a
    /// different one, and slots moved by `MOVED` (for
    /// `wasmkeep_connect_failovers_total`).
    pub(crate) fn changes(&self) -> (u64, u64) {
        use std::sync::atomic::Ordering::Relaxed;
        (self.replaced.load(Relaxed), self.moved.load(Relaxed))
    }

    /// Whether the nodes' TLS ports are the ones to use.
    pub(crate) fn tls(&self) -> bool {
        !self.plain
    }

    /// A topology answer replaces the map.
    pub(crate) fn apply(&self, shards: Shards) {
        let Some(owner) = shards.owner else { return };
        let mut map = lock(&self.map);
        if map.loaded && (map.owner != owner || map.primaries != shards.primaries) {
            self.replaced
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        map.owner = owner;
        map.primaries = shards.primaries;
        map.known = shards.known.into_iter().collect();
        map.asks.clear();
        map.loaded = true;
    }

    /// A redirect a server answered: `MOVED` moves the slot, `ASK` points
    /// it elsewhere for the next try. Only a node the map knows is
    /// followed; `false` for another (a refresh may then make it known).
    pub(crate) fn learn(&self, r: &Redirect) -> bool {
        let Some(at) = &r.at else { return false };
        let mut map = lock(&self.map);
        if !map.known.contains(at) {
            return false;
        }
        if r.ask {
            map.asks.insert(r.slot, at.clone());
        } else {
            let i = match map.primaries.iter().position(|p| p == at) {
                Some(i) => i,
                None => {
                    if map.primaries.len() >= MAX_NODES {
                        return false;
                    }
                    map.primaries.push(at.clone());
                    map.primaries.len() - 1
                }
            };
            let owner = u16::try_from(i).unwrap_or(NO_OWNER);
            if map.owner[usize::from(r.slot)] != owner {
                self.moved
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            map.owner[usize::from(r.slot)] = owner;
            map.asks.remove(&r.slot);
        }
        true
    }

    /// Whether the map was filled by an answer yet.
    pub(crate) fn loaded(&self) -> bool {
        lock(&self.map).loaded
    }

    /// Whether a connection may ask for the topology again now: once per
    /// [`REFRESH_EVERY`] for the whole binding.
    pub(crate) fn may_refresh(&self) -> bool {
        let mut map = lock(&self.map);
        let now = Instant::now();
        if map
            .refresh_asked
            .is_some_and(|t| now.duration_since(t) < REFRESH_EVERY)
        {
            return false;
        }
        map.refresh_asked = Some(now);
        true
    }

    /// The node a call for `slot` goes to (`ask`: the slot's `ASK` target
    /// if it has one); `None` for any primary, or a map not yet loaded.
    fn node(&self, slot: Option<u16>, ask: bool) -> Option<Endpoint> {
        Self::node_in(&lock(&self.map), slot, ask)
    }

    fn node_in(map: &Map, slot: Option<u16>, ask: bool) -> Option<Endpoint> {
        let slot = slot?;
        if ask && let Some(at) = map.asks.get(&slot) {
            return Some(at.clone());
        }
        let i = map.owner[usize::from(slot)];
        map.primaries.get(usize::from(i)).cloned()
    }

    /// Whether `at` was found allowed, while that finding holds.
    fn checked(&self, at: &Endpoint) -> Option<bool> {
        self.admission(at).map(|a| a == Admission::Admitted)
    }

    /// What checking `at` found, while that finding holds.
    fn admission(&self, at: &Endpoint) -> Option<Admission> {
        let map = lock(&self.map);
        map.checked
            .get(at)
            .filter(|(_, when)| when.elapsed() < CHECKED_FOR)
            .map(|(found, _)| *found)
    }

    /// Whether scripts are refused on `at`, as its last connection opened
    /// found; `None` before any.
    fn scripts_open(&self, at: &Endpoint) -> Option<bool> {
        lock(&self.map).scripts.get(at).copied()
    }

    /// What a connection to `at` found when it opened.
    pub(crate) fn set_scripts(&self, at: &Endpoint, open: bool) {
        let mut map = lock(&self.map);
        if map.scripts.len() >= 4 * MAX_NODES {
            map.scripts.clear();
        }
        map.scripts.insert(at.clone(), open);
    }

    fn set_checked(&self, at: &Endpoint, found: Admission) {
        let mut map = lock(&self.map);
        if map.checked.len() >= 4 * MAX_NODES {
            map.checked.clear();
        }
        map.checked.insert(at.clone(), (found, Instant::now()));
    }
}

// ---------------------------------------------------------------------
// Topology answers
// ---------------------------------------------------------------------

/// A reply as a tree, for reading a topology answer.
enum V {
    Int(i64),
    Text(String),
    List(Vec<V>),
    Nil,
    Other,
}

impl V {
    fn text(&self) -> Option<&str> {
        match self {
            Self::Text(t) => Some(t),
            _ => None,
        }
    }

    fn int(&self) -> Option<i64> {
        match self {
            Self::Int(i) => Some(*i),
            Self::Text(t) => t.parse().ok(),
            _ => None,
        }
    }

    fn list(&self) -> Option<&[V]> {
        match self {
            Self::List(l) => Some(l),
            _ => None,
        }
    }

    /// A RESP2 map (a flat list of names and values): the value of `key`.
    fn field(&self, key: &str) -> Option<&V> {
        self.list()?
            .chunks(2)
            .find(|kv| kv.first().and_then(V::text) == Some(key))
            .and_then(|kv| kv.get(1))
    }
}

/// The tree of flattened `nodes` (already bounded in depth by the read).
fn tree(nodes: &[Node]) -> Option<V> {
    fn one(nodes: &[Node], i: &mut usize) -> Option<V> {
        let node = nodes.get(*i)?;
        *i += 1;
        Some(match node {
            Node::Nil => V::Nil,
            Node::Integer(n) => V::Int(*n),
            Node::Status(s) | Node::Error(s) => V::Text(s.clone()),
            Node::Bulk(b) => V::Text(String::from_utf8_lossy(b).into_owned()),
            Node::Array(n) | Node::Map(n) => {
                let n = if matches!(node, Node::Map(_)) {
                    2 * *n
                } else {
                    *n
                };
                let mut out = Vec::new();
                for _ in 0..n {
                    out.push(one(nodes, i)?);
                }
                V::List(out)
            }
            Node::Double(_) | Node::Boolean(_) => V::Other,
        })
    }
    let mut i = 0;
    let v = one(nodes, &mut i)?;
    (i == nodes.len()).then_some(v)
}

/// A node's endpoint from what an answer says of it: `host` (empty: the
/// node asked, `here`; `?`: unknown) and its port.
fn endpoint(host: Option<&str>, port: Option<i64>, here: &Endpoint) -> Option<Endpoint> {
    let port = u16::try_from(port?).ok().filter(|p| *p > 0)?;
    let host = match host? {
        "" => here.host.clone(),
        "?" => return None,
        h => host_of(h)?,
    };
    Some(Endpoint { host, port })
}

fn slot_of(v: &V) -> Option<u16> {
    u16::try_from(v.int()?)
        .ok()
        .filter(|s| usize::from(*s) < SLOTS)
}

/// Reads a `CLUSTER SHARDS` answer (Redis 7, Valkey). `tls`: the nodes'
/// `tls-port` when they give one. `None` when it is not one.
pub(crate) fn shards(nodes: &[Node], tls: bool, here: &Endpoint) -> Option<Shards> {
    let root = tree(nodes)?;
    let mut out = Shards::default();
    for shard in root.list()? {
        let slots = shard.field("slots")?.list()?;
        let members = shard.field("nodes")?.list()?;
        let mut primary = None;
        for member in members {
            let port = if tls {
                match member.field("tls-port") {
                    None => member.field("port").and_then(V::int),
                    Some(value) => match value.int()? {
                        0 => member.field("port").and_then(V::int),
                        port => Some(port),
                    },
                }
            } else {
                member.field("port").and_then(V::int)
            };
            let host = match member.field("endpoint") {
                // A null endpoint is valid when the node advertises no name.
                None | Some(V::Nil) => member.field("ip").and_then(V::text),
                Some(value) => Some(value.text()?),
            };
            let Some(at) = endpoint(host, port, here) else {
                continue;
            };
            if out.known.len() >= MAX_NODES {
                return None;
            }
            if member.field("role").and_then(V::text) == Some("master") && primary.is_none() {
                primary = Some(at.clone());
            }
            out.known.push(at);
        }
        let Some(primary) = primary else { continue };
        let i = out.primaries.len();
        out.primaries.push(primary);
        for pair in slots.chunks(2) {
            if let [a, b] = pair
                && let (Some(a), Some(b)) = (slot_of(a), slot_of(b))
                && a <= b
            {
                out.ranges.push((a, b, i));
            }
        }
    }
    out.owned()
}

/// Reads a `CLUSTER SLOTS` answer (Redis before 7): ranges, each with its
/// primary then its replicas, as `[host, port, id, ...]`.
pub(crate) fn slots(nodes: &[Node], here: &Endpoint) -> Option<Shards> {
    let root = tree(nodes)?;
    let mut out = Shards::default();
    for range in root.list()? {
        let range = range.list()?;
        let (Some(a), Some(b)) = (slot_of(range.first()?), slot_of(range.get(1)?)) else {
            continue;
        };
        let mut members = range[2..].iter().filter_map(|m| {
            let m = m.list()?;
            endpoint(m.first()?.text(), m.get(1)?.int(), here)
        });
        let Some(primary) = members.next() else {
            continue;
        };
        let i = match out.primaries.iter().position(|p| *p == primary) {
            Some(i) => i,
            None => {
                out.primaries.push(primary.clone());
                out.primaries.len() - 1
            }
        };
        if a <= b {
            out.ranges.push((a, b, i));
        }
        for at in std::iter::once(primary).chain(members) {
            if !out.known.contains(&at) {
                if out.known.len() >= MAX_NODES {
                    return None;
                }
                out.known.push(at);
            }
        }
    }
    out.owned()
}

// ---------------------------------------------------------------------
// The seam
// ---------------------------------------------------------------------

/// Where a piece of a call goes.
fn target(work: &Work) -> (Option<u16>, bool) {
    let commands: &[Vec<Vec<u8>>] = match work {
        Work::Command(args) => std::slice::from_ref(args),
        Work::Pipeline(c) | Work::Atomic(c) => c,
        _ => &[],
    };
    let ask = commands
        .first()
        .is_some_and(|c| c.len() == 1 && c[0].eq_ignore_ascii_case(b"ASKING"));
    (commands.iter().find_map(|c| first_slot(c)), ask)
}

/// A cluster binding's [`Endpoints`]: each piece of a call (one node's
/// share, see [`run`]) to its slot's primary, else any primary.
pub(crate) struct Cluster {
    topology: Arc<Topology>,
}

impl Cluster {
    pub(crate) fn new(url: &ConnectionUrl) -> Self {
        Self {
            topology: Arc::new(Topology::new(url.plain)),
        }
    }
}

impl Endpoints for Cluster {
    /// The piece's node first, then the other primaries already checked,
    /// then the URL's hosts: a node that does not open leaves the call
    /// another, whose handshake brings the map up to date (a failover)
    /// and whose redirect then sends the call on.
    fn to_try(&self, url: &ConnectionUrl, work: &Work) -> Vec<Endpoint> {
        let (slot, ask) = target(work);
        let mut out: Vec<Endpoint> = Vec::new();
        // Only a node of the URL or one checked against the policy: a
        // node the map learned since the call checked its own is left to
        // the next round, which checks it.
        if let Some(at) = self.topology.node(slot, ask)
            && (url.hosts.contains(&at) || self.topology.checked(&at) == Some(true))
        {
            out.push(at);
        }
        let primaries = lock(&self.topology.map).primaries.clone();
        for p in primaries {
            if !out.contains(&p) && self.topology.checked(&p) == Some(true) {
                out.push(p);
            }
        }
        for h in &url.hosts {
            if !out.contains(h) {
                out.push(h.clone());
            }
        }
        out
    }

    fn fit(&self, conn: &Conn, work: &Work) -> Fit {
        let (slot, ask) = target(work);
        let map = lock(&self.topology.map);
        if !map.loaded {
            return Fit::Use;
        }
        drop(map);
        let wanted = self.topology.node(slot, ask);
        let map = lock(&self.topology.map);
        let primary = map.primaries.contains(&conn.at);
        match wanted {
            Some(at) if at == conn.at => Fit::Use,
            None if slot.is_none() && primary => Fit::Use,
            // A node no longer a primary of the map (a moved shard, a
            // demoted primary, a seed's name): closed.
            _ if !primary => Fit::Close,
            _ => Fit::Skip,
        }
    }

    fn cluster(&self) -> Option<&Arc<Topology>> {
        Some(&self.topology)
    }
}

// ---------------------------------------------------------------------
// Calls
// ---------------------------------------------------------------------

/// What one call needs besides its work: the binding's map, the policy
/// that checks a node before it is dialled, the URL, the answer's caps
/// and when the call must end.
pub(crate) struct Call<'a> {
    pub(crate) topology: &'a Topology,
    pub(crate) policy: &'a ConnectPolicy,
    pub(crate) url: &'a ConnectionUrl,
    pub(crate) caps: (u64, u64),
    pub(crate) end: Instant,
    /// The binding's name, for a refusal's text.
    pub(crate) binding: &'a str,
}

const ASKING: &[u8] = b"ASKING";

/// A node outside the connection policy: refused, never dialled.
fn outside() -> Failure {
    Failure::NotAllowed(
        "the cluster sent the call to a node outside the connections this node allows".into(),
    )
}

impl Call<'_> {
    /// Checks the node a piece goes to before anything is sent to it: a
    /// host of the URL as before; another (one a server named) resolved
    /// and checked against the policy, `not-allowed` when no address of
    /// it is allowed.
    async fn check(&self, at: Option<&Endpoint>) -> Result<(), Failure> {
        let Some(at) = at else { return Ok(()) };
        if self.url.hosts.contains(at) {
            return Ok(());
        }
        let found = match self.topology.admission(at) {
            Some(found) => found,
            None => {
                let found = self
                    .policy
                    .admission(&at.host, at.port, self.url.plain, self.end)
                    .await;
                self.topology.set_checked(at, found);
                found
            }
        };
        match found {
            Admission::Admitted => Ok(()),
            Admission::Outside => Err(outside()),
            // The binding's own `allow-connection` (#627): named, so the
            // operator sees which setting refused.
            Admission::OutsideBinding => {
                Err(Failure::NotAllowed(super::super::pool::outside_binding(
                    self.binding,
                    "the cluster sent the call to a node",
                )))
            }
        }
    }
}

/// One call to a cluster binding: checked whole, then sent one piece at a
/// time through `hop` (a checkout of the binding's pool and the piece's
/// run, under the call's one deadline), following redirects.
pub(crate) async fn run<F, Fut>(call: Call<'_>, work: Work, mut hop: F) -> Result<Answer, Failure>
where
    F: FnMut(Work, (u64, u64)) -> Fut,
    Fut: Future<Output = Result<Answer, Failure>>,
{
    if call.url.database != "0" {
        return Err(Failure::NotAllowed(
            "a cluster has only database 0: the binding's URL names another".into(),
        ));
    }
    match work {
        Work::Command(args) => {
            keys(&args).map_err(Failure::NotAllowed)?;
            command(&call, args, &mut hop).await
        }
        Work::Pipeline(commands) => {
            for args in &commands {
                keys(args).map_err(Failure::NotAllowed)?;
            }
            pipeline(&call, commands, &mut hop).await
        }
        Work::Atomic(commands) => {
            let slot = one_slot(&commands).map_err(Failure::NotAllowed)?;
            atomic(&call, slot, commands, &mut hop).await
        }
        other => hop(other, call.caps).await,
    }
}

async fn command<F, Fut>(
    call: &Call<'_>,
    args: Vec<Vec<u8>>,
    hop: &mut F,
) -> Result<Answer, Failure>
where
    F: FnMut(Work, (u64, u64)) -> Fut,
    Fut: Future<Output = Result<Answer, Failure>>,
{
    let slot = first_slot(&args);
    let mut asking = false;
    for _ in 0..MAX_HOPS {
        call.check(call.topology.node(slot, asking).as_ref())
            .await?;
        let answer = if asking {
            match hop(
                Work::Pipeline(vec![vec![ASKING.to_vec()], args.clone()]),
                call.caps,
            )
            .await?
            {
                Answer::Replies(mut r) if r.len() == 2 => match r.pop() {
                    Some(Ok(reply)) => Ok(Answer::Reply(reply)),
                    Some(Err(e)) => Err(Failure::Server(e)),
                    None => Err(protocol()),
                },
                _ => Err(protocol()),
            }
        } else {
            hop(Work::Command(args.clone()), call.caps).await
        };
        match answer {
            // A script's own error may read as a redirect after it wrote:
            // never sent again.
            Err(Failure::Server(e)) if redirected(&e).is_some() && !resendable(&args) => {
                return Err(Failure::Server(SCRIPT_REDIRECTED.into()));
            }
            Err(Failure::Server(e)) => match redirected(&e) {
                Some((false, _)) => asking = false,
                Some((true, _)) if !asking => asking = true,
                // `ASK` again after `ASKING`: the slot is still moving.
                Some((true, _)) => return Err(moving()),
                None => return Err(Failure::Server(e)),
            },
            other => return other,
        }
    }
    Err(moving())
}

/// A pipeline over several nodes with a script in it (#604): every node a
/// script goes to must be known to refuse `MIGRATE` and `CLUSTER MEET` to
/// the binding's user before any part is sent, or the whole call is
/// `not-allowed`, nothing of it sent (a refusal at the script's own node
/// would come after the other parts ran). A node with no connection yet
/// gets one first, through an `EXISTS` of the script's first key (read
/// only; its connection's probes run as it opens). A script with no key
/// may go to any primary: every primary must be known closed. A pipeline
/// on one node needs none of this: its connection refuses it whole.
async fn scripts_preflight<F, Fut>(
    call: &Call<'_>,
    commands: &[Vec<Vec<u8>>],
    slots: &[Option<u16>],
    hop: &mut F,
) -> Result<(), Failure>
where
    F: FnMut(Work, (u64, u64)) -> Fut,
    Fut: Future<Output = Result<Answer, Failure>>,
{
    if !commands.iter().any(|c| super::is_script(c)) {
        return Ok(());
    }
    let mut nodes: Vec<Option<Endpoint>> = Vec::new();
    for s in slots {
        let at = call.topology.node(*s, false);
        if !nodes.contains(&at) {
            nodes.push(at);
        }
    }
    if nodes.len() < 2 {
        return Ok(());
    }
    let refused = || Failure::NotAllowed(super::scripts_refused(call.binding));
    for (i, c) in commands.iter().enumerate() {
        if !super::is_script(c) {
            continue;
        }
        let Some(at) = call.topology.node(slots[i], false) else {
            let primaries = lock(&call.topology.map).primaries.clone();
            if primaries.is_empty()
                || primaries
                    .iter()
                    .any(|p| call.topology.scripts_open(p) != Some(false))
            {
                return Err(refused());
            }
            continue;
        };
        if call.topology.scripts_open(&at).is_none() {
            call.check(Some(&at)).await?;
            let key = keys(c).ok().and_then(|k| k.first().map(|k| k.to_vec()));
            let Some(key) = key else {
                return Err(refused());
            };
            hop(Work::Command(vec![b"EXISTS".to_vec(), key]), (1, 64)).await?;
        }
        if call.topology.scripts_open(&at) != Some(false) {
            return Err(refused());
        }
    }
    Ok(())
}

fn protocol() -> Failure {
    Failure::Unknown("the server's answer did not follow the protocol".into())
}

fn moving() -> Failure {
    Failure::Unavailable(
        "the key's slot is moving between nodes of the cluster: the command did not run".into(),
    )
}

/// What a reply weighs against the answer's caps: its nodes, and its
/// bytes as the read counts them.
fn weight(r: &Result<Reply, String>) -> (u64, u64) {
    match r {
        Err(e) => (1, e.len() as u64),
        Ok(reply) => reply.nodes.iter().fold((0, 0), |(n, b), node| {
            let bytes = match node {
                Node::Bulk(x) => x.len(),
                Node::Status(s) | Node::Error(s) => s.len(),
                _ => 0,
            };
            (n + 1, b + bytes as u64)
        }),
    }
}

/// A pipeline: split by the node of each command's slot, each part sent
/// in order and the parts one after another. Only redirects that preserve
/// slot order are retried. Once any command ran, a part that fails makes
/// the call's outcome unknown, never `unavailable`.
async fn pipeline<F, Fut>(
    call: &Call<'_>,
    commands: Vec<Vec<Vec<u8>>>,
    hop: &mut F,
) -> Result<Answer, Failure>
where
    F: FnMut(Work, (u64, u64)) -> Fut,
    Fut: Future<Output = Result<Answer, Failure>>,
{
    let n = commands.len();
    let slots: Vec<Option<u16>> = commands.iter().map(|c| first_slot(c)).collect();
    scripts_preflight(call, &commands, &slots, hop).await?;
    let mut out: Vec<Option<Result<Reply, String>>> = vec![None; n];
    // Per command: sent with `ASKING` next, and whether it was already.
    let mut asking = vec![false; n];
    let mut asked = vec![false; n];
    let mut pending: Vec<usize> = (0..n).collect();
    let mut ran = false;
    let mut used = (0u64, 0u64);
    let cut = |f: Failure, ran: bool| -> Failure {
        if !ran {
            return f;
        }
        match f {
            Failure::Unavailable(_) | Failure::NotAllowed(_) => Failure::Unknown(
                "part of the pipeline ran on one node of the cluster, and another part could \
                 not be sent: those commands did not run"
                    .into(),
            ),
            other => other,
        }
    };
    for round in 0..MAX_HOPS {
        // An unanswered topology refresh can consume the remaining
        // time. Only redirects are outstanding after the first round.
        if pending.is_empty() || (round > 0 && Instant::now() >= call.end) {
            break;
        }
        // The parts, in the order of their first command.
        let mut parts: Vec<(Option<Endpoint>, bool, Vec<usize>)> = Vec::new();
        {
            // One view for the whole round, so a concurrent map change
            // cannot split a slot. On retries ASK and MOVED for one slot
            // can alternate. Only combine adjacent runs then.
            let map = lock(&call.topology.map);
            for &i in &pending {
                let at = Topology::node_in(&map, slots[i], asking[i]);
                let part = if round == 0 {
                    parts.iter_mut().find(|(a, _, _)| *a == at)
                } else {
                    parts
                        .last_mut()
                        .filter(|(a, k, _)| *a == at && *k == asking[i])
                };
                match part {
                    Some((_, _, list)) => list.push(i),
                    None => parts.push((at, asking[i], vec![i])),
                }
            }
        }
        let mut again = Vec::new();
        for (at, ask, list) in parts {
            if let Err(f) = call.check(at.as_ref()).await {
                return Err(cut(f, ran));
            }
            let mut sent = Vec::with_capacity(list.len() * 2);
            for &i in &list {
                if ask {
                    sent.push(vec![ASKING.to_vec()]);
                }
                sent.push(commands[i].clone());
            }
            // What is left of the answer's caps: each part is read under
            // it, so the whole pipeline holds no more than one answer.
            let left = (
                call.caps.0 - used.0.min(call.caps.0),
                call.caps.1 - used.1.min(call.caps.1),
            );
            if left.0 == 0 || left.1 == 0 {
                return Err(Failure::TooLarge);
            }
            let replies = match hop(Work::Pipeline(sent), left).await {
                Ok(Answer::Replies(r)) => r,
                Ok(_) => return Err(cut(protocol(), true)),
                Err(f) => return Err(cut(f, ran)),
            };
            let step = if ask { 2 } else { 1 };
            if replies.len() != list.len() * step {
                return Err(cut(protocol(), true));
            }
            for r in &replies {
                let (nodes, bytes) = weight(r);
                used = (used.0 + nodes, used.1 + bytes);
            }
            for (k, &i) in list.iter().enumerate() {
                let r = &replies[k * step + step - 1];
                let redirect = r.as_ref().err().and_then(|e| redirected(e));
                if redirect.is_some() && !resendable(&commands[i]) {
                    // A script's own error may read as a redirect after it
                    // wrote: never sent again, counted as run.
                    ran = true;
                    out[i] = Some(Err(SCRIPT_REDIRECTED.into()));
                    continue;
                }
                match redirect {
                    Some((false, _)) => {
                        asking[i] = false;
                        again.push(i);
                    }
                    Some((true, _)) if !asked[i] => {
                        asking[i] = true;
                        asked[i] = true;
                        again.push(i);
                    }
                    Some((true, _)) => out[i] = Some(Err(STILL_MOVING.into())),
                    None => {
                        ran = true;
                        out[i] = Some(r.clone());
                    }
                }
            }
        }
        // Skipped redirects keep the per-command STILL_MOVING result.
        super::replay::ordered(&mut again, &slots, |i| out[i].is_some());
        pending = again;
    }
    let mut weight_so_far = (0u64, 0u64);
    let mut replies = Vec::with_capacity(n);
    for r in out {
        let r = r.unwrap_or_else(|| Err(STILL_MOVING.into()));
        let (nodes, bytes) = weight(&r);
        weight_so_far = (weight_so_far.0 + nodes, weight_so_far.1 + bytes);
        if weight_so_far.0 > call.caps.0 || weight_so_far.1 > call.caps.1 {
            return Err(Failure::TooLarge);
        }
        replies.push(r);
    }
    Ok(Answer::Replies(replies))
}

/// An atomic block: on its slot's node whole. Redirected while queueing,
/// `EXEC` aborted it there and it is sent again; anything else is the
/// block's answer as on one server.
async fn atomic<F, Fut>(
    call: &Call<'_>,
    slot: Option<u16>,
    commands: Vec<Vec<Vec<u8>>>,
    hop: &mut F,
) -> Result<Answer, Failure>
where
    F: FnMut(Work, (u64, u64)) -> Fut,
    Fut: Future<Output = Result<Answer, Failure>>,
{
    let mut asking = false;
    for _ in 0..MAX_HOPS {
        call.check(call.topology.node(slot, asking).as_ref())
            .await?;
        let mut block = Vec::with_capacity(commands.len() + 1);
        if asking {
            // Sent before `MULTI` by the connection (`super::Conn::atomic`).
            block.push(vec![ASKING.to_vec()]);
        }
        block.extend(commands.iter().cloned());
        match hop(Work::Atomic(block), call.caps).await {
            Err(Failure::NotAllowed(e)) => match redirected(&e) {
                Some((false, _)) => asking = false,
                Some((true, _)) if !asking => asking = true,
                Some((true, _)) => return Err(moving()),
                None => return Err(Failure::NotAllowed(e)),
            },
            other => return other,
        }
    }
    Err(moving())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)]

    use super::*;

    fn args(words: &[&str]) -> Vec<Vec<u8>> {
        words.iter().map(|w| w.as_bytes().to_vec()).collect()
    }

    fn at(host: &str, port: u16) -> Endpoint {
        Endpoint {
            host: host.into(),
            port,
        }
    }

    #[tokio::test]
    async fn a_redirect_never_replays_an_older_write_after_a_later_one() {
        let url = crate::secrets::parse_connection_url("c", "redis://seed:7000").unwrap();
        let topology = Topology::new(true);
        let call = Call {
            topology: &topology,
            policy: &ConnectPolicy::default(),
            url: &url,
            caps: (100, 4096),
            end: Instant::now() + Duration::from_secs(1),
            binding: "c",
        };
        for kind in ["MOVED", "ASK"] {
            let mut hops = 0;
            let commands = vec![
                args(&["SET", "foo", "old"]),
                args(&["SET", "foo", "new"]),
                args(&["GET", "bar"]),
            ];
            let answer = pipeline(&call, commands, &mut |work, _| {
                let Work::Pipeline(sent) = work else {
                    panic!("expected pipeline")
                };
                hops += 1;
                let ok = || {
                    Ok(Reply {
                        nodes: vec![Node::Status("OK".into())],
                    })
                };
                let replies = if hops == 1 {
                    assert_eq!(sent.len(), 3);
                    vec![Err(format!("{kind} 12182")), ok(), Err("MOVED 5061".into())]
                } else {
                    assert_eq!(
                        sent,
                        [args(&["GET", "bar"])],
                        "only the other slot can retry"
                    );
                    vec![ok()]
                };
                std::future::ready(Ok(Answer::Replies(replies)))
            })
            .await
            .unwrap();
            let Answer::Replies(r) = answer else {
                panic!("missing results")
            };
            assert_eq!(hops, 2);
            assert_eq!(r[0].as_ref().unwrap_err(), STILL_MOVING);
            assert!(r[1].is_ok() && r[2].is_ok());
        }
    }

    #[tokio::test]
    async fn mixed_redirects_keep_the_same_slot_in_order() {
        let url = crate::secrets::parse_connection_url("c", "redis://seed:7000").unwrap();
        let call = Call {
            topology: &Topology::new(true),
            policy: &ConnectPolicy::default(),
            url: &url,
            caps: (100, 4096),
            end: Instant::now() + Duration::from_secs(1),
            binding: "c",
        };
        let commands = ["one", "two", "three"].map(|v| args(&["SET", "foo", v]));
        let mut ran = Vec::new();
        let mut first = true;
        let answer = pipeline(&call, commands.to_vec(), &mut |work, _| {
            let Work::Pipeline(sent) = work else {
                panic!("expected pipeline")
            };
            let replies = if std::mem::take(&mut first) {
                assert_eq!(sent, commands);
                ["ASK 12182", "MOVED 12182", "ASK 12182"]
                    .map(|s| Err(s.into()))
                    .to_vec()
            } else {
                ran.extend(sent.iter().filter(|c| c[0] != b"ASKING").cloned());
                vec![
                    Ok(Reply {
                        nodes: vec![Node::Status("OK".into())]
                    });
                    sent.len()
                ]
            };
            std::future::ready(Ok(Answer::Replies(replies)))
        })
        .await
        .unwrap();
        assert_eq!(ran, commands);
        assert!(
            matches!(answer, Answer::Replies(r) if r.len() == 3 && r.iter().all(Result::is_ok))
        );
    }

    #[test]
    fn malformed_optional_shard_fields_do_not_select_a_fallback() {
        let here = at("seed", 7000);
        let mut valid = two_shards();
        let position = |field: &str| {
            valid
                .iter()
                .position(|node| matches!(node, Node::Bulk(b) if b == field.as_bytes()))
                .unwrap()
                + 1
        };
        let (port, host, id) = (position("tls-port"), position("endpoint"), position("id"));
        valid[id - 1] = bulk("ip");
        valid[id] = bulk("10.0.0.3");
        valid[port] = Node::Integer(0);
        valid[host] = Node::Nil;
        let first = shards(&valid, true, &here).unwrap();
        assert_eq!(first.primaries[0], at("10.0.0.1", 8000));
        assert!(first.known.contains(&at("10.0.0.3", 7002)));
        for field in ["tls-port", "endpoint"] {
            let mut nodes = two_shards();
            let i = nodes
                .iter()
                .position(|node| matches!(node, Node::Bulk(b) if b == field.as_bytes()))
                .unwrap();
            nodes[i + 1] = Node::Array(0);
            assert!(shards(&nodes, true, &here).is_none(), "{field}");
        }
    }

    #[test]
    fn slots_are_redis_cluster_slots() {
        // Redis Cluster's specification: CRC16("123456789") is 0x31C3.
        assert_eq!(crc16(b"123456789"), 0x31C3);
        // Values `CLUSTER KEYSLOT` answers.
        assert_eq!(slot(b"foo"), 12182);
        assert_eq!(slot(b"bar"), 5061);
        assert_eq!(slot(b""), 0);
        // A hash tag: only its content counts, the first one, and an
        // empty one does not count.
        assert_eq!(slot(b"{user1000}.following"), slot(b"{user1000}.followers"));
        assert_eq!(slot(b"{user1000}.following"), slot(b"user1000"));
        assert_eq!(slot(b"foo{}{bar}"), slot(b"foo{}{bar}"));
        assert_ne!(slot(b"foo{}{bar}"), slot(b"bar"));
        assert_eq!(slot(b"foo{{bar}}zap"), slot(b"{bar"));
        assert_eq!(slot(b"foo{bar}{zap}"), slot(b"bar"));
    }

    #[test]
    fn every_key_of_a_known_command_is_found() {
        let k = |w: &[&str]| -> Vec<String> {
            keys(&args(w))
                .unwrap()
                .iter()
                .map(|k| String::from_utf8_lossy(k).into_owned())
                .collect()
        };
        assert_eq!(k(&["get", "a"]), ["a"]);
        assert_eq!(k(&["SET", "a", "v", "NX"]), ["a"]);
        assert_eq!(k(&["MSET", "a", "1", "b", "2"]), ["a", "b"]);
        assert_eq!(k(&["DEL", "a", "b", "c"]), ["a", "b", "c"]);
        assert_eq!(k(&["RENAME", "a", "b"]), ["a", "b"]);
        assert_eq!(k(&["BITOP", "AND", "d", "a", "b"]), ["d", "a", "b"]);
        assert_eq!(k(&["EVAL", "return 1", "2", "a", "b", "x"]), ["a", "b"]);
        assert_eq!(k(&["EVAL", "return 1", "0"]), Vec::<String>::new());
        assert_eq!(
            k(&["ZUNIONSTORE", "d", "2", "a", "b", "WEIGHTS", "1", "2"]),
            ["d", "a", "b"]
        );
        assert_eq!(k(&["LMPOP", "2", "a", "b", "LEFT"]), ["a", "b"]);
        assert_eq!(
            k(&["XREADGROUP", "GROUP", "streams", "c", "STREAMS", "s1", ">"]),
            ["s1"]
        );
        assert_eq!(
            k(&["XREAD", "COUNT", "1", "STREAMS", "s1", "s2", "0", "0"]),
            ["s1", "s2"]
        );
        assert_eq!(k(&["OBJECT", "encoding", "a"]), ["a"]);
        assert_eq!(k(&["PING"]), Vec::<String>::new());
        // Short commands name what they have; the server refuses them.
        assert_eq!(k(&["GET"]), Vec::<String>::new());
        assert_eq!(k(&["MSET"]), Vec::<String>::new());
        // Not routed: refused, never guessed.
        for refused in [
            &["KEYS", "*"][..],
            &["SCAN", "0"],
            &["DBSIZE"],
            &["MIGRATE", "h", "1", "k", "0", "1"],
            &["OBJECT", "HELP"],
            &["SCRIPT", "LOAD", "return 1"],
            &["NOSUCH", "a"],
        ] {
            assert!(keys(&args(refused)).is_err(), "{refused:?}");
        }
    }

    #[test]
    fn an_atomic_block_needs_one_slot() {
        let block = |cmds: &[&[&str]]| one_slot(&cmds.iter().map(|c| args(c)).collect::<Vec<_>>());
        assert_eq!(
            block(&[&["INCR", "{u}:a"], &["INCR", "{u}:b"]]).unwrap(),
            Some(slot(b"u"))
        );
        assert_eq!(block(&[&["PING"]]).unwrap(), None);
        assert!(block(&[&["INCR", "a"], &["INCR", "b"]]).is_err());
        // A key past the first counts too.
        assert!(block(&[&["MSET", "{u}:a", "1", "b", "2"]]).is_err());
        assert!(block(&[&["EVAL", "x", "2", "{u}a", "{v}b"]]).is_err());
    }

    #[test]
    fn a_redirect_is_read_and_never_shown() {
        let here = at("10.0.0.1", 7000);
        let r = redirect("MOVED 3999 10.0.0.5:6381", Some(&here)).unwrap();
        assert_eq!(
            (r.ask, r.slot, r.at),
            (false, 3999, Some(at("10.0.0.5", 6381)))
        );
        let r = redirect("ASK 1 ::1:7001", Some(&here)).unwrap();
        assert_eq!(r.at, Some(at("::1", 7001)));
        let r = redirect("MOVED 2 Node-A.example:7002", None).unwrap();
        assert_eq!(r.at, Some(at("node-a.example", 7002)));
        // An empty host is the node that answered.
        let r = redirect("MOVED 2 :7003", Some(&here)).unwrap();
        assert_eq!(r.at, Some(at("10.0.0.1", 7003)));
        // Not a redirect, or not a node this reads.
        assert!(redirect("ERR MOVED", None).is_none());
        assert!(redirect("MOVED 99999 a:1", None).is_none());
        assert_eq!(redirect("MOVED 1 a/b:1", None).unwrap().at, None);
        assert_eq!(redirect("MOVED 1 a:0", None).unwrap().at, None);
        // Its `Debug` holds no address.
        let shown = format!("{:?}", redirect("MOVED 3999 10.0.0.5:6381", None).unwrap());
        assert_eq!(shown, "MOVED 3999");
        assert_eq!(redirected("MOVED 3999"), Some((false, 3999)));
        assert_eq!(redirected("ASK 7"), Some((true, 7)));
        assert_eq!(redirected("ERR x"), None);
        // A redirect by its code, readable or not, is never passed on.
        assert!(is_redirect_code("MOVED 99999 10.0.0.5:6381"));
        assert!(is_redirect_code("ASK  1  host:1"));
        assert!(!is_redirect_code("ERR MOVED"));
        // A script is never sent again after one: its own error may
        // read as a redirect after it wrote.
        assert!(!resendable(&args(&["evalsha", "x", "1", "k"])));
        assert!(!resendable(&args(&["FCALL", "f", "1", "k"])));
        assert!(resendable(&args(&["INCR", "k"])));
    }

    fn bulk(s: &str) -> Node {
        Node::Bulk(s.as_bytes().to_vec())
    }

    /// A `CLUSTER SHARDS` answer of two shards, each a primary and one
    /// replica, the second shard's replica unreachable (`?`).
    fn two_shards() -> Vec<Node> {
        let member = |host: &str, port: i64, role: &str| -> Vec<Node> {
            vec![
                Node::Array(12),
                bulk("id"),
                bulk("x"),
                bulk("port"),
                Node::Integer(port),
                bulk("tls-port"),
                Node::Integer(port + 1000),
                bulk("endpoint"),
                bulk(host),
                bulk("role"),
                bulk(role),
                bulk("health"),
                bulk("online"),
            ]
        };
        let mut out = vec![Node::Array(2)];
        for (lo, hi, p, r) in [
            (0, 8191, ("10.0.0.1", 7000), ("10.0.0.3", 7002)),
            (8192, 16383, ("10.0.0.2", 7001), ("?", 7003)),
        ] {
            out.extend([
                Node::Array(4),
                bulk("slots"),
                Node::Array(2),
                Node::Integer(lo),
                Node::Integer(hi),
                bulk("nodes"),
                Node::Array(2),
            ]);
            // The replica listed first: the order of an answer is not
            // the role.
            out.extend(member(r.0, r.1, "replica"));
            out.extend(member(p.0, p.1, "master"));
        }
        out
    }

    #[test]
    fn a_topology_answer_makes_the_map() {
        let here = at("seed", 7000);
        let s = shards(&two_shards(), false, &here).unwrap();
        assert_eq!(s.primaries, [at("10.0.0.1", 7000), at("10.0.0.2", 7001)]);
        assert_eq!(s.known.len(), 3);
        assert_eq!(s.ranges, [(0, 8191, 0), (8192, 16383, 1)]);
        // Over TLS, the TLS ports.
        let s = shards(&two_shards(), true, &here).unwrap();
        assert_eq!(s.primaries[0], at("10.0.0.1", 8000));

        let t = Topology::new(true);
        t.apply(shards(&two_shards(), false, &here).unwrap());
        assert_eq!(t.node(Some(0), false), Some(at("10.0.0.1", 7000)));
        assert_eq!(t.node(Some(16383), false), Some(at("10.0.0.2", 7001)));
        assert_eq!(t.node(None, false), None);
        // A MOVED to a known node moves the slot; an ASK points it for
        // the next try only; an unknown node is not followed.
        let moved = redirect("MOVED 5 10.0.0.3:7002", None).unwrap();
        assert!(t.learn(&moved));
        assert_eq!(t.node(Some(5), false), Some(at("10.0.0.3", 7002)));
        let ask = redirect("ASK 6 10.0.0.2:7001", None).unwrap();
        assert!(t.learn(&ask));
        assert_eq!(t.node(Some(6), true), Some(at("10.0.0.2", 7001)));
        assert_eq!(t.node(Some(6), false), Some(at("10.0.0.1", 7000)));
        let stranger = redirect("MOVED 7 192.0.2.9:7000", None).unwrap();
        assert!(!t.learn(&stranger));
        assert_eq!(t.node(Some(7), false), Some(at("10.0.0.1", 7000)));
        // A refresh replaces the map, its ASKs with it.
        t.apply(shards(&two_shards(), false, &here).unwrap());
        assert_eq!(t.node(Some(5), false), Some(at("10.0.0.1", 7000)));
        assert_eq!(t.node(Some(6), true), Some(at("10.0.0.1", 7000)));
    }

    #[test]
    fn a_piece_goes_to_its_node_once_checked() {
        let url = crate::secrets::parse_connection_url("c", "redis://seed:7000").unwrap();
        let c = Cluster::new(&url);
        let get = |k: &str| Work::Command(args(&["GET", k]));
        // No map yet: the seeds.
        assert_eq!(c.to_try(&url, &get("foo")), [at("seed", 7000)]);
        c.topology
            .apply(shards(&two_shards(), false, &at("seed", 7000)).unwrap());
        // `foo` (12182) is the second shard's: not checked yet, so only
        // the seeds; checked and allowed, first; refused, never.
        assert_eq!(c.to_try(&url, &get("foo")), [at("seed", 7000)]);
        c.topology
            .set_checked(&at("10.0.0.2", 7001), Admission::Admitted);
        assert_eq!(
            c.to_try(&url, &get("foo")),
            [at("10.0.0.2", 7001), at("seed", 7000)]
        );
        c.topology
            .set_checked(&at("10.0.0.1", 7000), Admission::Outside);
        assert_eq!(
            c.to_try(&url, &get("bar")),
            [at("10.0.0.2", 7001), at("seed", 7000)]
        );
        // An `ASKING` piece goes to the slot's `ASK` target.
        assert!(
            c.topology
                .learn(&redirect("ASK 5061 10.0.0.2:7001", None).unwrap())
        );
        let asking = Work::Pipeline(vec![args(&["ASKING"]), args(&["GET", "bar"])]);
        assert_eq!(c.to_try(&url, &asking)[0], at("10.0.0.2", 7001));
    }

    #[test]
    fn a_slots_answer_makes_the_map() {
        let here = at("10.0.0.9", 7000);
        let nodes = vec![
            Node::Array(2),
            Node::Array(4),
            Node::Integer(0),
            Node::Integer(100),
            Node::Array(3),
            bulk("10.0.0.1"),
            Node::Integer(7000),
            bulk("id1"),
            Node::Array(3),
            bulk("10.0.0.3"),
            Node::Integer(7002),
            bulk("id3"),
            Node::Array(3),
            Node::Integer(101),
            Node::Integer(16383),
            Node::Array(3),
            // An empty host: the node asked.
            bulk(""),
            Node::Integer(7001),
            bulk("id2"),
        ];
        let s = slots(&nodes, &here).unwrap();
        assert_eq!(s.primaries, [at("10.0.0.1", 7000), at("10.0.0.9", 7001)]);
        assert_eq!(s.known.len(), 3);
        assert_eq!(s.ranges, [(0, 100, 0), (101, 16383, 1)]);
        // Two ranges over one slot: refused whole, the map left as it was.
        let mut overlapping = nodes.clone();
        overlapping[13] = Node::Integer(100);
        assert!(slots(&overlapping, &here).is_none());
        // Not an answer: refused whole.
        assert!(slots(&[Node::Status("OK".into())], &here).is_none());
        assert!(shards(&[Node::Array(1), Node::Integer(1)], false, &here).is_none());
    }
}
