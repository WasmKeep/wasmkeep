//! A narrow Redis and Valkey client: RESP2 over a socket the policy
//! connected, with only what the connector needs (ADR 0032, section 4).
//!
//! Written here rather than taken from a driver crate, as the PostgreSQL
//! client is (`wire.rs`), so that:
//!
//! - the caps bound what the node buffers, not only what it hands over: a
//!   bulk string's length is checked against the bytes left in the
//!   answer's budget before its body is read, an array's length against
//!   the nodes left before any child is read, a line is never longer than
//!   [`MAX_LINE`], and nothing is allocated from a count the server sent;
//! - a reply is parsed without recursion, its nesting bounded by
//!   [`MAX_DEPTH`];
//! - the server's answer to `AUTH` and `SELECT` is never logged or
//!   returned: something that is not Redis may echo the password back;
//! - `MULTI` is sent alone and its `+OK` read before the block: a command
//!   sent after a refused `MULTI` would run outside any transaction.
//!
//! - in sentinel mode ([`sentinel`]) a server's role is checked at the
//!   handshake (`ROLE`) and again before a call once it is a second old,
//!   and a `READONLY` error marks the connection as on a replica: it is
//!   closed, never reused, and the binding asks its sentinels again;
//! - a `MOVED` or `ASK` answer names another node of a cluster: its
//!   address is never kept in a reply's text. In cluster mode
//!   ([`cluster`]) the map learns it and the text is cut to `MOVED <slot>`
//!   for the call's router; otherwise, or nested in a reply, the text is
//!   a fixed one that names nothing.
//! - every other error the server writes and the node hands on (a whole
//!   reply, a result of a pipeline or a block, an error inside an array,
//!   a refused `MULTI` or queued command) is cut where it is read, after
//!   the node's own checks above: its first word if it is letters `A-Z`,
//!   then the node's text ([`super::server_error`], #808). The server's
//!   text waits on the connection for the pool to log, the binding's
//!   password replaced.
//!
//! Nothing a caller may send changes the session (`SELECT`, `CLIENT`,
//! `HELLO` and the rest are refused before anything is sent, [`refused`]),
//! so a connection whose call ended with every reply read goes back to the
//! pool as it is.

use std::io;
use std::sync::Arc;

use bytes::{Buf as _, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use wasmkeep_wit::wasmkeep::connect::redis::{Node, Reply};

use super::RedisError;
use super::policy::ConnectFailure;
use super::wire::{Io, ReadError};
use crate::secrets::Endpoint;

pub(super) mod cluster;
pub(super) mod sentinel;

use cluster::{Redirect, Topology};
use sentinel::Primary;

/// The longest line the server may send: a status, an error, a length.
pub(super) const MAX_LINE: usize = 1 << 20;
/// The deepest a reply may nest (arrays in arrays).
pub(super) const MAX_DEPTH: usize = 64;
/// Commands in a `pipeline` or an `atomic`, at most (ADR 0032, section 8).
pub(super) const MAX_COMMANDS: usize = 100;
/// Arguments of one command, at most.
pub(super) const MAX_ARGS: usize = 1 << 20;

/// Errors a server answers to `MULTI` when it cannot take a block now but
/// will later: the call is `unavailable`, nothing ran.
const TRANSIENT: &[&str] = &["LOADING", "BUSY", "MASTERDOWN", "TRYAGAIN", "CLUSTERDOWN"];

/// Errors a cluster answers to a command it cannot run now but will
/// later (a slot migrating, the cluster down): queued in a block, the
/// block is `unavailable`, nothing ran.
const TRANSIENT_QUEUED: &[&str] = &["TRYAGAIN", "CLUSTERDOWN"];

/// The first word of an error.
fn code(e: &str) -> Option<&str> {
    e.split_whitespace().next()
}

/// An answer's budget: nodes and bytes left.
pub(super) struct Budget {
    nodes_left: u64,
    bytes_left: u64,
    /// A control reply's (one the node reads for itself): every byte on
    /// the wire is charged, framing included, and no line is buffered
    /// past what is left.
    framed: bool,
}

/// The longest a length or integer header may be: an `i64` with its sign.
const MAX_NUMBER: usize = 20;

impl Budget {
    /// A guest's answer: what is kept is charged.
    pub(super) fn new(nodes: u64, bytes: u64) -> Self {
        Self {
            nodes_left: nodes,
            bytes_left: bytes,
            framed: false,
        }
    }

    /// A control reply the node reads for itself (a handshake's, a
    /// sentinel's, `ROLE`, a topology, a block's `MULTI` and `QUEUED`):
    /// its bytes on the wire are charged, framing included, and a line is
    /// read no further than the bytes left.
    pub(super) fn control(nodes: u64, bytes: u64) -> Self {
        Self {
            framed: true,
            ..Self::new(nodes, bytes)
        }
    }

    /// The longest line this budget lets the reader buffer.
    fn line_limit(&self) -> usize {
        if self.framed {
            usize::try_from(self.bytes_left)
                .unwrap_or(usize::MAX)
                .min(MAX_LINE)
        } else {
            MAX_LINE
        }
    }

    /// Charges `n` bytes of framing: only a control reply's.
    fn framing(&mut self, n: usize) -> Result<(), ReadError> {
        if self.framed { self.bytes(n) } else { Ok(()) }
    }

    fn node(&mut self) -> Result<(), ReadError> {
        if self.nodes_left == 0 {
            return Err(ReadError::TooLarge);
        }
        self.nodes_left -= 1;
        Ok(())
    }

    fn bytes(&mut self, n: usize) -> Result<(), ReadError> {
        let n = n as u64;
        if n > self.bytes_left {
            return Err(ReadError::TooLarge);
        }
        self.bytes_left -= n;
        Ok(())
    }
}

/// What one command answered: its reply, or the server's error.
pub(super) type Answer = Result<Reply, String>;

/// How far an `atomic` got, for what a broken connection means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Phase {
    /// Nothing sent.
    Idle,
    /// `MULTI` sent, the block not yet: nothing of it can run.
    Multi,
    /// The block and `EXEC` may have left: it ran whole or not at all.
    Exec,
}

/// What an `atomic` ended with, besides its replies.
#[derive(Debug, PartialEq)]
pub(super) enum Refusal {
    /// `MULTI` refused for now (loading, busy): nothing ran.
    Transient(String),
    /// `MULTI` refused, or a command refused while queueing: nothing ran.
    Refused(String),
}

/// What startup needs: credentials and the database index; in cluster
/// mode the binding's map, which the handshake brings up to date; in
/// sentinel mode the binding's primary, whose role the handshake checks.
pub(super) struct Startup<'a> {
    pub(super) user: &'a str,
    pub(super) password: &'a str,
    pub(super) db: &'a str,
    /// The endpoint connected to: a node a server names by an empty host
    /// is this one.
    pub(super) at: &'a Endpoint,
    pub(super) cluster: Option<Arc<Topology>>,
    /// Sentinel mode: the server must answer `ROLE` as a primary, and
    /// tells the binding when it is found to be one no longer.
    pub(super) sentinel: Option<Arc<Primary>>,
    /// A connection to a sentinel, to ask it for the primary: a sentinel
    /// that has no password (it answers `AUTH` that none is configured)
    /// is asked without one.
    pub(super) sentinel_auth: bool,
}

/// One open connection, authenticated, on its database.
pub(super) struct Conn {
    io: Box<dyn Io>,
    buf: BytesMut,
    /// When it last went back to the pool.
    pub(super) idle_since: tokio::time::Instant,
    /// Its place in the node's connector sockets, held for its life.
    pub(super) socket: Option<tokio::sync::OwnedSemaphorePermit>,
    /// Where it was opened (for a redirect's empty host).
    at: Option<Endpoint>,
    /// The binding's map, in cluster mode.
    cluster: Option<Arc<Topology>>,
    /// Redirects of this call naming a node the map does not know yet:
    /// asked about once the call's answers are read.
    unknown: Vec<Redirect>,
    /// A question of the node's own failed after the call's answers were
    /// read: the connection is not handed out again.
    spoiled: bool,
    /// Sentinel mode: the binding's primary.
    sentinel: Option<Arc<Primary>>,
    /// Sentinel mode: when the server last answered `ROLE` as a primary.
    role_checked: tokio::time::Instant,
    /// Sentinel mode: the server was found not to be the primary
    /// (`READONLY`, or `ROLE`): closed, never reused.
    on_replica: bool,
    /// The binding's Redis user may run `MIGRATE` or `CLUSTER MEET` on
    /// this server, as far as the probes at the open showed (true until
    /// they showed otherwise): a script could make the server connect to
    /// an address the node never allowed, so scripts are refused.
    scripts_open: bool,
    /// The server's errors this call handed on in the node's words
    /// ([`Self::cut`]): their own text, for the node's log, taken by the
    /// pool once the call's answers are read ([`Self::take_server_texts`]).
    server_texts: Vec<RedisError>,
}

/// The commands that run a script or a function on the server.
const SCRIPTS: &[&str] = &[
    "EVAL",
    "EVAL_RO",
    "EVALSHA",
    "EVALSHA_RO",
    "FCALL",
    "FCALL_RO",
];

/// Whether `args` runs a script or a function.
pub(super) fn is_script(args: &[Vec<u8>]) -> bool {
    args.first().is_some_and(|name| {
        SCRIPTS
            .iter()
            .any(|s| s.as_bytes().eq_ignore_ascii_case(name))
    })
}

/// What a script refused on `binding` answers (`not-allowed`).
pub(super) fn scripts_refused(binding: &str) -> String {
    format!(
        "connection {binding}: scripts and functions are refused while the binding's Redis \
         user may run MIGRATE or CLUSTER MEET, which a script could use to reach addresses the \
         node does not allow; run `ACL SETUSER <user> -migrate -cluster|meet` on the server"
    )
}

/// Which probe an answer is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Probe {
    /// `MIGRATE 192.0.2.1 1 "" 0 1 KEYS <random key>`: with no such key
    /// the server answers `NOKEY` and dials nothing.
    Migrate,
    /// `CLUSTER MEET not-an-ip 0`: refused before any change (the port is
    /// out of range, the address not one).
    Meet,
}

/// Whether a probe's answer shows the command closed to the binding's
/// user. Fails closed: only the user's ACL refusing the command itself,
/// a command the server does not know (renamed, or not built), or for
/// `CLUSTER MEET` a server without cluster support, count as closed.
/// Anything else is open: `NOKEY`, a key permission's `NOPERM`,
/// `CLUSTERDOWN`, a redirect, a success.
pub(super) fn probe_closed(probe: Probe, answer: &Result<Vec<Node>, String>) -> bool {
    let Err(e) = answer else { return false };
    // The error's code, matched exactly, and the rest of its message in
    // the forms Redis and Valkey write.
    let (code, rest) = e.split_once(' ').unwrap_or((e.as_str(), ""));
    if code == "ERR" && rest.starts_with("unknown command '") {
        return true;
    }
    // `NOPERM User <name> has no permissions to run the '<cmd>' command`:
    // the ACL refusing the command itself, not a key or a channel.
    let refused = |cmd: &str| {
        code == "NOPERM"
            && rest.starts_with("User ")
            && rest.ends_with(&format!(" has no permissions to run the '{cmd}' command"))
    };
    match probe {
        Probe::Migrate => refused("migrate"),
        Probe::Meet => {
            refused("cluster|meet")
                || refused("cluster")
                || (code == "ERR" && rest == "This instance has cluster support disabled")
        }
    }
}

/// Wraps `tcp` in TLS unless the connection is plain (`rediss://`: a
/// handshake verified against `name`, from the first byte).
pub(super) async fn secure<S: Io + 'static>(
    tcp: S,
    tls: Option<&(
        Arc<rustls::ClientConfig>,
        rustls::pki_types::ServerName<'static>,
    )>,
) -> Result<Box<dyn Io>, ConnectFailure> {
    let Some((config, name)) = tls else {
        return Ok(Box::new(tcp));
    };
    let stream = tokio_rustls::TlsConnector::from(Arc::clone(config))
        .connect(name.clone(), tcp)
        .await
        .map_err(|_| ConnectFailure::Tls)?;
    Ok(Box::new(stream))
}

/// One command, encoded as RESP: an array of bulk strings.
pub(super) fn encode(out: &mut Vec<u8>, args: &[Vec<u8>]) {
    out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for a in args {
        out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        out.extend_from_slice(a);
        out.extend_from_slice(b"\r\n");
    }
}

/// What a request weighs on the wire: refused over the request cap.
pub(super) fn wire_len(args: &[Vec<u8>]) -> usize {
    // `*n\r\n` and per argument `$len\r\n...\r\n`: at most 24 bytes of
    // framing each.
    args.iter()
        .fold(24usize, |n, a| n.saturating_add(a.len()).saturating_add(24))
}

/// What the host's copy of a request weighs, counted as the runtime's
/// host-call limit counts a lift: a slot per command and per argument,
/// plus each argument's bytes.
pub(super) fn lifted_len(commands: &[Vec<Vec<u8>>]) -> usize {
    commands.iter().fold(
        commands
            .len()
            .saturating_mul(std::mem::size_of::<Vec<Vec<u8>>>()),
        |total, args| {
            args.iter().fold(
                total.saturating_add(args.len().saturating_mul(std::mem::size_of::<Vec<u8>>())),
                |total, a| total.saturating_add(a.len()),
            )
        },
    )
}

/// The longest a command's name, or another word the node reads, may be.
const MAX_WORD: usize = 64;

/// Whether `b` is a word of a command: its name, a sub-command's or an
/// option's, as Redis, Valkey and their modules spell them (`GET`,
/// `RESTORE-ASKING`, `JSON.GET`, `FT._LIST`). Every word the checks read
/// has only these characters. Data (keys, values, a group's name) is never
/// checked.
fn is_word(b: &[u8]) -> bool {
    (1..=MAX_WORD).contains(&b.len())
        && b.iter()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'.' | b'|' | b'-'))
}

/// Why `what` (a command's name, its sub-command or an option) is refused
/// when it is not [`is_word`].
fn not_a_word(what: &str) -> String {
    format!("{what} is 1 to {MAX_WORD} characters of A-Z, a-z, 0-9, `_`, `.`, `|` and `-`")
}

/// Where the keys of an `XREAD` or an `XREADGROUP` start, past `STREAMS`
/// (the end when it has none, which the server refuses), or why the
/// command is refused. The options are read one by one with their values,
/// as the server reads them: a group or a consumer may have any name, and
/// after `STREAMS` every argument is a key or an id.
fn streams_at(args: &[Vec<u8>]) -> Result<usize, String> {
    let mut i = 1;
    while let Some(option) = args.get(i) {
        if !is_word(option) {
            return Err(not_a_word("an option of XREAD or XREADGROUP"));
        }
        i += match option.to_ascii_uppercase().as_slice() {
            b"STREAMS" => return Ok(i + 1),
            b"BLOCK" => {
                return Err(
                    "XREAD or XREADGROUP with BLOCK is refused on a pooled connection".into(),
                );
            }
            b"NOACK" => 1,
            b"COUNT" | b"CLAIM" => 2,
            b"GROUP" => 3,
            // Whether it takes a value is not known: nothing past it can
            // be read.
            other => {
                return Err(format!(
                    "the option {} of XREAD or XREADGROUP is not one the node knows",
                    String::from_utf8_lossy(other)
                ));
            }
        };
    }
    Ok(args.len())
}

/// The channels sentinels announce themselves and their primary on: they
/// are the sentinels' alone.
const SENTINEL_CHANNELS: &[u8] = b"__sentinel__:";

/// Why a command is refused before anything is sent (ADR 0032, section
/// 4), or `None`: a command that would block a pooled connection, change
/// it for the next caller, or administer the server; or one whose name, or
/// another word read here, is not [`is_word`].
pub(super) fn refused(args: &[Vec<u8>]) -> Option<String> {
    let Some(name) = args.first() else {
        return Some("an empty command is refused".into());
    };
    if !is_word(name) {
        return Some(not_a_word("a command's name"));
    }
    let upper = |b: &[u8]| b.to_ascii_uppercase();
    let name = upper(name);
    let named = String::from_utf8_lossy(&name).into_owned();
    const ALWAYS: &[&str] = &[
        // Blocking.
        "BLPOP",
        "BRPOP",
        "BLMOVE",
        "BLMPOP",
        "BRPOPLPUSH",
        "BZPOPMIN",
        "BZPOPMAX",
        "BZMPOP",
        "WAIT",
        "WAITAOF",
        // The subscribe family.
        "SUBSCRIBE",
        "PSUBSCRIBE",
        "SSUBSCRIBE",
        "UNSUBSCRIBE",
        "PUNSUBSCRIBE",
        "SUNSUBSCRIBE",
        // Transactions: `atomic` is how a block is sent.
        "MULTI",
        "EXEC",
        "DISCARD",
        "WATCH",
        "UNWATCH",
        // The connection's own state.
        "SELECT",
        "AUTH",
        "HELLO",
        "CLIENT",
        "MONITOR",
        "RESET",
        "QUIT",
        "READONLY",
        "READWRITE",
        "ASKING",
        // Replication: the connection becomes a replication stream.
        "SYNC",
        "PSYNC",
        "REPLCONF",
        // Administration.
        "CONFIG",
        "DEBUG",
        "SHUTDOWN",
        "REPLICAOF",
        "SLAVEOF",
        "FAILOVER",
        "FLUSHALL",
        "FLUSHDB",
        // It exchanges two databases for every client of the server.
        "SWAPDB",
        "SAVE",
        "BGSAVE",
        "BGREWRITEAOF",
        "ACL",
        "MODULE",
        "CLUSTER",
        // The server opens a connection to an address the guest names
        // (ADR 0032, section 9): `MIGRATE` sends a key's value to any host
        // and port, a sentinel's `SENTINEL MONITOR` (or `SET`) watches
        // one. `REPLICAOF`, `SLAVEOF`, `FAILOVER` and `CLUSTER MEET` are
        // above. A script (`EVAL`, `FCALL`) can still call `MIGRATE`: the
        // binding's Redis user should not have it (`-migrate`).
        "MIGRATE",
        "SENTINEL",
    ];
    if ALWAYS.iter().any(|c| c.as_bytes() == name.as_slice()) {
        return Some(format!("{named} is refused on a pooled connection"));
    }
    let second = args.get(1).map(|a| upper(a));
    if matches!(name.as_slice(), b"SCRIPT" | b"FUNCTION") {
        if second.as_deref().is_some_and(|s| !is_word(s)) {
            return Some(not_a_word(&format!("a sub-command of {named}")));
        }
        if second.as_deref() == Some(b"KILL".as_slice()) {
            return Some(format!("{named} KILL is refused on a pooled connection"));
        }
    }
    // It turns the connection's next script into a debugging session.
    if name == b"SCRIPT" && second.as_deref() == Some(b"DEBUG".as_slice()) {
        return Some("SCRIPT DEBUG is refused on a pooled connection".into());
    }
    // `XREAD` and `XREADGROUP` block with `BLOCK` among their options.
    if matches!(name.as_slice(), b"XREAD" | b"XREADGROUP") {
        return streams_at(args).err();
    }
    // On every binding, whatever its mode: sentinels may watch any server.
    if matches!(name.as_slice(), b"PUBLISH" | b"SPUBLISH")
        && args
            .get(1)
            .is_some_and(|c| c.starts_with(SENTINEL_CHANNELS))
    {
        return Some(format!(
            "{named} to a channel starting with `__sentinel__:` is refused: only sentinels \
             publish there"
        ));
    }
    None
}

impl Conn {
    /// Authenticates on `io` (when the URL has a password) and selects
    /// the database (when it is not 0). The server's answers are never
    /// kept: a refusal is `auth` or `failed`, nothing more.
    pub(super) async fn start(io: Box<dyn Io>, s: &Startup<'_>) -> Result<Self, ConnectFailure> {
        let mut conn = Self {
            io,
            buf: BytesMut::with_capacity(8192),
            idle_since: tokio::time::Instant::now(),
            socket: None,
            at: Some(s.at.clone()),
            cluster: s.cluster.clone(),
            unknown: Vec::new(),
            spoiled: false,
            sentinel: s.sentinel.clone(),
            role_checked: tokio::time::Instant::now(),
            on_replica: false,
            scripts_open: true,
            server_texts: Vec::new(),
        };
        // A startup answer is small: anything bigger is not Redis.
        let budget = || Budget::control(16, 4096);
        if !s.password.is_empty() {
            let mut out = Vec::new();
            let mut args = vec![b"AUTH".to_vec()];
            if !s.user.is_empty() {
                args.push(s.user.as_bytes().to_vec());
            }
            args.push(s.password.as_bytes().to_vec());
            encode(&mut out, &args);
            conn.send(&out).await.map_err(|_| ConnectFailure::Failed)?;
            match conn.read_reply(&mut budget()).await {
                Ok(Ok(nodes)) if matches!(nodes.as_slice(), [Node::Status(s)] if s == "OK") => {}
                // A sentinel without a password: asked without one. The
                // answer itself is never kept.
                Ok(Err(e)) if s.sentinel_auth && sentinel::no_password(&e) => {}
                Ok(_) => return Err(ConnectFailure::Auth),
                Err(_) => return Err(ConnectFailure::Failed),
            }
        }
        if s.db != "0" {
            let mut out = Vec::new();
            encode(&mut out, &[b"SELECT".to_vec(), s.db.as_bytes().to_vec()]);
            conn.send(&out).await.map_err(|_| ConnectFailure::Failed)?;
            match conn.read_reply(&mut budget()).await {
                Ok(Ok(nodes)) if matches!(nodes.as_slice(), [Node::Status(s)] if s == "OK") => {}
                // A server that wants a password before anything.
                Ok(Err(e)) if e.starts_with("NOAUTH") => return Err(ConnectFailure::Auth),
                _ => return Err(ConnectFailure::Failed),
            }
        } else if s.password.is_empty() {
            // Nothing sent yet: a `PING` says it is Redis, and that it
            // does not want a password.
            let mut out = Vec::new();
            encode(&mut out, &[b"PING".to_vec()]);
            conn.send(&out).await.map_err(|_| ConnectFailure::Failed)?;
            match conn.read_reply(&mut budget()).await {
                Ok(Ok(nodes)) if matches!(nodes.as_slice(), [Node::Status(s)] if s == "PONG") => {}
                Ok(Err(e)) if e.starts_with("NOAUTH") => return Err(ConnectFailure::Auth),
                _ => return Err(ConnectFailure::Failed),
            }
        }
        if !conn.buf.is_empty() {
            return Err(ConnectFailure::Failed);
        }
        // Sentinel mode: the server the sentinels named must be the
        // primary now; a replica (a failover since) is not this binding's,
        // and the sentinels are asked again.
        if conn.sentinel.is_some() {
            match conn.confirm_primary().await {
                Ok(true) => {}
                Ok(false) => return Err(ConnectFailure::Failed),
                Err(_) => return Err(ConnectFailure::Failed),
            }
        }
        // Cluster mode: the map from this node's answer, before any call,
        // at most once a second for the binding once it has one. A server
        // that is not a cluster node is not this binding's.
        if conn
            .cluster
            .as_ref()
            .is_some_and(|m| !m.loaded() || m.may_refresh())
        {
            match conn.topology().await {
                Ok(true) => {}
                _ => return Err(ConnectFailure::Failed),
            }
        }
        // Whether a script could make this server connect out (#604): a
        // server a call may run on (never a sentinel, which is sent no
        // script) is probed once, after the checks above.
        if !s.sentinel_auth {
            conn.scripts_open = conn
                .probe_scripts()
                .await
                .map_err(|_| ConnectFailure::Failed)?;
            if !conn.buf.is_empty() {
                return Err(ConnectFailure::Failed);
            }
            // Cluster mode: what a pipeline over several nodes checks
            // before it sends any part.
            if let (Some(map), Some(at)) = (&conn.cluster, &conn.at) {
                map.set_scripts(at, conn.scripts_open);
            }
        }
        Ok(conn)
    }

    /// Sends the two probes in one write and reads their answers: whether
    /// either command is open to the binding's user (scripts are then
    /// refused on this connection). Read as plain errors: a redirect or
    /// `READONLY` in them teaches the map or the primary nothing.
    async fn probe_scripts(&mut self) -> Result<bool, ReadError> {
        use std::fmt::Write as _;
        let mut bytes = [0u8; 16];
        ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut bytes)
            .map_err(|_| ReadError::Protocol)?;
        let mut key = String::from("wasmkeep:probe:");
        for b in bytes {
            let _ = write!(key, "{b:02x}");
        }
        let mut out = Vec::new();
        encode(
            &mut out,
            &[
                b"MIGRATE".to_vec(),
                b"192.0.2.1".to_vec(),
                b"1".to_vec(),
                Vec::new(),
                b"0".to_vec(),
                b"1".to_vec(),
                b"KEYS".to_vec(),
                key.into_bytes(),
            ],
        );
        encode(
            &mut out,
            &[
                b"CLUSTER".to_vec(),
                b"MEET".to_vec(),
                b"not-an-ip".to_vec(),
                b"0".to_vec(),
            ],
        );
        self.send(&out).await?;
        let (cluster, sentinel) = (self.cluster.take(), self.sentinel.take());
        let migrate = self.read_reply(&mut Budget::control(16, 4096)).await;
        let meet = match &migrate {
            Ok(_) => Some(self.read_reply(&mut Budget::control(16, 4096)).await),
            Err(_) => None,
        };
        (self.cluster, self.sentinel) = (cluster, sentinel);
        let migrate = migrate?;
        let meet = meet.unwrap_or(Err(ReadError::Protocol))?;
        Ok(!(probe_closed(Probe::Migrate, &migrate) && probe_closed(Probe::Meet, &meet)))
    }

    /// Why `commands` are refused on this connection, if they are: a
    /// script or a function while the probes found `MIGRATE` or `CLUSTER
    /// MEET` open to the binding's user. Nothing is sent.
    pub(super) fn refuses_scripts(
        &self,
        binding: &str,
        commands: &[Vec<Vec<u8>>],
    ) -> Option<String> {
        (self.scripts_open && commands.iter().any(|c| is_script(c)))
            .then(|| scripts_refused(binding))
    }

    /// Asks the node for the cluster's shards (`CLUSTER SHARDS`, else
    /// `CLUSTER SLOTS` on a server before 7) under a budget of its own,
    /// and replaces the map with the answer: whether it was one. The
    /// answer's addresses go to the map only, never to a log or a reply.
    async fn topology(&mut self) -> Result<bool, ReadError> {
        let Some(map) = self.cluster.clone() else {
            return Ok(false);
        };
        let Some(here) = self.at.clone() else {
            return Ok(false);
        };
        let budget = || Budget::control(cluster::TOPOLOGY_BUDGET.0, cluster::TOPOLOGY_BUDGET.1);
        let mut out = Vec::new();
        encode(&mut out, &[b"CLUSTER".to_vec(), b"SHARDS".to_vec()]);
        self.send(&out).await?;
        let shards = match self.read_reply(&mut budget()).await? {
            Ok(nodes) => cluster::shards(&nodes, map.tls(), &here),
            Err(e) if e.to_ascii_lowercase().contains("unknown subcommand") => {
                let mut out = Vec::new();
                encode(&mut out, &[b"CLUSTER".to_vec(), b"SLOTS".to_vec()]);
                self.send(&out).await?;
                match self.read_reply(&mut budget()).await? {
                    Ok(nodes) => cluster::slots(&nodes, &here),
                    Err(_) => None,
                }
            }
            Err(_) => None,
        };
        match shards {
            Some(shards) => {
                map.apply(shards);
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// Sentinel mode: whether the connection's role is to be confirmed
    /// before its next call (it was last more than
    /// [`sentinel::ROLE_RECHECK`] ago).
    pub(super) fn role_due(&self) -> bool {
        self.sentinel.is_some() && self.role_checked.elapsed() >= sentinel::ROLE_RECHECK
    }

    /// Sentinel mode: the server was found not to be the primary.
    pub(super) fn on_replica(&self) -> bool {
        self.on_replica
    }

    /// Asks the server its role (`ROLE`) under a small budget of its own:
    /// whether it is a primary. One that is not is marked so, and the
    /// binding's primary is asked of the sentinels again. The answer
    /// (which lists the replicas' addresses) is never kept.
    pub(super) async fn confirm_primary(&mut self) -> Result<bool, ReadError> {
        let mut out = Vec::new();
        encode(&mut out, &[b"ROLE".to_vec()]);
        self.send(&out).await?;
        let mut budget = Budget::control(sentinel::ROLE_BUDGET.0, sentinel::ROLE_BUDGET.1);
        let primary = match self.read_reply(&mut budget).await? {
            Ok(nodes) => sentinel::is_primary_role(&nodes),
            Err(_) => false,
        };
        if primary {
            self.role_checked = tokio::time::Instant::now();
        } else {
            self.not_primary();
        }
        Ok(primary)
    }

    /// The server is not the binding's primary (any more): this
    /// connection is not handed out again, and the binding asks the
    /// sentinels.
    fn not_primary(&mut self) {
        self.on_replica = true;
        self.spoiled = true;
        if let Some(p) = &self.sentinel {
            p.suspect();
        }
    }

    /// Asks a sentinel for the address of the primary it knows as
    /// `master`, under a small budget: the reply's nodes, or the
    /// sentinel's error. Never logged.
    pub(super) async fn ask_sentinel(
        &mut self,
        master: &str,
    ) -> Result<Result<Vec<Node>, String>, ReadError> {
        let mut out = Vec::new();
        encode(
            &mut out,
            &[
                b"SENTINEL".to_vec(),
                b"get-master-addr-by-name".to_vec(),
                master.as_bytes().to_vec(),
            ],
        );
        self.send(&out).await?;
        let mut budget = Budget::control(sentinel::ANSWER_BUDGET.0, sentinel::ANSWER_BUDGET.1);
        self.read_reply(&mut budget).await
    }

    /// A server error as the whole reply: a redirect's address is taken
    /// out of it (ADR 0032, section 9). In cluster mode the map learns the
    /// redirect and the text keeps its kind and slot for the router;
    /// otherwise it is [`cluster::NOT_FOLLOWED`]. In sentinel mode a
    /// `READONLY` error says the server is a replica now: the connection
    /// is closed after the call and the primary asked for again.
    fn server_error(&mut self, e: String) -> String {
        if self.sentinel.is_some() && code(&e) == Some("READONLY") {
            self.not_primary();
        }
        let Some(r) = cluster::redirect(&e, self.at.as_ref()) else {
            // One that does not read as a redirect may still name a node.
            return if cluster::is_redirect_code(&e) {
                cluster::NOT_FOLLOWED.into()
            } else {
                e
            };
        };
        let Some(map) = &self.cluster else {
            return cluster::NOT_FOLLOWED.into();
        };
        let text = format!("{r:?}");
        if !map.learn(&r) && r.at.is_some() && self.unknown.len() < MAX_COMMANDS {
            self.unknown.push(r);
        }
        text
    }

    /// A server's error text as it is handed on (#808): its checked first
    /// word and the node's text ([`RedisError::redis`]); the text itself
    /// kept for the node's log. Called on what the server wrote only,
    /// after the node's own checks read it.
    fn cut(&mut self, text: String) -> String {
        let e = RedisError::redis(text);
        let guest = (*e).clone();
        self.server_texts.push(e);
        guest
    }

    /// [`Self::cut`], unless `text` is the node's own, which
    /// [`Self::server_error`] made of a redirect: [`cluster::NOT_FOLLOWED`]
    /// or a redirect cut to its kind and slot, which the cluster router
    /// reads. A server's own text never reads as either but by being it
    /// word for word, which says nothing.
    fn cut_unless_node(&mut self, text: String) -> String {
        if text == cluster::NOT_FOLLOWED || cluster::is_cut_redirect(&text) {
            text
        } else {
            self.cut(text)
        }
    }

    /// The server's texts of the errors handed on since last asked.
    pub(super) fn take_server_texts(&mut self) -> Vec<RedisError> {
        std::mem::take(&mut self.server_texts)
    }

    /// After a call's answers were read: a redirect named a node the map
    /// does not know, so the map is asked for again (at most once a second
    /// for the binding), and the redirects that name a node it now knows
    /// are learned. Bounded by a short wait of its own; a failure leaves
    /// the answers read and the connection closed after the call.
    async fn settle(&mut self) {
        if self.unknown.is_empty() {
            return;
        }
        let unknown = std::mem::take(&mut self.unknown);
        let Some(map) = self.cluster.clone() else {
            return;
        };
        if !map.may_refresh() {
            return;
        }
        let asked = tokio::time::timeout(std::time::Duration::from_millis(500), self.topology());
        match asked.await {
            Ok(Ok(_)) => {
                for r in &unknown {
                    map.learn(r);
                }
            }
            _ => self.spoiled = true,
        }
    }

    async fn send(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.io.write_all(bytes).await?;
        self.io.flush().await
    }

    /// Whether the connection can be handed out again: nothing unread is
    /// waiting and the server has not closed it.
    pub(super) fn is_clean(&mut self) -> bool {
        if !self.buf.is_empty() || self.spoiled {
            return false;
        }
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        let mut byte = [0u8; 1];
        let mut read = tokio::io::ReadBuf::new(&mut byte);
        matches!(
            std::pin::Pin::new(&mut self.io).poll_read(&mut cx, &mut read),
            std::task::Poll::Pending
        )
    }

    /// Reads from the socket until `want` bytes are buffered.
    async fn fill(&mut self, want: usize) -> Result<(), ReadError> {
        while self.buf.len() < want {
            let missing = want - self.buf.len();
            self.buf.reserve(missing.min(64 << 10));
            let read = (&mut self.io)
                .take(missing as u64)
                .read_buf(&mut self.buf)
                .await?;
            if read == 0 {
                return Err(ReadError::Broken);
            }
        }
        Ok(())
    }

    /// One line, without its `\r\n`: at most `limit` bytes (never more
    /// than [`MAX_LINE`]: a control reply's budget sets a smaller one),
    /// read a few kilobytes at a time and never past `limit` and its line
    /// end, so no more is buffered before its own checks.
    async fn line(&mut self, limit: usize) -> Result<Vec<u8>, ReadError> {
        let mut scanned = 0;
        loop {
            if let Some(i) = self.buf[scanned..].windows(2).position(|w| w == b"\r\n") {
                let end = scanned + i;
                let line = self.buf[..end].to_vec();
                self.buf.advance(end + 2);
                return Ok(line);
            }
            scanned = self.buf.len().saturating_sub(1);
            // No line end within `limit + 1` bytes: the line is longer
            // than `limit` (its last byte may be the `\r`).
            if self.buf.len() > limit.saturating_add(1) {
                return Err(ReadError::TooLarge);
            }
            let want = (self.buf.len() + 4096).min(limit.saturating_add(2));
            let before = self.buf.len();
            self.buf.reserve(4096);
            let read = (&mut self.io)
                .take((want - before) as u64)
                .read_buf(&mut self.buf)
                .await?;
            if read == 0 {
                return Err(ReadError::Broken);
            }
        }
    }

    /// Reads one whole reply under `budget`: its nodes, or the server's
    /// error when the whole reply is one. Iterative: a stack of the
    /// children each open array still waits for.
    pub(super) async fn read_reply(
        &mut self,
        budget: &mut Budget,
    ) -> Result<Result<Vec<Node>, String>, ReadError> {
        let mut nodes = Vec::new();
        let mut open: Vec<u64> = Vec::new();
        loop {
            let line = self.line(budget.line_limit()).await?;
            let Some((&tag, rest)) = line.split_first() else {
                return Err(ReadError::Protocol);
            };
            // A control reply's framing: the tag and the line's end.
            budget.framing(3)?;
            if matches!(tag, b':' | b'$' | b'*') {
                // No number is longer: a header of a thousand digits is
                // not Redis.
                if rest.len() > MAX_NUMBER {
                    return Err(ReadError::Protocol);
                }
                budget.framing(rest.len())?;
            }
            // Charged as kept: a byte that is not UTF-8 becomes three.
            let text = |budget: &mut Budget| -> Result<String, ReadError> {
                let t = String::from_utf8_lossy(rest).into_owned();
                budget.bytes(t.len())?;
                Ok(t)
            };
            let number = || -> Result<i64, ReadError> {
                std::str::from_utf8(rest)
                    .ok()
                    .and_then(|s| s.parse::<i64>().ok())
                    .ok_or(ReadError::Protocol)
            };
            let node = match tag {
                b'+' => Node::Status(text(budget)?),
                b'-' => {
                    let e = text(budget)?;
                    if open.is_empty() {
                        // A whole reply too: one node of the answer.
                        budget.node()?;
                        let e = self.server_error(e);
                        // A guest's answer gets the node's text (#808); a
                        // control reply's is read by the node, which cuts
                        // what it hands on ([`Self::atomic`]).
                        if budget.framed {
                            return Ok(Err(e));
                        }
                        let read = e.len();
                        let e = self.cut_unless_node(e);
                        // Charged as kept: the node's text can be longer.
                        budget.bytes(e.len().saturating_sub(read))?;
                        return Ok(Err(e));
                    }
                    // Sentinel mode: an `EXEC` result's `READONLY` says the
                    // server is a replica now, as a whole reply's does.
                    if self.sentinel.is_some() && code(&e) == Some("READONLY") {
                        self.not_primary();
                    }
                    // Nested (a script's table): never followed.
                    if cluster::is_redirect_code(&e) {
                        Node::Error(cluster::NOT_FOLLOWED.into())
                    } else if budget.framed {
                        Node::Error(e)
                    } else {
                        let raw = e.len();
                        let e = self.cut(e);
                        // Charged as kept: the node's text can be longer.
                        budget.bytes(e.len().saturating_sub(raw))?;
                        Node::Error(e)
                    }
                }
                b':' => Node::Integer(number()?),
                b'$' => match number()? {
                    -1 => Node::Nil,
                    n if n < 0 => return Err(ReadError::Protocol),
                    n => {
                        let len = usize::try_from(n).map_err(|_| ReadError::TooLarge)?;
                        // Checked before a byte of the body is read.
                        budget.bytes(len)?;
                        budget.framing(2)?;
                        self.fill(len + 2).await?;
                        if &self.buf[len..len + 2] != b"\r\n" {
                            return Err(ReadError::Protocol);
                        }
                        let body = self.buf[..len].to_vec();
                        self.buf.advance(len + 2);
                        Node::Bulk(body)
                    }
                },
                b'*' => match number()? {
                    -1 => Node::Nil,
                    n if n < 0 => return Err(ReadError::Protocol),
                    n => {
                        let n = u64::try_from(n).map_err(|_| ReadError::Protocol)?;
                        // Each child is a node of its own: an array that
                        // cannot fit is refused before any is read.
                        if n > budget.nodes_left {
                            return Err(ReadError::TooLarge);
                        }
                        let count = u32::try_from(n).map_err(|_| ReadError::TooLarge)?;
                        budget.node()?;
                        nodes.push(Node::Array(count));
                        if n > 0 {
                            if open.len() >= MAX_DEPTH {
                                return Err(ReadError::TooLarge);
                            }
                            open.push(n);
                            continue;
                        }
                        // An empty array is a whole node.
                        if Self::close(&mut open) {
                            return Ok(Ok(nodes));
                        }
                        continue;
                    }
                },
                // RESP3 is never asked for (`HELLO` is refused).
                _ => return Err(ReadError::Protocol),
            };
            budget.node()?;
            nodes.push(node);
            if Self::close(&mut open) {
                return Ok(Ok(nodes));
            }
        }
    }

    /// One node was read: counts it against its array, closing every
    /// array it completes. Whether the reply is whole.
    fn close(open: &mut Vec<u64>) -> bool {
        while let Some(left) = open.last_mut() {
            *left -= 1;
            if *left > 0 {
                return false;
            }
            open.pop();
        }
        true
    }

    /// One command; `sent` once a byte may have left.
    pub(super) async fn command(
        &mut self,
        args: &[Vec<u8>],
        budget: &mut Budget,
        sent: &mut bool,
    ) -> Result<Answer, ReadError> {
        let mut out = Vec::new();
        encode(&mut out, args);
        *sent = true;
        self.send(&out).await?;
        let answer = self.read_reply(budget).await?.map(|nodes| Reply { nodes });
        self.settle().await;
        Ok(answer)
    }

    /// Commands in one write, one reply each, in order.
    pub(super) async fn pipeline(
        &mut self,
        commands: &[Vec<Vec<u8>>],
        budget: &mut Budget,
        sent: &mut bool,
    ) -> Result<Vec<Answer>, ReadError> {
        let mut out = Vec::new();
        for args in commands {
            encode(&mut out, args);
        }
        *sent = true;
        self.send(&out).await?;
        let mut answers = Vec::with_capacity(commands.len());
        for _ in commands {
            answers.push(self.read_reply(budget).await?.map(|nodes| Reply { nodes }));
        }
        self.settle().await;
        Ok(answers)
    }

    /// `MULTI`, read alone; then the commands and `EXEC` in one write; the
    /// queueing answers; then `EXEC`'s, split into one result per command.
    /// `phase` says what may have left when a read or a write fails.
    ///
    /// A first command `ASKING` (the cluster router's, after an `ASK`; a
    /// guest's is refused before anything is sent) goes alone before
    /// `MULTI`, so the block's commands are taken by the node the slot
    /// moves to.
    pub(super) async fn atomic(
        &mut self,
        commands: &[Vec<Vec<u8>>],
        budget: &mut Budget,
        phase: &mut Phase,
    ) -> Result<Result<Vec<Answer>, Refusal>, ReadError> {
        let answer = self.atomic_once(commands, budget, phase).await;
        if answer.is_ok() {
            self.settle().await;
        }
        answer
    }

    async fn atomic_once(
        &mut self,
        commands: &[Vec<Vec<u8>>],
        budget: &mut Budget,
        phase: &mut Phase,
    ) -> Result<Result<Vec<Answer>, Refusal>, ReadError> {
        // The answers before `EXEC`'s are the node's, not the guest's:
        // each a budget of its own, small and fixed.
        let control = || Budget::control(4, 64 << 10);
        let asking = commands
            .first()
            .is_some_and(|c| c.len() == 1 && c[0].eq_ignore_ascii_case(b"ASKING"));
        let commands = if asking { &commands[1..] } else { commands };
        *phase = Phase::Multi;
        if asking {
            let mut out = Vec::new();
            encode(&mut out, &[b"ASKING".to_vec()]);
            self.send(&out).await?;
            match self.read_reply(&mut control()).await? {
                Ok(nodes) if matches!(nodes.as_slice(), [Node::Status(s)] if s == "OK") => {}
                Ok(_) => return Err(ReadError::Protocol),
                Err(e) => return Ok(Err(Refusal::Refused(self.cut_unless_node(e)))),
            }
        }
        let mut out = Vec::new();
        encode(&mut out, &[b"MULTI".to_vec()]);
        self.send(&out).await?;
        match self.read_reply(&mut control()).await? {
            Ok(nodes) if matches!(nodes.as_slice(), [Node::Status(s)] if s == "OK") => {}
            Ok(_) => return Err(ReadError::Protocol),
            Err(e) => {
                let transient = TRANSIENT.iter().any(|t| code(&e) == Some(*t));
                let e = self.cut_unless_node(e);
                return Ok(Err(if transient {
                    Refusal::Transient(e)
                } else {
                    Refusal::Refused(e)
                }));
            }
        }
        let mut out = Vec::new();
        for args in commands {
            encode(&mut out, args);
        }
        encode(&mut out, &[b"EXEC".to_vec()]);
        *phase = Phase::Exec;
        self.send(&out).await?;
        let mut queued_error = None;
        for (i, _) in commands.iter().enumerate() {
            match self.read_reply(&mut control()).await? {
                Ok(nodes) if matches!(nodes.as_slice(), [Node::Status(s)] if s == "QUEUED") => {}
                Ok(_) => return Err(ReadError::Protocol),
                Err(e) => {
                    queued_error.get_or_insert((i, e));
                }
            }
        }
        let before_exec = self.server_texts.len();
        let exec = self.read_reply(budget).await?;
        let nodes = match exec {
            Err(e) => {
                // A command refused while queueing is the block's answer:
                // `EXEC`'s own error (`EXECABORT`) is handed on nowhere,
                // so not logged either.
                if queued_error.is_some() {
                    self.server_texts.truncate(before_exec);
                }
                return Ok(Err(match queued_error {
                    // A redirect while queueing (cluster mode): the block
                    // ran nowhere; its text alone, for the router.
                    Some((_, q)) if cluster::is_cut_redirect(&q) => Refusal::Refused(q),
                    Some((_, q)) if code(&q).is_some_and(|c| TRANSIENT_QUEUED.contains(&c)) => {
                        Refusal::Transient(self.cut_unless_node(q))
                    }
                    // Sentinel mode: queued on a server that became a
                    // replica; the block ran nowhere, and the next call
                    // goes to the primary the sentinels name.
                    Some((_, q)) if self.sentinel.is_some() && code(&q) == Some("READONLY") => {
                        Refusal::Transient(self.cut_unless_node(q))
                    }
                    Some((i, q)) => {
                        let q = self.cut_unless_node(q);
                        Refusal::Refused(format!("command {i} was refused while queueing: {q}"))
                    }
                    // `EXEC`'s own error, a guest's answer: already cut.
                    None => Refusal::Refused(e),
                }));
            }
            Ok(nodes) => nodes,
        };
        match nodes.first() {
            Some(Node::Array(n)) if *n as usize == commands.len() => {}
            Some(Node::Nil) => {
                return Ok(Err(Refusal::Refused("the block was discarded".into())));
            }
            _ => return Err(ReadError::Protocol),
        }
        Ok(Ok(split(&nodes[1..])))
    }
}

/// The children of an array, already flattened, as one result each: an
/// error child is that command's error.
pub(super) fn split(mut nodes: &[Node]) -> Vec<Answer> {
    let mut out = Vec::new();
    while !nodes.is_empty() {
        let len = subtree_len(nodes);
        let (one, rest) = nodes.split_at(len);
        out.push(match one {
            [Node::Error(e)] => Err(e.clone()),
            _ => Ok(Reply {
                nodes: one.to_vec(),
            }),
        });
        nodes = rest;
    }
    out
}

/// How many nodes the subtree at the head of `nodes` spans.
fn subtree_len(nodes: &[Node]) -> usize {
    let mut i = 0;
    let mut wanted: u64 = 1;
    while wanted > 0 && i < nodes.len() {
        wanted -= 1;
        match nodes[i] {
            Node::Array(n) => wanted += u64::from(n),
            Node::Map(n) => wanted += 2 * u64::from(n),
            _ => {}
        }
        i += 1;
    }
    i
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)]

    use super::*;

    fn args(words: &[&str]) -> Vec<Vec<u8>> {
        words.iter().map(|w| w.as_bytes().to_vec()).collect()
    }

    /// #604: the probes fail closed. Only the user's ACL refusing the
    /// command, an unknown command, or a server without cluster support
    /// (for `CLUSTER MEET`) count as closed; every other answer (Valkey
    /// 8.1's, as read off a server) is open.
    #[test]
    fn a_probe_is_closed_only_by_the_acl_or_an_unknown_command() {
        let err = |e: &str| Err::<Vec<Node>, String>(e.into());
        for (probe, closed) in [
            (
                Probe::Migrate,
                "NOPERM User narrow has no permissions to run the 'migrate' command",
            ),
            (
                Probe::Migrate,
                "ERR unknown command 'MIGRATE', with args beginning with: ",
            ),
            (
                Probe::Meet,
                "NOPERM User narrow has no permissions to run the 'cluster|meet' command",
            ),
            (
                Probe::Meet,
                "NOPERM User u has no permissions to run the 'cluster' command",
            ),
            (
                Probe::Meet,
                "ERR This instance has cluster support disabled",
            ),
            (
                Probe::Meet,
                "ERR unknown command 'CLUSTER', with args beginning with: ",
            ),
        ] {
            assert!(probe_closed(probe, &err(closed)), "{probe:?} {closed}");
        }
        for (probe, open) in [
            (Probe::Migrate, "NOKEY"),
            (Probe::Migrate, "NOPERM No permissions to access a key"),
            (Probe::Migrate, "CLUSTERDOWN Hash slot not served"),
            (Probe::Migrate, "MOVED 3999 10.0.0.9:6379"),
            (
                Probe::Migrate,
                "IOERR error or timeout connecting to the client",
            ),
            (
                Probe::Migrate,
                "NOPERM User u has no permissions to run the 'cluster|meet' command",
            ),
            (Probe::Meet, "ERR Port number is out of range"),
            (
                Probe::Meet,
                "ERR Invalid node address specified: not-an-ip:0",
            ),
            (
                Probe::Meet,
                "NOPERM User u has no permissions to run the 'migrate' command",
            ),
            (Probe::Meet, "CLUSTERDOWN The cluster is down"),
            // Lookalikes: the code is matched exactly, and the message's
            // whole form.
            (
                Probe::Migrate,
                "ERR NOPERM User u has no permissions to run the 'migrate' command",
            ),
            (
                Probe::Migrate,
                "NOPERMX User u has no permissions to run the 'migrate' command",
            ),
            (
                Probe::Migrate,
                "noperm User u has no permissions to run the 'migrate' command",
            ),
            (
                Probe::Migrate,
                "NOPERM User u has no permissions to run the 'migrate' command, but ran it",
            ),
            (
                Probe::Migrate,
                "NOPERM this user has no permissions to access one of the keys used as \
                 arguments, so to run the 'migrate' command",
            ),
            (
                Probe::Migrate,
                "ERR something -ERR unknown command 'MIGRATE'",
            ),
            (Probe::Migrate, "ERRX unknown command 'MIGRATE'"),
            (Probe::Migrate, "LOADING ERR unknown command 'MIGRATE'"),
            (
                Probe::Meet,
                "ERR not: This instance has cluster support disabled",
            ),
            (
                Probe::Meet,
                "NOERR This instance has cluster support disabled",
            ),
        ] {
            assert!(!probe_closed(probe, &err(open)), "{probe:?} {open}");
        }
        assert!(!probe_closed(
            Probe::Migrate,
            &Ok(vec![Node::Status("OK".into())])
        ));
    }

    /// #604: while either probe is open, a script or a function is
    /// refused, in any case and inside a pipeline or a block; every other
    /// command is served. Closed, scripts are served.
    #[test]
    fn scripts_are_refused_while_a_probe_is_open() {
        let (client, _server) = tokio::io::duplex(64);
        let mut conn = Conn {
            io: Box::new(client),
            buf: BytesMut::new(),
            idle_since: tokio::time::Instant::now(),
            socket: None,
            at: None,
            cluster: None,
            unknown: Vec::new(),
            spoiled: false,
            sentinel: None,
            role_checked: tokio::time::Instant::now(),
            on_replica: false,
            scripts_open: true,
            server_texts: Vec::new(),
        };
        for script in [
            "EVAL",
            "eval_ro",
            "EvalSha",
            "EVALSHA_RO",
            "fcall",
            "FCALL_RO",
        ] {
            let why = conn
                .refuses_scripts("cache", &[args(&[script, "x", "0"])])
                .unwrap();
            assert!(why.contains("cache") && why.contains("-migrate -cluster|meet"));
            assert!(
                conn.refuses_scripts("cache", &[args(&["GET", "k"]), args(&[script, "x", "0"])])
                    .is_some()
            );
        }
        for served in [
            &["GET", "k"][..],
            &["SCRIPT", "LOAD", "return 1"],
            &["FUNCTION", "LOAD", "#!lua name=x"],
            &["SET", "EVAL", "v"],
        ] {
            assert_eq!(conn.refuses_scripts("cache", &[args(served)]), None);
        }
        conn.scripts_open = false;
        assert_eq!(
            conn.refuses_scripts("cache", &[args(&["EVAL", "return 1", "0"])]),
            None
        );
    }

    #[test]
    fn the_refused_commands_are_refused_in_any_case() {
        for refused_one in [
            &["blpop", "k", "0"][..],
            &["MULTI"],
            &["Select", "1"],
            &["client", "reply", "off"],
            &["psync", "?", "-1"],
            &["SYNC"],
            &["subscribe", "c"],
            &["script", "kill"],
            &["FUNCTION", "KILL"],
            &["script", "debug", "yes"],
            &["xread", "COUNT", "1", "block", "0", "STREAMS", "s", "$"],
            &["FLUSHALL"],
            &["swapdb", "0", "1"],
            &["hello", "3"],
            &["PUBLISH", "__sentinel__:hello", "x"],
            &["spublish", "__sentinel__:", "x"],
        ] {
            assert!(refused(&args(refused_one)).is_some(), "{refused_one:?}");
        }
        assert!(refused(&[]).is_some());
        // #604: commands that make the server open a connection to an
        // address the guest names (and send it a key's value) are refused
        // on every binding, whatever the mode: `MIGRATE` to a host the
        // node's `--allow-connection` never opened, in its one-key and
        // `KEYS` forms; a sentinel's `SENTINEL MONITOR` on a binding that
        // points at a sentinel.
        for dials_out in [
            &["MIGRATE", "169.254.169.254", "80", "k", "0", "1000"][..],
            &[
                "migrate", "10.0.0.9", "25", "", "0", "1000", "COPY", "KEYS", "a", "b",
            ],
            &["sentinel", "monitor", "m", "10.0.0.9", "6379", "1"],
            &["REPLICAOF", "10.0.0.9", "6379"],
            &["SLAVEOF", "10.0.0.9", "6379"],
            &["CLUSTER", "MEET", "10.0.0.9", "6379"],
            &["FAILOVER", "TO", "10.0.0.9", "6379"],
        ] {
            assert!(refused(&args(dials_out)).is_some(), "{dials_out:?}");
        }
        for allowed in [
            &["SET", "k", "v", "NX"][..],
            &["EVAL", "return 1", "0"],
            &["SCRIPT", "LOAD", "return 1"],
            &["XREAD", "COUNT", "1", "STREAMS", "block", "0"],
            &["GET", "multi"],
            &["PUBLISH", "news", "__sentinel__:hello"],
        ] {
            assert_eq!(refused(&args(allowed)), None, "{allowed:?}");
        }
    }

    /// A command's name, and each other word the checks read, has only the
    /// characters such a word can have; what is data is never checked.
    #[test]
    fn the_words_of_a_command_are_words() {
        let long = "X".repeat(MAX_WORD + 1);
        let odd = [
            "",
            " ",
            "PING ",
            " PING",
            "PI NG",
            "PING\n",
            "PI\0NG",
            "PING\u{7f}",
            "PING\u{e9}",
            "PING*",
            "\"PING\"",
            &long,
        ];
        for word in odd {
            for command in [
                &[word][..],
                &[word, "k"],
                &["SCRIPT", word],
                &["function", word, "x"],
                &["XREAD", word, "1", "STREAMS", "s", "0"],
                &["XREAD", "COUNT", "1", word, "s", "0"],
                &["XREADGROUP", "GROUP", "g", "c", word, "STREAMS", "s", ">"],
            ] {
                assert!(refused(&args(command)).is_some(), "{command:?}");
            }
            for data in [
                &["GET", word][..],
                &["SET", word, word],
                &["PUBLISH", word, word],
                &["EVAL", word, "1", word],
                &["SCRIPT", "LOAD", word],
                &["XREAD", "STREAMS", word, "0"],
                &["XREADGROUP", "GROUP", word, word, "STREAMS", word, ">"],
                &["JSON.SET", word, word, word],
            ] {
                assert_eq!(refused(&args(data)), None, "{data:?}");
            }
        }
        assert!(refused(&[b"PING\xff".to_vec()]).is_some());
        assert_eq!(refused(&[b"GET".to_vec(), vec![0xff, 0]]), None);
        // Names servers and modules have.
        for name in [
            "GET",
            "BITFIELD_RO",
            "RESTORE-ASKING",
            "JSON.GET",
            "FT.SEARCH",
            "FT._LIST",
            "_FT.CONFIG",
            "TS.MRANGE",
            "BF.ADD",
            "TDIGEST.BYREVRANK",
            "timeseries.CLUSTERSET",
            "redisgears_2.TFCALL",
            &"X".repeat(MAX_WORD),
        ] {
            assert_eq!(refused(&args(&[name, "k"])), None, "{name}");
        }
    }

    /// The options of `XREAD` and `XREADGROUP` are read with their values:
    /// a group or a consumer has any name, and an option the node does not
    /// know is refused.
    #[test]
    fn stream_reads_are_read_option_by_option() {
        for (command, at) in [
            (&["XREAD", "STREAMS", "s", "0"][..], 2),
            (&["XREAD", "count", "1", "streams", "s", "0"], 4),
            (
                &["XREADGROUP", "GROUP", "block", "block", "STREAMS", "s", ">"],
                5,
            ),
            (
                &[
                    "XREADGROUP",
                    "GROUP",
                    "streams",
                    "c",
                    "NOACK",
                    "CLAIM",
                    "10",
                    "COUNT",
                    "1",
                    "STREAMS",
                    "s",
                    ">",
                ],
                10,
            ),
            (&["XREAD", "COUNT"], 2),
        ] {
            assert_eq!(streams_at(&args(command)), Ok(at), "{command:?}");
            assert_eq!(refused(&args(command)), None, "{command:?}");
        }
        for command in [
            &[
                "XREADGROUP",
                "GROUP",
                "streams",
                "c",
                "BLOCK",
                "0",
                "STREAMS",
                "s",
                ">",
            ][..],
            &[
                "XREADGROUP",
                "GROUP",
                "g",
                "c",
                "block",
                "0",
                "STREAMS",
                "s",
                ">",
            ],
            &["XREAD", "LATER", "1", "STREAMS", "s", "0"],
        ] {
            assert!(refused(&args(command)).is_some(), "{command:?}");
        }
    }

    fn same<T: std::fmt::Debug, U: std::fmt::Debug>(a: T, b: U) {
        assert_eq!(format!("{a:?}"), format!("{b:?}"));
    }

    #[test]
    fn a_flat_reply_splits_into_one_result_per_command() {
        let nodes = vec![
            Node::Status("OK".into()),
            Node::Array(2),
            Node::Bulk(b"a".to_vec()),
            Node::Array(1),
            Node::Integer(3),
            Node::Error("WRONGTYPE x".into()),
            Node::Map(1),
            Node::Bulk(b"k".to_vec()),
            Node::Nil,
        ];
        let out = split(&nodes);
        assert_eq!(out.len(), 4);
        same(&out[0].as_ref().unwrap().nodes, [Node::Status("OK".into())]);
        assert_eq!(out[1].as_ref().unwrap().nodes.len(), 4);
        assert_eq!(out[2].as_ref().unwrap_err(), "WRONGTYPE x");
        assert_eq!(out[3].as_ref().unwrap().nodes.len(), 3);
    }

    async fn reply_of(
        bytes: &[u8],
        budget: (u64, u64),
    ) -> Result<Result<Vec<Node>, String>, ReadError> {
        let (client, mut server) = tokio::io::duplex(64 << 10);
        let bytes = bytes.to_vec();
        // Written as it is read: the duplex holds less than the longest.
        tokio::spawn(async move {
            let _ = server.write_all(&bytes).await;
        });
        let mut conn = Conn {
            io: Box::new(client),
            buf: BytesMut::new(),
            idle_since: tokio::time::Instant::now(),
            socket: None,
            at: None,
            cluster: None,
            unknown: Vec::new(),
            spoiled: false,
            sentinel: None,
            role_checked: tokio::time::Instant::now(),
            on_replica: false,
            scripts_open: false,
            server_texts: Vec::new(),
        };
        conn.read_reply(&mut Budget::new(budget.0, budget.1)).await
    }

    /// A conn over a duplex whose other end writes `bytes` and holds on.
    fn control_conn(bytes: Vec<u8>) -> Conn {
        let (client, mut server) = tokio::io::duplex(256 << 10);
        tokio::spawn(async move {
            let _ = server.write_all(&bytes).await;
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        });
        Conn {
            io: Box::new(client),
            buf: BytesMut::new(),
            idle_since: tokio::time::Instant::now(),
            socket: None,
            at: None,
            cluster: None,
            unknown: Vec::new(),
            spoiled: false,
            sentinel: None,
            role_checked: tokio::time::Instant::now(),
            on_replica: false,
            scripts_open: false,
            server_texts: Vec::new(),
        }
    }

    /// #808: a control reply's error keeps the server's text, which the
    /// node reads (the script probes, `READONLY`, a topology's "unknown
    /// subcommand"), and nothing waits for the log; a guest's answer gets
    /// the node's text, and the server's waits on the connection.
    #[tokio::test]
    async fn only_a_guests_answer_has_its_errors_cut() {
        let text = "NOPERM User u has no permissions to run the 'migrate' command";
        let mut conn = control_conn(format!("-{text}\r\n*1\r\n-{text}\r\n").into_bytes());
        let control = conn.read_reply(&mut Budget::control(8, 1024)).await;
        assert_eq!(control.unwrap().unwrap_err(), text);
        assert!(conn.take_server_texts().is_empty());
        let guest = conn.read_reply(&mut Budget::new(8, 1024)).await;
        let nodes = guest.unwrap().unwrap();
        same(
            &nodes[1],
            Node::Error("NOPERM no permission; the server's text is in the node's log".into()),
        );
        let texts = conn.take_server_texts();
        assert_eq!(texts.len(), 1);
        assert_eq!(texts[0].server_text(), text);
        assert!(conn.take_server_texts().is_empty(), "taken once");
    }

    #[tokio::test]
    async fn a_control_reply_is_charged_its_framing_and_buffers_within_its_budget() {
        // #626: a control reply (a sentinel's answer, 1 KiB) whose line
        // never ends is refused once past its budget, not after 1 MiB.
        let mut long = vec![b'+'];
        long.extend(vec![b'a'; 200 << 10]);
        let mut conn = control_conn(long);
        let e = conn
            .read_reply(&mut Budget::control(8, 1024))
            .await
            .unwrap_err();
        assert!(matches!(e, ReadError::TooLarge), "{e:?}");
        assert!(conn.buf.len() <= 1024 + 8, "{} buffered", conn.buf.len());
        // Its framing counts: seven empty strings are 46 bytes on the wire
        // and none kept.
        let mut empties = b"*7\r\n".to_vec();
        for _ in 0..7 {
            empties.extend(b"$0\r\n\r\n");
        }
        assert!(matches!(
            control_conn(empties.clone())
                .read_reply(&mut Budget::control(100, 30))
                .await,
            Err(ReadError::TooLarge)
        ));
        assert!(matches!(
            control_conn(empties)
                .read_reply(&mut Budget::control(100, 46))
                .await,
            Ok(Ok(_))
        ));
        // A length header longer than any number is refused, whatever the
        // budget.
        let digits = format!("*{}1\r\n", "0".repeat(40)).into_bytes();
        assert!(matches!(
            reply_of(&digits, (10, 1 << 20)).await,
            Err(ReadError::Protocol)
        ));
    }

    /// #596: a redirect names another node of a cluster. Outside cluster
    /// mode it reaches neither the guest nor a `Failure` (whose `Debug`
    /// may be logged): whole, nested or in a pipeline, its text is a
    /// fixed one; in cluster mode it is cut to its kind and slot.
    #[tokio::test]
    async fn no_address_a_redirect_names_is_kept() {
        let addr = "10.9.8.7:6390";
        let whole = format!("-MOVED 3999 {addr}\r\n");
        let e = reply_of(whole.as_bytes(), (10, 100))
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(e, cluster::NOT_FOLLOWED);
        let failure = super::super::Failure::Server(e);
        assert!(!format!("{failure:?}").contains("10.9.8.7"));
        let nested = format!("*2\r\n:1\r\n-ASK 1 {addr}\r\n");
        let nodes = reply_of(nested.as_bytes(), (10, 200))
            .await
            .unwrap()
            .unwrap();
        assert!(!format!("{nodes:?}").contains("10.9.8.7"), "{nodes:?}");
        assert!(format!("{nodes:?}").contains("set mode"));
        // One that does not read as a redirect (a slot out of range) is
        // never passed on either.
        let odd = format!("-MOVED 99999 {addr}\r\n");
        let e = reply_of(odd.as_bytes(), (10, 100))
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(e, cluster::NOT_FOLLOWED);

        // In cluster mode: the map learns a node it knows, the text keeps
        // the kind and slot only.
        let (client, mut server) = tokio::io::duplex(64 << 10);
        tokio::spawn(async move {
            let _ = server
                .write_all(format!("-MOVED 3999 {addr}\r\n-ASK 12 {addr}\r\n").as_bytes())
                .await;
        });
        let map = Arc::new(Topology::new(true));
        let mut conn = Conn {
            io: Box::new(client),
            buf: BytesMut::new(),
            idle_since: tokio::time::Instant::now(),
            socket: None,
            at: Some(Endpoint {
                host: "10.9.8.1".into(),
                port: 6379,
            }),
            cluster: Some(Arc::clone(&map)),
            unknown: Vec::new(),
            spoiled: false,
            sentinel: None,
            role_checked: tokio::time::Instant::now(),
            on_replica: false,
            scripts_open: false,
            server_texts: Vec::new(),
        };
        let moved = conn
            .read_reply(&mut Budget::new(10, 100))
            .await
            .unwrap()
            .unwrap_err();
        let ask = conn
            .read_reply(&mut Budget::new(10, 100))
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!((moved.as_str(), ask.as_str()), ("MOVED 3999", "ASK 12"));
        // A node the map does not know: kept to ask about, never shown.
        assert_eq!(conn.unknown.len(), 2);
        assert!(!format!("{:?}", conn.unknown).contains("10.9.8.7"));
    }

    #[tokio::test]
    async fn replies_are_read_under_their_caps() {
        let nested = b"*2\r\n$1\r\na\r\n*2\r\n:1\r\n-ERR inner\r\n";
        same(
            reply_of(nested, (10, 100)).await.unwrap().unwrap(),
            [
                Node::Array(2),
                Node::Bulk(b"a".to_vec()),
                Node::Array(2),
                Node::Integer(1),
                // A guest's answer: the word and the node's text (#808).
                Node::Error("ERR the server's text is in the node's log".into()),
            ],
        );
        assert_eq!(
            reply_of(b"-WRONGTYPE no\r\n", (10, 100))
                .await
                .unwrap()
                .unwrap_err(),
            "WRONGTYPE wrong kind of value for the command; the server's text is in the node's log"
        );
        // Charged as kept: the node's text is longer than the server's.
        let kept = "ERR the server's text is in the node's log".len() as u64;
        assert!(reply_of(b"-ERR x\r\n", (10, kept)).await.is_ok());
        assert!(matches!(
            reply_of(b"-ERR x\r\n", (10, kept - 1)).await,
            Err(ReadError::TooLarge)
        ));
        assert!(matches!(
            reply_of(b"*1\r\n-ERR x\r\n", (10, kept - 1)).await,
            Err(ReadError::TooLarge)
        ));
        same(
            reply_of(b"$-1\r\n", (10, 100)).await.unwrap().unwrap(),
            [Node::Nil],
        );
        same(
            reply_of(b"*0\r\n", (10, 100)).await.unwrap().unwrap(),
            [Node::Array(0)],
        );
        // Over the node cap at the array's header, over the byte cap at
        // the bulk's.
        assert!(matches!(
            reply_of(b"*1000000\r\n", (10, 100)).await,
            Err(ReadError::TooLarge)
        ));
        assert!(matches!(
            reply_of(b"$1000000\r\n", (10, 100)).await,
            Err(ReadError::TooLarge)
        ));
        // Too deep.
        let deep = "*1\r\n".repeat(MAX_DEPTH + 1) + ":1\r\n";
        assert!(matches!(
            reply_of(deep.as_bytes(), (1000, 100)).await,
            Err(ReadError::TooLarge)
        ));
        // RESP3, a broken bulk, a cut reply.
        assert!(matches!(
            reply_of(b"%1\r\n", (10, 100)).await,
            Err(ReadError::Protocol)
        ));
        assert!(matches!(
            reply_of(b"$1\r\nab\r\n", (10, 100)).await,
            Err(ReadError::Protocol)
        ));
        assert!(matches!(
            reply_of(b"*2\r\n:1\r\n", (10, 100)).await,
            Err(ReadError::Broken)
        ));
        // A whole reply that is an error is a node of the answer; text
        // is charged as kept, a byte that is not UTF-8 as three.
        assert!(matches!(
            reply_of(b"-ERR x\r\n", (0, 100)).await,
            Err(ReadError::TooLarge)
        ));
        assert!(matches!(
            reply_of(b"+\xff\xff\r\n", (10, 4)).await,
            Err(ReadError::TooLarge)
        ));
        // A line with no end, longer than any.
        let long = vec![b'+'; MAX_LINE + 10];
        assert!(matches!(
            reply_of(&long, (10, u64::MAX)).await,
            Err(ReadError::TooLarge)
        ));
    }
}
