//! Rolling upgrades of WasmKeep itself
//! ([ADR 0043](../../../docs/adr/0043-rolling-upgrades.md)): which versions
//! run beside each other, which formats a writer may write now, and the
//! state of an app's upgrade.
//!
//! Everything here is a rule over what was read (the app's floor, its
//! nodes' heartbeats) with the version that asks given as a value, so a
//! test can be any version. Only [`this_minor`] reads the build's own.
//!
//! - [`skew`]: a node or a CLI of minor version N runs beside N-1 to N+1
//!   and nothing else (section 5).
//! - [`skipped_minor`]: a stopped app that last ran a version below N-1
//!   is not started on N (section 5).
//! - [`FORMATS`] and [`gate`]: the gate table as data, and the one answer
//!   to "may this writer write this format now" (section 2).
//! - [`assess`], [`finalize_write`] and [`finalize_confirm`]: what
//!   `wasmkeep cluster upgrade status|finalize` do (section 4).
//! - `born_finalized`: the floor of an app that holds nothing (section 3).

use futures_util::{StreamExt, TryStreamExt};

use crate::app_format::floor::{self, Minor};
use crate::lease::{Bucket, BucketError};
use crate::membership::{Directory, NODES_PREFIX, NodeInfo, is_live, serves};

/// The minor version of this build ([`crate::VERSION`]).
///
/// # Errors
/// The version has no minor version to compare: nothing is judged by a
/// guess, so a node does not start and a command does not write.
pub fn this_minor() -> Result<Minor, String> {
    Minor::of_version(crate::VERSION).ok_or_else(|| {
        format!(
            "this build's version {} has no minor version to check the app's upgrade floor \
             and the other nodes' versions against",
            crate::VERSION
        )
    })
}

/// Whether a binary of minor version `this` runs beside one of `other`
/// (section 5): the same major version, and at most one minor apart.
pub fn beside(this: Minor, other: Minor) -> bool {
    this.major == other.major && this.minor.abs_diff(other.minor) <= 1
}

/// The range [`beside`] allows, as its messages name it: `0.8 to 0.10`.
fn range(this: Minor) -> String {
    format!("{} to {}", this.previous().unwrap_or(this), this.next())
}

/// The live nodes among `live` that a binary of minor version `this`
/// must not run beside (section 5), each as one sentence naming the node:
/// one on a minor version outside N-1 to N+1 or on another major version,
/// and one whose version line does not parse. Empty when it may run.
/// `live` holds the live nodes of one app, the asking node left out.
pub fn skew<'a>(this: Minor, live: impl IntoIterator<Item = &'a NodeInfo>) -> Vec<String> {
    live.into_iter()
        .filter_map(|n| match Minor::of_node_version(&n.version) {
            Some(other) if beside(this, other) => None,
            Some(_) => Some(format!(
                "node `{}` runs `{}`; this version ({this}) runs only beside {}. Upgrade one \
                 minor version at a time",
                n.id,
                n.version,
                range(this)
            )),
            None => Some(format!(
                "node `{}` names a version this one cannot read (`{}`); this version ({this}) \
                 runs only beside {}",
                n.id,
                n.version,
                range(this)
            )),
        })
        .collect()
}

/// Whether a node of minor version `this` may start over `floor` from
/// below (section 3): refused when the app has registered nodes and its
/// floor is below N-1, since the upgrade before this one was never
/// finalized. An app with no registered node passes: nothing ran it.
///
/// So a node may meet the data of any older version, in an app that no node
/// is registered for, and what reads or refuses it stays although no node of
/// that version can run beside this one:
/// - the layout before 0.4.0 ([`crate::legacy_layout`], the server's
///   `local_layout`, the CLI's `require_rooted`);
/// - `cluster forget` without a mark, below the floor 0.9 ([`forget_gate`]);
/// - the gates of this module on the floors 0.10 to 0.17, and their words,
///   which the nodes of the version before this one read too;
/// - move requests without an id (before 0.14, [`crate::control`]), the
///   assets index `wasmkeep-assets 1`, and the empty entries of `ended/`
///   (0.15, [`crate::removal`]).
///
/// `live_at_this` names the live nodes of the app that run `this` minor
/// version (the asking node left out). One is there when the app's first
/// node of `this` started with nothing registered (an app with state but
/// no floor record, section 3): no older node needs to be brought back,
/// and `finalize` with this version records the floor, so the refusal
/// names that instead of the way down.
pub fn floor_from_below(
    floor: Option<Minor>,
    this: Minor,
    registered: bool,
    live_at_this: &[&str],
) -> Result<(), String> {
    let found = floor;
    let floor = floor::in_force(floor);
    if !registered || floor >= this || this.previous() == Some(floor) {
        return Ok(());
    }
    if !live_at_this.is_empty() {
        let record = found.map_or_else(
            || format!("has no upgrade floor record (in force: {floor})"),
            |f| format!("has its upgrade floor at {f}"),
        );
        let nodes = live_at_this
            .iter()
            .map(|n| format!("`{n}`"))
            .collect::<Vec<_>>()
            .join(", ");
        return Err(format!(
            "this app {record}, and this binary is {this}, but a node of {this} already serves \
             it ({nodes}): run `wasmkeep cluster upgrade finalize` with this version's \
             `wasmkeep` to record the floor at {this}, then start this node again. Finalize \
             names any node that must stop or be upgraded first"
        ));
    }
    let step = this.previous().map_or_else(
        || "the version before this one".to_owned(),
        |p| p.to_string(),
    );
    Err(format!(
        "this app's upgrade floor is {floor}: its upgrade to {step} was never finalized, and \
         this binary is {this}. Upgrade one minor version at a time: bring every node to \
         {step}, run `wasmkeep cluster upgrade finalize` with that version's `wasmkeep`, then \
         install {this}"
    ))
}

/// Whether a node `id` of minor version `this` may start over an app
/// with no floor record whose registered nodes are `registered` (section
/// 5, "A skipped minor version"): the heartbeats of this app under
/// `nodes/`, live, released or fenced, this node's own earlier one
/// included. Refused, naming the node and the path, when
///
/// - none of them names the version before this one or a later one: the
///   app last ran a version this one does not run beside, and every node
///   being stopped, the skew check saw none of them; or
/// - this node's own earlier lease is `released` and names a version
///   below the one before: it was stopped and is restarted in place over
///   a minor version. A fenced one is not judged alone: its process did
///   not stop cleanly, no command removes it, and a replacement under its
///   id is how it goes.
///
/// A lease whose version line does not parse counts as older than any
/// version. Unreadable objects are watched by the skew check. The
/// caller leaves out the leases of an earlier incarnation of the app
/// (deleted, then created again): they say nothing of this one.
///
/// With a floor record the floor answers ([`floor_from_below`]), and so
/// it does when the version before this one is above what no record
/// means: this rule decides only where no floor could have been written.
/// An app with no registered node passes, as there: nothing says what ran
/// it.
pub fn skipped_minor<'a>(
    floor: Option<Minor>,
    this: Minor,
    id: &str,
    registered: impl IntoIterator<Item = &'a NodeInfo>,
) -> Result<(), String> {
    use crate::node_lease::NodeState;
    let (None, Some(step)) = (floor, this.previous()) else {
        return Ok(());
    };
    // `None`: older than any version.
    let ran = |n: &NodeInfo| Minor::of_node_version(&n.version);
    let nodes: Vec<&NodeInfo> = registered
        .into_iter()
        .filter(|n| n.lease.is_some())
        .collect();
    let last = |node: &NodeInfo| match ran(node) {
        None => format!(
            "node `{}` last ran a version this one cannot read (`{}`, in its lease \
             `{NODES_PREFIX}{}`)",
            node.id, node.version, node.id
        ),
        Some(_) => format!(
            "node `{}` last ran `{}` (its lease `{NODES_PREFIX}{}` says so)",
            node.id, node.version, node.id
        ),
    };
    if !nodes.iter().any(|n| ran(n).is_some_and(|v| v >= step)) {
        // The newest of them, to name.
        let Some(node) = nodes.iter().max_by_key(|n| ran(n)) else {
            return Ok(());
        };
        return Err(format!(
            "{}, and no registered node of this app ran {step}: this binary is {this}, and a \
             minor version is not skipped. Upgrade one minor version at a time: install the \
             last release of {step} on every node and start them, then install {this}",
            last(node)
        ));
    }
    let own = nodes.iter().find(|n| {
        n.id == id && n.lease == Some(NodeState::Released) && ran(n).is_none_or(|v| v < step)
    });
    match own {
        None => Ok(()),
        Some(own) => Err(format!(
            "{}, and this node did not run {step}: this binary is {this}, and a minor version \
             is not skipped. Install the last release of {step} on this node and start it \
             once, then install {this}; or start this node under a new node id. If `{id}` was \
             the id of a node retired before the app ran {step}, remove its lease with \
             `wasmkeep cluster forget {id}`",
            last(own)
        )),
    }
}

/// The registered nodes of an app, among `registered`, whose lease names
/// a version below the one before `this` (or one that does not parse):
/// what [`skipped_minor`] took for retired nodes when it let a start
/// through, for the node to say so.
pub fn ran_below_previous<'a>(
    this: Minor,
    registered: impl IntoIterator<Item = &'a NodeInfo>,
) -> Vec<&'a NodeInfo> {
    let Some(step) = this.previous() else {
        return Vec::new();
    };
    registered
        .into_iter()
        .filter(|n| n.lease.is_some())
        .filter(|n| Minor::of_node_version(&n.version).is_none_or(|v| v < step))
        .collect()
}

/// What the gate table says of one format (section 2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rule {
    /// Never changed: it carries the gates, is signed between nodes, or
    /// is silently skipped in any other form. Written as it is, without
    /// a gate.
    Frozen,
    /// Extended only by what the previous minor version reads past
    /// (appended lines, new words). A test, and no gate.
    Extend,
    /// Written only when the app's floor is at or above the version that
    /// introduced it and every live node of the app announces these
    /// words. No word: every version since the first floor reads it. One
    /// row gates its reader instead ([`APP_CHANGE_MARKER`]): the key is
    /// written by every writer of its version, below the floor too (no
    /// older node reads it), and relied on only from the floor.
    Gate(&'static [&'static str]),
    /// A form from before this version's writers, still decoded.
    ReadOnly,
    /// Not a cluster format: only the CLI reads it.
    CliOnly,
    /// Not a cluster format: only this node's data directory holds it,
    /// and only this node reads it. No floor and no word: a binary that
    /// cannot read it refuses its own start.
    Local,
}

/// One row of the gate table: a header constant or a key family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Format {
    /// The header as the sources spell it (`wasmkeep-manifest 5`), or a
    /// name for a key family or a form with no such header.
    pub name: &'static str,
    /// The minor version that introduced it.
    pub since: Minor,
    /// Its rule.
    pub rule: Rule,
    /// The test of what its reader does with a form it does not know;
    /// for a frozen form, the test that pins the bytes or the key shape
    /// both versions must agree on.
    pub unknown: &'static str,
}

const fn m(major: u32, minor: u32) -> Minor {
    Minor { major, minor }
}

const fn row(name: &'static str, since: Minor, rule: Rule, unknown: &'static str) -> Format {
    Format {
        name,
        since,
        rule,
        unknown,
    }
}

/// The row of the mark `wasmkeep cluster forget` leaves while it removes
/// a released node lease ([`crate::node_lease::forgotten`]): new in 0.9,
/// so behind the floor, with no word of its own. The node it matters to
/// is one that is starting, which no live-node gate sees; the floor is
/// what keeps a node that does not know the mark from starting.
const FORGOTTEN: Format = row(
    crate::node_lease::FORGOTTEN_HEADER,
    m(0, 9),
    Rule::Gate(&[]),
    "a_forgotten_mark_is_exact_or_not_one",
);

/// The row of an app's generation floor
/// ([`crate::generation_floor`], ADR 0045, section 5): new in 0.10,
/// behind the floor and the word every 0.10 node announces.
pub const GENERATION_FLOOR: Format = row(
    crate::generation_floor::HEADER,
    crate::generation_floor::SINCE,
    Rule::Gate(&[crate::generation_floor::WORD]),
    "the_generation_floor_is_absent_exact_or_refused",
);

/// The row of the `_connection` secrets scope (ADR 0032, section 15): a
/// set that gains its first `_connection` entry is written only when the
/// app's floor is at the version that introduced it and every live node
/// of the app announces `connect`. The set has no header of its own; a
/// reader without the scope fails to open the whole set.
pub const CONNECTION_SECRETS: Format = row(
    "secrets scope _connection",
    CONNECT_SINCE,
    Rule::Gate(&["connect"]),
    "a_connection_entry_is_refused_by_a_reader_without_the_scope",
);

/// The row of the Redis connector (ADR 0032, sections 4 and 15): a
/// version with a connection of kind `redis` (a manifest 10 line a node of
/// 0.13 refuses as a kind it does not carry, making the whole manifest
/// unreadable to it), and a component that imports
/// `wasmkeep:connect/redis` (which such a node cannot link), are written
/// only when the app's floor is at 0.14 and every live node of the app
/// announces `connect-redis`. A `_connection` secret holding a `redis://`
/// URL is not gated: a node opening the set does not check its URLs, and
/// one that cannot use a URL fails that connection's calls only.
pub const CONNECT_REDIS: Format = row(
    "connection kind redis",
    CONNECT_REDIS_SINCE,
    Rule::Gate(&["connect-redis", "connect"]),
    "a_connection_of_a_kind_the_reader_does_not_carry_is_refused",
);

/// The version of the Redis connector and of the word `connect-redis`.
pub const CONNECT_REDIS_SINCE: Minor = m(0, 14);

/// Whether this build carries the Redis connector: announced as
/// `connect-redis` (ADR 0032, section 4). Set by the change that adds its
/// host functions.
pub const CONNECT_REDIS_BUILT: bool = true;

/// Whether a version with a Redis connection, or a component that imports
/// `wasmkeep:connect/redis`, may be written now ([`CONNECT_REDIS`]): every
/// live node of the app at 0.14 or later, the floor at 0.14, and every
/// node announcing `connect-redis` and `connect`. An older live node is
/// named first, as [`connections`] names one: it is what blocks, and the
/// finalize would be refused beside it.
///
/// # Errors
/// What blocks, and what to do.
pub fn connect_redis<'a>(
    floor: Result<Option<Minor>, floor::Unknown>,
    live: impl IntoIterator<Item = &'a NodeInfo> + Clone,
) -> Result<(), Blocked> {
    let nodes: Vec<String> = live
        .clone()
        .into_iter()
        .filter(|n| Minor::of_node_version(&n.version).is_none_or(|v| v < CONNECT_REDIS_SINCE))
        .map(|n| format!("{} ({})", n.id, n.version))
        .collect();
    if !nodes.is_empty() {
        return Err(Blocked::OlderNodes {
            format: CONNECT_REDIS.name,
            needs: CONNECT_REDIS_SINCE,
            nodes,
        });
    }
    gate(&CONNECT_REDIS, floor, live)
}

/// The row of the MySQL connector (ADR 0032, sections 4 and 15), as the
/// Redis one: a version with a connection of kind `mysql` (a line a node
/// of 0.14 refuses as a kind it does not carry, making the whole manifest
/// unreadable to it), and a component that imports
/// `wasmkeep:connect/mysql` (which such a node cannot link), are written
/// only when the app's floor is at 0.15 and every live node of the app
/// announces `connect-mysql`. A `_connection` secret holding a `mysql://`
/// URL is not gated: a node that cannot use it fails that connection's
/// calls only.
pub const CONNECT_MYSQL: Format = row(
    "connection kind mysql",
    CONNECT_MYSQL_SINCE,
    Rule::Gate(&["connect-mysql", "connect"]),
    "a_connection_of_a_kind_the_reader_does_not_carry_is_refused",
);

/// The version of the MySQL connector and of the word `connect-mysql`.
pub const CONNECT_MYSQL_SINCE: Minor = m(0, 15);

/// Whether this build carries the MySQL connector: announced as
/// `connect-mysql` (ADR 0032, section 4).
pub const CONNECT_MYSQL_BUILT: bool = true;

/// Whether a version with a MySQL connection, or a component that imports
/// `wasmkeep:connect/mysql`, may be written now ([`CONNECT_MYSQL`]): every
/// live node of the app at 0.15 or later, the floor at 0.15, and every
/// node announcing `connect-mysql` and `connect`. An older live node is
/// named first, as [`connect_redis`] names one.
///
/// # Errors
/// What blocks, and what to do.
pub fn connect_mysql<'a>(
    floor: Result<Option<Minor>, floor::Unknown>,
    live: impl IntoIterator<Item = &'a NodeInfo> + Clone,
) -> Result<(), Blocked> {
    let nodes: Vec<String> = live
        .clone()
        .into_iter()
        .filter(|n| Minor::of_node_version(&n.version).is_none_or(|v| v < CONNECT_MYSQL_SINCE))
        .map(|n| format!("{} ({})", n.id, n.version))
        .collect();
    if !nodes.is_empty() {
        return Err(Blocked::OlderNodes {
            format: CONNECT_MYSQL.name,
            needs: CONNECT_MYSQL_SINCE,
            nodes,
        });
    }
    gate(&CONNECT_MYSQL, floor, live)
}

/// The row of the NATS connector (ADR 0032, sections 4 and 15), as the
/// MySQL one: a version with a connection of kind `nats` (a line a node of
/// 0.14 refuses as a kind it does not carry, making the whole manifest
/// unreadable to it), and a component that imports `wasmkeep:connect/nats`
/// (which such a node cannot link), are written only when the app's floor
/// is at 0.15 and every live node of the app announces `connect-nats`. A
/// `_connection` secret holding a `nats://` or `tls://` URL is not gated: a
/// node that cannot use it fails that connection's calls only.
pub const CONNECT_NATS: Format = row(
    "connection kind nats",
    CONNECT_NATS_SINCE,
    Rule::Gate(&["connect-nats", "connect"]),
    "a_connection_of_a_kind_the_reader_does_not_carry_is_refused",
);

/// The version of the NATS connector and of the word `connect-nats`.
pub const CONNECT_NATS_SINCE: Minor = m(0, 15);

/// Whether this build carries the NATS connector: announced as
/// `connect-nats` (ADR 0032, section 4).
pub const CONNECT_NATS_BUILT: bool = true;

/// Whether a version with a NATS connection, or a component that imports
/// `wasmkeep:connect/nats`, may be written now ([`CONNECT_NATS`]): every
/// live node of the app at 0.15 or later, the floor at 0.15, and every
/// node announcing `connect-nats` and `connect`. An older live node is
/// named first, as [`connect_mysql`] names one.
///
/// # Errors
/// What blocks, and what to do.
pub fn connect_nats<'a>(
    floor: Result<Option<Minor>, floor::Unknown>,
    live: impl IntoIterator<Item = &'a NodeInfo> + Clone,
) -> Result<(), Blocked> {
    let nodes: Vec<String> = live
        .clone()
        .into_iter()
        .filter(|n| Minor::of_node_version(&n.version).is_none_or(|v| v < CONNECT_NATS_SINCE))
        .map(|n| format!("{} ({})", n.id, n.version))
        .collect();
    if !nodes.is_empty() {
        return Err(Blocked::OlderNodes {
            format: CONNECT_NATS.name,
            needs: CONNECT_NATS_SINCE,
            nodes,
        });
    }
    gate(&CONNECT_NATS, floor, live)
}

/// The row of PostgreSQL transactions across calls (ADR 0032, sections 6
/// and 15): a component that imports
/// `wasmkeep:connect/postgres-transactions` (which a node without the
/// interface cannot link) is written only when the app's floor is at 0.15
/// and every live node of the app announces `connect-postgres-transactions`.
/// A binding's `transaction-timeout-ms` is a key of 0.15 on its connection
/// line, gated by [`CONNECTION_KEYS`].
pub const CONNECT_POSTGRES_TRANSACTIONS: Format = row(
    "postgres transactions across calls",
    CONNECT_POSTGRES_TRANSACTIONS_SINCE,
    Rule::Gate(&["connect-postgres-transactions", "connect"]),
    "a_postgres_transactions_import_needs_the_floor_and_the_word",
);

/// The version of transactions across calls and of the word
/// `connect-postgres-transactions`.
pub const CONNECT_POSTGRES_TRANSACTIONS_SINCE: Minor = m(0, 15);

/// Whether this build links `wasmkeep:connect/postgres-transactions`:
/// announced as `connect-postgres-transactions` (ADR 0032, section 6).
pub const CONNECT_POSTGRES_TRANSACTIONS_BUILT: bool = true;

/// Whether a component that imports
/// `wasmkeep:connect/postgres-transactions` may be written now
/// ([`CONNECT_POSTGRES_TRANSACTIONS`]): every live node of the app at 0.15
/// or later, the floor at 0.15, and every node announcing
/// `connect-postgres-transactions` and `connect`. An older live node is
/// named first, as [`connect_nats`] names one.
///
/// # Errors
/// What blocks, and what to do.
pub fn connect_postgres_transactions<'a>(
    floor: Result<Option<Minor>, floor::Unknown>,
    live: impl IntoIterator<Item = &'a NodeInfo> + Clone,
) -> Result<(), Blocked> {
    let nodes: Vec<String> = live
        .clone()
        .into_iter()
        .filter(|n| {
            Minor::of_node_version(&n.version)
                .is_none_or(|v| v < CONNECT_POSTGRES_TRANSACTIONS_SINCE)
        })
        .map(|n| format!("{} ({})", n.id, n.version))
        .collect();
    if !nodes.is_empty() {
        return Err(Blocked::OlderNodes {
            format: CONNECT_POSTGRES_TRANSACTIONS.name,
            needs: CONNECT_POSTGRES_TRANSACTIONS_SINCE,
            nodes,
        });
    }
    gate(&CONNECT_POSTGRES_TRANSACTIONS, floor, live)
}

/// The row of the removal of ended actors' records (ADR 0054, section 7):
/// the mark `wasmkeep-owner-removed 1` under `owners/`, which a node of
/// 0.14 cannot decode (it would refuse the actor), the ended index
/// `ended/`, which it skips and would not write, and the generation floor
/// raised by a node. None of them is written until the app's floor is at
/// 0.15 and every live node of the app runs 0.15 or later and announces
/// `records-removed`; a node checks it once a pass
/// ([`records_removed`]), and `cluster records backfill` before it writes.
pub const RECORDS_REMOVED: Format = row(
    crate::removal::MARK_HEADER,
    crate::removal::SINCE,
    Rule::Gate(&[crate::removal::WORD]),
    "a_mark_is_never_read_as_a_record",
);

/// Whether the removal of ended actors' records may write now
/// ([`RECORDS_REMOVED`]): every live node of the app at 0.15 or later, the
/// floor at 0.15, and every node announcing `records-removed`. An older
/// live node is named first: it is what blocks.
///
/// # Errors
/// What blocks, and what to do.
pub fn records_removed<'a>(
    floor: Result<Option<Minor>, floor::Unknown>,
    live: impl IntoIterator<Item = &'a NodeInfo> + Clone,
) -> Result<(), Blocked> {
    let nodes: Vec<String> = live
        .clone()
        .into_iter()
        .filter(|n| Minor::of_node_version(&n.version).is_none_or(|v| v < crate::removal::SINCE))
        .map(|n| format!("{} ({})", n.id, n.version))
        .collect();
    if !nodes.is_empty() {
        return Err(Blocked::OlderNodes {
            format: RECORDS_REMOVED.name,
            needs: crate::removal::SINCE,
            nodes,
        });
    }
    gate(&RECORDS_REMOVED, floor, live)
}

/// The version from which a connection's URL may list several hosts.
pub const CONNECTION_HOSTS_SINCE: Minor = m(0, 15);

/// The row of a connection URL that lists several hosts
/// (`host1:5432,host2:5432`, ADR 0032, section 9 as amended for 0.15): a
/// node before 0.15 refuses such a URL when it opens the binding, so that
/// binding's calls fail on it (the set still opens: a node does not check
/// the URLs of a set it opens). A `_connection` secret that holds one is
/// written only when the app's floor is at 0.15 and every live node of the
/// app runs 0.15 or later and announces `connect`. Unlike a URL of a kind
/// (see [`CONNECT_REDIS`]), this form is gated: a node that refuses it
/// would fail calls that a newer node serves.
pub const CONNECTION_HOSTS: Format = row(
    "connection url hosts",
    CONNECTION_HOSTS_SINCE,
    Rule::Gate(&["connect"]),
    "a_url_the_node_cannot_read_fails_only_its_bindings_calls",
);

/// Whether a secrets write that gives a connection a URL with several
/// hosts (`adds`) may be written now ([`CONNECTION_HOSTS`]): every live
/// node of the app at 0.15 or later, the floor at 0.15, and every node
/// announcing `connect`. An older live node is named first: it is what
/// blocks, and the finalize would be refused beside it. Nothing is asked
/// of a write that adds no such URL. A node's own URL file is not a
/// cluster format: the node that reads it judges it at its start.
///
/// # Errors
/// What blocks, and what to do.
pub fn connection_hosts<'a>(
    adds: bool,
    floor: Result<Option<Minor>, floor::Unknown>,
    live: impl IntoIterator<Item = &'a NodeInfo> + Clone,
) -> Result<(), Blocked> {
    if !adds {
        return Ok(());
    }
    let nodes: Vec<String> = live
        .clone()
        .into_iter()
        .filter(|n| Minor::of_node_version(&n.version).is_none_or(|v| v < CONNECTION_HOSTS_SINCE))
        .map(|n| format!("{} ({})", n.id, n.version))
        .collect();
    if !nodes.is_empty() {
        return Err(Blocked::OlderNodes {
            format: CONNECTION_HOSTS.name,
            needs: CONNECTION_HOSTS_SINCE,
            nodes,
        });
    }
    gate(&CONNECTION_HOSTS, floor, live)
}

/// The version from which a connection's manifest line may carry the keys
/// `read-only`, `pooler` and `mode`.
pub const CONNECTION_KEYS_SINCE: Minor = m(0, 15);

/// The row of a connection line with the keys of 0.15 (`read-only`,
/// `pooler=transaction` on a postgres line, `mode=cluster` on a redis one,
/// after the classes; ADR 0032, section 3): a node
/// before 0.15 reads such a line as not a connection line and refuses the
/// whole manifest, so a version with one is written only when the app's
/// floor is at 0.15 and every live node of the app runs 0.15 or later and
/// announces `connect`. A line without them keeps its bytes and its
/// version id.
pub const CONNECTION_KEYS: Format = row(
    "connection keys",
    CONNECTION_KEYS_SINCE,
    Rule::Gate(&["connect"]),
    "a_connection_line_with_keys_an_older_reader_does_not_know_is_refused",
);

/// Whether a version whose connections carry a key of 0.15 (`keys`) may
/// be written now ([`CONNECTION_KEYS`]): every live node of the app at
/// 0.15 or later, the floor at 0.15, and every node announcing `connect`.
/// An older live node is named first: it is what blocks. Nothing is asked
/// of a version without such a key.
///
/// # Errors
/// What blocks, and what to do.
pub fn connection_keys<'a>(
    keys: bool,
    floor: Result<Option<Minor>, floor::Unknown>,
    live: impl IntoIterator<Item = &'a NodeInfo> + Clone,
) -> Result<(), Blocked> {
    if !keys {
        return Ok(());
    }
    let nodes: Vec<String> = live
        .clone()
        .into_iter()
        .filter(|n| Minor::of_node_version(&n.version).is_none_or(|v| v < CONNECTION_KEYS_SINCE))
        .map(|n| format!("{} ({})", n.id, n.version))
        .collect();
    if !nodes.is_empty() {
        return Err(Blocked::OlderNodes {
            format: CONNECTION_KEYS.name,
            needs: CONNECTION_KEYS_SINCE,
            nodes,
        });
    }
    gate(&CONNECTION_KEYS, floor, live)
}

/// The version from which a binding may state a pool total for the whole
/// cluster (`pool-total`, ADR 0055).
pub const CONNECTION_TOTAL_SINCE: Minor = m(0, 16);

/// The row of a connection line with `pool-total=<n>` (ADR 0055, section
/// 10): a node before 0.16 reads such a line as not a connection line and
/// refuses the whole manifest, and only a node of 0.16 or later keeps
/// claims on its lease. So a version with a total is written only when the
/// app's floor is at 0.16 and every live node of the app runs 0.16 or later
/// and announces `pool-total` (and `connect`). Before the finalize no
/// version carries a total, so no node writes a claim, and a node of 0.15
/// never shares a binding with nodes that count claims.
pub const CONNECTION_TOTAL: Format = row(
    "connection total",
    CONNECTION_TOTAL_SINCE,
    Rule::Gate(&[crate::pool_total::WORD, "connect"]),
    "a_connection_line_with_a_total_an_older_reader_does_not_know_is_refused",
);

/// Whether a version with a binding that states `pool-total` (`total`)
/// may be written now ([`CONNECTION_TOTAL`]): every live node of the app
/// at 0.16 or later, the floor at 0.16, and every node announcing
/// `pool-total` and `connect`. An older live node is named first: it is
/// what blocks. Nothing is asked of a version without a total.
///
/// # Errors
/// What blocks, and what to do.
pub fn connection_total<'a>(
    total: bool,
    floor: Result<Option<Minor>, floor::Unknown>,
    live: impl IntoIterator<Item = &'a NodeInfo> + Clone,
) -> Result<(), Blocked> {
    if !total {
        return Ok(());
    }
    let nodes: Vec<String> = live
        .clone()
        .into_iter()
        .filter(|n| Minor::of_node_version(&n.version).is_none_or(|v| v < CONNECTION_TOTAL_SINCE))
        .map(|n| format!("{} ({})", n.id, n.version))
        .collect();
    if !nodes.is_empty() {
        return Err(Blocked::OlderNodes {
            format: CONNECTION_TOTAL.name,
            needs: CONNECTION_TOTAL_SINCE,
            nodes,
        });
    }
    gate(&CONNECTION_TOTAL, floor, live)
}

/// The version from which a binding may narrow where its connections go
/// (`allow-connection` on its line, #627).
pub const CONNECTION_ALLOW_SINCE: Minor = m(0, 16);

/// The row of a connection line with `allow-connection=<a>,<b>` (#627;
/// ADR 0032, "where a binding's credentials may go"): a node before 0.16
/// reads such a line as not a connection line and refuses the whole
/// manifest, so a
/// version with one is written only when the app's floor is at 0.16 and
/// every live node of the app runs 0.16 or later and announces `connect`.
/// No word of its own: every node of 0.16 reads the key and dials the
/// binding under it. A line without it keeps its bytes and its version id.
pub const CONNECTION_ALLOW: Format = row(
    "connection allow",
    CONNECTION_ALLOW_SINCE,
    Rule::Gate(&["connect"]),
    "a_connection_line_with_allow_connection_an_older_reader_does_not_know_is_refused",
);

/// Whether a version with a binding that states `allow-connection`
/// (`allow`) may be written now ([`CONNECTION_ALLOW`]): every live node
/// of the app at 0.16 or later, the floor at 0.16, and every node
/// announcing `connect`. An older live node is named first: it is what
/// blocks. Nothing is asked of a version without one.
///
/// # Errors
/// What blocks, and what to do.
pub fn connection_allow<'a>(
    allow: bool,
    floor: Result<Option<Minor>, floor::Unknown>,
    live: impl IntoIterator<Item = &'a NodeInfo> + Clone,
) -> Result<(), Blocked> {
    if !allow {
        return Ok(());
    }
    let nodes: Vec<String> = live
        .clone()
        .into_iter()
        .filter(|n| Minor::of_node_version(&n.version).is_none_or(|v| v < CONNECTION_ALLOW_SINCE))
        .map(|n| format!("{} ({})", n.id, n.version))
        .collect();
    if !nodes.is_empty() {
        return Err(Blocked::OlderNodes {
            format: CONNECTION_ALLOW.name,
            needs: CONNECTION_ALLOW_SINCE,
            nodes,
        });
    }
    gate(&CONNECTION_ALLOW, floor, live)
}

/// The row of a move request with an id of its own
/// (`<target>.<id>`, [`crate::control::checked_move_key_with_id`]; ADR
/// 0017, amendment of 2026-12-10): new in 0.14, behind the floor, with no
/// word. A node before 0.14 skips the key and never expires it, so it is
/// written only once no such node may run beside the writer.
pub const MOVE_REQUEST_IDS: Format = row(
    "keys: move request ids",
    m(0, 14),
    Rule::Gate(&[]),
    "a_move_key_with_an_id_is_skipped_by_an_older_reader",
);

/// The row of an app's change marker (`apps/<tenant>/<app>/changed`,
/// [`crate::app_changed`]): new in 0.17, behind the floor, with no word.
/// Every 0.17 writer of `current`, the tombstone, a restore's fence, the
/// incarnation markers or `secrets/current` rewrites it after its object,
/// before the floor too: a node before 0.17 never reads it. What the floor
/// gates is the reader: a node reads the six keys only when the marker
/// changed (and every minute) once the app's floor is at 0.17, so once no
/// writer that does not write it may write to the app.
pub const APP_CHANGE_MARKER: Format = row(
    "keys: app change marker",
    crate::app_changed::SINCE,
    Rule::Gate(&[]),
    "a_node_relies_on_the_change_marker_only_from_its_floor",
);

/// The row of an assets index that carries the names earlier versions
/// served immutable (`wasmkeep-assets 2`, its `protected` lines; ADR
/// 0030, amendment of 2026-12-11; #487): new in 0.14, behind the floor,
/// with the word of the first index and no new one. A node before 0.14
/// refuses the index, and with it the version, so it is written only once
/// no such node may run beside the writer. Before that a deploy writes
/// `wasmkeep-assets 1` and checks the version it replaces alone.
pub const ASSETS_PROTECTED: Format = row(
    "wasmkeep-assets 2",
    m(0, 14),
    Rule::Gate(&["assets"]),
    "an_index_of_a_later_form_is_refused",
);

/// The gate table (ADR 0043, section 2), as data. A test fails when a
/// `wasmkeep-<name> <n>` literal exists in the crates without a row here.
/// `since` is the first release whose tree holds the form.
///
/// A manifest number inherits the words of those below it; they are
/// listed highest first, the order a refusal names them in.
pub const FORMATS: &[Format] = &[
    // The heartbeat and the node lease: they carry the gates.
    row(
        "wasmkeep-node 3",
        m(0, 1),
        Rule::Frozen,
        "a_later_header_is_never_read_as_a_known_one",
    ),
    FORGOTTEN,
    row(
        "wasmkeep-owner 1",
        m(0, 1),
        Rule::Gate(&[]),
        "a_later_header_is_never_read_as_a_known_one",
    ),
    row(
        "wasmkeep-owner 2",
        m(0, 5),
        Rule::Gate(&["recorded-head"]),
        "a_later_header_is_never_read_as_a_known_one",
    ),
    // Version 2 plus a witness or a tail (ADR 0046): written only for a
    // record that carries one, so it needs the app's recorded head too.
    // Its gate decides whether a tenure may name a new witness; a record
    // that must carry one is written in it or not at all.
    row(
        "wasmkeep-owner 3",
        m(0, 12),
        Rule::Gate(&["witness", "recorded-head"]),
        "a_later_header_is_never_read_as_a_known_one",
    ),
    // A removal's mark over a record, and the ended index (ADR 0054).
    RECORDS_REMOVED,
    row(
        "keys: ended index",
        crate::removal::SINCE,
        Rule::Gate(&[crate::removal::WORD]),
        "an_ended_entry_is_a_hint_and_junk_is_skipped",
    ),
    // The name in an ended entry's body, for a record segment shortened
    // with a hash (#610, ADR 0054, amendment 18): written only beside an
    // entry, so under its gate; a 0.15 node lists entries by key and never
    // reads a body.
    row(
        crate::removal::ENTRY_HEADER,
        m(0, 16),
        Rule::Extend,
        "an_entry_body_names_the_actor_and_nothing_else_does",
    ),
    row(
        "wasmkeep-recorded-head 1",
        m(0, 5),
        Rule::Gate(&["recorded-head"]),
        "the_setting_is_absent_exact_or_refused",
    ),
    // With one exception to the frozen body: the line of an encrypted app (ADR
    // 0051, section 9), written only above the floor of every version that does
    // not read it.
    row(
        "wasmkeep-floor 1",
        m(0, 8),
        Rule::Frozen,
        "the_floor_is_absent_exact_or_refused",
    ),
    // The per-actor lease marker: no node reads or writes it from 0.11
    // (ADR 0045, section 6, as built), and its last writer was 0.11 (a
    // restore below the floor 0.10). Still read by the CLI: a whole-app
    // restore in place collects its number as a seed, which in an app
    // whose markers were never cleaned may be the only carrier of a
    // generation; `cluster verify` counts it.
    row(
        "wasmkeep-lease 2",
        m(0, 1),
        Rule::ReadOnly,
        "a_later_header_is_never_read_as_a_known_one",
    ),
    // An app's generation floor (ADR 0045): written by a restore once the
    // floor is 0.10, in place of the markers, by a node (an empty app, a
    // removal), and by `cluster markers clean` up to 0.14.
    GENERATION_FLOOR,
    // The per-actor lease from before node leases (ADR 0020, section 6)
    // is no longer decoded (0.15): no node wrote one from 0.11, and its
    // last reader, `cluster markers clean`, is 0.14's. A restore in place
    // that meets one fails, naming that cleanup.
    // Deploys.
    row(
        "wasmkeep-manifest 1",
        m(0, 1),
        Rule::Gate(&[]),
        "manifests_with_unknown_or_inconsistent_lines_are_refused",
    ),
    row(
        "wasmkeep-manifest 2",
        m(0, 1),
        Rule::Gate(&[]),
        "manifests_with_unknown_or_inconsistent_lines_are_refused",
    ),
    row(
        "wasmkeep-manifest 3",
        m(0, 1),
        Rule::Gate(&["front"]),
        "manifests_with_unknown_or_inconsistent_lines_are_refused",
    ),
    row(
        "wasmkeep-manifest 4",
        m(0, 4),
        Rule::Gate(&["ends", "front"]),
        "manifests_with_unknown_or_inconsistent_lines_are_refused",
    ),
    row(
        "wasmkeep-manifest 5",
        m(0, 4),
        Rule::Gate(&["flush", "ends", "front"]),
        "manifests_with_unknown_or_inconsistent_lines_are_refused",
    ),
    row(
        "wasmkeep-manifest 6",
        m(0, 5),
        Rule::Gate(&["rate_limits", "flush", "ends", "front"]),
        "manifests_with_unknown_or_inconsistent_lines_are_refused",
    ),
    row(
        "wasmkeep-manifest 7",
        m(0, 5),
        Rule::Gate(&["assets", "rate_limits", "flush", "ends", "front"]),
        "manifests_with_unknown_or_inconsistent_lines_are_refused",
    ),
    // The first format behind the floor: the per-class placement keys
    // `apart` and `spread`, for classes with the app's own names.
    row(
        "wasmkeep-manifest 8",
        m(0, 9),
        Rule::Gate(&["apart", "assets", "rate_limits", "flush", "ends", "front"]),
        "manifests_with_unknown_or_inconsistent_lines_are_refused",
    ),
    // A class whose writes are acknowledged once a witness holds them
    // (`writes <class> peer-held`, ADR 0046). Written only for a version
    // that has such a line; a deploy of it also needs the app on the
    // recorded-head format ([`peer_held`]).
    row(
        "wasmkeep-manifest 9",
        m(0, 12),
        Rule::Gate(&[
            "witness",
            "apart",
            "assets",
            "rate_limits",
            "flush",
            "ends",
            "front",
        ]),
        "manifests_with_unknown_or_inconsistent_lines_are_refused",
    ),
    // A version with a connection (`connection <binding> ...`, ADR 0032,
    // section 3). Its words depend on its content: `connect` and the words
    // of manifest 8 always, `witness` only if it also has a `peer-held`
    // class, which [`peer_held`] checks on row 9. Written only for a
    // version that has a connection ([`connections`]).
    row(
        "wasmkeep-manifest 10",
        CONNECT_SINCE,
        Rule::Gate(&[
            "connect",
            "apart",
            "assets",
            "rate_limits",
            "flush",
            "ends",
            "front",
        ]),
        "manifests_with_unknown_or_inconsistent_lines_are_refused",
    ),
    row(
        "current",
        m(0, 4),
        Rule::Frozen,
        "current_reads_the_marker_and_old_readers_would_refuse_it",
    ),
    row(
        "wasmkeep-assets 1",
        m(0, 6),
        Rule::Gate(&["assets"]),
        "index_parser_requires_canonical_bytes",
    ),
    ASSETS_PROTECTED,
    row(
        "wasmkeep-secrets 1",
        m(0, 1),
        Rule::Gate(&[]),
        "an_object_under_another_header_is_refused",
    ),
    CONNECTION_SECRETS,
    CONNECT_REDIS,
    CONNECT_MYSQL,
    CONNECT_NATS,
    CONNECT_POSTGRES_TRANSACTIONS,
    CONNECTION_HOSTS,
    CONNECTION_KEYS,
    CONNECTION_TOTAL,
    CONNECTION_ALLOW,
    row(
        "wasmkeep-app-deleted 1",
        m(0, 4),
        Rule::Gate(&["ends"]),
        "a_tombstone_is_read_by_its_id_line_alone",
    ),
    // Actors' files and restores.
    row(
        "wasmkeep-blob-sweep 1",
        m(0, 6),
        Rule::Gate(&["blobs"]),
        "a_later_header_is_never_read_as_a_known_one",
    ),
    row(
        "wasmkeep-blob-usage 1",
        m(0, 6),
        Rule::Extend,
        "a_count_under_another_header_is_no_count",
    ),
    row(
        "wasmkeep-restore 1",
        m(0, 5),
        Rule::Gate(&["actor-restore", "blobs"]),
        "a_later_header_is_never_read_as_a_known_one",
    ),
    // From 0.18, gated on the words alone, never on the floor: a node
    // before it refuses the request and replaces nothing. From 0.19 neither
    // is carried out any more: the command that wrote it is told so.
    row(
        "wasmkeep-restore 2",
        m(0, 18),
        Rule::Gate(&["actor-restore", "blobs", crate::incarnation::WORD]),
        "a_later_header_is_never_read_as_a_known_one",
    ),
    // From 0.19, gated as version 2 is: a node before it would restore the
    // actor and let it run at once (ADR 0058, section 1.2).
    row(
        "wasmkeep-restore 3",
        m(0, 19),
        Rule::Gate(&crate::actor_restore::NEEDS),
        "a_later_header_is_never_read_as_a_known_one",
    ),
    // What became of a restore request: beside one that only nodes with the word
    // carry out. An older node passes over the object.
    row(
        "wasmkeep-restore-state 1",
        m(0, 19),
        Rule::Gate(&crate::actor_restore::NEEDS),
        "a_later_header_is_never_read_as_a_known_one",
    ),
    // An actor's incarnation (ADR 0049, amendment of 2026-12-22): the
    // hash two headers of a call carry. An older node sends neither, and
    // is sent none it would have to verify.
    row(
        "wasmkeep-incarnation 1",
        m(0, 18),
        Rule::Extend,
        "the_incarnation_is_these_bytes",
    ),
    // Between nodes (section 7): a 0.9 node signs and sends as 0.8.1.
    row(
        "wasmkeep-call v4",
        m(0, 1),
        Rule::Frozen,
        "a_v4_signature_signs_these_bytes",
    ),
    row(
        "wasmkeep-alarm 1",
        m(0, 1),
        Rule::Frozen,
        "an_alarm_hand_off_body_reads_back_and_junk_does_not",
    ),
    row(
        "wasmkeep-take 1",
        m(0, 1),
        Rule::Frozen,
        "a_take_body_reads_back_and_the_signature_covers_its_marker",
    ),
    row(
        "wasmkeep-sender v1",
        m(0, 6),
        Rule::Frozen,
        "a_call_sends_these_bytes",
    ),
    row(
        "wasmkeep-ingress-identity-v2",
        m(0, 5),
        Rule::Frozen,
        "a_buffered_forward_sends_these_bytes",
    ),
    // Key families: any other shape is skipped without an error.
    row(
        "keys: history",
        m(0, 1),
        Rule::Frozen,
        "history_keys_carry_the_prefix",
    ),
    row(
        "keys: alarm index",
        m(0, 1),
        Rule::Frozen,
        "alarm_keys_carry_the_prefix",
    ),
    row(
        "keys: control intents",
        m(0, 1),
        Rule::Frozen,
        "junk_keys_are_ignored",
    ),
    MOVE_REQUEST_IDS,
    APP_CHANGE_MARKER,
    // The CLI's own.
    row(
        "backup run format 1",
        m(0, 6),
        Rule::CliOnly,
        "a_run_of_a_later_format_is_refused",
    ),
    // A run that carries an app's upgrade floor. Format 1's reader would
    // drop the floor in silence; it refuses this number instead.
    row(
        "backup run format 2",
        m(0, 9),
        Rule::CliOnly,
        "a_run_with_a_floor_is_format_2_and_one_without_stays_format_1",
    ),
    // A run of an app sealed in the bucket (ADR 0051): it carries the app's
    // wrapped data keys, and says under which each object is sealed. A reader
    // of format 2 would restore the objects without the keys that open them. 0.19
    // reads one too, and no release before `STATE_SEALING_RELEASE` writes one.
    row(
        "backup run format 3",
        STATE_SEALING_RELEASE,
        Rule::CliOnly,
        "a_run_of_an_encrypted_app_is_format_3_and_any_other_stays_as_it_was",
    ),
    row(
        "wasmkeep-witness 1",
        m(0, 12),
        Rule::Gate(&["witness"]),
        "witness_calls_require_the_floor_and_every_live_nodes_word",
    ),
    row(
        "wasmkeep-witness-store 1",
        m(0, 12),
        Rule::Local,
        "a_missing_or_unknown_store_id_is_never_replaced",
    ),
    // The node's own: the data directory's layout (ADR 0043, section 2's table): written
    // at start before any change to that layout. A later number refuses
    // the start; a binary from before it does not read the file.
    row(
        "wasmkeep-data 1",
        m(0, 12),
        Rule::Local,
        "a_later_data_directory_marker_refuses_the_start",
    ),
    // The `format` key of an actor database's host metadata
    // (`wasmkeep_storage::DB_FORMAT_KEY`): written when a database is
    // created, absent from older ones, which are format 1. Format 1 changes
    // nothing a 0.13 node reads, which ignores the key, so it needs no
    // gate. The database travels in snapshots: a later number needs a gate
    // before anything writes it, and an open refuses it meanwhile.
    row(
        "actor database format 1",
        m(0, 14),
        Rule::Extend,
        "a_later_actor_database_format_refuses_the_open",
    ),
    // The reclaim of a removed actor's local files (ADR 0054, amendment
    // 25; #719), new in 0.16.1. The marker in the app's folder of
    // databases is this node's own: one it cannot read is written again,
    // so nothing written before it is reclaimed.
    row(
        "wasmkeep-reclaim 1",
        m(0, 16),
        Rule::Local,
        "a_reclaim_marker_of_a_later_form_is_written_again",
    ),
    // The bucket root's id, written once, create-only, without a gate:
    // only 0.16.1 and later nodes read it, and a node that cannot read it
    // reclaims nothing.
    row(
        "wasmkeep-reclaim-root 1",
        m(0, 16),
        Rule::Frozen,
        "a_reclaim_root_of_a_later_form_is_refused",
    ),
    // A history object sealed for an app that opted in (ADR 0051): opened by
    // a node's restore and by the CLI, and sealed by every writer of a node's
    // (`wasmkeep-server`'s `cluster::sealing`). `since` is the minor whose `.0`
    // lets an app be sealed. 0.19 has the readers and most of the writers, and
    // serves no such app. The word also covers a node that has no secrets key: it
    // announces it at no version.
    row(
        "wasmkeep-sealed 1",
        STATE_SEALING_RELEASE,
        Rule::Gate(&[crate::sealed_state::WORD]),
        "a_sealed_object_of_a_later_form_is_refused",
    ),
    // An app's data key, wrapped, with its reservation and `current` beside
    // it under `formats/<tenant>/<app>/state-keys/` (ADR 0051): written by
    // `wasmkeep-server`'s `state_keys`, whose `operate` asks this row and the
    // one above, and refuses until [`STATE_SEALING_BUILT`]. `since`
    // changes as the row above says.
    row(
        "wasmkeep-state-key 1",
        STATE_SEALING_RELEASE,
        Rule::Gate(&[crate::sealed_state::WORD]),
        "a_wrapped_key_of_a_later_form_is_refused",
    ),
    // The furthest `state-keys/current` this node saw of an encrypted app, in
    // its data directory (ADR 0051, section 8). An older binary does not read
    // it; one that a node cannot read refuses the app until the operator
    // removes the file.
    row(
        "wasmkeep-state-seen 1",
        m(0, 19),
        Rule::Local,
        "a_seen_line_of_a_later_form_refuses_the_app",
    ),
];

/// Whether this build seals the state of an app that opts in (ADR 0051):
/// every reader and every writer of history, on a node and in the CLI, does.
/// Until then `wasmkeep state seal` and `wasmkeep state rotate-key` refuse, and
/// a node serves no app that is sealed. Set by the change that opens the gate, in
/// a minor version's first release, and by nothing else: there is no flag or
/// setting that turns it on.
pub const STATE_SEALING_BUILT: bool = false;

/// The release that seals state: the `since` of the rows `wasmkeep-sealed 1`,
/// `wasmkeep-state-key 1` and `backup run format 3`, and always above this build's
/// version while [`STATE_SEALING_BUILT`] is off (a test holds both). It has no
/// number yet, and this one is none that a release could have: whoever opens the
/// gate puts the real one here. What a person reads says [`sealing_release`].
pub const STATE_SEALING_RELEASE: Minor = m(0, 1000);

/// [`STATE_SEALING_RELEASE`] in words.
#[must_use]
pub fn sealing_release() -> String {
    if STATE_SEALING_BUILT {
        format!("WasmKeep {STATE_SEALING_RELEASE}")
    } else {
        "a later release of WasmKeep".into()
    }
}

/// The row of [`FORMATS`] named `name`.
pub fn format(name: &str) -> Option<&'static Format> {
    FORMATS.iter().find(|f| f.name == name)
}

/// The deploy manifest's row for format `number` (1 to 10 today).
pub fn manifest_format(number: u8) -> Option<&'static Format> {
    format(&format!("wasmkeep-manifest {number}"))
}

/// Why a writer may not write a format now ([`gate`]).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Blocked {
    /// The app's floor is below the version that introduced the format:
    /// its upgrade is not finalized.
    #[error(
        "{format} needs every node at {needs} or later, and this app's upgrade floor is {floor}: \
         once every node runs {needs}, run `wasmkeep cluster upgrade finalize`"
    )]
    Floor {
        /// The format.
        format: &'static str,
        /// The version that introduced it.
        needs: Minor,
        /// The floor in force.
        floor: Minor,
    },
    /// Live nodes of the app run a version from before the format: one
    /// that started while the floor was written and read it before the
    /// write.
    #[error(
        "{format} needs every live node at {needs} or later; older, or naming a version that \
         does not parse: {}. Stop or upgrade each",
        nodes.join(", ")
    )]
    OlderNodes {
        /// The format.
        format: &'static str,
        /// The version that introduced it.
        needs: Minor,
        /// The live nodes below it, each with its version.
        nodes: Vec<String>,
    },
    /// Live nodes of the app do not announce a word the format needs.
    #[error("{format} needs `{word}` on every live node; without it: {}", nodes.join(", "))]
    Nodes {
        /// The format.
        format: &'static str,
        /// The first word some live node lacks.
        word: &'static str,
        /// The live nodes without it, by id.
        nodes: Vec<String>,
    },
    /// The floor record is unreadable: nothing is written (fail closed).
    #[error("the app's upgrade floor is unreadable ({len} bytes); refusing to write")]
    FloorUnreadable {
        /// The record's length.
        len: usize,
    },
}

/// Why a version with a `peer-held` class may not be deployed now
/// ([`peer_held`], ADR 0046). Each names what to do.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PeerHeldBlocked {
    /// Live nodes of the app do not announce `witness`: `older` run a
    /// version before the word (each `id (version)`), `quiet` run one with
    /// it but do not announce it (no cluster listener, or the word
    /// withheld).
    #[error("{}", peer_held_nodes(older, quiet))]
    Nodes {
        /// Below the word's version, each `id (version)`.
        older: Vec<String>,
        /// At or above it, without the word, each `id (version)`.
        quiet: Vec<String>,
    },
    /// The app's floor is below the version of manifest 9.
    #[error(
        "a class with `writes = \"peer-held\"` (manifest format 9) needs the app's upgrade floor \
         at {needs}, and it is {floor}: every live node runs {needs} or later, so run `wasmkeep \
         cluster upgrade finalize`, then deploy again"
    )]
    Floor {
        /// The version that introduced manifest 9.
        needs: Minor,
        /// The floor in force.
        floor: Minor,
    },
    /// The app writes ownership records of version 1: a record that names
    /// a witness is version 3, which needs the recorded head.
    #[error(
        "a class with `writes = \"peer-held\"` needs the app to write ownership records with the \
         recorded head, and it writes version 1: run `wasmkeep app format --enable` while no \
         node of the app is live (stop them all, wait 40 s; a new app runs it before its first \
         node), then deploy again"
    )]
    Version1,
    /// The app's ownership-format setting is unreadable.
    #[error(
        "a class with `writes = \"peer-held\"` needs the app's ownership-format setting, and it \
         is unreadable ({len} bytes); refusing to write"
    )]
    FormatUnreadable {
        /// The setting's length.
        len: usize,
    },
    /// The rest of manifest 9's gate (its other words, an unreadable floor).
    #[error(transparent)]
    Gate(#[from] Blocked),
}

/// [`PeerHeldBlocked::Nodes`]'s sentence.
fn peer_held_nodes(older: &[String], quiet: &[String]) -> String {
    let mut out =
        "a class with `writes = \"peer-held\"` (manifest format 9) needs every live node \
                   of the app to announce `witness`"
            .to_owned();
    if !older.is_empty() {
        out.push_str(&format!(
            "; older nodes without it: {}. Upgrade each to {} or later (or stop it)",
            older.join(", "),
            PEER_HELD_SINCE
        ));
    }
    if !quiet.is_empty() {
        out.push_str(&format!(
            "; nodes that do not announce it: {}. Start each with a cluster listener (TLS) and \
             without `--no-witness` (or stop it)",
            quiet.join(", ")
        ));
    }
    out.push_str(", then deploy again");
    out
}

/// The version of manifest 9 and of the word `witness` (ADR 0046).
pub const PEER_HELD_SINCE: Minor = m(0, 12);

/// Whether a version with a `peer-held` class (manifest format 9, ADR
/// 0046) may be deployed now, from the app's floor, its live nodes and its
/// ownership-format setting as read. In this order, so that each refusal
/// names what blocks first: every live node of the app announcing
/// `witness` (a node of the version before is named, as is one that runs
/// this version without the word), the floor at the version of manifest 9,
/// the app on the recorded-head format, then the rest of the format's gate.
///
/// # Errors
/// What blocks, and what to do.
pub fn peer_held<'a>(
    floor: Result<Option<Minor>, floor::Unknown>,
    live: impl IntoIterator<Item = &'a NodeInfo> + Clone,
    format: Result<crate::app_format::AppFormat, crate::app_format::Unknown>,
) -> Result<(), PeerHeldBlocked> {
    let row =
        manifest_format(9).ok_or(PeerHeldBlocked::Gate(Blocked::FloorUnreadable { len: 0 }))?;
    let (mut older, mut quiet) = (Vec::new(), Vec::new());
    for n in live.clone() {
        if n.announces("witness") {
            continue;
        }
        let named = format!("{} ({})", n.id, n.version);
        match Minor::of_node_version(&n.version) {
            Some(v) if v >= row.since => quiet.push(named),
            _ => older.push(named),
        }
    }
    if !older.is_empty() || !quiet.is_empty() {
        return Err(PeerHeldBlocked::Nodes { older, quiet });
    }
    let in_force = floor::in_force(
        floor
            .clone()
            .map_err(|e| PeerHeldBlocked::Gate(Blocked::FloorUnreadable { len: e.len }))?,
    );
    if in_force < row.since {
        return Err(PeerHeldBlocked::Floor {
            needs: row.since,
            floor: in_force,
        });
    }
    match format {
        Ok(crate::app_format::AppFormat::RecordedHead) => {}
        Ok(crate::app_format::AppFormat::Version1) => return Err(PeerHeldBlocked::Version1),
        Err(e) => return Err(PeerHeldBlocked::FormatUnreadable { len: e.len }),
    }
    gate(row, floor, live)?;
    Ok(())
}

/// The version of manifest 10, of the `_connection` secrets scope and of
/// the word `connect` (ADR 0032, section 15).
pub const CONNECT_SINCE: Minor = m(0, 13);

/// Whether this build carries the connector itself: the `wasmkeep:connect`
/// host functions and the pool behind them (ADR 0032). A build that reads
/// manifest 10 and the `_connection` scope without them never announces
/// `connect`, and refuses to write either, naming [`CONNECTIONS_RELEASE`].
/// Set by the change that adds the host functions, and by nothing else:
/// there is no flag or setting that turns it on. This build carries them
/// (`wasmkeep-server`'s `connect` module).
pub const CONNECTIONS_BUILT: bool = true;

/// The release that carries connections, as a build without them names it
/// ([`ConnectionsBlocked::NotBuilt`]). Always above this build's version
/// while [`CONNECTIONS_BUILT`] is off (a test holds it there).
pub const CONNECTIONS_RELEASE: Minor = m(0, 13);

/// What a connection gate is asked about (ADR 0032, section 15), as its
/// refusal names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionUse {
    /// A version with a `connection` line (manifest 10).
    Deploy,
    /// A secrets set that gains its first `_connection` entry.
    Secrets,
    /// A component that imports an interface of `wasmkeep:connect`.
    Import,
}

impl std::fmt::Display for ConnectionUse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Deploy => "a version with a connection (`[connections]`, manifest format 10)",
            Self::Secrets => "a `_connection` secret (the URL of a connection)",
            Self::Import => "a component that imports `wasmkeep:connect`",
        })
    }
}

/// Why a connection may not be written now ([`connections`], ADR 0032,
/// section 15). Each names what to do; none names a URL or a part of one.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConnectionsBlocked {
    /// Live nodes of the app do not announce `connect`: `older` run a
    /// version before the word (each `id (version)`), `quiet` run one at
    /// or after it built without the connector.
    #[error("{}", connection_nodes(*what, older, quiet))]
    Nodes {
        /// What was asked.
        what: ConnectionUse,
        /// Below the word's version, each `id (version)`.
        older: Vec<String>,
        /// At or above it, without the word, each `id (version)`.
        quiet: Vec<String>,
    },
    /// This `wasmkeep` does not carry the connector.
    #[error(
        "{what} needs a `wasmkeep` that carries connections, and this one ({this}) does not \
         carry connections: they arrive with WasmKeep {release}. Nothing was written"
    )]
    NotBuilt {
        /// What was asked.
        what: ConnectionUse,
        /// This build's version.
        this: &'static str,
        /// [`CONNECTIONS_RELEASE`].
        release: Minor,
    },
    /// The app's floor is below the version of manifest 10.
    #[error(
        "{what} needs the app's upgrade floor at {needs}, and it is {floor}: once every node \
         runs {needs} or later, run `wasmkeep cluster upgrade finalize`, then try again"
    )]
    Floor {
        /// What was asked.
        what: ConnectionUse,
        /// The version that introduced manifest 10.
        needs: Minor,
        /// The floor in force.
        floor: Minor,
    },
    /// The rest of the format's gate (its other words, an unreadable
    /// floor).
    #[error(transparent)]
    Gate(#[from] Blocked),
}

/// [`ConnectionsBlocked::Nodes`]'s sentence.
fn connection_nodes(what: ConnectionUse, older: &[String], quiet: &[String]) -> String {
    let mut out = format!("{what} needs every live node of the app to announce `connect`");
    if !older.is_empty() {
        out.push_str(&format!(
            "; older nodes without it: {}. Upgrade each to {} or later (or stop it)",
            older.join(", "),
            CONNECT_SINCE.max(CONNECTIONS_RELEASE)
        ));
    }
    if !quiet.is_empty() {
        out.push_str(&format!(
            "; nodes whose build does not carry connections: {}. They arrive with \
             WasmKeep {CONNECTIONS_RELEASE}: run such a build on each (or stop it)",
            quiet.join(", ")
        ));
    }
    out.push_str(", then try again");
    out
}

/// Whether `what` may be written now (ADR 0032, section 15), from whether
/// the asking `wasmkeep` carries the connector (`built`: this build's is
/// [`CONNECTIONS_BUILT`]; `this` names its version), the app's floor and
/// its live nodes as read. In this order, so that each refusal names what
/// blocks first: every live node of the app announcing `connect` (a node
/// of a version before the word is named, as is one built without the
/// connector), this `wasmkeep` carrying it, the floor at the version of
/// manifest 10, then the rest of manifest 10's gate (the words of manifest
/// 8; a version with a connection needs `witness` only if it also has a
/// `peer-held` class, which [`peer_held`] checks).
///
/// Every live node counts, one run without the app's secrets included: it
/// still reads the manifest. A node run without the witness capability
/// does not block: `witness` is not among the words.
///
/// # Errors
/// What blocks, and what to do.
pub fn connections<'a>(
    what: ConnectionUse,
    built: bool,
    this: &'static str,
    floor: Result<Option<Minor>, floor::Unknown>,
    live: impl IntoIterator<Item = &'a NodeInfo> + Clone,
) -> Result<(), ConnectionsBlocked> {
    let (mut older, mut quiet) = (Vec::new(), Vec::new());
    for n in live.clone() {
        if n.announces("connect") {
            continue;
        }
        let named = format!("{} ({})", n.id, n.version);
        match Minor::of_node_version(&n.version) {
            Some(v) if v >= CONNECT_SINCE => quiet.push(named),
            _ => older.push(named),
        }
    }
    if !older.is_empty() || !quiet.is_empty() {
        return Err(ConnectionsBlocked::Nodes { what, older, quiet });
    }
    if !built {
        return Err(ConnectionsBlocked::NotBuilt {
            what,
            this,
            release: CONNECTIONS_RELEASE,
        });
    }
    let in_force = floor::in_force(
        floor
            .clone()
            .map_err(|e| Blocked::FloorUnreadable { len: e.len })?,
    );
    if in_force < CONNECT_SINCE {
        return Err(ConnectionsBlocked::Floor {
            what,
            needs: CONNECT_SINCE,
            floor: in_force,
        });
    }
    let row = match what {
        ConnectionUse::Secrets => &CONNECTION_SECRETS,
        ConnectionUse::Deploy | ConnectionUse::Import => {
            manifest_format(10).ok_or(Blocked::FloorUnreadable { len: 0 })?
        }
    };
    gate(row, floor, live)?;
    Ok(())
}

/// [`connections`] for a secrets write (ADR 0032, section 15): refused
/// only for a resulting set that has a `_connection` entry (`has`) when
/// the set before had none (`had`). A set that already has one is not
/// refused, as for `_front`: refusing would only block a repair. There is
/// no `--force`.
///
/// # Errors
/// What blocks, and what to do.
pub fn connection_secrets<'a>(
    had: bool,
    has: bool,
    built: bool,
    this: &'static str,
    floor: Result<Option<Minor>, floor::Unknown>,
    live: impl IntoIterator<Item = &'a NodeInfo> + Clone,
) -> Result<(), ConnectionsBlocked> {
    if had || !has {
        return Ok(());
    }
    connections(ConnectionUse::Secrets, built, this, floor, live)
}

/// The ids of the nodes among `live` that do not announce every word of
/// `words`: the one test behind every "all live nodes announce W".
pub fn without<'a>(words: &[&str], live: impl IntoIterator<Item = &'a NodeInfo>) -> Vec<String> {
    live.into_iter()
        .filter(|n| !words.iter().all(|w| n.announces(w)))
        .map(|n| n.id.clone())
        .collect()
}

/// Whether a writer may write `format` now (ADR 0043, section 2), from
/// the app's floor as read and the live nodes of the app. A gated format
/// needs both halves: the floor at or above the version that introduced
/// it (the node that was stopped when the gate opened), and every live
/// node able to read it (a node that started while the floor was
/// written, and a capability a node's configuration withholds). The
/// second half is the format's words and, for a format newer than the
/// first floor, the live nodes' versions too: a format gated on the floor
/// alone has no word to keep it from a live older node. A format without
/// a gate is written as it is.
///
/// # Errors
/// What blocks, naming the nodes.
pub fn gate<'a>(
    format: &Format,
    floor: Result<Option<Minor>, floor::Unknown>,
    live: impl IntoIterator<Item = &'a NodeInfo> + Clone,
) -> Result<(), Blocked> {
    let Rule::Gate(words) = format.rule else {
        return Ok(());
    };
    let floor = floor::in_force(floor.map_err(|e| Blocked::FloorUnreadable { len: e.len })?);
    if floor < format.since {
        return Err(Blocked::Floor {
            format: format.name,
            needs: format.since,
            floor,
        });
    }
    // Formats that exist in 0.8.1 keep their live words alone.
    if format.since > floor::ABSENT {
        let nodes: Vec<String> = live
            .clone()
            .into_iter()
            .filter(|n| Minor::of_node_version(&n.version).is_none_or(|v| v < format.since))
            .map(|n| format!("{} ({})", n.id, n.version))
            .collect();
        if !nodes.is_empty() {
            return Err(Blocked::OlderNodes {
                format: format.name,
                needs: format.since,
                nodes,
            });
        }
    }
    for word in words {
        let nodes = without(&[word], live.clone());
        if !nodes.is_empty() {
            return Err(Blocked::Nodes {
                format: format.name,
                word,
                nodes,
            });
        }
    }
    Ok(())
}

/// Whether `wasmkeep cluster forget` may leave its mark while it removes
/// a released lease of `app` (`tenant/app`): [`gate`] on the mark's row,
/// from the app's floor and its live nodes, read here at `now_ms`. Until
/// the app's upgrade to 0.9 is finalized a node of 0.8.1 may start under
/// that id, and it would write its lease over a mark it does not know.
///
/// The gate is per app, `app` being the one the released lease names,
/// while a node id is a key of the whole prefix (`nodes/<id>`). It says
/// nothing of the other apps under the prefix. Their nodes of 0.8.1 list
/// the mark and skip it (an unknown first line is no heartbeat to them).
/// But a node of 0.8.1 started under this very id for another app, one
/// that is not finalized, passes that app's floor and writes its lease
/// over the mark, which the command's delete then removes: the gap from
/// before the mark, for a node id moved between apps during the removal.
///
/// # Errors
/// The bucket did not answer. Inside: what blocks the mark.
pub async fn forget_gate<B: Bucket + Directory>(
    bucket: &B,
    app: &str,
    now_ms: u64,
    horizon_ms: u64,
) -> Result<Result<(), Blocked>, BucketError> {
    let (tenant, name) = app.split_once('/').unwrap_or((app, ""));
    let floor = bucket.get(&floor::relative_key(tenant, name)).await?;
    let floor = floor::decode(floor.as_ref().map(|(body, _)| body.as_slice()));
    // The floor first, alone: before the finalize the nodes are not
    // listed (a prefix that holds many released leases is why `forget`
    // is run).
    if let Err(blocked) = gate(&FORGOTTEN, floor.clone(), std::iter::empty()) {
        return Ok(Err(blocked));
    }
    let nodes = crate::membership::all_heartbeats(bucket).await?;
    let live = nodes
        .iter()
        .filter(|n| serves(n, app) && is_live(n, now_ms, horizon_ms));
    Ok(gate(&FORGOTTEN, floor, live))
}

/// Whether a writer of minor version `this` may write to an app at all
/// (ADR 0043, sections 3 and 5): not under a floor above its own version
/// ("this `wasmkeep` is older than the cluster"), not with an unreadable
/// floor, and not beside a live node outside its range.
///
/// # Errors
/// Why not, and which `wasmkeep` may write instead.
pub fn writer<'a>(
    this: Minor,
    floor: Result<Option<Minor>, floor::Unknown>,
    live: impl IntoIterator<Item = &'a NodeInfo>,
) -> Result<(), String> {
    match floor {
        Err(e) => {
            return Err(format!(
                "the app's upgrade floor is unreadable ({} bytes); refusing to write",
                e.len
            ));
        }
        Ok(Some(floor)) if floor > this => {
            return Err(format!(
                "this `wasmkeep` is older than the cluster: this app's upgrade was finalized at \
                 {floor} and this is {this}. Use a `wasmkeep` of {floor} or later, within one \
                 minor version of every live node"
            ));
        }
        Ok(_) => {}
    }
    let outside = skew(this, live);
    if outside.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "{}. Use a `wasmkeep` within one minor version of every live node, and not older \
             than the app's upgrade floor",
            outside.join("; ")
        ))
    }
}

/// The state of an app's upgrade (section 4), one per app.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    /// Every live node on the floor's minor version.
    OneVersion,
    /// Live nodes on two minor versions, next to each other.
    Mixed,
    /// Every live node on one minor version, the floor below it.
    FinalizePending,
    /// No node of the app is live: nothing to compare.
    NoLiveNode,
    /// A live node runs below the floor. Either it passed its floor reads
    /// before the floor was written and serves, or its read after its
    /// first lease write has had no answer and it keeps checking without
    /// serving: the bucket does not say which, the node's readiness does.
    BelowFloor,
    /// Something the skew check refuses, or an unreadable floor.
    Refused,
}

impl State {
    /// The state as `upgrade status` and `cluster status` print it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OneVersion => "one version",
            Self::Mixed => "mixed",
            Self::FinalizePending => "finalize pending",
            Self::NoLiveNode => "no live node",
            Self::BelowFloor => "node below the floor",
            Self::Refused => "refused",
        }
    }

    /// The exit code of `upgrade status` for this state: 0 when there is
    /// nothing to do, 3 while an upgrade is under way (or nothing is live
    /// to judge), 1 when something is wrong.
    pub fn exit_code(self) -> u8 {
        match self {
            Self::OneVersion => 0,
            Self::Mixed | Self::FinalizePending | Self::NoLiveNode => 3,
            Self::BelowFloor | Self::Refused => 1,
        }
    }
}

/// One registered node of an app, as `upgrade status` shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeVersion {
    /// The node's id.
    pub id: String,
    /// Its version line, as written.
    pub version: String,
    /// Its minor version; `None` if the line does not parse.
    pub minor: Option<Minor>,
    /// Whether its heartbeat is live.
    pub live: bool,
    /// Its node lease's state; `None` for a heartbeat from before node
    /// leases.
    pub lease: Option<crate::node_lease::NodeState>,
    /// Whether its lease proves its process stopped ([`Self::stopped`]).
    pub proven_stopped: bool,
}

impl NodeVersion {
    /// Whether its lease says its process stopped for sure: `released`
    /// (a clean stop), or `fenced` for longer than a lease's ttl plus
    /// grace after its last write (a fenced process stops at its next
    /// write, and acts no later than that). A lease still `live` but
    /// stale proves nothing: its node may be cut off or slow, and still
    /// act.
    pub fn stopped(&self) -> bool {
        self.proven_stopped
    }

    /// Whether it runs below `target`, or names a version that does not
    /// parse.
    fn older_than(&self, target: Minor) -> bool {
        self.minor.is_none_or(|v| v < target)
    }
}

/// One app's upgrade, as read ([`assess`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppUpgrade {
    /// The app, `tenant/app`.
    pub app: String,
    /// Its floor record: `Ok(None)` without one, `Err` with the length of
    /// a body this version cannot read.
    pub floor: Result<Option<Minor>, usize>,
    /// Its registered nodes, by id.
    pub nodes: Vec<NodeVersion>,
    /// Its state.
    pub state: State,
    /// The state in one sentence, naming nodes and versions.
    pub detail: String,
    /// The live nodes that block a finalize at the newest live version,
    /// by id.
    pub blocks: Vec<String>,
}

impl AppUpgrade {
    /// The floor in force (`0.8` without a record); `None` if unreadable.
    pub fn floor_in_force(&self) -> Option<Minor> {
        self.floor.ok().map(floor::in_force)
    }

    /// The floor as one word: `0.9`, `none (0.8)`, or `unreadable`.
    pub fn floor_text(&self) -> String {
        match self.floor {
            Ok(Some(floor)) => floor.to_string(),
            Ok(None) => format!("none ({})", floor::ABSENT),
            Err(len) => format!("unreadable ({len} bytes)"),
        }
    }

    /// The app's state and floor in one line, for `cluster status`.
    pub fn line(&self) -> String {
        format!(
            "{}: floor {}, {}: {}",
            self.app,
            self.floor_text(),
            self.state.as_str(),
            self.detail
        )
    }
}

fn named(nodes: &[&NodeVersion]) -> String {
    nodes
        .iter()
        .map(|n| format!("{} ({})", n.id, n.version))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The state of `app`'s upgrade (section 4) from its floor as read and
/// every heartbeat under the prefix (`nodes`; those of other apps are
/// ignored), with `now_ms` and `horizon_ms` deciding which are live.
pub fn assess(
    app: &str,
    floor: Result<Option<Minor>, floor::Unknown>,
    nodes: &[NodeInfo],
    now_ms: u64,
    horizon_ms: u64,
) -> AppUpgrade {
    let nodes: Vec<NodeVersion> = nodes
        .iter()
        .filter(|n| serves(n, app))
        .map(|n| NodeVersion {
            id: n.id.clone(),
            version: n.version.clone(),
            minor: Minor::of_node_version(&n.version),
            live: is_live(n, now_ms, horizon_ms),
            lease: n.lease,
            proven_stopped: match n.lease {
                Some(crate::node_lease::NodeState::Released) => true,
                // The default timings: one read cannot know a cluster's.
                Some(crate::node_lease::NodeState::Fenced) => {
                    let lease = crate::lease::LeaseConfig::default_safe();
                    now_ms.saturating_sub(n.written_at_ms)
                        >= lease.ttl_ms().saturating_add(lease.grace_ms())
                }
                _ => false,
            },
        })
        .collect();
    let floor = floor.map_err(|e| e.len);
    let live: Vec<&NodeVersion> = nodes.iter().filter(|n| n.live).collect();
    let unparsed: Vec<&NodeVersion> = live.iter().copied().filter(|n| n.minor.is_none()).collect();
    let mut minors: Vec<Minor> = live.iter().filter_map(|n| n.minor).collect();
    minors.sort();
    minors.dedup();
    let newest = minors.last().copied();
    let on = |minor: Minor| -> Vec<&NodeVersion> {
        live.iter()
            .copied()
            .filter(|n| n.minor == Some(minor))
            .collect()
    };
    let below = |minor: Minor| -> Vec<&NodeVersion> {
        live.iter()
            .copied()
            .filter(|n| n.minor.is_some_and(|v| v < minor))
            .collect()
    };
    let mut blocks: Vec<String> = unparsed.iter().map(|n| n.id.clone()).collect();
    if let Some(newest) = newest {
        blocks.extend(below(newest).iter().map(|n| n.id.clone()));
        // An older lease that is stale but neither released nor fenced
        // blocks too: it is not proof of a stop.
        blocks.extend(
            nodes
                .iter()
                .filter(|n| !n.live && !n.stopped() && n.older_than(newest))
                .map(|n| n.id.clone()),
        );
    }
    blocks.sort();
    let (state, detail) = match (floor, minors.as_slice()) {
        (Err(len), _) => (
            State::Refused,
            format!(
                "the floor record is unreadable ({len} bytes): no node starts and nothing is \
                 written until it is repaired"
            ),
        ),
        (Ok(_), _) if !unparsed.is_empty() => (
            State::Refused,
            format!(
                "live nodes name a version that does not parse: {}",
                named(&unparsed)
            ),
        ),
        (Ok(_), []) => (State::NoLiveNode, "no node of this app is live".to_owned()),
        (Ok(found), [oldest, ..]) if *oldest < floor::in_force(found) => {
            let floor = floor::in_force(found);
            (
                State::BelowFloor,
                format!(
                    "{} live below the floor {floor}. Such a node either passed its floor reads \
                     before the floor was written and serves, or got no answer on its floor \
                     read after its first lease write and keeps checking without serving (its \
                     readiness answer says which). Stop it; formats that need {floor} stay \
                     refused while it is live",
                    named(&below(floor))
                ),
            )
        }
        (Ok(_), [oldest, .., newest]) if !beside(*oldest, *newest) || minors.len() > 2 => (
            State::Refused,
            format!(
                "live nodes are more than one minor version apart ({}): each version runs only \
                 beside the one before and the one after",
                minors
                    .iter()
                    .map(|v| format!("{v} on {}", named(&on(*v))))
                    .collect::<Vec<_>>()
                    .join("; ")
            ),
        ),
        (Ok(_), [older, newer]) => (
            State::Mixed,
            format!(
                "{} on {older}, {} on {newer}",
                named(&on(*older)),
                named(&on(*newer))
            ),
        ),
        (Ok(found), [only]) if floor::in_force(found) < *only => (
            State::FinalizePending,
            format!(
                "every live node runs {only} and the floor is {}: run `wasmkeep cluster upgrade \
                 finalize` to end the upgrade (no node of an older version can start after it)",
                floor::in_force(found)
            ),
        ),
        (Ok(_), [only]) => (State::OneVersion, format!("every live node runs {only}")),
        // More than two versions: refused above.
        (Ok(_), _) => (State::Refused, "live nodes run several versions".to_owned()),
    };
    AppUpgrade {
        app: app.to_owned(),
        floor,
        nodes,
        state,
        detail,
        blocks,
    }
}

/// Why `finalize` wrote nothing (section 4, steps 1 to 3).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FinalizeRefusal {
    /// The floor is above the version that finalizes.
    #[error(
        "this `wasmkeep` is older than the cluster: the floor is already {floor} and this is \
         {target}"
    )]
    FloorAbove {
        /// The floor found.
        floor: Minor,
        /// The version that asked.
        target: Minor,
    },
    /// A live node runs a newer minor version.
    #[error(
        "live nodes run a newer version than this `wasmkeep` ({target}): {nodes}. Finalize with \
         that version's `wasmkeep`"
    )]
    NewerLive {
        /// The version that asked.
        target: Minor,
        /// The nodes, each with its version.
        nodes: String,
    },
    /// A live node runs an older minor version, or one that does not
    /// parse.
    #[error(
        "live nodes are older than {target}: {nodes}. Upgrade or stop each of them, then \
         finalize"
    )]
    OlderLive {
        /// The version that asked.
        target: Minor,
        /// The nodes, each with its version.
        nodes: String,
    },
    /// An older node is not live, but its lease was neither released
    /// nor fenced: stale is not stopped.
    #[error(
        "nodes older than {target} are not live, but their lease was never released, nor \
         fenced for longer than a lease's ttl plus grace: {nodes}. A stale lease is not proof \
         of a stop (the node may be cut off or slow, and \
         still act): run `wasmkeep cluster fence <id>` for each ({ids}), then finalize"
    )]
    OlderNotStopped {
        /// The version that asked.
        target: Minor,
        /// The nodes, each with its version.
        nodes: String,
        /// Their ids, to fence.
        ids: String,
    },
    /// No node of the app is live, and none is registered: nothing shows
    /// which version last ran it.
    #[error(
        "no node of this app is live or registered under this prefix: nothing shows which \
         version last ran it, so nothing is written. Start a node of the app on {target}, then \
         finalize"
    )]
    NoNode {
        /// The version that asked.
        target: Minor,
    },
    /// No node of the app is live, and objects under `nodes/` do not
    /// decode: each may be a node of any app, of a version this one
    /// cannot read.
    #[error(
        "no node of this app is live, and objects under `nodes/` do not decode: {keys}. Each \
         may be a node of this app, of a version this `wasmkeep` cannot read, so a finalize \
         without a live node is refused while one is there. Start a node of the app on \
         {target} and finalize, or delete each object from the bucket by hand once you know \
         no running node writes it"
    )]
    Undecodable {
        /// The version that asked.
        target: Minor,
        /// The keys, comma-separated.
        keys: String,
    },
    /// No node of the app is live, and a lease of the target version or a
    /// later one is neither released nor fenced: stale is not stopped.
    #[error(
        "no node of this app is live, and leases were never released, nor fenced for longer \
         than a lease's ttl plus grace: {nodes}. Without a live node, every lease of the app \
         must prove its node stopped: run `wasmkeep cluster fence <id>` for each ({ids}), \
         wait 15 s, then finalize"
    )]
    NotStopped {
        /// The nodes, each with its version.
        nodes: String,
        /// Their ids, to fence.
        ids: String,
    },
    /// No node of the app is live, and a stopped lease names a version
    /// older than the target (or one that does not parse): the app may
    /// last have run there. The way out depends on the lease's state:
    /// `cluster forget` removes a released lease, never a fenced one.
    #[error("{}", older_stopped(*.target, .nodes, .released, .fenced))]
    OlderStopped {
        /// The version that asked.
        target: Minor,
        /// The nodes, each with its version.
        nodes: String,
        /// The ids of those whose lease is released, comma-separated.
        released: String,
        /// The ids of those whose lease is fenced, comma-separated.
        fenced: String,
    },
    /// The floor record is unreadable.
    #[error("the app's upgrade floor is unreadable ({len} bytes); nothing written")]
    Unreadable {
        /// The record's length.
        len: usize,
    },
    /// The bucket did not answer.
    #[error("bucket: {0}")]
    Bucket(String),
}

/// The message of [`FinalizeRefusal::OlderStopped`]: one way out per
/// lease state.
fn older_stopped(target: Minor, nodes: &str, released: &str, fenced: &str) -> String {
    let mut out = format!(
        "no node of this app is live, and stopped nodes name a version older than {target}: \
         {nodes}. Without a live node, every lease of the app must name {target} or a later \
         version."
    );
    if !released.is_empty() {
        out.push_str(&format!(
            " Released ({released}): start the app once on {target} (a node started under its \
             id replaces its lease), then finalize; or, for a node that will not serve the app \
             again, remove its lease with `wasmkeep cluster forget <id>`."
        ));
    }
    if !fenced.is_empty() {
        out.push_str(&format!(
            " Fenced ({fenced}), which `cluster forget` does not remove: start a node of the app \
             on {target} and finalize while it is live, or start a node of {target} under that \
             id to replace its lease."
        ));
    }
    out.push_str(" Or delete the app.");
    out
}

/// What `finalize` would do, or did, to an app's floor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Finalize {
    /// The floor is already at the target: nothing to write.
    Already(Minor),
    /// The floor goes from this (`None`: no record) to the target.
    Raise(Option<Minor>, Minor),
}

/// Steps 1 to 3 of `finalize` (section 4), from what was read: the floor
/// already at `target` passes at once (the command is idempotent);
/// otherwise every live node of the app must run `target`, and every
/// older node must have stopped for sure: its lease `released` or
/// `fenced`, not merely stale.
///
/// With no node of the app live (the offline finalize, decided on
/// 2026-11-27), the app's registered leases are the only record of the
/// version that last ran it: at least one, every one stopped for sure
/// and naming `target` or a later version, and no object under `nodes/`
/// that does not decode (`unread`, its keys: it may be a node of this
/// app that this version cannot read).
///
/// # Errors
/// The precondition that fails, naming the nodes.
pub fn finalize_check(
    target: Minor,
    status: &AppUpgrade,
    unread: &[&str],
) -> Result<Finalize, FinalizeRefusal> {
    let found = status
        .floor
        .map_err(|len| FinalizeRefusal::Unreadable { len })?;
    match found {
        Some(floor) if floor == target => return Ok(Finalize::Already(floor)),
        Some(floor) if floor > target => {
            return Err(FinalizeRefusal::FloorAbove { floor, target });
        }
        _ => {}
    }
    let live: Vec<&NodeVersion> = status.nodes.iter().filter(|n| n.live).collect();
    let newer: Vec<&NodeVersion> = live
        .iter()
        .copied()
        .filter(|n| n.minor.is_some_and(|v| v > target))
        .collect();
    if !newer.is_empty() {
        return Err(FinalizeRefusal::NewerLive {
            target,
            nodes: named(&newer),
        });
    }
    let older: Vec<&NodeVersion> = live
        .iter()
        .copied()
        .filter(|n| n.minor.is_none_or(|v| v < target))
        .collect();
    if !older.is_empty() {
        return Err(FinalizeRefusal::OlderLive {
            target,
            nodes: named(&older),
        });
    }
    let stale: Vec<&NodeVersion> = status
        .nodes
        .iter()
        .filter(|n| !n.live && !n.stopped() && n.older_than(target))
        .collect();
    if !stale.is_empty() {
        return Err(FinalizeRefusal::OlderNotStopped {
            target,
            nodes: named(&stale),
            ids: stale
                .iter()
                .map(|n| n.id.as_str())
                .collect::<Vec<_>>()
                .join(", "),
        });
    }
    if live.is_empty() {
        offline_check(target, status, unread)?;
    }
    Ok(Finalize::Raise(found, target))
}

/// The offline finalize ([`finalize_check`] with no live node).
fn offline_check(
    target: Minor,
    status: &AppUpgrade,
    unread: &[&str],
) -> Result<(), FinalizeRefusal> {
    let ids = |nodes: &[&NodeVersion]| {
        nodes
            .iter()
            .map(|n| n.id.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    };
    if status.nodes.is_empty() {
        return Err(FinalizeRefusal::NoNode { target });
    }
    if !unread.is_empty() {
        return Err(FinalizeRefusal::Undecodable {
            target,
            keys: unread.join(", "),
        });
    }
    let running: Vec<&NodeVersion> = status.nodes.iter().filter(|n| !n.stopped()).collect();
    if !running.is_empty() {
        return Err(FinalizeRefusal::NotStopped {
            nodes: named(&running),
            ids: ids(&running),
        });
    }
    let older: Vec<&NodeVersion> = status
        .nodes
        .iter()
        .filter(|n| n.older_than(target))
        .collect();
    if !older.is_empty() {
        let in_state = |state| {
            let of: Vec<&NodeVersion> = older
                .iter()
                .copied()
                .filter(|n| n.lease == Some(state))
                .collect();
            ids(&of)
        };
        return Err(FinalizeRefusal::OlderStopped {
            target,
            nodes: named(&older),
            released: in_state(crate::node_lease::NodeState::Released),
            fenced: in_state(crate::node_lease::NodeState::Fenced),
        });
    }
    Ok(())
}

/// Reads `tenant/app`'s floor and every heartbeat, and assesses them.
///
/// # Errors
/// The bucket did not answer.
pub async fn read_status<B: Bucket + Directory>(
    bucket: &B,
    tenant: &str,
    app: &str,
    now_ms: u64,
    horizon_ms: u64,
) -> Result<AppUpgrade, BucketError> {
    let nodes = crate::membership::all_heartbeats(bucket).await?;
    status_of(
        bucket,
        &format!("{tenant}/{app}"),
        &nodes,
        now_ms,
        horizon_ms,
    )
    .await
}

/// `app`'s floor, read, and its state among `nodes` (every heartbeat
/// under the prefix, read already).
///
/// # Errors
/// The bucket did not answer.
pub async fn status_of<B: Bucket>(
    bucket: &B,
    app: &str,
    nodes: &[NodeInfo],
    now_ms: u64,
    horizon_ms: u64,
) -> Result<AppUpgrade, BucketError> {
    let floor = read_floor(bucket, app).await?;
    Ok(assess(app, floor, nodes, now_ms, horizon_ms))
}

async fn read_floor<B: Bucket>(
    bucket: &B,
    app: &str,
) -> Result<Result<Option<floor::Minor>, floor::Unknown>, BucketError> {
    let (tenant, name) = app.split_once('/').unwrap_or((app, ""));
    let floor = bucket.get(&floor::relative_key(tenant, name)).await?;
    Ok(floor::decode(
        floor.as_ref().map(|(body, _)| body.as_slice()),
    ))
}

/// The apps `nodes` name, sorted: those with registered nodes.
pub fn apps_of(nodes: &[NodeInfo]) -> Vec<String> {
    let mut apps: Vec<String> = nodes
        .iter()
        .map(|n| n.app.clone())
        .filter(|app| {
            app.split_once('/')
                .is_some_and(|(t, a)| !t.is_empty() && !a.is_empty())
        })
        .collect();
    apps.sort();
    apps.dedup();
    apps
}

/// The state of every app that has registered nodes under the prefix
/// (or of `only`, `tenant/app`, whether it has any), from one listing of
/// the heartbeats and one read of each app's floor.
///
/// # Errors
/// The bucket did not answer.
pub async fn read_statuses<B: Bucket + Directory>(
    bucket: &B,
    only: Option<&str>,
    now_ms: u64,
    horizon_ms: u64,
) -> Result<Vec<AppUpgrade>, BucketError> {
    if let Some(app) = only {
        // Node keys carry no app name: all bodies are needed to discover
        // this app's nodes. Only its floor is read, alongside that discovery.
        let (nodes, floor) = futures_util::try_join!(
            crate::membership::all_heartbeats(bucket),
            read_floor(bucket, app),
        )?;
        return Ok(vec![assess(app, floor, &nodes, now_ms, horizon_ms)]);
    }
    let nodes = crate::membership::all_heartbeats(bucket).await?;
    let mut out: Vec<_> = futures_util::stream::iter(apps_of(&nodes).into_iter().map(|app| {
        let nodes = &nodes;
        async move { status_of(bucket, &app, nodes, now_ms, horizon_ms).await }
    }))
    .buffer_unordered(32)
    .try_collect()
    .await?;
    out.sort_by(|a, b| a.app.cmp(&b.app));
    Ok(out)
}

/// The apps that have registered nodes under the prefix, sorted: what
/// `finalize` and `upgrade status` cover when no app is named.
///
/// # Errors
/// The bucket did not answer.
pub async fn apps_with_nodes<B: Directory>(bucket: &B) -> Result<Vec<String>, BucketError> {
    Ok(apps_of(&crate::membership::all_heartbeats(bucket).await?))
}

/// Steps 1 to 3 of `finalize` for one app (section 4), writing nothing:
/// one listing of `nodes/` (the objects that do not decode kept), the
/// app's floor, and [`finalize_check`]. What `finalize` without `--yes`
/// prints, and what [`finalize_write`] writes.
///
/// # Errors
/// A precondition failed, or the bucket did not answer.
pub async fn finalize_plan<B: Bucket + Directory>(
    bucket: &B,
    tenant: &str,
    app: &str,
    target: Minor,
    now_ms: u64,
    horizon_ms: u64,
) -> Result<Finalize, FinalizeRefusal> {
    let bucket_failed = |e: BucketError| FinalizeRefusal::Bucket(e.to_string());
    let listed = list_nodes(bucket).await.map_err(bucket_failed)?;
    let status = status_of(
        bucket,
        &format!("{tenant}/{app}"),
        &listed.nodes,
        now_ms,
        horizon_ms,
    )
    .await
    .map_err(bucket_failed)?;
    let unread: Vec<&str> = listed.unread.iter().map(|(key, _)| key.as_str()).collect();
    finalize_check(target, &status, &unread)
}

/// Steps 1 to 4 of `finalize` for one app (section 4): checks the floor
/// and the nodes as read at `now_ms` ([`finalize_plan`]), then raises the
/// floor to `target` by conditional write. The caller then waits one
/// start check and calls [`finalize_confirm`]: the second listing is not
/// optional, with or without a live node.
///
/// # Errors
/// A precondition failed (nothing written), or the bucket did not answer.
pub async fn finalize_write<B: Bucket + Directory>(
    bucket: &B,
    tenant: &str,
    app: &str,
    target: Minor,
    now_ms: u64,
    horizon_ms: u64,
) -> Result<Finalize, FinalizeRefusal> {
    let plan = finalize_plan(bucket, tenant, app, target, now_ms, horizon_ms).await?;
    if let Finalize::Raise(..) = plan {
        match floor::raise(bucket, &floor::relative_key(tenant, app), target).await {
            // A lost race was read again: another finalize got there.
            Ok(floor::Raised::Kept(floor)) if floor == target => {
                return Ok(Finalize::Already(floor));
            }
            Ok(floor::Raised::Kept(floor)) => {
                return Err(FinalizeRefusal::FloorAbove { floor, target });
            }
            Ok(_) => {}
            Err(floor::RaiseError::Unreadable { len, .. }) => {
                return Err(FinalizeRefusal::Unreadable { len });
            }
            Err(floor::RaiseError::Bucket(e)) => return Err(FinalizeRefusal::Bucket(e)),
        }
    }
    Ok(plan)
}

/// What the listing after a finalize found (section 4, steps 5 and 6).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Confirmed {
    /// Nodes below the floor that are live, or whose lease is stale but
    /// neither released nor fenced: each passed its floor reads before
    /// the floor was written, or has had no answer on its second read and
    /// keeps checking. An error: the floor stays, formats that need it
    /// stay refused while such a node is live, and it must be stopped (or
    /// fenced).
    pub late: Vec<NodeVersion>,
    /// Registered nodes of an older version whose lease is released or
    /// fenced. Not an error: such a node stops at its next start.
    pub stopped_older: Vec<NodeVersion>,
    /// The keys of the objects under `nodes/` that do not decode. An
    /// error, as `late` is: each may be a node of this app, of a version
    /// this one cannot read, that the floor cannot be shown to stop. The
    /// floor stays.
    pub unread: Vec<String>,
}

/// Step 5 of `finalize` (section 4): the listing after the floor is
/// written and one start check has passed. It closes the race the floor's
/// readers leave open: a node whose first lease write landed after the
/// first listing and whose second floor read came before the write.
///
/// # Errors
/// The bucket did not answer.
pub async fn finalize_confirm<B: Bucket + Directory>(
    bucket: &B,
    tenant: &str,
    app: &str,
    target: Minor,
    now_ms: u64,
    horizon_ms: u64,
) -> Result<Confirmed, BucketError> {
    // One listing with the objects that do not decode, as the first.
    let listed = list_nodes(bucket).await?;
    let status = status_of(
        bucket,
        &format!("{tenant}/{app}"),
        &listed.nodes,
        now_ms,
        horizon_ms,
    )
    .await?;
    let older = |n: &&NodeVersion| n.older_than(target);
    Ok(Confirmed {
        unread: listed.unread.into_iter().map(|(key, _)| key).collect(),
        late: status
            .nodes
            .iter()
            .filter(|n| n.live || !n.stopped())
            .filter(older)
            .cloned()
            .collect(),
        stopped_older: status
            .nodes
            .iter()
            .filter(|n| !n.live && n.stopped())
            .filter(older)
            .cloned()
            .collect(),
    })
}

/// How long `finalize` waits before its second listing (section 4, step
/// 5): one start check, a lease's ttl plus grace, plus a heartbeat
/// horizon. A node that was starting when the floor was written has by
/// then stopped itself at its second read, or shows as live.
pub fn finalize_wait_ms(lease: &crate::lease::LeaseConfig, horizon_ms: u64) -> u64 {
    lease
        .ttl_ms()
        .saturating_add(lease.grace_ms())
        .saturating_add(horizon_ms)
}

/// What one listing of [`NODES_PREFIX`] says about `app` for a starting
/// node: the heartbeats that decode, and the bodies that do not.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Listed {
    /// Every heartbeat that decodes, of any app.
    pub nodes: Vec<NodeInfo>,
    /// The objects that do not decode as a heartbeat, key and body: a
    /// version this one cannot read may write them.
    pub unread: Vec<(String, Vec<u8>)>,
}

impl Listed {
    /// Whether any node is registered for `app`, live or not, the node
    /// `but` left out. An object that does not decode counts: it cannot
    /// be shown to belong to another app.
    pub fn registered(&self, app: &str, but: &str) -> bool {
        self.nodes.iter().any(|n| serves(n, app) && n.id != but)
            || self
                .unread
                .iter()
                .any(|(key, _)| key != &format!("{NODES_PREFIX}{but}"))
    }

    /// [`Self::registered`] for the node `id` of minor version `this`
    /// that is starting: its own earlier lease is left out only when it
    /// names `this` version or a later one. One that names an older
    /// version (or none that parses) is the app's own past: a node
    /// restarted in place on a newer binary is not the first node of a
    /// new app.
    pub fn registered_at_start(&self, app: &str, id: &str, this: Minor) -> bool {
        self.registered(app, id)
            || self.nodes.iter().any(|n| {
                n.id == id
                    && serves(n, app)
                    && Minor::of_node_version(&n.version).is_none_or(|v| v < this)
            })
    }

    /// The objects of `self` that do not decode and that `earlier` held
    /// with another body, or not at all: rewritten between two listings,
    /// so a node this version cannot read is running (section 5).
    pub fn rewritten<'a>(&'a self, earlier: &Self) -> Vec<&'a str> {
        self.unread
            .iter()
            .filter(|(key, body)| {
                earlier
                    .unread
                    .iter()
                    .find(|(k, _)| k == key)
                    .is_none_or(|(_, was)| was != body)
            })
            .map(|(key, _)| key.as_str())
            .collect()
    }
}

/// One listing of the heartbeats, undecodable objects kept ([`Listed`]).
///
/// # Errors
/// The bucket did not answer.
pub async fn list_nodes<D: Directory>(directory: &D) -> Result<Listed, BucketError> {
    let mut listed = Listed::default();
    for (key, body) in directory.list(NODES_PREFIX).await? {
        // As `all_heartbeats`: a heartbeat speaks for the node its key
        // names, with a valid id.
        match NodeInfo::decode(&body).filter(|n| {
            key == format!("{NODES_PREFIX}{}", n.id)
                && crate::membership::validate_node_id(&n.id).is_ok()
        }) {
            Some(node) => listed.nodes.push(node),
            // An operator's fence over no object names no node and is
            // written once: not a heartbeat, and not a running node.
            None if crate::node_lease::NodeLeaseObject::decode(&body)
                .is_some_and(|o| crate::node_lease::created_fence(&o)) => {}
            // The mark of a `cluster forget`: not a node, and no version
            // this one cannot read wrote it.
            None if crate::node_lease::forgotten(&body).is_some() => {}
            None => listed.unread.push((key, body)),
        }
    }
    listed.nodes.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(listed)
}

/// Who creates a fresh app's floor ([`born_finalized`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FirstWriter<'a> {
    /// A starting node, by its id: an app served without a deploy, or
    /// one whose first deploy wrote no floor.
    Node(&'a str),
    /// The app's first deploy.
    Deploy,
}

/// What [`born_finalized`] found.
#[cfg(feature = "object-store")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Born {
    /// The app held nothing: its floor was created at this version.
    Created(Minor),
    /// The floor was created at this version, and the listing after the
    /// create shows these nodes of the app below it, live or not stopped
    /// for sure: each started between the listing and the create. As
    /// after a finalize, the floor stays and each must be stopped.
    Late {
        /// The floor created.
        floor: Minor,
        /// The nodes, each with its version.
        nodes: String,
    },
    /// The app has a floor already (or another writer created it first).
    HasFloor,
    /// Nothing written, for this reason: the app is not fresh, or no
    /// floor may be chosen for it yet.
    NotFresh(&'static str),
}

/// The floor the first writer of a fresh app creates (ADR 0043, section
/// 3): its first deploy, or its first node. From the writer's minor
/// version (`cli`: the `wasmkeep` that deploys, or the node that starts)
/// and the other live nodes under the bucket prefix, of every app (a new
/// app has no node of its own yet, and the nodes that will serve it are
/// most likely those that serve the others). `None`: no floor is
/// written, and the app stays on the floor that no record means until a
/// `finalize`.
///
/// - No other live node under the prefix: the writer's own version.
/// - A live node whose version does not parse: none.
/// - Otherwise the lower of the CLI's version and the lowest live
///   version, so no live node is shut out of the new app; none when that
///   is not above what no record already means.
pub fn deploy_floor<'a>(
    cli: Minor,
    live_on_prefix: impl IntoIterator<Item = &'a NodeInfo>,
) -> Option<Minor> {
    let mut lowest = None;
    for node in live_on_prefix {
        let minor = Minor::of_node_version(&node.version)?;
        lowest = Some(lowest.map_or(minor, |l: Minor| l.min(minor)));
    }
    match lowest {
        None => Some(cli),
        Some(lowest) => Some(cli.min(lowest)).filter(|floor| *floor > floor::ABSENT),
    }
}

/// A fresh app is born finalized (ADR 0043, section 3): the first writer
/// into an app that never ran creates its floor, by conditional create,
/// so a new app needs no `finalize` before its first gated deploy. `this`
/// is the writer's minor version; a heartbeat is live for `horizon_ms`
/// at `now_ms`.
///
/// An app never ran when it has no floor record, no registered node, no
/// tombstone and nothing under `state/<tenant>/<app>/`.
///
/// - **No registered node.** An object under `nodes/` that does not
///   decode counts as one. A starting node leaves its own earlier lease
///   out only if that lease names its own version or a later one
///   ([`Listed::registered_at_start`]).
/// - **A deploy** (`apps/<tenant>/<app>/current`) makes the app one that
///   ran for the deploy that writes it, which is then not the first. A
///   starting node ignores it: with `serve --app` a node always starts
///   after a deploy, and the deploy may have written no floor
///   ([`deploy_floor`]). An app with a deploy, no state and no other
///   registered node has nothing a node of the version before could
///   lose.
/// - "No node registered" alone is not proof: an app whose node leases
///   were all removed with `cluster forget` still has its state, and
///   creating its floor would end the way back without a `finalize`.
/// - Secrets set before the first deploy, or the uploads of a deploy
///   that never finished, do not make an app one that ran.
///
/// Both writers create the floor [`deploy_floor`] gives for their own
/// version and the other live nodes under the prefix: their own version
/// when none is live, never above the lowest live one, and none when
/// that is not above what no record means. After the create the nodes
/// are listed again ([`Born::Late`]).
///
/// # Errors
/// The bucket did not answer: nothing is concluded, and the caller goes
/// on without a floor.
#[cfg(feature = "object-store")]
pub async fn born_finalized(
    bucket: &crate::object_store::ObjectStoreBucket,
    tenant: &str,
    app: &str,
    by: FirstWriter<'_>,
    this: Minor,
    now_ms: u64,
    horizon_ms: u64,
) -> Result<Born, BucketError> {
    let key = floor::relative_key(tenant, app);
    if bucket.get(&key).await?.is_some() {
        return Ok(Born::HasFloor);
    }
    let served = format!("{tenant}/{app}");
    let listed = list_nodes(bucket).await?;
    let registered = match by {
        FirstWriter::Node(id) => listed.registered_at_start(&served, id, this),
        FirstWriter::Deploy => listed.registered(&served, ""),
    };
    if registered {
        return Ok(Born::NotFresh("a node is registered for it"));
    }
    if bucket
        .get(&format!("apps/{served}/deleted"))
        .await?
        .is_some()
    {
        return Ok(Born::NotFresh("it was deleted"));
    }
    if by == FirstWriter::Deploy
        && bucket
            .get(&format!("apps/{served}/current"))
            .await?
            .is_some()
    {
        return Ok(Born::NotFresh("it has a deploy"));
    }
    if bucket.any_key(&format!("state/{served}")).await? {
        return Ok(Born::NotFresh("it has state"));
    }
    // One rule for both writers: never above the lowest version live
    // under the prefix, the writer itself left out. A node that is the
    // first of its app beside older nodes of other apps would otherwise
    // shut them out of it, as a deploy would.
    let own = match by {
        FirstWriter::Node(id) => id,
        FirstWriter::Deploy => "",
    };
    let live = listed
        .nodes
        .iter()
        .filter(|n| n.id != own && is_live(n, now_ms, horizon_ms));
    let Some(target) = deploy_floor(this, live) else {
        return Ok(Born::NotFresh(
            "the live nodes under the prefix run a version at or below the floor that no \
             record means, or one that does not parse",
        ));
    };
    match bucket.create(&key, floor::encode(target)).await {
        Ok(_) => {}
        Err(BucketError::Conflict) => return Ok(Born::HasFloor),
        Err(e) => return Err(e),
    }
    // As `finalize` lists again after its write: a node of the app that
    // started between the listing above and the create never saw the
    // floor.
    match older_nodes(bucket, &served, target, own, now_ms, horizon_ms)
        .await?
        .not_stopped
    {
        None => Ok(Born::Created(target)),
        Some(nodes) => Ok(Born::Late {
            floor: target,
            nodes,
        }),
    }
}

/// The registered nodes of an app below a floor ([`older_nodes`]), each
/// with its version.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Older {
    /// Those that are live or not stopped for sure: a lease still `live`
    /// (stale or not), or one fenced too recently.
    pub not_stopped: Option<String>,
    /// Those stopped for sure (`released`, or fenced for long enough):
    /// under the floor they cannot come back on their version.
    pub stopped: Option<String>,
}

/// One listing of `nodes/`: the nodes of `served` below `floor`, `own`
/// left out. What `finalize`, a first deploy and a whole-app restore ask
/// before and after a floor write.
///
/// # Errors
/// The bucket did not answer.
pub async fn older_nodes<D: Directory>(
    bucket: &D,
    served: &str,
    floor: Minor,
    own: &str,
    now_ms: u64,
    horizon_ms: u64,
) -> Result<Older, BucketError> {
    let listed = assess(
        served,
        Ok(Some(floor)),
        &list_nodes(bucket).await?.nodes,
        now_ms,
        horizon_ms,
    );
    let (not_stopped, stopped): (Vec<&NodeVersion>, Vec<&NodeVersion>) = listed
        .nodes
        .iter()
        .filter(|n| n.id != own && n.older_than(floor))
        .partition(|n| n.live || !n.stopped());
    Ok(Older {
        not_stopped: (!not_stopped.is_empty()).then(|| named(&not_stopped)),
        stopped: (!stopped.is_empty()).then(|| named(&stopped)),
    })
}

/// What a whole-app restore does with the target's floor
/// ([`restore_floor`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreFloor {
    /// Nothing to write: the target's floor, or none, is enough.
    Keep,
    /// Raise the target's floor to this: the floor the backup carries.
    Raise(Minor),
    /// The backup carries no floor and a manifest it brings needs one:
    /// create this, the floor a first deploy would create
    /// ([`deploy_floor`]), if the target app is new (no deploy and no
    /// registered node: the caller checks, and refuses otherwise).
    CreateIfNew(Minor),
}

/// What a gated manifest format carries, for a refusal that names it.
fn manifest_content(name: &str) -> &'static str {
    match name {
        "wasmkeep-manifest 8" => "a per-class placement key, apart-from or spread",
        "wasmkeep-manifest 9" => "a `peer-held` class",
        "wasmkeep-manifest 10" => "a connection",
        _ => "a line older nodes cannot read",
    }
}

/// The floor a whole-app restore leaves in its target (ADR 0043, section
/// 3, "A restore"). An app's floor is only ever raised, across a restore
/// too: the target ends on the higher of the floor it has (`existing`)
/// and the floor the backup carries (`archived`), and nothing is written
/// when the target's is that already. The floor is the app's own: it is
/// raised whatever the nodes of other apps under the prefix run (as
/// `finalize` does; [`shut_out`] names those it keeps out of the app),
/// but never above the restoring `wasmkeep` (`this`), and the app is
/// never restored below the backup's floor.
///
/// A backup without a floor (one made before `0.9`, or of an app never
/// finalized) writes none, unless a manifest it brings needs one
/// (`needs`: the gated manifest format, among those the restore writes,
/// that the latest version introduced): then the floor is the one a
/// first deploy would create from the live nodes under the prefix
/// (`live_on_prefix`), for a new app only.
///
/// # Errors
/// Why the restore is refused, and what to do.
pub fn restore_floor<'a>(
    this: Minor,
    existing: Result<Option<Minor>, floor::Unknown>,
    archived: Option<Minor>,
    needs: Option<&Format>,
    live_on_prefix: impl IntoIterator<Item = &'a NodeInfo> + Clone,
) -> Result<RestoreFloor, String> {
    let existing = existing.map_err(|e| {
        format!(
            "the target app's upgrade floor is unreadable ({} bytes); refusing to write",
            e.len
        )
    })?;
    let mut plan = RestoreFloor::Keep;
    let mut floor = floor::in_force(existing);
    if let Some(archived) = archived.filter(|a| *a > floor) {
        if this < archived {
            return Err(format!(
                "this `wasmkeep` is older than the app in the backup: its upgrade was \
                 finalized at {archived} and this is {this}. Restore with a `wasmkeep` of \
                 {archived} or later"
            ));
        }
        plan = RestoreFloor::Raise(archived);
        floor = archived;
    }
    let Some(format) = needs.filter(|f| f.since > floor) else {
        return Ok(plan);
    };
    let needs = format.since;
    let what = format!(
        "the backup holds a version in {} ({}), which needs the app's upgrade floor at \
         {needs}, and the restored app's would be {floor}",
        format.name,
        manifest_content(format.name)
    );
    if existing.is_some() || archived.is_some() {
        return Err(format!(
            "{what}. Start the target's nodes on {needs}, run `wasmkeep cluster upgrade \
             finalize`, then restore again; or restore the state alone, in place, with \
             `--deploy keep`"
        ));
    }
    match deploy_floor(this, live_on_prefix.clone()) {
        Some(new) if new >= needs => Ok(RestoreFloor::CreateIfNew(new)),
        _ if this < needs => Err(format!(
            "{what}: this `wasmkeep` is {this}. Restore with a `wasmkeep` of {needs} or later"
        )),
        _ => Err(format!(
            "{what}: live nodes under the target prefix run an older version, or one that \
             does not parse, and a new app's floor is never above them: {}. Upgrade those \
             nodes to {needs} first, or restore into another prefix",
            shut_out(needs, "", live_on_prefix).join(", ")
        )),
    }
}

/// The nodes among `live_on_prefix` that a floor of `floor` for the app
/// `served` keeps out of it: those of other apps on an older version, or
/// one that does not parse, each as `id (app, version)`. They keep
/// serving their own apps.
pub fn shut_out<'a>(
    floor: Minor,
    served: &str,
    live_on_prefix: impl IntoIterator<Item = &'a NodeInfo>,
) -> Vec<String> {
    live_on_prefix
        .into_iter()
        .filter(|n| !serves(n, served))
        .filter(|n| Minor::of_node_version(&n.version).is_none_or(|v| v < floor))
        .map(|n| format!("{} ({}, {})", n.id, n.app, n.version))
        .collect()
}

/// Raises `tenant/app`'s floor to `to` for a whole-app restore, by
/// conditional write and only upward ([`floor::raise`]). The caller
/// lists the nodes before and after ([`older_nodes`]).
///
/// # Errors
/// The record is unreadable, or the bucket did not answer.
pub async fn restore_raise<B: Bucket>(
    bucket: &B,
    tenant: &str,
    app: &str,
    to: Minor,
) -> Result<(), floor::RaiseError> {
    floor::raise(bucket, &floor::relative_key(tenant, app), to)
        .await
        .map(drop)
}

#[cfg(test)]
mod tests;
