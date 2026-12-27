//! Connectors (ADR 0032): the external databases an app reaches through
//! `wasmkeep:connect`, over pools of connections the node keeps.
//!
//! The guest names a binding the deployed version declares; the node holds
//! the URL (a `_connection` secret, or a node's own file) and never hands
//! it to the guest. Each call:
//!
//! 1. is checked against the binding: declared, the caller's class listed,
//!    a URL set, the statement allowed and the request within its limits.
//!    Nothing is sent otherwise.
//! 2. takes a connection from the binding's pool ([`pool`]): one pool per
//!    app and binding, shared by that app's actors and front and by nothing
//!    else, never more than `pool` connections open at once.
//! 3. opens a connection only to an address the [`ConnectPolicy`] allows,
//!    checked on the address actually connected to, after the host
//!    resolved the name itself ([`policy`]): for every endpoint tried,
//!    whether a host of the URL's list or one the kind learned
//!    ([`endpoints`]).
//! 4. runs the statements with the extended protocol ([`wire`]), reading the
//!    answer under its row and byte caps, and resets the connection with
//!    `DISCARD ALL` before it goes back to the pool; or the Redis commands
//!    over RESP2 ([`redis`]), under the same caps (nodes for rows); or
//!    MySQL's prepared statements over its binary protocol ([`mysql`]),
//!    resetting the session with `COM_RESET_CONNECTION`; or a NATS publish
//!    or request ([`nats`]), each a message and a `PING` read to its
//!    `PONG`, a reply taken only on the call's own subject. A connection
//!    whose state is unknown is closed, never reused.
//!
//! No part of a URL is in a log line, a metric, a trace or an error: errors
//! name the binding and a reason from a fixed list. The one exception is
//! what a SQL, Redis or S3 server writes into its own error's text, which the
//! node logs for the operator, bounded, and never gives the guest (a Redis
//! error's checked first word aside, [`server_error`]): a server that
//! reflects the password puts it there.

pub(crate) mod breaker;
mod endpoints;
pub(crate) mod mysql;
pub(crate) mod nats;
mod pg_hosts;
pub(crate) mod pg_tx;
pub mod policy;
pub(crate) mod pool;
mod redis;
pub(crate) mod s3;
pub use s3::check_bucket;
pub(crate) mod server_error;
mod sql;
mod wire;

#[cfg(test)]
mod tests;

pub use policy::{AllowConnection, ConnectPolicy};
pub(crate) use pool::AppConnectors;

use wasmkeep_wit::wasmkeep::connect::mysql as wit_mysql;
use wasmkeep_wit::wasmkeep::connect::nats as wit_nats;
use wasmkeep_wit::wasmkeep::connect::postgres;
use wasmkeep_wit::wasmkeep::connect::redis as wit_redis;
use wasmkeep_wit::wasmkeep::connect::types::ConnectError;

/// A PostgreSQL server's error ([`server_error`]).
pub(crate) type PgError = server_error::ServerError<postgres::SqlError>;
/// A MySQL server's error ([`server_error`]).
pub(crate) type MysqlError = server_error::ServerError<wit_mysql::SqlError>;
/// A Redis server's error: the guest's text, the first word kept, and the
/// server's ([`server_error`], #808).
pub(crate) type RedisError = server_error::ServerError<String>;

/// What a call ended with, before it is mapped to the WIT's error.
#[derive(Debug, Clone)]
pub(crate) enum Failure {
    /// Refused before anything was sent.
    NotAllowed(String),
    /// No byte of the call can have reached the server.
    Unavailable(String),
    /// The deadline passed after the call was sent.
    Timeout,
    /// The connection broke when a byte of the call may have left.
    Unknown(String),
    /// The request or the answer passed a limit.
    TooLarge,
    /// The server answered an error: the guest gets its codes and the
    /// node's text, never the server's ([`server_error`]).
    Sql(PgError),
    /// A Redis server answered an error: its first word and the node's
    /// text, cut where it was read ([`RedisError`]); or a NATS refusal in
    /// the node's words.
    Server(String),
    /// A MySQL server answered an error, as [`Self::Sql`].
    Mysql(MysqlError),
    /// Nobody listens: no subscriber for a NATS request, or no stream for
    /// a publish that asked for its acknowledgement.
    NoResponders,
    /// A JetStream stream refused the message.
    Jetstream(wit_nats::JetstreamError),
    Conflict,
    Bucket(u16, String),
}

impl PartialEq for Failure {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::NotAllowed(a), Self::NotAllowed(b))
            | (Self::Unavailable(a), Self::Unavailable(b))
            | (Self::Unknown(a), Self::Unknown(b))
            | (Self::Server(a), Self::Server(b)) => a == b,
            (Self::Timeout, Self::Timeout)
            | (Self::TooLarge, Self::TooLarge)
            | (Self::NoResponders, Self::NoResponders) => true,
            (Self::Conflict, Self::Conflict) => true,
            (Self::Bucket(a, x), Self::Bucket(b, y)) => (a, x) == (b, y),
            (Self::Jetstream(a), Self::Jetstream(b)) => {
                (a.code, a.err_code, &a.description) == (b.code, b.err_code, &b.description)
            }
            (Self::Sql(a), Self::Sql(b)) => {
                (&a.sqlstate, &a.message, &a.detail, a.statement)
                    == (&b.sqlstate, &b.message, &b.detail, b.statement)
            }
            (Self::Mysql(a), Self::Mysql(b)) => {
                (a.code, &a.sqlstate, &a.message, a.statement)
                    == (b.code, &b.sqlstate, &b.message, b.statement)
            }
            _ => false,
        }
    }
}

impl Failure {
    /// The `outcome` label of `wasmkeep_connect_calls_total`.
    pub(crate) fn outcome(&self) -> &'static str {
        match self {
            Self::NotAllowed(_) => "not_allowed",
            Self::Unavailable(_) => "unavailable",
            Self::Timeout => "timeout",
            Self::Unknown(_) => "unknown_outcome",
            Self::TooLarge => "too_large",
            Self::Conflict
            | Self::Bucket(..)
            | Self::Sql(_)
            | Self::Server(_)
            | Self::Mysql(_)
            | Self::NoResponders
            | Self::Jetstream(_) => "error",
        }
    }

    /// The `error` label of `wasmkeep_connect_errors_total`: the failure's
    /// kind, never its text (a MySQL error is `sql`, as PostgreSQL's).
    pub(crate) fn error_kind(&self) -> &'static str {
        match self {
            Self::NotAllowed(_) => "not_allowed",
            Self::Unavailable(_) => "unavailable",
            Self::Timeout => "timeout",
            Self::Unknown(_) => "unknown_outcome",
            Self::TooLarge => "too_large",
            Self::Sql(_) | Self::Mysql(_) => "sql",
            Self::Conflict => "conflict",
            Self::Bucket(..) => "bucket",
            Self::Server(_) => "server",
            Self::NoResponders => "no_responders",
            Self::Jetstream(_) => "jetstream",
        }
    }

    /// Replaces the binding's `password` in a SQL server's error text
    /// ([`server_error::ServerError::redact`]).
    pub(crate) fn redact(&mut self, password: &str) {
        match self {
            Self::Sql(e) => e.redact(password),
            Self::Mysql(e) => e.redact(password),
            _ => {}
        }
    }

    /// A SQL server's error: its SQLSTATE, MySQL's number and the
    /// server's own text, for the node's log ([`server_error::ServerTextLog`]).
    pub(crate) fn server_text(&self) -> Option<(&str, Option<u16>, &str)> {
        match self {
            Self::Sql(e) => Some((e.sqlstate.as_str(), None, e.server_text())),
            Self::Mysql(e) => Some((e.sqlstate.as_str(), Some(e.code), e.server_text())),
            _ => None,
        }
    }

    /// The error every connector shares; a server's error, which only
    /// `postgres` and `redis` answer through their own case, as
    /// `not-allowed` with its text.
    pub(crate) fn into_connect(self) -> ConnectError {
        match self {
            Self::NotAllowed(m) | Self::Server(m) => ConnectError::NotAllowed(m),
            Self::Unavailable(m) => ConnectError::Unavailable(m),
            Self::Timeout => ConnectError::Timeout,
            Self::Unknown(m) => ConnectError::UnknownOutcome(m),
            Self::TooLarge => ConnectError::TooLarge,
            Self::Sql(e) => {
                ConnectError::NotAllowed(format!("SQLSTATE {}: {}", e.sqlstate, e.message))
            }
            Self::Mysql(e) => ConnectError::NotAllowed(format!(
                "error {}, SQLSTATE {}: {}",
                e.code, e.sqlstate, e.message
            )),
            Self::Conflict | Self::Bucket(..) => ConnectError::NotAllowed("bucket refused".into()),
            Self::NoResponders => ConnectError::NotAllowed("no responders".into()),
            Self::Jetstream(e) => ConnectError::NotAllowed(e.description),
        }
    }

    pub(crate) fn into_nats(self) -> wit_nats::Error {
        match self {
            Self::Server(m) => wit_nats::Error::Server(m),
            Self::NoResponders => wit_nats::Error::NoResponders,
            Self::Jetstream(e) => wit_nats::Error::Jetstream(e),
            other => wit_nats::Error::Connect(other.into_connect()),
        }
    }

    pub(crate) fn into_mysql(self) -> wit_mysql::Error {
        match self {
            Self::Mysql(e) => wit_mysql::Error::Sql(e.into_guest()),
            other => wit_mysql::Error::Connect(other.into_connect()),
        }
    }

    pub(crate) fn into_redis(self) -> wit_redis::Error {
        match self {
            Self::Server(m) => wit_redis::Error::Server(m),
            other => wit_redis::Error::Connect(other.into_connect()),
        }
    }

    pub(crate) fn into_wit(self) -> postgres::Error {
        match self {
            Self::NotAllowed(m) => postgres::Error::Connect(ConnectError::NotAllowed(m)),
            Self::Unavailable(m) => postgres::Error::Connect(ConnectError::Unavailable(m)),
            Self::Timeout => postgres::Error::Connect(ConnectError::Timeout),
            Self::Unknown(m) => postgres::Error::Connect(ConnectError::UnknownOutcome(m)),
            Self::TooLarge => postgres::Error::Connect(ConnectError::TooLarge),
            Self::Sql(e) => postgres::Error::Sql(e.into_guest()),
            other => postgres::Error::Connect(other.into_connect()),
        }
    }
}

/// One guest call, from an actor of `class` or the front (`_front`):
/// `connectors` is the caller's app's (`None` on a node without actors),
/// `deadline` when the event's calls must end.
pub(crate) async fn call(
    connectors: Option<std::sync::Arc<AppConnectors>>,
    class: &str,
    deadline: tokio::time::Instant,
    binding: &str,
    work: pool::Work,
    options: &postgres::Options,
) -> Result<pool::Answer, postgres::Error> {
    let Some(connectors) = connectors else {
        return Err(Failure::NotAllowed(format!(
            "no connection named {binding} in the deployed version"
        ))
        .into_wit());
    };
    connectors
        .call(class, deadline, binding, work, options.timeout_ms)
        .await
        .map_err(Failure::into_wit)
}

/// One guest call to a Redis binding, as [`call`]: the failure as it is,
/// for the caller to map to `command`'s error or `pipeline`'s and
/// `atomic`'s.
pub(crate) async fn call_redis(
    connectors: Option<std::sync::Arc<AppConnectors>>,
    class: &str,
    deadline: tokio::time::Instant,
    binding: &str,
    work: pool::Work,
    options: &wit_redis::Options,
) -> Result<pool::Answer, Failure> {
    let Some(connectors) = connectors else {
        return Err(Failure::NotAllowed(format!(
            "no connection named {binding} in the deployed version"
        )));
    };
    connectors
        .call(class, deadline, binding, work, options.timeout_ms)
        .await
}

/// One guest call to a MySQL binding, as [`call_redis`].
pub(crate) async fn call_mysql(
    connectors: Option<std::sync::Arc<AppConnectors>>,
    class: &str,
    deadline: tokio::time::Instant,
    binding: &str,
    call: mysql::Call,
    options: &wit_mysql::Options,
) -> Result<mysql::Answer, wit_mysql::Error> {
    let Some(connectors) = connectors else {
        return Err(Failure::NotAllowed(format!(
            "no connection named {binding} in the deployed version"
        ))
        .into_mysql());
    };
    match connectors
        .call(
            class,
            deadline,
            binding,
            pool::Work::Mysql(call),
            options.timeout_ms,
        )
        .await
    {
        Ok(pool::Answer::Mysql(answer)) => Ok(answer),
        Ok(_) => Err(Failure::Unknown("the answer was not a MySQL answer".into()).into_mysql()),
        Err(f) => Err(f.into_mysql()),
    }
}

/// One guest call to a NATS binding, as [`call_mysql`]; `timeout_ms` from
/// the call's options.
pub(crate) async fn call_nats(
    connectors: Option<std::sync::Arc<AppConnectors>>,
    class: &str,
    deadline: tokio::time::Instant,
    binding: &str,
    call: nats::Call,
    timeout_ms: Option<u32>,
) -> Result<nats::Answer, wit_nats::Error> {
    let Some(connectors) = connectors else {
        return Err(Failure::NotAllowed(format!(
            "no connection named {binding} in the deployed version"
        ))
        .into_nats());
    };
    match connectors
        .call(class, deadline, binding, pool::Work::Nats(call), timeout_ms)
        .await
    {
        Ok(pool::Answer::Nats(answer)) => Ok(answer),
        Ok(_) => Err(Failure::Unknown("the answer was not a NATS answer".into()).into_nats()),
        Err(f) => Err(f.into_nats()),
    }
}

/// `command`: its reply.
pub(crate) fn reply(answer: pool::Answer) -> wit_redis::Reply {
    match answer {
        pool::Answer::Reply(reply) => reply,
        _ => wit_redis::Reply { nodes: Vec::new() },
    }
}

/// `pipeline` and `atomic`: one result per command.
pub(crate) fn replies(answer: pool::Answer) -> Vec<Result<wit_redis::Reply, String>> {
    match answer {
        pool::Answer::Replies(r) => r,
        _ => Vec::new(),
    }
}

/// `query`: one statement's rows.
pub(crate) fn rows(answer: pool::Answer) -> postgres::Rows {
    match answer {
        pool::Answer::Rows(rows) => rows,
        _ => postgres::Rows {
            columns: Vec::new(),
            values: Vec::new(),
        },
    }
}

/// `exec`: the rows changed.
pub(crate) fn changed(answer: pool::Answer) -> u64 {
    match answer {
        pool::Answer::Changed(n) => n,
        _ => 0,
    }
}

/// `batch`: one outcome per statement.
pub(crate) fn outcomes(answer: pool::Answer) -> Vec<postgres::Outcome> {
    match answer {
        pool::Answer::Batch(o) => o,
        _ => Vec::new(),
    }
}

/// The statement of a `query` or an `exec`.
pub(crate) fn statement(
    sql: String,
    params: Vec<postgres::Value>,
    rows: bool,
) -> postgres::Statement {
    postgres::Statement { sql, params, rows }
}

/// A call refused because the caller's node no longer holds its actor
/// (ADR 0032, section 5): the next owner would serve it.
pub(crate) fn not_held() -> postgres::Error {
    Failure::Unavailable("not held".into()).into_wit()
}

/// The one text a guest gets for every failure to connect, whatever the
/// cause (refused by policy, unreachable, TLS, authentication), so a
/// binding cannot be used to learn which internal names and ports answer
/// (ADR 0032, section 9). The cause goes to the operator's log and to
/// `wasmkeep_connect_connects_total`.
pub(crate) const CONNECT_FAILED: &str = "the connection could not be opened";
