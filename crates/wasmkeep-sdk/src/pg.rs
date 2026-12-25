//! PostgreSQL through a binding the app declares ([ADR 0032]): one
//! statement ([`query`], [`exec`]) or several in one transaction
//! ([`batch`]) on a connection the node keeps in a pool. The guest names
//! the binding (`[connections.main]` in `wasmkeep.toml`); the node holds the
//! URL and its password, and never hands them to the guest.
//!
//! ```ignore
//! use wasmkeep_sdk::pg::{self, params};
//!
//! let rows = pg::query("main", "SELECT id, total FROM orders WHERE customer = $1", &params![customer])?;
//! let total = rows.get(0, "total").and_then(pg::Value::as_str); // numeric, as exact text
//!
//! // A write keyed by the caller's request: run again after an unknown
//! // outcome, it lands once.
//! let changed = pg::exec(
//!     "main",
//!     "INSERT INTO orders (key, customer, total) VALUES ($1, $2, $3::numeric) ON CONFLICT (key) DO NOTHING",
//!     &params![key, customer, "12.50"],
//! )?;
//! ```
//!
//! **What an error means** ([`Error`]): [`Error::is_safe_to_retry`] when
//! nothing of the call reached the server (`unavailable`);
//! [`Error::is_unknown_outcome`] when what it changes may have been kept
//! (`timeout`, `unknown-outcome`, and `too-large` on a single statement).
//! The host never sends a statement twice: a retry is the caller's, and a
//! write retried after an unknown outcome must be keyed (a unique column and
//! `ON CONFLICT DO NOTHING`), with a key that comes from the caller's
//! request, never from a counter in the actor's database. Every statement
//! of a retried [`batch`] must be keyed: an unconditional
//! `UPDATE ... SET n = n + 1` beside a keyed insert counts twice.
//!
//! **Transactions across calls** ([`begin`]): a connection lent to this
//! event, statements with code between them, then [`Transaction::commit`]:
//!
//! ```ignore
//! let tx = pg::begin("main")?;
//! let rows = tx.query("SELECT balance FROM accounts WHERE id = $1 FOR UPDATE", &params![id])?;
//! // ... decide with the actor's own state ...
//! tx.exec("UPDATE accounts SET balance = balance - $1 WHERE id = $2", &params![amount, id])?;
//! tx.commit()?; // dropped instead, it rolls back
//! ```
//!
//! One open transaction per event, across bindings, and while it is open
//! [`query`], [`exec`] and [`batch`] on its binding are refused
//! (`not-allowed`): run the statement in the transaction. It lives at most
//! the binding's `transaction-timeout-ms` from `begin` (default 5 s, at most
//! 10 s) and never past the event: the node then rolls it back, and every
//! later call on it answers [`Error::Timeout`]. Dropped, or left open when
//! the event ends or traps, it is rolled back. A [`Transaction::commit`]
//! whose answer is lost is [`Error::UnknownOutcome`]: the transaction may
//! have been kept. Refused on a `read-only` binding, before anything is
//! sent. Keep calls to other actors and outbound HTTP out of a
//! transaction: its row locks are held meanwhile. A component that calls
//! [`begin`] imports `wasmkeep:connect/postgres-transactions`, and is
//! deployed only once every node of the app carries it.
//!
//! A component imports `wasmkeep:connect` only if it calls one of these
//! functions; one that does is deployed only once every node of the app
//! carries connectors. Fronts have them too (`default-features = false`).
//!
//! [ADR 0032]: https://github.com/wasmkeep/wasmkeep/blob/main/docs/adr/0032-external-databases-and-brokers.md

use std::fmt;

use crate::front::bindings::wasmkeep::connect::postgres as wit;
use crate::front::bindings::wasmkeep::connect::postgres_transactions as witx;
use crate::front::bindings::wasmkeep::connect::types::ConnectError;
pub use wit::{Column, Options, Outcome, Rows, SqlError, Statement, Value};

/// Builds a `Vec<pg::Value>` of parameters: `pg::params![42, "name", None::<i64>]`.
/// A Rust integer keeps its width (`i32` binds as `int4`, `i64` as `int8`).
pub use crate::__pg_params as params;

#[doc(hidden)]
#[macro_export]
macro_rules! __pg_params {
    ($($value:expr),* $(,)?) => {
        ::std::vec![$($crate::pg::Value::from($value)),*]
    };
}

/// One statement that returns rows (a `SELECT`, or a write with
/// `RETURNING`), with the default timeout (5 s, never past the event's
/// deadline).
pub fn query(binding: &str, sql: &str, params: &[Value]) -> Result<Rows, Error> {
    query_with(binding, sql, params, &Options::default())
}

/// [`query`] with options (a timeout).
pub fn query_with(
    binding: &str,
    sql: &str,
    params: &[Value],
    options: &Options,
) -> Result<Rows, Error> {
    wit::query(binding, sql, params, *options).map_err(|e| Error::lift(e, Call::Query))
}

/// One statement that returns no rows; returns the number of rows it
/// changed.
pub fn exec(binding: &str, sql: &str, params: &[Value]) -> Result<u64, Error> {
    exec_with(binding, sql, params, &Options::default())
}

/// [`exec`] with options (a timeout).
pub fn exec_with(
    binding: &str,
    sql: &str,
    params: &[Value],
    options: &Options,
) -> Result<u64, Error> {
    wit::exec(binding, sql, params, *options).map_err(|e| Error::lift(e, Call::Exec))
}

/// Several statements in one transaction, in order, with no code between
/// them: all kept, or none. One [`Outcome`] per statement. At most 100
/// statements. Build them with [`query_stmt`] and [`exec_stmt`].
pub fn batch(binding: &str, statements: &[Statement]) -> Result<Vec<Outcome>, Error> {
    batch_with(binding, statements, &Options::default())
}

/// [`batch`] with options (a timeout).
pub fn batch_with(
    binding: &str,
    statements: &[Statement],
    options: &Options,
) -> Result<Vec<Outcome>, Error> {
    wit::batch(binding, statements, *options).map_err(|e| Error::lift(e, Call::Batch))
}

/// Begins a transaction across calls on a connection of `binding`, lent to
/// this event alone (see the module's documentation), with the default
/// wait for a connection and the `BEGIN` (5 s, never past the event's
/// deadline).
pub fn begin(binding: &str) -> Result<Transaction, Error> {
    begin_with(binding, &Options::default())
}

/// [`begin`] with options (a timeout for the wait and the `BEGIN`).
pub fn begin_with(binding: &str, options: &Options) -> Result<Transaction, Error> {
    witx::begin(binding, *options)
        .map(|inner| Transaction { inner })
        .map_err(|e| Error::lift(e, Call::Transaction))
}

/// An open transaction across calls ([`begin`]). Dropped without
/// [`Self::commit`], it is rolled back. After its end (a commit, a
/// rollback, its timeout, the end of its event) every call on it answers an
/// error: [`Error::Timeout`] after its timeout, [`Error::NotAllowed`]
/// otherwise. A [`Error::Sql`] from a statement aborts the transaction on
/// the server: its later statements are refused there, and a commit keeps
/// nothing.
#[derive(Debug)]
pub struct Transaction {
    inner: witx::Transaction,
}

impl Transaction {
    /// One statement that returns rows, inside the transaction, with the
    /// default timeout (5 s, never past the transaction's end).
    pub fn query(&self, sql: &str, params: &[Value]) -> Result<Rows, Error> {
        self.query_with(sql, params, &Options::default())
    }

    /// [`Self::query`] with options (a timeout).
    pub fn query_with(
        &self,
        sql: &str,
        params: &[Value],
        options: &Options,
    ) -> Result<Rows, Error> {
        self.inner
            .query(sql, params, *options)
            .map_err(|e| Error::lift(e, Call::Transaction))
    }

    /// One statement that returns no rows, inside the transaction; returns
    /// the number of rows it changed.
    pub fn exec(&self, sql: &str, params: &[Value]) -> Result<u64, Error> {
        self.exec_with(sql, params, &Options::default())
    }

    /// [`Self::exec`] with options (a timeout).
    pub fn exec_with(&self, sql: &str, params: &[Value], options: &Options) -> Result<u64, Error> {
        self.inner
            .exec(sql, params, *options)
            .map_err(|e| Error::lift(e, Call::Transaction))
    }

    /// Commits, and gives the connection back. [`Error::Sql`] (a deferred
    /// constraint, or a transaction an earlier error aborted) means nothing
    /// was kept; [`Error::UnknownOutcome`] that it may have been.
    pub fn commit(self) -> Result<(), Error> {
        self.inner
            .commit()
            .map_err(|e| Error::lift(e, Call::Transaction))
    }

    /// Rolls back, and gives the connection back. Dropping the transaction
    /// does the same, without the answer.
    pub fn rollback(self) -> Result<(), Error> {
        self.inner
            .rollback()
            .map_err(|e| Error::lift(e, Call::Transaction))
    }
}

/// A statement of a [`batch`] answering its rows.
pub fn query_stmt(sql: &str, params: &[Value]) -> Statement {
    Statement {
        sql: sql.to_owned(),
        params: params.to_vec(),
        rows: true,
    }
}

/// A statement of a [`batch`] answering the number of rows it changed.
pub fn exec_stmt(sql: &str, params: &[Value]) -> Statement {
    Statement {
        sql: sql.to_owned(),
        params: params.to_vec(),
        rows: false,
    }
}

impl Options {
    /// Options with this timeout, in milliseconds (never past the event's
    /// deadline).
    pub fn timeout_ms(ms: u32) -> Self {
        Self {
            timeout_ms: Some(ms),
        }
    }
}

#[allow(clippy::derivable_impls)] // the type is generated
impl Default for Options {
    fn default() -> Self {
        Self { timeout_ms: None }
    }
}

/// Which function answered an error: `too-large` means "nothing kept" in a
/// batch and "may have been kept" in a single statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Call {
    Query,
    Exec,
    Batch,
    /// A call of a transaction across calls: an answer over a cap closes
    /// its connection, so nothing of the transaction is kept.
    Transaction,
}

/// Why a call failed (ADR 0032, section 10).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Error {
    /// The server answered an error ([`SqlError::sqlstate`]: `23505` for a
    /// unique violation). The statement's transaction was rolled back:
    /// nothing of the statement, or of the batch, was kept. Its `message`
    /// is the node's name for the SQLSTATE and its `detail` is `None`: the
    /// server's own text goes to the node's log, never to the guest, since
    /// it could carry the binding's credentials. Match on the SQLSTATE.
    Sql(SqlError),
    /// The binding does not exist, this class is not listed in its
    /// `classes`, it has no URL, or the statement was refused before
    /// anything was sent (one that controls the transaction or the
    /// session). Retrying does not help.
    NotAllowed(String),
    /// No byte of the call can have reached the server: no connection in
    /// time (`pool busy`), the connect failed, the node is too busy
    /// (`node busy`), or the node no longer holds this actor (`not held`).
    /// Safe to retry.
    Unavailable(String),
    /// The deadline passed after the call was sent: what it changes may
    /// have been kept, and may still be. An unknown outcome.
    Timeout,
    /// The connection broke once a byte of the call may have left: what it
    /// changes may have been kept. An unknown outcome.
    UnknownOutcome(String),
    /// The request or the answer passed a limit (rows, bytes, request
    /// size, statements). A request over a limit is not sent (in a
    /// [`Transaction`], which stays open); an answer over one: in a
    /// [`batch`] nothing is kept, in a [`Transaction`] it is rolled back;
    /// after a single statement (`may_have_been_kept`), the statement ran
    /// and what it changed may have been kept, only its answer is lost.
    TooLarge {
        /// `true` after [`query`] or [`exec`], `false` after [`batch`] and
        /// in a [`Transaction`].
        may_have_been_kept: bool,
    },
}

impl Error {
    pub(crate) fn lift(e: wit::Error, call: Call) -> Self {
        match e {
            wit::Error::Sql(e) => Self::Sql(e),
            wit::Error::Connect(e) => match e {
                ConnectError::NotAllowed(s) => Self::NotAllowed(s),
                ConnectError::Unavailable(s) => Self::Unavailable(s),
                ConnectError::Timeout => Self::Timeout,
                ConnectError::UnknownOutcome(s) => Self::UnknownOutcome(s),
                ConnectError::TooLarge => Self::TooLarge {
                    may_have_been_kept: matches!(call, Call::Query | Call::Exec),
                },
            },
        }
    }

    /// The error's kind, as both SDKs name it: `sql`, `not-allowed`,
    /// `unavailable`, `timeout`, `unknown-outcome` or `too-large`.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Sql(_) => "sql",
            Self::NotAllowed(_) => "not-allowed",
            Self::Unavailable(_) => "unavailable",
            Self::Timeout => "timeout",
            Self::UnknownOutcome(_) => "unknown-outcome",
            Self::TooLarge { .. } => "too-large",
        }
    }

    /// Whether what the call changes may have been kept: run it again only
    /// if it is keyed, so that a second run changes nothing.
    pub fn is_unknown_outcome(&self) -> bool {
        match self {
            Self::Timeout | Self::UnknownOutcome(_) => true,
            Self::TooLarge { may_have_been_kept } => *may_have_been_kept,
            Self::Sql(_) | Self::NotAllowed(_) | Self::Unavailable(_) => false,
        }
    }

    /// Whether nothing of the call reached the server, so that running it
    /// again cannot run it twice (`unavailable`).
    pub fn is_safe_to_retry(&self) -> bool {
        matches!(self, Self::Unavailable(_))
    }

    /// The SQLSTATE of a [`Error::Sql`].
    pub fn sqlstate(&self) -> Option<&str> {
        match self {
            Self::Sql(e) => Some(&e.sqlstate),
            _ => None,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sql(e) => match e.statement {
                Some(i) => write!(f, "sql {} at statement {i}: {}", e.sqlstate, e.message),
                None => write!(f, "sql {}: {}", e.sqlstate, e.message),
            },
            Self::NotAllowed(s) => write!(f, "not allowed: {s}"),
            Self::Unavailable(s) => write!(f, "unavailable: {s}"),
            Self::Timeout => f.write_str("timeout: the call may have run"),
            Self::UnknownOutcome(s) => write!(f, "unknown outcome: {s}"),
            Self::TooLarge {
                may_have_been_kept: true,
            } => f.write_str("too large: the statement may have run"),
            Self::TooLarge {
                may_have_been_kept: false,
            } => f.write_str("too large: nothing of the batch was kept"),
        }
    }
}

impl std::error::Error for Error {}

macro_rules! from_value {
    ($($t:ty => $case:ident $(as $wide:ty)?),* $(,)?) => {$(
        impl From<$t> for Value {
            fn from(v: $t) -> Self {
                Value::$case(v $(as $wide)?)
            }
        }
    )*};
}

from_value!(
    bool => Boolean,
    i16 => Int16,
    i32 => Int32,
    i64 => Int64,
    f32 => Float32,
    f64 => Float64,
    String => Text,
    Vec<u8> => Bytea,
);

impl From<i8> for Value {
    fn from(v: i8) -> Self {
        Value::Int16(i16::from(v))
    }
}

impl From<u8> for Value {
    fn from(v: u8) -> Self {
        Value::Int16(i16::from(v))
    }
}

impl From<u16> for Value {
    fn from(v: u16) -> Self {
        Value::Int32(i32::from(v))
    }
}

impl From<u32> for Value {
    fn from(v: u32) -> Self {
        Value::Int64(i64::from(v))
    }
}

impl From<&str> for Value {
    fn from(v: &str) -> Self {
        Value::Text(v.to_owned())
    }
}

impl From<&String> for Value {
    fn from(v: &String) -> Self {
        Value::Text(v.clone())
    }
}

impl From<&[u8]> for Value {
    fn from(v: &[u8]) -> Self {
        Value::Bytea(v.to_vec())
    }
}

impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(v: Option<T>) -> Self {
        v.map_or(Value::Null, Into::into)
    }
}

impl Value {
    /// The integer, if this is one: `int2`, `int4`, `int8`, or a
    /// `timestamptz` as microseconds since the Unix epoch.
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int16(v) => Some(i64::from(*v)),
            Value::Int32(v) => Some(i64::from(*v)),
            Value::Int64(v) | Value::Timestamptz(v) => Some(*v),
            _ => None,
        }
    }

    /// The number as a float, if this is a float or an `int2` or `int4`.
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Value::Float32(v) => Some(f64::from(*v)),
            Value::Float64(v) => Some(*v),
            Value::Int16(v) => Some(f64::from(*v)),
            Value::Int32(v) => Some(f64::from(*v)),
            _ => None,
        }
    }

    /// The boolean, if this is one.
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Value::Boolean(v) => Some(*v),
            _ => None,
        }
    }

    /// The text, if this value travels as text: `text`, `numeric` (exact),
    /// `uuid`, `json`, `date`, `time`, `timestamp`, or a type with no case
    /// of its own (`other`).
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Text(v)
            | Value::Numeric(v)
            | Value::Uuid(v)
            | Value::Json(v)
            | Value::Date(v)
            | Value::Time(v)
            | Value::Timestamp(v)
            | Value::Other((_, v)) => Some(v),
            _ => None,
        }
    }

    /// The bytes, if this is a `bytea`.
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Value::Bytea(v) => Some(v),
            _ => None,
        }
    }

    /// Whether this is SQL NULL.
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }
}

impl Rows {
    /// The index of the first column named `name`.
    pub fn column(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }

    /// The value at `row`, in the first column named `column`.
    pub fn get(&self, row: usize, column: &str) -> Option<&Value> {
        let index = self.column(column)?;
        self.values.get(row)?.get(index)
    }

    /// Number of rows.
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Whether there are no rows.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
}

impl Outcome {
    /// The rows of a statement built with [`query_stmt`].
    pub fn rows(&self) -> Option<&Rows> {
        match self {
            Outcome::Rows(r) => Some(r),
            Outcome::Changed(_) => None,
        }
    }

    /// The rows changed by a statement built with [`exec_stmt`].
    pub fn changed(&self) -> Option<u64> {
        match self {
            Outcome::Changed(n) => Some(*n),
            Outcome::Rows(_) => None,
        }
    }
}

#[cfg(test)]
mod tests;
