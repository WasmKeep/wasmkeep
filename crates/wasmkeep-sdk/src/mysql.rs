//! MySQL and MariaDB through a binding the app declares ([ADR 0032]): one
//! statement ([`query`], [`exec`]) or several in one transaction
//! ([`batch`]) on a connection the node keeps in a pool. The guest names
//! the binding (`[connections.main]` in `wasmkeep.toml`, `kind = "mysql"`);
//! the node holds the URL and its password, and never hands them to the
//! guest.
//!
//! ```ignore
//! use wasmkeep_sdk::mysql::{self, params};
//!
//! let rows = mysql::query("main", "SELECT id, total FROM orders WHERE customer = ?", &params![customer])?;
//! let total = rows.get(0, "total").and_then(mysql::Value::as_str); // DECIMAL, as exact text
//!
//! // A write keyed by the caller's request: run again after an unknown
//! // outcome, it lands once.
//! let changed = mysql::exec(
//!     "main",
//!     "INSERT IGNORE INTO orders (`key`, customer, total) VALUES (?, ?, ?)",
//!     &params![key, customer, mysql::Value::Decimal("12.50".into())],
//! )?;
//! let id = changed.last_insert_id; // the AUTO_INCREMENT value, if one was generated
//! ```
//!
//! **What an error means** ([`Error`]): [`Error::is_safe_to_retry`] when
//! nothing of the call reached the server (`unavailable`);
//! [`Error::is_unknown_outcome`] when what it changes may have been kept
//! (`timeout`, `unknown-outcome`, and `too-large` on a single statement).
//! The host never sends a statement twice: a retry is the caller's, and a
//! write retried after an unknown outcome must be keyed (a unique key and
//! `INSERT IGNORE` or `ON DUPLICATE KEY UPDATE`), with a key that comes
//! from the caller's request, never from a counter in the actor's
//! database.
//!
//! A component imports `wasmkeep:connect/mysql` only if it calls one of
//! these functions; one that does is deployed only once every node of the
//! app carries the MySQL connector. Fronts have them too
//! (`default-features = false`).
//!
//! [ADR 0032]: https://github.com/wasmkeep/wasmkeep/blob/main/docs/adr/0032-external-databases-and-brokers.md

use std::fmt;

use crate::front::bindings::wasmkeep::connect::mysql as wit;
use crate::front::bindings::wasmkeep::connect::types::ConnectError;
pub use wit::{Changed, Column, Options, Outcome, Rows, SqlError, Statement, Value};

/// Builds a `Vec<mysql::Value>` of parameters: `mysql::params![42, "name", None::<i64>]`.
/// A signed integer binds as a signed `BIGINT`, an unsigned one as an
/// unsigned one.
pub use crate::__mysql_params as params;

#[doc(hidden)]
#[macro_export]
macro_rules! __mysql_params {
    ($($value:expr),* $(,)?) => {
        ::std::vec![$($crate::mysql::Value::from($value)),*]
    };
}

/// One statement that returns rows (a `SELECT`), with the default timeout
/// (5 s, never past the event's deadline).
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

/// One statement that returns no rows: the rows it matched, and the
/// `AUTO_INCREMENT` value it generated, if any.
pub fn exec(binding: &str, sql: &str, params: &[Value]) -> Result<Changed, Error> {
    exec_with(binding, sql, params, &Options::default())
}

/// [`exec`] with options (a timeout).
pub fn exec_with(
    binding: &str,
    sql: &str,
    params: &[Value],
    options: &Options,
) -> Result<Changed, Error> {
    wit::exec(binding, sql, params, *options).map_err(|e| Error::lift(e, Call::Exec))
}

/// Several statements in one transaction, in order, with no code between
/// them: all kept, or none (on InnoDB; a statement MySQL commits on its own
/// is refused). One [`Outcome`] per statement. At most 100 statements.
/// Build them with [`query_stmt`] and [`exec_stmt`].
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

/// A statement of a [`batch`] answering its rows.
pub fn query_stmt(sql: &str, params: &[Value]) -> Statement {
    Statement {
        sql: sql.to_owned(),
        params: params.to_vec(),
        rows: true,
    }
}

/// A statement of a [`batch`] answering what it changed.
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
}

/// Why a call failed (ADR 0032, section 10).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Error {
    /// The server answered an error ([`SqlError::code`]: `1062` for a
    /// duplicate key; [`SqlError::sqlstate`]: `23000`). In a [`batch`],
    /// nothing of it was kept. Its `message` is the node's name for the
    /// codes; the server's own text goes to the node's log, never to the
    /// guest. Match on the codes.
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
    /// size, statements). A request over a limit is not sent; in a
    /// [`batch`], nothing is kept; after a single statement
    /// (`may_have_been_kept`), the statement ran and what it changed may
    /// have been kept, only its answer is lost.
    TooLarge {
        /// `true` after [`query`] or [`exec`], `false` after [`batch`].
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
                    may_have_been_kept: call != Call::Batch,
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

    /// The MySQL error number of a [`Error::Sql`].
    pub fn code(&self) -> Option<u16> {
        match self {
            Self::Sql(e) => Some(e.code),
            _ => None,
        }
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
                Some(i) => write!(
                    f,
                    "sql {} ({}) at statement {i}: {}",
                    e.code, e.sqlstate, e.message
                ),
                None => write!(f, "sql {} ({}): {}", e.code, e.sqlstate, e.message),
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
    ($($t:ty => $case:ident as $wide:ty),* $(,)?) => {$(
        impl From<$t> for Value {
            fn from(v: $t) -> Self {
                Value::$case(<$wide>::from(v))
            }
        }
    )*};
}

from_value!(
    i8 => Int64 as i64,
    i16 => Int64 as i64,
    i32 => Int64 as i64,
    i64 => Int64 as i64,
    u8 => Uint64 as u64,
    u16 => Uint64 as u64,
    u32 => Uint64 as u64,
    u64 => Uint64 as u64,
    f32 => Float32 as f32,
    f64 => Float64 as f64,
    String => Text as String,
    Vec<u8> => Bytes as Vec<u8>,
);

impl From<bool> for Value {
    /// MySQL's `BOOLEAN` is `TINYINT(1)`: 1 or 0.
    fn from(v: bool) -> Self {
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
        Value::Bytes(v.to_vec())
    }
}

impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(v: Option<T>) -> Self {
        v.map_or(Value::Null, Into::into)
    }
}

impl Value {
    /// The integer, if this is a signed one, or an unsigned one that fits.
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int64(v) => Some(*v),
            Value::Uint64(v) => i64::try_from(*v).ok(),
            _ => None,
        }
    }

    /// The integer, if this is an unsigned one, or a signed one that is
    /// not negative.
    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Value::Uint64(v) => Some(*v),
            Value::Int64(v) => u64::try_from(*v).ok(),
            _ => None,
        }
    }

    /// The number as a float, if this is a `FLOAT` or a `DOUBLE`.
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Value::Float32(v) => Some(f64::from(*v)),
            Value::Float64(v) => Some(*v),
            _ => None,
        }
    }

    /// A `BOOLEAN` (`TINYINT(1)`): `false` for 0, `true` for any other
    /// integer.
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Value::Int64(v) => Some(*v != 0),
            Value::Uint64(v) => Some(*v != 0),
            _ => None,
        }
    }

    /// The text, if this value travels as text: `text`, `decimal` (exact),
    /// `json`, `date`, `time`, `datetime`.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Text(v)
            | Value::Decimal(v)
            | Value::Json(v)
            | Value::Date(v)
            | Value::Time(v)
            | Value::Datetime(v) => Some(v),
            _ => None,
        }
    }

    /// The bytes, if this is a binary string, a `BIT` or a spatial value.
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Value::Bytes(v) => Some(v),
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

    /// What a statement built with [`exec_stmt`] changed.
    pub fn changed(&self) -> Option<&Changed> {
        match self {
            Outcome::Changed(c) => Some(c),
            Outcome::Rows(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn params_keep_their_sign_and_none_is_null() {
        let p: Vec<Value> = params![1i32, 2u8, -3i64, u64::MAX, "a", None::<i64>, true, 1.5f64];
        assert_eq!(
            p,
            vec![
                Value::Int64(1),
                Value::Uint64(2),
                Value::Int64(-3),
                Value::Uint64(u64::MAX),
                Value::Text("a".into()),
                Value::Null,
                Value::Int64(1),
                Value::Float64(1.5),
            ]
        );
    }

    #[test]
    fn an_error_says_whether_it_may_have_run() {
        let too_large = |call| Error::lift(wit::Error::Connect(ConnectError::TooLarge), call);
        assert!(too_large(Call::Exec).is_unknown_outcome());
        assert!(!too_large(Call::Batch).is_unknown_outcome());
        let sql = Error::Sql(SqlError {
            code: 1062,
            sqlstate: "23000".into(),
            message: "Duplicate entry".into(),
            statement: Some(1),
        });
        assert_eq!(sql.code(), Some(1062));
        assert_eq!(sql.sqlstate(), Some("23000"));
        assert_eq!(
            sql.to_string(),
            "sql 1062 (23000) at statement 1: Duplicate entry"
        );
        assert!(Error::Unavailable("pool busy".into()).is_safe_to_retry());
        assert!(!Error::Timeout.is_safe_to_retry());
    }

    #[test]
    fn values_read_back_as_their_rust_types() {
        assert_eq!(Value::Uint64(7).as_i64(), Some(7));
        assert_eq!(Value::Uint64(u64::MAX).as_i64(), None);
        assert_eq!(Value::Int64(-1).as_u64(), None);
        assert_eq!(Value::Int64(1).as_bool(), Some(true));
        assert_eq!(Value::Decimal("1.50".into()).as_str(), Some("1.50"));
        assert_eq!(Value::Bytes(vec![1]).as_bytes(), Some(&[1u8][..]));
        assert!(Value::Null.is_null());
    }
}
