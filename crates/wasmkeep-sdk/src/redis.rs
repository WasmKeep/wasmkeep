//! Redis and Valkey through a binding the app declares ([ADR 0032]): one
//! command ([`command`]), several in one round trip ([`pipeline`]), or
//! several run together as `MULTI` ... `EXEC` ([`atomic`]), on a
//! connection the node keeps in a pool. The guest names the binding
//! (`[connections.cache]` with `kind = "redis"` in `wasmkeep.toml`); the
//! node holds the URL and its password, and never hands them to the guest.
//!
//! ```ignore
//! use wasmkeep_sdk::redis;
//!
//! // A write keyed by the caller's request: run again after an unknown
//! // outcome, it lands once.
//! let set = redis::command("cache", &["SET", &format!("session:{id}"), &token, "NX", "EX", "3600"])?;
//! let name = redis::command("cache", &["HGET", "user:1", "name"])?.as_str();
//!
//! let replies = redis::atomic("cache", &[
//!     &["INCR", "visits"][..],
//!     &["EXPIRE", "visits", "60"],
//! ])?;
//! ```
//!
//! Replies come back as a [`Value`] tree. **What an error means**
//! ([`Error`]): [`Error::is_safe_to_retry`] when nothing of the call
//! reached the server (`unavailable`); [`Error::is_unknown_outcome`] when
//! what it changes may have happened (`timeout`, `unknown-outcome`,
//! `too-large`, and `server` only for scripts and functions). The host
//! never sends a command twice: a retry is the caller's, and a write
//! retried after an unknown outcome must be keyed (`SET key value NX`).
//!
//! A component imports `wasmkeep:connect/redis` only if it calls one of
//! these functions; one that does is deployed only once every node of the
//! app carries the Redis connector (WasmKeep 0.14). Fronts have them too
//! (`default-features = false`).
//!
//! [ADR 0032]: https://github.com/wasmkeep/wasmkeep/blob/main/docs/adr/0032-external-databases-and-brokers.md

use std::fmt;

use crate::front::bindings::wasmkeep::connect::redis as wit;
use crate::front::bindings::wasmkeep::connect::types::ConnectError;
pub use wit::{Node, Options, Reply};

/// A reply, rebuilt from the flat nodes the host sends.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// A nil bulk string or array: a key that does not exist.
    Nil,
    /// A simple string: `OK`, `PONG`.
    Status(String),
    Integer(i64),
    Double(f64),
    Boolean(bool),
    /// A bulk string, as the server stored it (not always UTF-8).
    Bulk(Vec<u8>),
    Array(Vec<Value>),
    /// Key and value pairs, in the server's order.
    Map(Vec<(Value, Value)>),
    /// An error inside an array (a script's table).
    Error(String),
}

impl Value {
    /// Rebuilds the tree of `nodes` (ADR 0032, section 4: an `array(n)`
    /// or `map(n)` is followed by its n children, 2n for a map). A list
    /// cut short reads its missing children as [`Value::Nil`].
    pub fn from_nodes(nodes: &[Node]) -> Self {
        let mut at = 0;
        Self::read(nodes, &mut at)
    }

    fn read(nodes: &[Node], at: &mut usize) -> Self {
        let Some(node) = nodes.get(*at) else {
            return Self::Nil;
        };
        *at += 1;
        match node {
            Node::Nil => Self::Nil,
            Node::Status(s) => Self::Status(s.clone()),
            Node::Integer(i) => Self::Integer(*i),
            Node::Double(d) => Self::Double(*d),
            Node::Boolean(b) => Self::Boolean(*b),
            Node::Bulk(b) => Self::Bulk(b.clone()),
            Node::Error(e) => Self::Error(e.clone()),
            Node::Array(n) => {
                let mut items = Vec::new();
                for _ in 0..*n {
                    if *at >= nodes.len() {
                        break;
                    }
                    items.push(Self::read(nodes, at));
                }
                Self::Array(items)
            }
            Node::Map(n) => {
                let mut pairs = Vec::new();
                for _ in 0..*n {
                    if *at >= nodes.len() {
                        break;
                    }
                    let k = Self::read(nodes, at);
                    let v = Self::read(nodes, at);
                    pairs.push((k, v));
                }
                Self::Map(pairs)
            }
        }
    }

    /// A bulk or status string as UTF-8 text.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Bulk(b) => std::str::from_utf8(b).ok(),
            Self::Status(s) => Some(s),
            _ => None,
        }
    }

    /// A bulk string's bytes.
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Bulk(b) => Some(b),
            _ => None,
        }
    }

    /// An integer reply.
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Integer(i) => Some(*i),
            _ => None,
        }
    }

    /// An array reply's items.
    pub fn as_array(&self) -> Option<&[Value]> {
        match self {
            Self::Array(items) => Some(items),
            _ => None,
        }
    }

    /// Whether the reply is nil (a key that does not exist).
    pub fn is_nil(&self) -> bool {
        matches!(self, Self::Nil)
    }
}

/// Arguments of one command: strings or bytes.
pub trait Args {
    /// The arguments as bytes, the command's name first.
    fn args(&self) -> Vec<Vec<u8>>;
}

impl<T: AsRef<[u8]>> Args for [T] {
    fn args(&self) -> Vec<Vec<u8>> {
        self.iter().map(|a| a.as_ref().to_vec()).collect()
    }
}

impl<T: AsRef<[u8]>, const N: usize> Args for [T; N] {
    fn args(&self) -> Vec<Vec<u8>> {
        self.iter().map(|a| a.as_ref().to_vec()).collect()
    }
}

impl<T: AsRef<[u8]>> Args for Vec<T> {
    fn args(&self) -> Vec<Vec<u8>> {
        self.iter().map(|a| a.as_ref().to_vec()).collect()
    }
}

/// One command, `["SET", "k", "v", "NX"]`, with the default timeout (2 s,
/// never past the event's deadline).
pub fn command<A: Args + ?Sized>(binding: &str, args: &A) -> Result<Value, Error> {
    command_with(binding, args, &Options::default())
}

/// [`command`] with options (a timeout).
pub fn command_with<A: Args + ?Sized>(
    binding: &str,
    args: &A,
    options: &Options,
) -> Result<Value, Error> {
    let args = args.args();
    wit::command(binding, &args, *options)
        .map(|r| Value::from_nodes(&r.nodes))
        .map_err(|e| Error::lift(e, args.first().map_or(&[], Vec::as_slice)))
}

/// Several commands in one round trip, in order, not atomic: another
/// client's command can run between two of them. One result each: its
/// reply, or the server's error. At most 100 commands.
pub fn pipeline<A: Args + ?Sized>(
    binding: &str,
    commands: &[&A],
) -> Result<Vec<Result<Value, String>>, Error> {
    pipeline_with(binding, commands, &Options::default())
}

/// [`pipeline`] with options (a timeout).
pub fn pipeline_with<A: Args + ?Sized>(
    binding: &str,
    commands: &[&A],
    options: &Options,
) -> Result<Vec<Result<Value, String>>, Error> {
    let commands: Vec<Vec<Vec<u8>>> = commands.iter().map(|c| c.args()).collect();
    wit::pipeline(binding, &commands, *options)
        .map(lift_replies)
        .map_err(Error::lift_connect)
}

/// Several commands as `MULTI` ... `EXEC`: run together, with no other
/// client's command between them. One result each. As in Redis, a command
/// that fails at run time does not undo the others; one refused while
/// queueing runs none of them ([`Error::NotAllowed`]). At most 100
/// commands.
pub fn atomic<A: Args + ?Sized>(
    binding: &str,
    commands: &[&A],
) -> Result<Vec<Result<Value, String>>, Error> {
    atomic_with(binding, commands, &Options::default())
}

/// [`atomic`] with options (a timeout).
pub fn atomic_with<A: Args + ?Sized>(
    binding: &str,
    commands: &[&A],
    options: &Options,
) -> Result<Vec<Result<Value, String>>, Error> {
    let commands: Vec<Vec<Vec<u8>>> = commands.iter().map(|c| c.args()).collect();
    wit::atomic(binding, &commands, *options)
        .map(lift_replies)
        .map_err(Error::lift_connect)
}

fn lift_replies(replies: Vec<Result<Reply, String>>) -> Vec<Result<Value, String>> {
    replies
        .into_iter()
        .map(|r| r.map(|r| Value::from_nodes(&r.nodes)))
        .collect()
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

/// Why a call failed (ADR 0032, section 10).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Error {
    /// The server answered an error to [`command`]: `WRONGTYPE ...`.
    /// A plain command did not run.
    /// The text is the server's first word (when it is 1 to 16
    /// letters `A-Z`, else `ERR`) and the node's own text
    /// (`WRONGTYPE wrong kind of value for the command; the server's text
    /// is in the node's log`): match on the first word, never on the
    /// rest. The same holds for a [`pipeline`]'s or an [`atomic`]'s
    /// error results, for [`Value::Error`] and for a block refused while
    /// queueing.
    Server(String),
    /// A server error from a script or function. The text follows the
    /// same rules as [`Error::Server`], but writes may have happened.
    ScriptServer(String),
    /// The binding does not exist, is not a Redis binding, this class is
    /// not listed in its `classes`, it has no URL, or the command was
    /// refused before anything was sent (a blocking command, one that
    /// changes the connection). In [`atomic`], the server refused the
    /// block or a command while queueing: none of it ran. Retrying does
    /// not help.
    NotAllowed(String),
    /// Nothing of the call ran: no connection in time (`pool busy`), the
    /// connect failed, the node is too busy (`node busy`), the node no
    /// longer holds this actor (`not held`), or the server refused an
    /// [`atomic`] block for now (loading, busy). Safe to retry.
    Unavailable(String),
    /// The deadline passed after the call was sent: what it changes may
    /// have happened, and may still. An unknown outcome.
    Timeout,
    /// The connection broke once a byte of the call may have left. In
    /// [`atomic`], the block ran whole or not at all. An unknown outcome.
    UnknownOutcome(String),
    /// The request or the answer passed a limit. A request over a limit is
    /// not sent; an answer over a limit is read after the commands ran:
    /// what they change happened, only the replies are lost.
    TooLarge,
}

impl Error {
    fn lift(e: wit::Error, command: &[u8]) -> Self {
        const SCRIPTS: [&str; 6] = [
            "EVAL",
            "EVALSHA",
            "EVAL_RO",
            "EVALSHA_RO",
            "FCALL",
            "FCALL_RO",
        ];
        match e {
            wit::Error::Server(s)
                if SCRIPTS
                    .iter()
                    .any(|name| command.eq_ignore_ascii_case(name.as_bytes())) =>
            {
                Self::ScriptServer(s)
            }
            wit::Error::Server(s) => Self::Server(s),
            wit::Error::Connect(e) => Self::lift_connect(e),
        }
    }

    fn lift_connect(e: ConnectError) -> Self {
        match e {
            ConnectError::NotAllowed(s) => Self::NotAllowed(s),
            ConnectError::Unavailable(s) => Self::Unavailable(s),
            ConnectError::Timeout => Self::Timeout,
            ConnectError::UnknownOutcome(s) => Self::UnknownOutcome(s),
            ConnectError::TooLarge => Self::TooLarge,
        }
    }

    /// The error's kind: `server`, `not-allowed`, `unavailable`,
    /// `timeout`, `unknown-outcome` or `too-large`.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Server(_) | Self::ScriptServer(_) => "server",
            Self::NotAllowed(_) => "not-allowed",
            Self::Unavailable(_) => "unavailable",
            Self::Timeout => "timeout",
            Self::UnknownOutcome(_) => "unknown-outcome",
            Self::TooLarge => "too-large",
        }
    }

    /// Whether what the call changes may have happened: run it again only
    /// if it is keyed, so that a second run changes nothing.
    pub fn is_unknown_outcome(&self) -> bool {
        matches!(
            self,
            Self::ScriptServer(_) | Self::Timeout | Self::UnknownOutcome(_) | Self::TooLarge
        )
    }

    /// Whether nothing of the call reached the server, so that running it
    /// again cannot run it twice (`unavailable`).
    pub fn is_safe_to_retry(&self) -> bool {
        matches!(self, Self::Unavailable(_))
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Server(s) | Self::ScriptServer(s) => write!(f, "server: {s}"),
            Self::NotAllowed(s) => write!(f, "not allowed: {s}"),
            Self::Unavailable(s) => write!(f, "unavailable: {s}"),
            Self::Timeout => f.write_str("timeout: the call may have run"),
            Self::UnknownOutcome(s) => write!(f, "unknown outcome: {s}"),
            Self::TooLarge => f.write_str("too large: the commands may have run"),
        }
    }
}

impl std::error::Error for Error {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_script_can_write_then_answer_an_error() {
        for name in [
            "eval",
            "EvalSha",
            "EVAL_RO",
            "EVALSHA_RO",
            "FCALL",
            "fcall_ro",
        ] {
            let e = Error::lift(
                wit::Error::Server("ERR script failed".into()),
                name.as_bytes(),
            );
            assert_eq!(e.kind(), "server");
            assert!(e.is_unknown_outcome());
            assert!(!e.is_safe_to_retry());
        }
    }

    #[test]
    fn a_plain_server_error_did_not_run() {
        let e = Error::lift(wit::Error::Server("WRONGTYPE bad key".into()), b"GET");
        assert_eq!(e, Error::Server("WRONGTYPE bad key".into()));
        assert!(!e.is_unknown_outcome());
        assert!(!e.is_safe_to_retry());
    }

    #[test]
    fn a_flat_reply_is_rebuilt_into_its_tree() {
        // `XRANGE`'s shape: entries of [id, [field, value, ...]].
        let nodes = [
            Node::Array(2),
            Node::Array(2),
            Node::Bulk(b"1-0".to_vec()),
            Node::Array(2),
            Node::Bulk(b"f".to_vec()),
            Node::Bulk(b"v".to_vec()),
            Node::Array(2),
            Node::Bulk(b"2-0".to_vec()),
            Node::Array(0),
        ];
        let tree = Value::from_nodes(&nodes);
        let entries = tree.as_array().unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].as_array().unwrap()[0].as_str(), Some("1-0"));
        assert_eq!(
            entries[0].as_array().unwrap()[1],
            Value::Array(vec![Value::Bulk(b"f".to_vec()), Value::Bulk(b"v".to_vec())])
        );
        assert_eq!(entries[1].as_array().unwrap()[1], Value::Array(Vec::new()));
        let map = Value::from_nodes(&[Node::Map(1), Node::Status("k".into()), Node::Integer(3)]);
        assert_eq!(
            map,
            Value::Map(vec![(Value::Status("k".into()), Value::Integer(3))])
        );
        // Cut short: no panic.
        assert_eq!(
            Value::from_nodes(&[Node::Array(3), Node::Nil]),
            Value::Array(vec![Value::Nil])
        );
        assert_eq!(Value::from_nodes(&[]), Value::Nil);
    }

    #[test]
    fn arguments_take_strings_or_bytes() {
        assert_eq!(["SET", "k"].args(), vec![b"SET".to_vec(), b"k".to_vec()]);
        let owned: Vec<Vec<u8>> = vec![b"GET".to_vec(), vec![0, 255]];
        assert_eq!(owned.args(), owned);
        let words: &[&str] = &["PING"];
        assert_eq!(words.args(), vec![b"PING".to_vec()]);
    }
}
