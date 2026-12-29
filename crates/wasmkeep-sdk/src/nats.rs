//! NATS through a binding the app declares ([ADR 0032]): [`publish`] a
//! message, or send a [`request`] and wait for its first reply, on a
//! connection the node keeps in a pool. The guest names the binding
//! (`[connections.events]` with `kind = "nats"` in `wasmkeep.toml`); the
//! node holds the URL and its credentials, and never hands them to the
//! guest. There is no subscribe: an actor cannot be woken by a message.
//!
//! ```ignore
//! use wasmkeep_sdk::nats;
//!
//! // Core NATS: returns once the server has the message.
//! nats::publish("events", "orders.created", br#"{"id":42}"#)?;
//!
//! // Into a JetStream stream, keyed by the caller's request: sent again
//! // after an unknown outcome, the stream keeps it once.
//! let ack = nats::publish_to_stream(
//!     "events",
//!     "orders.created",
//!     &[nats::header("Nats-Msg-Id", &key)],
//!     br#"{"id":42}"#,
//! )?;
//! let (stream, seq) = (ack.stream, ack.sequence);
//!
//! // A service's answer.
//! let reply = nats::request("events", "pricing.quote", b"sku-1")?;
//! let price = String::from_utf8_lossy(&reply.payload);
//! ```
//!
//! [`Error::is_safe_to_retry`] covers `unavailable` and `no-responders`.
//! For the latter, retry only if your services never send a bare 503.
//! Check [`Error::is_unknown_outcome`] if the message may have been delivered
//! or kept (`timeout`, `unknown-outcome`, and `too-large` on a reply). The
//! host never sends a message twice: a retry is the caller's, and a
//! publish into a stream retried after an unknown outcome carries a
//! `Nats-Msg-Id` header so the stream keeps it once (within its duplicate
//! window).
//!
//! A component imports `wasmkeep:connect/nats` only if it calls one of
//! these functions; one that does is deployed only once every node of the
//! app carries the NATS connector (WasmKeep 0.15). Fronts have them too
//! (`default-features = false`).
//!
//! [ADR 0032]: https://github.com/wasmkeep/wasmkeep/blob/main/docs/adr/0032-external-databases-and-brokers.md

use std::fmt;

use crate::front::bindings::wasmkeep::connect::nats as wit;
use crate::front::bindings::wasmkeep::connect::types::ConnectError;
pub use wit::{Ack, Header, JetstreamError, PublishOptions, Reply, RequestOptions};

/// A header: `nats::header("Nats-Msg-Id", "order-42")`.
pub fn header(name: &str, value: &str) -> Header {
    Header {
        name: name.to_owned(),
        value: value.to_owned(),
    }
}

/// Publishes `payload` on `subject`, with the default timeout (2 s, never
/// past the event's deadline): returns once the server has the message.
/// That says nothing of a JetStream stream; see [`publish_to_stream`].
pub fn publish(binding: &str, subject: &str, payload: &[u8]) -> Result<(), Error> {
    publish_with(binding, subject, &[], payload, &PublishOptions::default()).map(|_| ())
}

/// Publishes into the JetStream stream that holds `subject`, and returns
/// its acknowledgement: the stream and the message's sequence, and whether
/// it was a duplicate (a `Nats-Msg-Id` the stream already had). No stream
/// for the subject is [`Error::NoResponders`].
pub fn publish_to_stream(
    binding: &str,
    subject: &str,
    headers: &[Header],
    payload: &[u8],
) -> Result<Ack, Error> {
    let options = PublishOptions {
        timeout_ms: None,
        jetstream: true,
    };
    match publish_with(binding, subject, headers, payload, &options)? {
        Some(ack) => Ok(ack),
        None => Err(Error::UnknownOutcome(
            "the stream's acknowledgement is missing".into(),
        )),
    }
}

/// [`publish`] with headers and options (a timeout; `jetstream` to wait
/// for the stream's acknowledgement, returned).
pub fn publish_with(
    binding: &str,
    subject: &str,
    headers: &[Header],
    payload: &[u8],
    options: &PublishOptions,
) -> Result<Option<Ack>, Error> {
    wit::publish(binding, subject, headers, payload, *options)
        .map_err(|e| Error::lift(e, Call::Publish))
}

/// Sends `payload` on `subject` with a reply subject the node owns, and
/// returns the first reply, with the default timeout (2 s, never past the
/// event's deadline). Nobody listening is [`Error::NoResponders`]; no
/// reply in time is [`Error::Timeout`].
pub fn request(binding: &str, subject: &str, payload: &[u8]) -> Result<Reply, Error> {
    request_with(binding, subject, &[], payload, &RequestOptions::default())
}

/// [`request`] with headers and options (a timeout).
pub fn request_with(
    binding: &str,
    subject: &str,
    headers: &[Header],
    payload: &[u8],
    options: &RequestOptions,
) -> Result<Reply, Error> {
    wit::request(binding, subject, headers, payload, *options)
        .map_err(|e| Error::lift(e, Call::Request))
}

impl Reply {
    /// The first value of the header `name` (compared without case), if
    /// any.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|h| h.name.eq_ignore_ascii_case(name))
            .map(|h| h.value.as_str())
    }
}

impl PublishOptions {
    /// A timeout in milliseconds, never past the event's deadline.
    pub fn timeout_ms(ms: u32) -> Self {
        Self {
            timeout_ms: Some(ms),
            jetstream: false,
        }
    }

    /// Waits for the JetStream stream's acknowledgement.
    #[must_use]
    pub fn jetstream(mut self) -> Self {
        self.jetstream = true;
        self
    }
}

#[allow(clippy::derivable_impls)] // the type is generated
impl Default for PublishOptions {
    fn default() -> Self {
        Self {
            timeout_ms: None,
            jetstream: false,
        }
    }
}

impl RequestOptions {
    /// A timeout in milliseconds, never past the event's deadline.
    pub fn timeout_ms(ms: u32) -> Self {
        Self {
            timeout_ms: Some(ms),
        }
    }
}

#[allow(clippy::derivable_impls)] // the type is generated
impl Default for RequestOptions {
    fn default() -> Self {
        Self { timeout_ms: None }
    }
}

/// Which function failed: a `too-large` reply means the request went.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Call {
    Publish,
    Request,
}

/// Why a call failed.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Error {
    /// The server's permissions refused the message: `publishing to
    /// "orders" is refused by the server's permissions` (the node's text,
    /// never the server's).
    Server(String),
    /// The no-responders status. A service can send the same bare 503
    /// after acting on a request.
    NoResponders,
    /// The stream refused the message, and did not keep it: its status
    /// code, JetStream's own code (`10071` for a wrong last sequence) and
    /// the node's description of that code.
    Jetstream(JetstreamError),
    /// The binding does not exist, this class is not listed, it has no
    /// URL, or the subject or a header is refused (`$SYS.`, `_INBOX.`, a
    /// wildcard).
    NotAllowed(String),
    /// Nothing was sent: no connection in time, the connect refused, the
    /// node busy. Safe to retry.
    Unavailable(String),
    /// No answer in time after the message was sent: it may have been
    /// delivered.
    Timeout,
    /// The connection broke once the message may have left: it may have
    /// been delivered.
    UnknownOutcome(String),
    /// The message passed the server's largest payload or the request cap
    /// (nothing sent), or a request's reply passed the binding's caps (the
    /// request went).
    TooLarge {
        /// A request's: its reply may be the one over the cap.
        may_have_been_sent: bool,
    },
}

impl Error {
    pub(crate) fn lift(e: wit::Error, call: Call) -> Self {
        match e {
            wit::Error::Server(s) => Self::Server(s),
            wit::Error::NoResponders => Self::NoResponders,
            wit::Error::Jetstream(e) => Self::Jetstream(e),
            wit::Error::Connect(e) => match e {
                ConnectError::NotAllowed(s) => Self::NotAllowed(s),
                ConnectError::Unavailable(s) => Self::Unavailable(s),
                ConnectError::Timeout => Self::Timeout,
                ConnectError::UnknownOutcome(s) => Self::UnknownOutcome(s),
                ConnectError::TooLarge => Self::TooLarge {
                    may_have_been_sent: call == Call::Request,
                },
            },
        }
    }

    /// The error's kind as the WIT names it: `server`, `no-responders`,
    /// `jetstream`, `not-allowed`, `unavailable`, `timeout`,
    /// `unknown-outcome`, `too-large`.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Server(_) => "server",
            Self::NoResponders => "no-responders",
            Self::Jetstream(_) => "jetstream",
            Self::NotAllowed(_) => "not-allowed",
            Self::Unavailable(_) => "unavailable",
            Self::Timeout => "timeout",
            Self::UnknownOutcome(_) => "unknown-outcome",
            Self::TooLarge { .. } => "too-large",
        }
    }

    /// Whether the message may have been delivered, or kept by a stream:
    /// a retry then needs a `Nats-Msg-Id` (a stream) or an idempotent
    /// receiver.
    pub fn is_unknown_outcome(&self) -> bool {
        match self {
            Self::Timeout | Self::UnknownOutcome(_) => true,
            Self::TooLarge { may_have_been_sent } => *may_have_been_sent,
            _ => false,
        }
    }

    /// True for unavailable and no responders. For no responders, retry
    /// only if your services never send a bare 503 themselves.
    pub fn is_safe_to_retry(&self) -> bool {
        matches!(self, Self::Unavailable(_) | Self::NoResponders)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Server(s) => write!(f, "server: {s}"),
            Self::NoResponders => {
                f.write_str("no responders: retry only if your services never send a bare 503")
            }
            Self::Jetstream(e) => write!(
                f,
                "jetstream {} ({}): {}",
                e.code, e.err_code, e.description
            ),
            Self::NotAllowed(s) => write!(f, "not allowed: {s}"),
            Self::Unavailable(s) => write!(f, "unavailable: {s}"),
            Self::Timeout => f.write_str("timeout: the message may have been delivered"),
            Self::UnknownOutcome(s) => write!(f, "unknown outcome: {s}"),
            Self::TooLarge {
                may_have_been_sent: true,
            } => f.write_str("too large: the request may have been delivered"),
            Self::TooLarge {
                may_have_been_sent: false,
            } => f.write_str("too large: nothing was sent"),
        }
    }
}

impl std::error::Error for Error {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_say_whether_the_message_may_have_gone() {
        let connect = |e| wit::Error::Connect(e);
        let publish = |e| Error::lift(e, Call::Publish);
        assert!(publish(connect(ConnectError::Unavailable("x".into()))).is_safe_to_retry());
        assert!(publish(wit::Error::NoResponders).is_safe_to_retry());
        assert_eq!(
            publish(wit::Error::NoResponders).to_string(),
            "no responders: retry only if your services never send a bare 503"
        );
        assert!(publish(connect(ConnectError::Timeout)).is_unknown_outcome());
        assert!(publish(connect(ConnectError::UnknownOutcome("x".into()))).is_unknown_outcome());
        assert!(!publish(connect(ConnectError::TooLarge)).is_unknown_outcome());
        assert!(Error::lift(connect(ConnectError::TooLarge), Call::Request).is_unknown_outcome());
        let refused = publish(wit::Error::Jetstream(JetstreamError {
            code: 400,
            err_code: 10071,
            description: "wrong last sequence: 3".into(),
        }));
        assert!(!refused.is_safe_to_retry() && !refused.is_unknown_outcome());
        assert_eq!(refused.kind(), "jetstream");
        assert_eq!(
            refused.to_string(),
            "jetstream 400 (10071): wrong last sequence: 3"
        );
    }

    #[test]
    fn a_reply_header_is_found_without_case() {
        let reply = Reply {
            headers: vec![header("Content-Type", "text/plain"), header("A", "1")],
            payload: Vec::new(),
        };
        assert_eq!(reply.header("content-type"), Some("text/plain"));
        assert_eq!(reply.header("B"), None);
        let options = PublishOptions::timeout_ms(500).jetstream();
        assert_eq!((options.timeout_ms, options.jetstream), (Some(500), true));
    }
}
