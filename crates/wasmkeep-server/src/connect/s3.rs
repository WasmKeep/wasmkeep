//! A narrow client of the S3 API, for a bucket of the app's own: `head`, `get`, `put`,
//! `delete`, `list`, and links signed for a browser. Nothing calls it yet: the binding, the
//! check that it is not a cluster's bucket, and the interface come after it.
//!
//! Written here rather than taken from `object_store`, the node's client of its own bucket,
//! so that:
//!
//! - every key can be named ([`key`]): one object `a//b` in somebody's bucket is an ordinary
//!   one, and not the end of a listing;
//! - no key leaves the binding's prefix: `.` and `..` as a segment are refused, and the path
//!   is sent as it was signed ([`sign`]), by nothing that could shorten it;
//! - the credentials are those of the binding's URL and no others ([`target`]): there is no
//!   environment, profile or machine to ask;
//! - each request goes out once, on a socket that the connection policy opened and checked
//!   ([`client`]). It is never sent again by itself, no redirect is followed, and what is
//!   said of its outcome is what is known: whether a byte of it has left;
//! - an answer is read under a cap whatever length it claims, and its XML ([`answer`]) by a
//!   reader that knows two documents.
//!
//! It answers in the connectors' words ([`super::Failure`]), with one difference: a request
//! that changes nothing is safe to send again, so where its outcome is not known it is
//! `unavailable`. That is said of a write only while no byte of it has left.

mod answer;
mod client;
mod key;
mod sign;
mod target;

#[cfg(test)]
mod tests;

/// One object through an event, and one request's body.
const MAX_BODY: usize = 16 * 1024 * 1024;
/// A page of a listing: a thousand keys of 1,024 bytes, each written as `%XX`, and the rest
/// of each entry.
const MAX_LIST: usize = 8 * 1024 * 1024;
/// What is read of an error's document.
const MAX_ERROR: usize = 64 * 1024;
/// A listing's page.
const MAX_KEYS: u32 = 1_000;

/// What the bucket keeps of an object.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Info {
    /// The whole object's, also in the answer to a range.
    size: u64,
    content_type: Option<String>,
    /// As it was sent, quotes and all: it goes back in `if_match`.
    etag: Option<String>,
    modified_ms: Option<u64>,
}

/// Why a call has no answer.
#[derive(Debug, Clone, PartialEq)]
enum Error {
    /// As every connector says it.
    Connect(super::Failure),
    /// The condition of a `put` does not hold.
    Conflict,
    /// The bucket refused: its status, its code (one word) and, for the node's log alone, its
    /// own text.
    Bucket {
        status: u16,
        code: String,
        text: String,
    },
}

impl Error {
    fn refused(why: &str) -> Self {
        Self::Connect(super::Failure::NotAllowed(why.to_owned()))
    }

    fn unavailable(why: &str) -> Self {
        Self::Connect(super::Failure::Unavailable(why.to_owned()))
    }
}
