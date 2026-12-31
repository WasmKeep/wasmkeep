//! What each import of the actor world does to the world outside the actor:
//! the closed list that a class whose answers wait for their write
//! (`writes = "gated"`) goes by. An import that is not in the table is on
//! neither side, and a test fails for it: a function added to the world is
//! sorted here before it can be called.
//!
//! The functions that pass without waiting are few and named. Every other
//! function of the `wasmkeep:*` interfaces waits until the bucket has the
//! actor's commits, a read of a file or of a connector too: what it asks
//! for can say what the actor wrote.

/// What a call does to the world outside the actor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Way {
    /// Nothing leaves the actor.
    Inside,
    /// A line in the log. It goes out at once, and may name a write that
    /// is lost.
    Log,
    /// The answer to the event. It is held, and the event goes on.
    Held,
    /// Something leaves, and it is complete when the call returns. The
    /// actor's commits are in the bucket before it.
    Leaves,
    /// Something leaves, and what the call gave can still be written into
    /// through functions that do not wait themselves. The actor's commits
    /// are in the bucket before it, and from then on each later commit of
    /// the event is in the bucket before the guest runs on, until what was
    /// opened is finished.
    StaysOpen,
}

impl Way {
    /// Whether the actor's commits are in the bucket before the call does
    /// anything.
    #[must_use]
    pub const fn waits(self) -> bool {
        matches!(self, Self::Leaves | Self::StaysOpen)
    }
}

/// Every function of [`ALL`].
pub const ALL: &str = "*";

pub const STORAGE: &str = "wasmkeep:actor/storage@0.2.0";
pub const ALARMS: &str = "wasmkeep:actor/alarms@0.2.0";
pub const ACTORS: &str = "wasmkeep:actor/actors@0.2.0";
pub const CALLS: &str = "wasmkeep:actor/calls@0.2.0";
pub const WEBSOCKETS: &str = "wasmkeep:actor/websockets@0.2.0";
pub const ENV: &str = "wasmkeep:actor/env@0.2.0";
pub const WEBHOOK: &str = "wasmkeep:actor/webhook@0.2.0";
pub const HTTP_STREAM: &str = "wasmkeep:actor/http-stream@0.2.0";
pub const BLOBS: &str = "wasmkeep:actor/blobs@0.2.0";
pub const POSTGRES: &str = "wasmkeep:connect/postgres@0.1.0";
pub const POSTGRES_TRANSACTIONS: &str = "wasmkeep:connect/postgres-transactions@0.1.0";
pub const REDIS: &str = "wasmkeep:connect/redis@0.1.0";
pub const MYSQL: &str = "wasmkeep:connect/mysql@0.1.0";
pub const NATS: &str = "wasmkeep:connect/nats@0.1.0";
pub const S3: &str = "wasmkeep:connect/s3@0.1.0";
pub const WASI_HTTP_TYPES: &str = "wasi:http/types@0.2.12";
pub const WASI_HTTP_OUTGOING: &str = "wasi:http/outgoing-handler@0.2.12";

/// Where the guest sets its answer.
pub const ANSWER_SET: &str = "[static]response-outparam.set";
/// Where the guest sends a request of its own.
pub const HANDLE: &str = "handle";
/// Where the guest takes the body of a request of its own, to write into.
pub const REQUEST_BODY: &str = "[method]outgoing-request.body";
/// Where a body that the guest wrote into ends.
pub const BODY_FINISH: &str = "[static]outgoing-body.finish";

use Way::{Held, Inside, Leaves, Log, StaysOpen};

/// Interface, function (or [`ALL`]: only for an interface of WASI, whose
/// functions are fixed by its version), and what the call does. A row that
/// names a function comes before the row of its whole interface.
pub const TABLE: &[(&str, &str, Way)] = &[
    // The actor's own database. A write is held back by what leaves after
    // it, not by itself. `flush` and both deletes wait for the bucket by
    // their own meaning.
    (STORAGE, "exec", Inside),
    (STORAGE, "exec-durable", Inside),
    (STORAGE, "query", Inside),
    (STORAGE, "delete-self", Inside),
    (STORAGE, "delete-self-durable", Inside),
    (STORAGE, "flush", Inside),
    (ALARMS, "set-alarm", Inside),
    (ALARMS, "get-alarm", Inside),
    (ALARMS, "clear-alarm", Inside),
    (ACTORS, "self-address", Inside),
    (WEBSOCKETS, "connections", Inside),
    (ENV, "get", Inside),
    (WEBHOOK, "verify", Inside),
    // Another actor.
    (ACTORS, "call", Leaves),
    (CALLS, "call-many", Leaves),
    // A socket of the actor.
    (WEBSOCKETS, "send", Leaves),
    (WEBSOCKETS, "close", Leaves),
    // A request of the host's own client. Its body is whole in `open`; a
    // read after it waits again, for nothing if nothing was committed.
    (HTTP_STREAM, "open", Leaves),
    (HTTP_STREAM, "read", Leaves),
    (HTTP_STREAM, "events", Leaves),
    (HTTP_STREAM, "close", Leaves),
    // Files. What is written into an upload is staged, and seen by nobody
    // before `finish`.
    (BLOBS, "head", Leaves),
    (BLOBS, "get", Leaves),
    (BLOBS, "put", Leaves),
    (BLOBS, "open-read", Leaves),
    (BLOBS, "open-write", Leaves),
    (BLOBS, "[method]upload.body", Leaves),
    (BLOBS, "[static]upload.finish", Leaves),
    (BLOBS, "delete", Leaves),
    (BLOBS, "list", Leaves),
    (BLOBS, "link-download", Leaves),
    (BLOBS, "link-upload", Leaves),
    // Connectors. Each call of a transaction waits itself.
    (POSTGRES, "query", Leaves),
    (POSTGRES, "exec", Leaves),
    (POSTGRES, "batch", Leaves),
    (POSTGRES_TRANSACTIONS, "begin", Leaves),
    (POSTGRES_TRANSACTIONS, "[method]transaction.query", Leaves),
    (POSTGRES_TRANSACTIONS, "[method]transaction.exec", Leaves),
    (POSTGRES_TRANSACTIONS, "[method]transaction.commit", Leaves),
    (
        POSTGRES_TRANSACTIONS,
        "[method]transaction.rollback",
        Leaves,
    ),
    (REDIS, "command", Leaves),
    (REDIS, "pipeline", Leaves),
    (REDIS, "atomic", Leaves),
    (MYSQL, "query", Leaves),
    (MYSQL, "exec", Leaves),
    (MYSQL, "batch", Leaves),
    (NATS, "publish", Leaves),
    (NATS, "request", Leaves),
    (S3, "head", Leaves),
    (S3, "get", Leaves),
    (S3, "put", Leaves),
    (S3, "delete", Leaves),
    (S3, "list", Leaves),
    (S3, "link-download", Leaves),
    (S3, "link-upload", Leaves),
    // WASI HTTP. The answer is held. A request of the guest's own leaves
    // at `handle`; its body can be written into after that, through
    // `wasi:io/streams`, until it is finished. All else builds and reads
    // values in the guest's own tables.
    (WASI_HTTP_TYPES, ANSWER_SET, Held),
    (WASI_HTTP_TYPES, REQUEST_BODY, StaysOpen),
    (WASI_HTTP_TYPES, ALL, Inside),
    (WASI_HTTP_OUTGOING, HANDLE, Leaves),
    // A stream writes where the function that gave it leads: into the
    // answer (held), a request's body (above), an upload (staged), or the
    // log.
    ("wasi:io/streams@0.2.12", ALL, Inside),
    ("wasi:io/poll@0.2.12", ALL, Inside),
    ("wasi:io/error@0.2.12", ALL, Inside),
    ("wasi:cli/stdout@0.2.12", ALL, Log),
    ("wasi:cli/stderr@0.2.12", ALL, Log),
    // Given empty: no input, no arguments, no variables, no terminal.
    ("wasi:cli/stdin@0.2.12", ALL, Inside),
    ("wasi:cli/environment@0.2.12", ALL, Inside),
    ("wasi:cli/exit@0.2.12", ALL, Inside),
    ("wasi:cli/terminal-stdin@0.2.12", ALL, Inside),
    ("wasi:cli/terminal-stdout@0.2.12", ALL, Inside),
    ("wasi:cli/terminal-stderr@0.2.12", ALL, Inside),
    ("wasi:clocks/monotonic-clock@0.2.12", ALL, Inside),
    ("wasi:clocks/wall-clock@0.2.12", ALL, Inside),
    ("wasi:random/random@0.2.12", ALL, Inside),
    ("wasi:random/insecure-seed@0.2.12", ALL, Inside),
];

/// What `function` of `interface` does, or `None` for one that the table
/// does not have.
#[must_use]
pub fn way(interface: &str, function: &str) -> Option<Way> {
    TABLE
        .iter()
        .find(|(i, f, _)| *i == interface && (*f == function || *f == ALL))
        .map(|(_, _, way)| *way)
}

/// The call as a guest's author knows it: `actors.call`,
/// `postgres-transactions.transaction.commit`.
#[must_use]
pub fn spoken(interface: &str, function: &str) -> String {
    let interface = interface.split('@').next().unwrap_or(interface);
    let interface = interface.rsplit('/').next().unwrap_or(interface);
    let function = function
        .strip_prefix("[method]")
        .or_else(|| function.strip_prefix("[static]"))
        .unwrap_or(function);
    format!("{interface}.{function}")
}
