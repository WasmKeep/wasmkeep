//! Queues with at-least-once delivery, built from one actor ([ADR 0015]).
//!
//! A queue is an actor whose SQLite table holds its messages. A producer
//! [`send`](Client::send)s to it with `actors.call`; the send returns once
//! the message is durable. Messages leave the queue in one of two ways:
//!
//! - **Pull**: a consumer [`lease`](Client::lease)s a batch for a
//!   visibility timeout, then [`ack`](Client::ack)s each message (deleted)
//!   or [`retry`](Client::retry)s it. A message neither acked nor retried
//!   becomes visible again when its lease runs out.
//! - **Push**: given a [`Config::consumer`], the queue's alarm leases a
//!   batch and delivers it to that actor in the body of one call; the
//!   consumer answers one [`Outcome`] per message ([`handle_delivery`]).
//!   Failed or unanswered deliveries are retried with backoff, again by the
//!   alarm, so a quiet queue costs nothing between messages.
//!
//! Either way a message is delivered at least once and may be delivered
//! again (a lost ack, a lease that ran out, a failover), with the same
//! [`Message::id`]: consumers record the ids they handled when a duplicate
//! would matter. A message leased [`Config::max_attempts`] times without
//! an ack moves to the dead-letter table ([`Client::dead_letters`]).
//!
//! ```ignore
//! // The queue class (its own component, deployed as class `queue`):
//! use wasmkeep_sdk::queue::{self, Config};
//! struct Jobs;
//! fn config() -> Config { Config::new().consumer("app/worker") }
//! impl wasmkeep_sdk::Actor for Jobs {
//!     fn on_init() -> Result<(), String> { queue::store::init().map_err(|e| e.to_string()) }
//!     fn on_alarm() -> Result<(), String> { queue::store::on_alarm(&config()).map_err(|e| e.to_string()) }
//! }
//! impl wasmkeep_sdk::http::Guest for Jobs {
//!     fn handle(r: wasmkeep_sdk::http::IncomingRequest, o: wasmkeep_sdk::http::ResponseOutparam) {
//!         queue::store::handle(&config(), r, o)
//!     }
//! }
//! wasmkeep_sdk::export!(Jobs);
//!
//! // A producer:
//! wasmkeep_sdk::queue::Client::new("queue/jobs").send(b"resize 42")?;
//! ```
//!
//! Limits: a queue is one actor, so it handles one send, lease or delivery
//! at a time. Each send, lease or settlement that changes rows waits
//! for one durable write per batch (a bucket round trip
//! in a cluster). That allows roughly 18 writes a second with nodes next to their
//! bucket, under 2 from a desktop to R2. Those figures are the durable
//! write latencies measured on the actor soak, not on queues alone; see
//! the [limits](https://github.com/wasmkeep/wasmkeep/blob/main/docs/kv-and-queues.md#limits).
//! [`Client::send_batch`] shares one write; several queues (by key hash)
//! multiply it. A push delivery holds the queue's event while the consumer
//! runs. Ordering is by visibility time then id, so FIFO only with one
//! consumer, batches of one and no retries.
//!
//! [ADR 0015]: https://github.com/wasmkeep/wasmkeep/blob/main/docs/adr/0015-kv-and-queues-as-sdk-patterns.md

// The actor's half of what goes over the wire has no user in a front.
#![cfg_attr(not(feature = "actor"), allow(dead_code))]

use std::fmt;

#[cfg(feature = "actor")]
use crate::http::{self, IncomingRequest, Method, ResponseOutparam};
#[cfg(test)]
use crate::kv::test_store::{self as alarms, self as storage, now_ms, own};
use crate::wire::{self, Reader, Writer};
#[cfg(feature = "actor")]
use crate::{SqlError, Value, params};
#[cfg(all(feature = "actor", not(test)))]
use crate::{alarms, life::own, now_ms, storage};

const PREFIX: &str = "/wasmkeep-queue/v1";
/// The path a push delivery arrives on, at the consumer.
pub const DELIVER_PATH: &str = "/wasmkeep-queue/v1/deliver";
const DELAY: &str = "x-wasmkeep-queue-delay-ms";
const MAX_BODY: usize = 16 * 1024 * 1024;
// Leave room for the delivery frame, SQL results and a dead-letter reason.
const MAX_MESSAGE: usize = MAX_BODY - 64 * 1024;
// An older SDK stored larger ones. Up to this, one still fits in a lease, in
// a delivery, and in its row and the listing once it is dead.
#[cfg(feature = "actor")]
const MAX_CARRIED: usize = MAX_BODY - 128;
/// How the reason begins of a dead letter whose body is left out of a call.
const TOO_LARGE: &str = "too large: ";
/// Of a dead letter's reason, what a listing gives. Since 0.26 none is stored
/// that is longer; before, a consumer's answer was stored whole.
#[cfg(feature = "actor")]
const MAX_REASON: usize = 8 * 1024;
/// Messages one send may carry.
pub const MAX_BATCH: usize = 1000;

/// A queue's settings. Every field has a default; set what differs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// The actor (`class/name`) push deliveries go to; `None` (the
    /// default) for a pull-only queue.
    pub consumer: Option<String>,
    /// Messages per push delivery (default 10).
    pub batch: u32,
    /// How long a leased message stays invisible before it is delivered
    /// again (default 30 s).
    pub visibility_ms: u64,
    /// Leases before a message is dead-lettered (default 5).
    pub max_attempts: u32,
    /// First retry delay after a failed delivery, doubling per attempt
    /// (default 1 s) ...
    pub retry_base_ms: u64,
    /// ... up to this (default 5 min).
    pub retry_max_ms: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            consumer: None,
            batch: 10,
            visibility_ms: 30_000,
            max_attempts: 5,
            retry_base_ms: 1_000,
            retry_max_ms: 300_000,
        }
    }
}

impl Config {
    /// The defaults: pull only.
    pub fn new() -> Self {
        Self::default()
    }

    /// Push deliveries to `address` (`class/name`).
    pub fn consumer(mut self, address: &str) -> Self {
        self.consumer = Some(address.to_owned());
        self
    }

    /// Messages per push delivery (at least one).
    pub fn batch(mut self, n: u32) -> Self {
        self.batch = n.max(1);
        self
    }

    /// The visibility timeout.
    pub fn visibility_ms(mut self, ms: u64) -> Self {
        self.visibility_ms = ms;
        self
    }

    /// Leases before dead-lettering (at least one).
    pub fn max_attempts(mut self, n: u32) -> Self {
        self.max_attempts = n.max(1);
        self
    }

    /// Retry backoff: `base_ms` doubling up to `max_ms`.
    pub fn retry_backoff(mut self, base_ms: u64, max_ms: u64) -> Self {
        self.retry_base_ms = base_ms;
        self.retry_max_ms = max_ms.max(base_ms);
        self
    }

    /// The delay before attempt `attempt + 1`, after attempt `attempt`
    /// (1-based) failed.
    pub fn backoff(&self, attempt: u32) -> u64 {
        let doublings = attempt.saturating_sub(1).min(63);
        self.retry_base_ms
            .saturating_mul(1_u64 << doublings)
            .min(self.retry_max_ms)
    }
}

/// A leased or delivered message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    /// Unique within the queue, never reused, the same on every delivery.
    pub id: u64,
    /// Which delivery this is, from 1. Acks and retries name it, so one for
    /// an earlier lease of a message leased again is ignored.
    pub attempt: u32,
    /// When it was sent (milliseconds since the Unix epoch).
    pub enqueued_at: u64,
    /// What was sent.
    pub body: Vec<u8>,
}

/// What a consumer did with a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Handled: delete it.
    Ack,
    /// Deliver it again after this many milliseconds (`None`: the queue's
    /// backoff), unless it has had all its attempts.
    Retry(Option<u64>),
}

/// How many messages are where.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Stats {
    /// Visible now: the next lease or delivery takes them.
    pub ready: u64,
    /// Sent with a delay that has not passed.
    pub delayed: u64,
    /// Leased and not yet acked, or waiting for a retry.
    pub in_flight: u64,
    /// In the dead-letter table.
    pub dead: u64,
}

/// A dead-lettered message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeadLetter {
    /// The message as it was last delivered.
    pub message: Message,
    /// When it was dead-lettered.
    pub failed_at: u64,
    /// Why: attempts exhausted, or the last delivery error. Its first 8 KiB.
    pub reason: String,
    /// The body does not fit in a call, and `message.body` is empty in its
    /// place: do not send that one again. The queue has it still, and its own
    /// class reads it with [`store::dead_letters`].
    pub body_omitted: bool,
}

/// Why a queue operation failed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// The queue's database refused the operation.
    Storage(String),
    /// A failed call or an uncertain write, including a missing or
    /// malformed acknowledgement. A send may already be queued.
    Call(String),
    /// A rejected mutation, or an unexpected answer to a read.
    Refused(u16, String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Storage(m) => write!(f, "storage: {m}"),
            Error::Call(m) => f.write_str(m),
            Error::Refused(s, m) => write!(f, "queue answered {s}: {m}"),
        }
    }
}

impl std::error::Error for Error {}

#[cfg(feature = "actor")]
impl From<SqlError> for Error {
    fn from(e: SqlError) -> Self {
        Error::Storage(e.to_string())
    }
}

fn encode_messages(messages: &[Message]) -> Vec<u8> {
    let mut w = Writer::default();
    w.u64(messages.len() as u64);
    for m in messages {
        w.u64(m.id)
            .u64(u64::from(m.attempt))
            .u64(m.enqueued_at)
            .bytes(&m.body);
    }
    w.finish()
}

fn decode_messages(buf: &[u8]) -> Option<Vec<Message>> {
    let mut r = Reader::new(buf);
    let n = r.u64()?;
    let mut out = Vec::new();
    for _ in 0..n {
        out.push(Message {
            id: r.u64()?,
            attempt: u32::try_from(r.u64()?).ok()?,
            enqueued_at: r.u64()?,
            body: r.bytes()?.to_vec(),
        });
    }
    r.is_empty().then_some(out)
}

/// One settlement: (id, attempt, outcome).
type Settlement = (u64, u32, Outcome);

/// `u64::MAX` in the delay slot means "the queue's backoff".
fn encode_settlements(items: &[Settlement]) -> Vec<u8> {
    let mut w = Writer::default();
    w.u64(items.len() as u64);
    for (id, attempt, outcome) in items {
        let (kind, delay) = match outcome {
            Outcome::Ack => (0, 0),
            Outcome::Retry(d) => (1, d.unwrap_or(u64::MAX)),
        };
        w.u64(*id).u64(u64::from(*attempt)).u64(kind).u64(delay);
    }
    w.finish()
}

fn decode_settlements(buf: &[u8]) -> Option<Vec<Settlement>> {
    let mut r = Reader::new(buf);
    let n = r.u64()?;
    let mut out = Vec::new();
    for _ in 0..n {
        let id = r.u64()?;
        let attempt = u32::try_from(r.u64()?).ok()?;
        let outcome = match (r.u64()?, r.u64()?) {
            (0, _) => Outcome::Ack,
            (1, u64::MAX) => Outcome::Retry(None),
            (1, d) => Outcome::Retry(Some(d)),
            _ => return None,
        };
        out.push((id, attempt, outcome));
    }
    r.is_empty().then_some(out)
}

fn encode_counts(counts: &[u64]) -> Vec<u8> {
    let mut w = Writer::default();
    w.u64(counts.len() as u64);
    for c in counts {
        w.u64(*c);
    }
    w.finish()
}

pub(crate) fn decode_counts(buf: &[u8]) -> Option<Vec<u64>> {
    let mut r = Reader::new(buf);
    let n = r.u64()?;
    let out: Option<Vec<u64>> = (0..n).map(|_| r.u64()).collect();
    out.filter(|_| r.is_empty())
}

fn encode_bodies(bodies: &[&[u8]]) -> Vec<u8> {
    let mut w = Writer::default();
    w.u64(bodies.len() as u64);
    for b in bodies {
        w.bytes(b);
    }
    w.finish()
}

fn decode_bodies(buf: &[u8]) -> Option<Vec<Vec<u8>>> {
    let mut r = Reader::new(buf);
    let n = r.u64()?;
    let out: Option<Vec<Vec<u8>>> = (0..n).map(|_| r.bytes().map(<[u8]>::to_vec)).collect();
    out.filter(|_| r.is_empty())
}

fn refused(status: u16, body: &[u8]) -> Error {
    Error::Refused(status, String::from_utf8_lossy(body).trim().to_owned())
}

pub(crate) fn bad_reply() -> Error {
    Error::Call("queue answered 200: malformed reply from queue".into())
}

/// A queue mutation may have committed even if the reply is an error.
pub(crate) fn answered(r: crate::actors::Response) -> Result<Vec<u8>, Error> {
    if r.status == 200 {
        Ok(r.body)
    } else if wire::rejected(r.status) {
        Err(refused(r.status, &r.body))
    } else {
        Err(Error::Call(refused(r.status, &r.body).to_string()))
    }
}

/// Reaches one queue actor.
#[derive(Debug, Clone)]
pub struct Client {
    address: String,
}

impl Client {
    /// The queue at `address` (`class/name`).
    pub fn new(address: &str) -> Self {
        Self {
            address: address.to_owned(),
        }
    }

    fn call(
        &self,
        method: &str,
        path: String,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    ) -> Result<Vec<u8>, Error> {
        let response =
            wire::call_known(&self.address, method, path, headers, body).map_err(Error::Call)?;
        if method == "GET" && response.status != 200 {
            return Err(refused(response.status, &response.body));
        }
        answered(response)
    }

    /// Queues `body`; returns its id once it is durable.
    pub fn send(&self, body: impl AsRef<[u8]>) -> Result<u64, Error> {
        self.send_delayed(body, 0)
    }

    /// Queues `body`, visible after `delay_ms`.
    pub fn send_delayed(&self, body: impl AsRef<[u8]>, delay_ms: u64) -> Result<u64, Error> {
        let ids = self.send_batch_delayed(&[body.as_ref()], delay_ms)?;
        ids.first().copied().ok_or_else(bad_reply)
    }

    /// Queues several messages in one durable write; returns their ids in
    /// order. All or none are queued.
    pub fn send_batch(&self, bodies: &[&[u8]]) -> Result<Vec<u64>, Error> {
        self.send_batch_delayed(bodies, 0)
    }

    fn send_batch_delayed(&self, bodies: &[&[u8]], delay_ms: u64) -> Result<Vec<u64>, Error> {
        let headers = vec![(DELAY.to_owned(), delay_ms.to_string())];
        let reply = self.call(
            "POST",
            format!("{PREFIX}/send"),
            headers,
            encode_bodies(bodies),
        )?;
        let ids = decode_counts(&reply).ok_or_else(bad_reply)?;
        if ids.len() != bodies.len() || ids.contains(&0) {
            return Err(bad_reply());
        }
        Ok(ids)
    }

    /// Leases up to `max` visible messages for `visibility_ms`. A batch
    /// is limited to 1,000 messages and the bytes that fit in one call.
    pub fn lease(&self, max: u32, visibility_ms: u64) -> Result<Vec<Message>, Error> {
        let path = format!("{PREFIX}/lease?max={max}&visibility_ms={visibility_ms}");
        let reply = self.call("POST", path, Vec::new(), Vec::new())?;
        decode_messages(&reply)
            .filter(|ms| ms.len() <= max as usize && ms.iter().all(|m| m.id != 0 && m.attempt != 0))
            .ok_or_else(bad_reply)
    }

    /// Deletes a leased message. `false` if this lease is no longer current
    /// (it expired or was already settled).
    pub fn ack(&self, message: &Message) -> Result<bool, Error> {
        self.settle(&[(message.id, message.attempt, Outcome::Ack)])
            .map(|v| v.first() == Some(&true))
    }

    /// Makes a leased message visible again after `delay_ms` (`None`: the
    /// queue's backoff). `false` if this lease is no longer current.
    pub fn retry(&self, message: &Message, delay_ms: Option<u64>) -> Result<bool, Error> {
        self.settle(&[(message.id, message.attempt, Outcome::Retry(delay_ms))])
            .map(|v| v.first() == Some(&true))
    }

    /// Settles several leased messages in one call; one flag per item,
    /// `true` where the lease was current.
    pub fn settle(&self, items: &[(u64, u32, Outcome)]) -> Result<Vec<bool>, Error> {
        let reply = self.call(
            "POST",
            format!("{PREFIX}/settle"),
            Vec::new(),
            encode_settlements(items),
        )?;
        let flags = decode_counts(&reply).ok_or_else(bad_reply)?;
        if flags.len() != items.len() || flags.iter().any(|&f| f > 1) {
            return Err(bad_reply());
        }
        Ok(flags.into_iter().map(|f| f == 1).collect())
    }

    /// How many messages are ready, delayed, in flight and dead.
    pub fn stats(&self) -> Result<Stats, Error> {
        let reply = self.call("GET", format!("{PREFIX}/stats"), Vec::new(), Vec::new())?;
        match decode_counts(&reply).as_deref() {
            Some(&[ready, delayed, in_flight, dead]) => Ok(Stats {
                ready,
                delayed,
                in_flight,
                dead,
            }),
            _ => Err(bad_read_reply()),
        }
    }

    /// The oldest `limit` dead-lettered messages.
    pub fn dead_letters(&self, limit: u32) -> Result<Vec<DeadLetter>, Error> {
        let reply = self.call(
            "GET",
            format!("{PREFIX}/dead?limit={limit}"),
            Vec::new(),
            Vec::new(),
        )?;
        decode_dead(&reply, false).ok_or_else(bad_read_reply)
    }

    /// The dead letters after the one of (`failed_at`, `id`), oldest first:
    /// at most `limit` (1 or more), and fewer when their bodies fill a call.
    /// From `0, 0` they are all there; an empty page is the end. One that comes
    /// meanwhile can be before the place: to follow new ones, start again from
    /// `0, 0`. A queue whose class is built with an SDK before 0.27 refuses this.
    pub fn dead_letters_after(
        &self,
        failed_at: u64,
        id: u64,
        limit: u32,
    ) -> Result<Vec<DeadLetter>, Error> {
        page_of(limit)?;
        let path = dead_page_path(failed_at, id, limit);
        let response = wire::call_known(&self.address, "GET", path, Vec::new(), Vec::new());
        dead_page_answered(response.map_err(Error::Call)?)
    }

    /// Deletes dead letters (at most [`MAX_BATCH`]) in one durable write; one
    /// flag per id, `true` where it was there. A queue whose class is built
    /// with an SDK before 0.27 refuses this.
    pub fn delete_dead_letters(&self, ids: &[u64]) -> Result<Vec<bool>, Error> {
        let path = format!("{PREFIX}/dead/delete");
        let body = encode_counts(ids);
        let response = wire::call_known(&self.address, "POST", path, Vec::new(), body);
        dead_deleted(response.map_err(Error::Call)?, ids.len())
    }
}

/// A page of none would look like the end.
fn page_of(limit: u32) -> Result<(), Error> {
    if limit > 0 {
        return Ok(());
    }
    let message = "a page of dead letters has a limit of at least 1";
    Err(Error::Refused(400, message.into()))
}

fn dead_page_path(failed_at: u64, id: u64, limit: u32) -> String {
    format!("{PREFIX}/dead/page?failed_at={failed_at}&id={id}&limit={limit}")
}

/// An answer to what 0.27 added: 404 with these bytes is an older class's.
fn since_0_27(mut r: crate::actors::Response) -> crate::actors::Response {
    if r.status == 404 && r.body == b"not a queue operation\n" {
        r.body = b"the queue's class is built with an SDK before 0.27, which cannot do this: \
                   build it again and deploy it"
            .to_vec();
    }
    r
}

fn dead_page_answered(r: crate::actors::Response) -> Result<Vec<DeadLetter>, Error> {
    let r = since_0_27(r);
    if r.status != 200 {
        return Err(refused(r.status, &r.body));
    }
    decode_dead(&r.body, true).ok_or_else(bad_read_reply)
}

fn dead_deleted(r: crate::actors::Response, asked: usize) -> Result<Vec<bool>, Error> {
    let flags = decode_counts(&answered(since_0_27(r))?).ok_or_else(bad_reply)?;
    if flags.len() != asked || flags.iter().any(|&f| f > 1) {
        return Err(bad_reply());
    }
    Ok(flags.into_iter().map(|f| f == 1).collect())
}

fn bad_read_reply() -> Error {
    Error::Refused(200, "malformed reply from queue".into())
}

/// The dead letters of a listing, or of a `page`, which also says of each
/// whether its body was left out.
fn encode_dead(items: &[DeadLetter], page: bool) -> Vec<u8> {
    let mut w = Writer::default();
    w.u64(items.len() as u64);
    for d in items {
        let m = &d.message;
        w.u64(m.id)
            .u64(u64::from(m.attempt))
            .u64(m.enqueued_at)
            .bytes(&m.body)
            .u64(d.failed_at)
            .bytes(d.reason.as_bytes());
        if page {
            w.u64(u64::from(d.body_omitted));
        }
    }
    w.finish()
}

fn decode_dead(buf: &[u8], page: bool) -> Option<Vec<DeadLetter>> {
    let mut r = Reader::new(buf);
    let n = r.u64()?;
    let mut out = Vec::new();
    for _ in 0..n {
        let message = Message {
            id: r.u64()?,
            attempt: u32::try_from(r.u64()?).ok()?,
            enqueued_at: r.u64()?,
            body: r.bytes()?.to_vec(),
        };
        let failed_at = r.u64()?;
        let reason = String::from_utf8(r.bytes()?.to_vec()).ok()?;
        let body_omitted = if page {
            match r.u64()? {
                0 => false,
                1 => true,
                _ => return None,
            }
        } else {
            // The listing of before has no place for it but the reason.
            message.body.is_empty() && reason.starts_with(TOO_LARGE)
        };
        out.push(DeadLetter {
            message,
            failed_at,
            reason,
            body_omitted,
        });
    }
    r.is_empty().then_some(out)
}

/// Whether `request` is a push delivery from a queue (call
/// [`handle_delivery`] for it).
#[cfg(feature = "actor")]
pub fn is_delivery(request: &IncomingRequest) -> bool {
    matches!(request.method(), Method::Post)
        && request.path_with_query().as_deref() == Some(DELIVER_PATH)
}

/// Answers a push delivery: `handle` gets the sending queue's address
/// (`tenant/class/name`) and each message, and returns its outcome.
/// Deliveries from outside clients (without `x-wasmkeep-caller`) get `403`.
/// Record handled ids in this actor's database, in the same event, when a
/// duplicate delivery would matter.
#[cfg(feature = "actor")]
pub fn handle_delivery(
    request: IncomingRequest,
    out: ResponseOutparam,
    mut handle: impl FnMut(&str, &Message) -> Outcome,
) {
    let Some(queue) = wire::caller(&request) else {
        http::respond(
            out,
            403,
            "text/plain",
            b"deliveries come from queue actors\n",
        );
        return;
    };
    let Some(messages) = http::read_body(&request, MAX_BODY)
        .as_deref()
        .and_then(decode_messages)
    else {
        http::respond(out, 400, "text/plain", b"malformed delivery\n");
        return;
    };
    let outcomes: Vec<Settlement> = messages
        .iter()
        .map(|m| (m.id, m.attempt, handle(&queue, m)))
        .collect();
    http::respond(
        out,
        200,
        "application/octet-stream",
        &encode_settlements(&outcomes),
    );
}

/// The queue actor's side: its tables, the operations on them, push
/// delivery from the alarm, and the protocol [`Client`] speaks.
#[cfg(feature = "actor")]
pub mod store {
    use super::*;

    fn now() -> u64 {
        now_ms()
    }

    fn int(v: u64) -> i64 {
        i64::try_from(v).unwrap_or(i64::MAX)
    }

    fn uint(v: Option<&Value>) -> u64 {
        v.and_then(Value::as_i64)
            .and_then(|v| u64::try_from(v).ok())
            .unwrap_or(0)
    }

    /// The queue's tables, in the form `wasmkeep_schema` names.
    // AUTOINCREMENT: ids are never reused, so a late ack cannot settle a
    // newer message that took a deleted one's id. A restore takes the counter
    // back with the rows: `counts_on` moves it past what was given since.
    pub(crate) const PATTERN: crate::schema::Pattern = crate::schema::Pattern {
        name: "queue",
        version: 1,
        tables: &[
            crate::schema::Table {
                name: "wasmkeep_queue",
                ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_queue (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                body BLOB NOT NULL,
                enqueued_at INTEGER NOT NULL,
                visible_at INTEGER NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT
            )",
                columns: &[
                    ("id", "INTEGER"),
                    ("body", "BLOB"),
                    ("enqueued_at", "INTEGER"),
                    ("visible_at", "INTEGER"),
                    ("attempts", "INTEGER"),
                    ("last_error", "TEXT"),
                ],
            },
            crate::schema::Table {
                name: "wasmkeep_queue_dead",
                ddl: "CREATE TABLE IF NOT EXISTS wasmkeep_queue_dead (
                id INTEGER PRIMARY KEY,
                body BLOB NOT NULL,
                enqueued_at INTEGER NOT NULL,
                attempts INTEGER NOT NULL,
                failed_at INTEGER NOT NULL,
                reason TEXT NOT NULL
            )",
                columns: &[
                    ("id", "INTEGER"),
                    ("body", "BLOB"),
                    ("enqueued_at", "INTEGER"),
                    ("attempts", "INTEGER"),
                    ("failed_at", "INTEGER"),
                    ("reason", "TEXT"),
                ],
            },
        ],
    };

    /// Creates the tables (idempotent). Call from `on_init`. Fails when
    /// they are in a form this SDK does not read (`wasmkeep_schema`).
    ///
    /// Statements of your own go before it: with many dead letters, their index
    /// can use up what is left of the event's SQL time.
    pub fn init() -> Result<(), SqlError> {
        crate::schema::ensure_sql(&PATTERN)?;
        init_tables()?;
        crate::life::init(&mut crate::schema::Host).map_err(internal)?;
        // The last of all: if it takes the event's SQL time, whatever comes
        // after it fails.
        order_dead_letters();
        Ok(())
    }

    pub(super) fn init_tables() -> Result<(), SqlError> {
        storage::exec(PATTERN.tables[0].ddl, &[])?;
        storage::exec(
            "CREATE INDEX IF NOT EXISTS wasmkeep_queue_visible ON wasmkeep_queue (visible_at, id)",
            &[],
        )?;
        // Additive to form 1. Older writers leave the marker alone but
        // increment attempts, so a lease issued after rollback still works.
        // Old rows cannot distinguish a prior retry from an outstanding lease.
        if storage::query(
            "SELECT 1 FROM pragma_table_info('wasmkeep_queue') WHERE name='settled_attempt'",
            &[],
        )?
        .is_empty()
        {
            storage::exec(
                "ALTER TABLE wasmkeep_queue ADD COLUMN settled_attempt INTEGER NOT NULL DEFAULT 0",
                &[],
            )?;
        }
        storage::exec(PATTERN.tables[1].ddl, &[])?;
        Ok(())
    }

    /// The most that the index is built over in an init: with both, it takes
    /// a quarter of the 2 s that an event has for SQL (ADR 0066, section 4).
    pub(super) const ORDERED_LETTERS: i64 = 250_000;
    const ORDERED_BYTES: i64 = 512 << 20;

    /// The index for a page of dead letters: it begins in the middle, and
    /// `failed_at` is behind the body. A queue does without it, with slower
    /// pages, when its database has no room, and when it has so many letters
    /// that to build it could take all the time that an event has for SQL. A
    /// later init tries again.
    fn order_dead_letters() {
        let index = "SELECT 1 FROM sqlite_master WHERE name = 'wasmkeep_queue_dead_order'";
        // Of a body, `length` reads the size alone.
        let size = format!(
            "SELECT count(*), coalesce(sum(size), 0) FROM \
             (SELECT length(body) AS size FROM wasmkeep_queue_dead LIMIT {ORDERED_LETTERS} + 1)"
        );
        let small = |rows: &crate::Rows| {
            let of = |i: usize| rows.values[0][i].as_i64().unwrap_or(i64::MAX);
            of(0) <= ORDERED_LETTERS && of(1) <= ORDERED_BYTES
        };
        if storage::query(index, &[]).is_ok_and(|r| r.is_empty())
            && storage::query(&size, &[]).is_ok_and(|r| small(&r))
        {
            // One statement outside a transaction: a failure leaves nothing of it.
            let _ = storage::exec(
                "CREATE INDEX IF NOT EXISTS wasmkeep_queue_dead_order \
                 ON wasmkeep_queue_dead (failed_at, id)",
                &[],
            );
        }
    }

    fn internal(message: String) -> SqlError {
        SqlError {
            kind: crate::SqlErrorKind::Internal,
            message,
        }
    }

    /// Before ids are given: a queue that was put back goes on from the clock. The
    /// numbers that it gave since the moment it was put back to are with workers and in
    /// what consumers recorded, and must not come again for other messages.
    pub(crate) fn counts_on(
        db: &mut impl crate::schema::Sql,
        own: Option<&str>,
        now_ms: u64,
    ) -> Result<(), String> {
        crate::life::counts_on(db, PATTERN.name, own, now_ms, |db, clock| {
            // No row yet in a queue that nothing was ever sent to.
            db.exec(
                "INSERT INTO sqlite_sequence (name, seq) SELECT 'wasmkeep_queue', 0
                 WHERE NOT EXISTS (SELECT 1 FROM sqlite_sequence WHERE name = 'wasmkeep_queue')",
                &[],
            )?;
            db.exec(
                "UPDATE sqlite_sequence SET seq = max(seq, ?1) WHERE name = 'wasmkeep_queue'",
                &[clock.into()],
            )
        })
    }

    // A batch that changed rows waits for one durable commit. Empty polls
    // and stale settlements have nothing to publish.
    fn in_transaction<T>(f: impl FnOnce() -> Result<(T, bool), Error>) -> Result<T, Error> {
        storage::exec("BEGIN", &[])?;
        let result = f().and_then(|(value, durable)| {
            if durable {
                storage::exec_durable("COMMIT", &[])?;
            } else {
                storage::exec("COMMIT", &[])?;
            }
            Ok(value)
        });
        if result.is_err() {
            // A failed COMMIT may leave a transaction open.
            let _ = storage::exec("ROLLBACK", &[]);
        }
        result
    }

    /// Queues `bodies` (at most [`MAX_BATCH`]) in one durable transaction,
    /// visible after `delay_ms`; returns their ids. With a push consumer,
    /// sets the alarm.
    pub fn send(config: &Config, bodies: &[Vec<u8>], delay_ms: u64) -> Result<Vec<u64>, Error> {
        if bodies.is_empty() {
            return Ok(Vec::new());
        }
        if bodies.len() > MAX_BATCH {
            return Err(Error::Refused(
                413,
                format!("more than {MAX_BATCH} messages"),
            ));
        }
        if bodies.iter().any(|b| b.len() > MAX_MESSAGE) {
            return Err(Error::Refused(413, "message too large".into()));
        }
        let now = now();
        let visible = now.saturating_add(delay_ms);
        // One multi-row INSERT: all or none, and one durable write.
        let mut sql =
            String::from("INSERT INTO wasmkeep_queue (body, enqueued_at, visible_at) VALUES ");
        let mut args = Vec::with_capacity(bodies.len() * 3);
        for (i, body) in bodies.iter().enumerate() {
            sql.push_str(if i == 0 { "(?, ?, ?)" } else { ", (?, ?, ?)" });
            args.extend(params![body.as_slice(), int(now), int(visible)]);
        }
        let own = own();
        in_transaction(|| {
            counts_on(&mut crate::schema::Host, own.as_deref(), now).map_err(internal)?;
            storage::exec(&sql, &args)?;
            // AUTOINCREMENT with one writer: one statement's rows take
            // consecutive ids, ending at the last one inserted.
            let rows = storage::query("SELECT last_insert_rowid() AS id", &[])?;
            let last = uint(rows.get(0, "id"));
            if last < bodies.len() as u64 {
                return Err(Error::Storage("missing inserted message id".into()));
            }
            let first = last + 1 - bodies.len() as u64;
            if config.consumer.is_some() {
                wake_by(visible);
            }
            Ok(((first..=last).collect(), true))
        })
    }

    /// Sets the alarm to `at` unless one is already due by then.
    fn wake_by(at: u64) {
        if alarms::get_alarm().is_none_or(|pending| pending > at) {
            alarms::set_alarm(at);
        }
    }

    /// Moves visible messages that had all their attempts to the
    /// dead-letter table.
    fn bury_exhausted(config: &Config, now: u64) -> Result<bool, Error> {
        let args = params![int(now), i64::from(config.max_attempts)];
        storage::exec(
            "INSERT OR REPLACE INTO wasmkeep_queue_dead
                 (id, body, enqueued_at, attempts, failed_at, reason)
             SELECT id, body, enqueued_at, attempts, ?1,
                    'attempts exhausted' || COALESCE(': ' || last_error, '')
             FROM wasmkeep_queue WHERE visible_at <= ?1 AND attempts >= ?2",
            &args,
        )?;
        let buried = storage::exec(
            "DELETE FROM wasmkeep_queue WHERE visible_at <= ?1 AND attempts >= ?2",
            &args,
        )?;
        Ok(buried > 0)
    }

    /// Moves messages that no call can carry out of the first `max` visible
    /// ones to the dead-letter table, before anything counts an attempt.
    /// The largest rows leave no room for a reason: the listing gives it.
    fn set_aside_too_large(max: u32, now: u64) -> Result<bool, Error> {
        let mut changed = false;
        loop {
            let rows = storage::query(
                "SELECT id FROM (SELECT id, length(body) AS size FROM wasmkeep_queue
                 WHERE visible_at <= ?1 ORDER BY visible_at, id LIMIT ?2) WHERE size > ?3",
                &params![
                    int(now),
                    i64::from(max.min(MAX_BATCH as u32)),
                    MAX_CARRIED as i64
                ],
            )?;
            if rows.is_empty() {
                return Ok(changed);
            }
            for i in 0..rows.len() {
                let id = int(uint(rows.get(i, "id")));
                storage::exec(
                    "INSERT OR REPLACE INTO wasmkeep_queue_dead
                         (id, body, enqueued_at, attempts, failed_at, reason)
                     SELECT id, body, enqueued_at, attempts, ?2, ''
                     FROM wasmkeep_queue WHERE id = ?1",
                    &params![id, int(now)],
                )?;
                storage::exec("DELETE FROM wasmkeep_queue WHERE id = ?1", &params![id])?;
            }
            changed = true;
        }
    }

    /// Which rows a batch is of.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Of {
        Visible,
        Dead,
        /// Without the bodies that no call can carry.
        DeadForACall,
    }

    // Select the same ordered prefix twice, first without loading blobs.
    // 1 KiB covers the result and column names, 512 bytes per row covers
    // seven SQL cells and their allocations, more than the wire frame.
    // `from`: the moment for visible messages; for dead letters, those after this
    // moment and id.
    fn batch_rows(of: Of, limit: u32, from: (u64, u64)) -> Result<crate::Rows, Error> {
        let dead = of != Of::Visible;
        let (tail, extra, bytes) = if dead {
            // An old reason alone can be more than one SQL result holds. SQLite
            // makes NULL of a part of nothing.
            let reason = format!("ifnull(substr(CAST(reason AS BLOB), 1, {MAX_REASON}), x'')");
            (
                "FROM wasmkeep_queue_dead WHERE (failed_at, id) > (?2, ?3) \
                 ORDER BY failed_at, id LIMIT ?1",
                format!(", failed_at, {reason} AS reason, length(body) AS stored"),
                format!(" + length({reason})"),
            )
        } else {
            (
                "FROM wasmkeep_queue WHERE visible_at <= ?2 ORDER BY visible_at, id LIMIT ?1",
                String::new(),
                String::new(),
            )
        };
        let source = if of == Of::DeadForACall {
            format!("CASE WHEN length(body) > {MAX_CARRIED} THEN x'' ELSE body END")
        } else {
            "body".into()
        };
        let mut args = params![i64::from(limit.min(MAX_BATCH as u32)), int(from.0)];
        if dead {
            args.push(int(from.1).into());
        }
        let sizes = storage::query(
            &format!("SELECT length({source}){bytes} AS size {tail}"),
            &args,
        )?;
        if sizes.is_empty() {
            return Ok(sizes);
        }
        let mut left = MAX_BODY as u64 - 1024;
        let mut count = 0;
        for i in 0..sizes.len() {
            let size = uint(sizes.get(i, "size"));
            let Some(rest) = left.checked_sub(size + 512) else {
                break;
            };
            left = rest;
            count += 1;
        }
        // An old SDK could store a message that fits the wire but exceeds
        // one SQL result. Read that first body in two parts, without ever
        // skipping it for a smaller message.
        let split = count == 0;
        args[0] = Value::Integer(if split { 1 } else { count });
        const HALF: usize = MAX_BODY / 2;
        let body = if split {
            format!("substr(body, 1, {HALF})")
        } else {
            source
        };
        let mut rows = storage::query(
            &format!("SELECT id, {body} AS body, enqueued_at, attempts{extra} {tail}"),
            &args,
        )?;
        if split {
            let table = if dead {
                "wasmkeep_queue_dead"
            } else {
                "wasmkeep_queue"
            };
            let rest = storage::query(
                &format!("SELECT substr(body, {HALF} + 1) AS rest FROM {table} WHERE id = ?1"),
                &params![int(uint(rows.get(0, "id")))],
            )?;
            let Some(Value::Blob(first)) = rows.values.first_mut().and_then(|r| r.get_mut(1))
            else {
                return Err(Error::Storage("missing message body".into()));
            };
            let Some(Value::Blob(last)) = rest.get(0, "rest") else {
                return Err(Error::Storage("missing message tail".into()));
            };
            first.extend_from_slice(last);
        }
        Ok(rows)
    }

    /// Leases up to `max` visible messages until `visibility_ms` from now;
    /// dead-letters exhausted ones first.
    pub fn lease(config: &Config, max: u32, visibility_ms: u64) -> Result<Vec<Message>, Error> {
        let now = now();
        let until = now.saturating_add(visibility_ms);
        in_transaction(|| {
            let aside = set_aside_too_large(max, now)?;
            let buried = bury_exhausted(config, now)?;
            let rows = batch_rows(Of::Visible, max, (now, 0))?;
            let mut messages = Vec::with_capacity(rows.len());
            for i in 0..rows.len() {
                let id = uint(rows.get(i, "id"));
                let attempt = u32::try_from(uint(rows.get(i, "attempts")) + 1).unwrap_or(u32::MAX);
                storage::exec(
                    "UPDATE wasmkeep_queue SET attempts = ?2, visible_at = ?3 WHERE id = ?1",
                    &params![int(id), i64::from(attempt), int(until)],
                )?;
                messages.push(Message {
                    id,
                    attempt,
                    enqueued_at: uint(rows.get(i, "enqueued_at")),
                    body: rows
                        .get(i, "body")
                        .and_then(Value::as_bytes)
                        .unwrap_or_default()
                        .to_vec(),
                });
            }
            let changed = aside || buried || !messages.is_empty();
            Ok((messages, changed))
        })
    }

    /// Applies outcomes to leased messages; one flag per item, `true` where
    /// `(id, attempt)` was the current lease.
    pub fn settle(config: &Config, items: &[(u64, u32, Outcome)]) -> Result<Vec<bool>, Error> {
        settle_leased(config, items, now())
    }

    /// `live_at`: a lease that ran out by then is no longer current. A push delivery gives 0:
    /// the queue waits for the consumer in one event, so nobody leased its messages meanwhile,
    /// and work that took longer than the visibility timeout is done all the same.
    pub(super) fn settle_leased(
        config: &Config,
        items: &[(u64, u32, Outcome)],
        live_at: u64,
    ) -> Result<Vec<bool>, Error> {
        let now = now();
        let mut earliest = None::<u64>;
        in_transaction(|| {
            let mut flags = Vec::with_capacity(items.len());
            for &(id, attempt, outcome) in items {
                if attempt == 0 || id > i64::MAX as u64 {
                    flags.push(false);
                    continue;
                }
                let changed = match outcome {
                    Outcome::Ack => storage::exec(
                        "DELETE FROM wasmkeep_queue WHERE id = ?1 AND attempts = ?2
                         AND settled_attempt <> attempts AND visible_at > ?3",
                        &params![int(id), i64::from(attempt), int(live_at)],
                    )?,
                    Outcome::Retry(delay) => {
                        // Out of attempts: visible at once, so the next lease
                        // or delivery dead-letters it without waiting.
                        let delay = if attempt >= config.max_attempts {
                            0
                        } else {
                            delay.unwrap_or_else(|| config.backoff(attempt))
                        };
                        let at = now.saturating_add(delay);
                        let changed = storage::exec(
                            "UPDATE wasmkeep_queue SET visible_at = ?3, settled_attempt = attempts
                             WHERE id = ?1 AND attempts = ?2
                             AND settled_attempt <> attempts AND visible_at > ?4",
                            &params![int(id), i64::from(attempt), int(at), int(live_at)],
                        )?;
                        if changed == 1 {
                            earliest = Some(earliest.map_or(at, |e| e.min(at)));
                        }
                        changed
                    }
                };
                flags.push(changed == 1);
            }
            if let (Some(at), Some(_)) = (earliest, &config.consumer) {
                wake_by(at);
            }
            let changed = flags.contains(&true);
            Ok((flags, changed))
        })
    }

    /// Message counts.
    pub fn stats() -> Result<Stats, Error> {
        let rows = storage::query(
            "SELECT
                (SELECT COUNT(*) FROM wasmkeep_queue WHERE visible_at <= ?1) AS ready,
                (SELECT COUNT(*) FROM wasmkeep_queue WHERE visible_at > ?1 AND attempts = 0) AS delayed,
                (SELECT COUNT(*) FROM wasmkeep_queue WHERE visible_at > ?1 AND attempts > 0) AS in_flight,
                (SELECT COUNT(*) FROM wasmkeep_queue_dead) AS dead",
            &params![int(now())],
        )?;
        Ok(Stats {
            ready: uint(rows.get(0, "ready")),
            delayed: uint(rows.get(0, "delayed")),
            in_flight: uint(rows.get(0, "in_flight")),
            dead: uint(rows.get(0, "dead")),
        })
    }

    /// The oldest `limit` dead letters. Fewer when their bodies fill
    /// 16 MiB, and one that alone is larger than a call can carry whole.
    pub fn dead_letters(limit: u32) -> Result<Vec<DeadLetter>, Error> {
        dead_batch(Of::Dead, (0, 0), limit)
    }

    /// The dead letters after the one of (`failed_at`, `id`), oldest first, as
    /// [`dead_letters`] gives them. An empty page is the end, so `limit` is
    /// 1 or more. To follow new ones, start again from `0, 0`: one that comes
    /// meanwhile can be before the place.
    pub fn dead_letters_after(
        failed_at: u64,
        id: u64,
        limit: u32,
    ) -> Result<Vec<DeadLetter>, Error> {
        page_of(limit)?;
        dead_batch(Of::Dead, (failed_at, id), limit)
    }

    /// Deletes dead letters (at most [`MAX_BATCH`]) in one durable write; one
    /// flag per id, `true` where it was there.
    pub fn delete_dead_letters(ids: &[u64]) -> Result<Vec<bool>, Error> {
        if ids.len() > MAX_BATCH {
            let message = format!("more than {MAX_BATCH} dead letters");
            return Err(Error::Refused(413, message));
        }
        in_transaction(|| {
            let mut flags = Vec::with_capacity(ids.len());
            for &id in ids {
                let sql = "DELETE FROM wasmkeep_queue_dead WHERE id = ?1";
                flags.push(id <= i64::MAX as u64 && storage::exec(sql, &params![int(id)])? == 1);
            }
            let changed = flags.contains(&true);
            Ok((flags, changed))
        })
    }

    /// As [`Client::dead_letters`] gets them: a body that no call can carry
    /// is left out, and the reason says so.
    pub(super) fn dead_letters_for_a_call(
        after: (u64, u64),
        limit: u32,
    ) -> Result<Vec<DeadLetter>, Error> {
        dead_batch(Of::DeadForACall, after, limit)
    }

    fn reason(rows: &crate::Rows, i: usize) -> String {
        let size = uint(rows.get(i, "stored"));
        if size > MAX_CARRIED as u64 {
            return format!(
                "{TOO_LARGE}{size} bytes do not fit in one call. The body is kept, \
                 and the queue's own class reads it with dead_letters"
            );
        }
        let reason = rows.get(i, "reason").and_then(Value::as_bytes);
        // With the largest body there is room for a few words, and 64 bytes for
        // the numbers.
        let room = MAX_BODY - 64 - usize::try_from(size).unwrap_or(MAX_CARRIED);
        let reason = reason.unwrap_or_default();
        let reason = &reason[..reason.len().min(room)];
        // It can end in the middle of a character.
        match std::str::from_utf8(reason) {
            Ok(whole) => whole.to_owned(),
            Err(e) => String::from_utf8_lossy(&reason[..e.valid_up_to()]).into_owned(),
        }
    }

    fn dead_batch(of: Of, after: (u64, u64), limit: u32) -> Result<Vec<DeadLetter>, Error> {
        let rows = batch_rows(of, limit, after)?;
        Ok((0..rows.len())
            .map(|i| DeadLetter {
                message: Message {
                    id: uint(rows.get(i, "id")),
                    attempt: u32::try_from(uint(rows.get(i, "attempts"))).unwrap_or(u32::MAX),
                    enqueued_at: uint(rows.get(i, "enqueued_at")),
                    body: rows
                        .get(i, "body")
                        .and_then(Value::as_bytes)
                        .unwrap_or_default()
                        .to_vec(),
                },
                failed_at: uint(rows.get(i, "failed_at")),
                reason: reason(&rows, i),
                body_omitted: of == Of::DeadForACall
                    && uint(rows.get(i, "stored")) > MAX_CARRIED as u64,
            })
            .collect())
    }

    /// Push delivery, run as the queue's alarm: leases one batch, calls the
    /// consumer with it and applies the outcomes (a failed call retries the
    /// whole batch with backoff), then sets the alarm for what is next. One
    /// batch per alarm, so sends get their turn between batches. Does
    /// nothing for a pull-only queue.
    pub fn on_alarm(config: &Config) -> Result<(), Error> {
        let Some(consumer) = &config.consumer else {
            return Ok(());
        };
        let batch = lease(config, config.batch, config.visibility_ms)?;
        if !batch.is_empty() {
            let delivered = wire::call(
                consumer,
                "POST",
                DELIVER_PATH.to_owned(),
                Vec::new(),
                encode_messages(&batch),
            );
            let outcomes = match delivered {
                // Only outcomes for this batch's leases count; a message the
                // consumer did not answer for waits out its visibility timeout.
                Ok(r) if r.status == 200 => decode_settlements(&r.body)
                    .map(|items| {
                        items
                            .into_iter()
                            .filter(|(id, attempt, _)| {
                                batch.iter().any(|m| m.id == *id && m.attempt == *attempt)
                            })
                            .collect::<Vec<_>>()
                    })
                    .ok_or_else(|| "malformed reply from consumer".to_owned()),
                Ok(r) => Err(format!(
                    "consumer answered {}: {}",
                    r.status,
                    String::from_utf8_lossy(&r.body).trim()
                )),
                Err(e) => Err(e),
            };
            let items: Vec<Settlement> = match outcomes {
                Ok(items) => {
                    let retried: Vec<Message> = batch
                        .iter()
                        .filter(|m| {
                            items
                                .iter()
                                .any(|(id, _, o)| *id == m.id && *o != Outcome::Ack)
                        })
                        .cloned()
                        .collect();
                    record_failure(&retried, "the consumer asked for a retry")?;
                    items
                }
                Err(reason) => {
                    record_failure(&batch, &reason)?;
                    batch
                        .iter()
                        .map(|m| (m.id, m.attempt, Outcome::Retry(None)))
                        .collect()
                }
            };
            settle_leased(config, &items, 0)?;
        }
        // The next alarm: the earliest message to become visible. Messages
        // still ready make that now, so the next batch goes at once.
        let rows = storage::query("SELECT MIN(visible_at) AS next FROM wasmkeep_queue", &[])?;
        match rows.get(0, "next").and_then(Value::as_i64) {
            Some(next) => alarms::set_alarm(u64::try_from(next).unwrap_or(0)),
            None => alarms::clear_alarm(),
        }
        Ok(())
    }

    /// Keeps the delivery error with each message about to be retried, so
    /// a dead letter says why.
    pub(super) fn record_failure(batch: &[Message], reason: &str) -> Result<(), Error> {
        // A consumer error can itself fill a call. Keep room for the body
        // when saving the failure and when moving the row to dead letters.
        for m in batch {
            // Older bodies may leave less than 4 KiB. Reserve 96 bytes
            // for the frame and the "attempts exhausted" prefix.
            let limit = MAX_BODY.saturating_sub(m.body.len() + 96).min(4096);
            let reason = &reason[..reason.floor_char_boundary(limit)];
            storage::exec(
                "UPDATE wasmkeep_queue SET last_error = ?2 WHERE id = ?1",
                &params![int(m.id), reason],
            )?;
        }
        Ok(())
    }

    /// Serves [`Client`]'s protocol. Requests from outside clients (without
    /// `x-wasmkeep-caller`) get `403`: only other actors may use the queue.
    pub fn handle(config: &Config, request: IncomingRequest, out: ResponseOutparam) {
        handle_allowing(config, request, out, |_| true);
    }

    /// Like [`handle`], also refusing (`403`) actors for which `allow`
    /// returns `false`; it gets the caller's `tenant/class/name`.
    pub fn handle_allowing(
        config: &Config,
        request: IncomingRequest,
        out: ResponseOutparam,
        allow: impl Fn(&str) -> bool,
    ) {
        let (status, body) = answer(config, &wire::Asked::of(&request), allow);
        let content_type = if status == 200 {
            "application/octet-stream"
        } else {
            "text/plain"
        };
        http::respond(out, status, content_type, &body);
    }

    /// What [`handle_allowing`] answers.
    pub(crate) fn answer(
        config: &Config,
        asked: &wire::Asked,
        allow: impl Fn(&str) -> bool,
    ) -> (u16, Vec<u8>) {
        match &asked.caller {
            Some(caller) if allow(caller) => serve(config, asked),
            _ => (403, b"only other actors may use this queue\n".to_vec()),
        }
    }

    fn serve(config: &Config, asked: &wire::Asked) -> (u16, Vec<u8>) {
        let path = asked.path.as_str();
        let Some(rest) = path.strip_prefix(PREFIX) else {
            return wire::no_route("queue", &http::method_name(&asked.method), path);
        };
        let route = rest.split('?').next().unwrap_or_default();
        let number = |name: &str| wire::query_param(rest, name).and_then(|v| v.parse::<u64>().ok());
        let result = match (&asked.method, route) {
            (Method::Post, "/send") => {
                let delay = wire::header(&asked.headers, DELAY)
                    .and_then(|d| d.parse().ok())
                    .unwrap_or(0);
                let Some(bodies) = asked.body(MAX_BODY).as_deref().and_then(decode_bodies) else {
                    return (400, b"malformed send\n".to_vec());
                };
                send(config, &bodies, delay).map(|ids| encode_counts(&ids))
            }
            (Method::Post, "/lease") => {
                let max = u32::try_from(number("max").unwrap_or(1)).unwrap_or(u32::MAX);
                let visibility = number("visibility_ms").unwrap_or(config.visibility_ms);
                lease(config, max, visibility).map(|m| encode_messages(&m))
            }
            (Method::Post, "/settle") => {
                let Some(items) = asked.body(MAX_BODY).as_deref().and_then(decode_settlements)
                else {
                    return (400, b"malformed settle\n".to_vec());
                };
                settle(config, &items).map(|flags| {
                    encode_counts(&flags.into_iter().map(u64::from).collect::<Vec<_>>())
                })
            }
            (Method::Get, "/stats") => {
                stats().map(|s| encode_counts(&[s.ready, s.delayed, s.in_flight, s.dead]))
            }
            (Method::Get, "/dead") => {
                let limit = u32::try_from(number("limit").unwrap_or(100)).unwrap_or(u32::MAX);
                dead_letters_for_a_call((0, 0), limit).map(|d| encode_dead(&d, false))
            }
            (Method::Get, "/dead/page") => {
                // A place that is left out would begin again at the first page, for ever.
                let (Some(failed_at), Some(id), Some(limit)) =
                    (number("failed_at"), number("id"), number("limit"))
                else {
                    return (400, b"failed_at, id and limit are numbers\n".to_vec());
                };
                let limit = u32::try_from(limit).unwrap_or(u32::MAX);
                page_of(limit)
                    .and_then(|()| dead_letters_for_a_call((failed_at, id), limit))
                    .map(|d| encode_dead(&d, true))
            }
            (Method::Post, "/dead/delete") => {
                let Some(ids) = asked.body(MAX_BODY).as_deref().and_then(decode_counts) else {
                    return (400, b"malformed delete\n".to_vec());
                };
                delete_dead_letters(&ids).map(|flags| {
                    encode_counts(&flags.into_iter().map(u64::from).collect::<Vec<_>>())
                })
            }
            (method, _) => return wire::no_route("queue", &http::method_name(method), path),
        };
        match result {
            Ok(body) => (200, body),
            Err(Error::Refused(status, m)) => (status, format!("{m}\n").into_bytes()),
            Err(e) => (500, format!("{e}\n").into_bytes()),
        }
    }
}

#[cfg(test)]
mod dead_tests;
#[cfg(test)]
mod upgrade_tests;
#[cfg(test)]
mod wire_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn queue() -> Config {
        store::init_tables().unwrap();
        Config::new()
    }

    #[test]
    fn push_send_commits_ids_and_earliest_alarm_together() {
        let config = queue().consumer("worker/main");
        assert_eq!(
            store::send(&config, &[vec![1], vec![2]], 20).unwrap(),
            [1, 2]
        );
        store::send(&config, &[vec![3]], 30).unwrap();
        store::send(&config, &[vec![4]], 10).unwrap();
        assert_eq!(
            storage::DURABLE.take(),
            [1020, 1020, 1010].map(|at| ("COMMIT".into(), Some(at)))
        );
    }

    #[test]
    fn a_failed_commit_returns_neither_ids_nor_leases() {
        let c = queue().consumer("worker/main");
        storage::FAIL_COMMIT.set(true);
        assert!(matches!(
            store::send(&c, &[vec![1]], 0),
            Err(Error::Storage(_))
        ));
        assert_eq!(store::stats().unwrap().ready, 0);
        assert_eq!(alarms::get_alarm(), None);
        assert_eq!(store::send(&c, &[vec![1]], 0).unwrap(), [1]);
        storage::FAIL_COMMIT.set(true);
        assert!(matches!(store::lease(&c, 1, 100), Err(Error::Storage(_))));
        assert_eq!(store::lease(&c, 1, 100).unwrap()[0].attempt, 1);
    }

    #[test]
    fn only_a_live_unsettled_attempt_can_settle() {
        use Outcome::{Ack, Retry};
        let c = queue().max_attempts(2);
        store::send(&c, &[vec![1], vec![2]], 0).unwrap();
        assert_eq!(
            store::settle(&c, &[(1, 0, Ack), (2, 0, Retry(None))]).unwrap(),
            [false, false]
        );
        assert_eq!(store::lease(&c, 2, 10).unwrap().len(), 2);
        let retry = (1, 1, Retry(Some(20)));
        assert_eq!(
            store::settle(&c, &[retry, retry, (1, 1, Ack)]).unwrap(),
            [true, false, false]
        );
        storage::NOW.set(1010);
        assert_eq!(
            store::settle(&c, &[(2, 1, Ack), (2, 1, Retry(None))]).unwrap(),
            [false, false]
        );
        let batch = store::lease(&c, 2, 100).unwrap();
        assert_eq!((batch.len(), batch[0].id, batch[0].attempt), (1, 2, 2));
        storage::NOW.set(1020);
        assert_eq!(store::lease(&c, 2, 100).unwrap()[0].attempt, 2);
        assert_eq!(
            store::settle(
                &c,
                &[
                    (1, 1, Ack),
                    (1, 2, Retry(Some(100))),
                    (1, 2, Ack),
                    (2, 2, Ack)
                ]
            )
            .unwrap(),
            [false, true, false, true]
        );
        assert!(store::lease(&c, 2, 10).unwrap().is_empty());
        let dead = store::dead_letters(2).unwrap();
        assert_eq!(
            (dead.len(), dead[0].message.id, dead[0].message.attempt),
            (1, 1, 2)
        );
    }

    /// A consumer that took longer than the visibility timeout: what it says counts, once.
    #[test]
    fn a_push_delivery_settles_after_its_deadline() {
        use Outcome::{Ack, Retry};
        let c = queue().consumer("worker/main");
        store::send(&c, &[vec![1], vec![2]], 0).unwrap();
        assert_eq!(store::lease(&c, 2, 10).unwrap().len(), 2);
        storage::NOW.set(1500);
        let said = [(1, 1, Ack), (2, 1, Retry(Some(50)))];
        assert_eq!(store::settle(&c, &said).unwrap(), [false, false]);
        assert_eq!(store::settle_leased(&c, &said, 0).unwrap(), [true, true]);
        assert_eq!(store::settle_leased(&c, &said, 0).unwrap(), [false, false]);
        assert!(store::lease(&c, 2, 10).unwrap().is_empty());
        storage::NOW.set(1550);
        assert_eq!(store::lease(&c, 2, 10).unwrap()[0].attempt, 2);
    }

    #[test]
    fn old_lease_survives_upgrade_and_retry_consumes_it() {
        storage::exec(store::PATTERN.tables[0].ddl, &[]).unwrap();
        storage::exec(
            "INSERT INTO wasmkeep_queue(body,enqueued_at,visible_at,attempts)
             VALUES(x'01',900,1100,1)",
            &[],
        )
        .unwrap();
        let c = queue();
        store::init_tables().unwrap();
        assert_eq!(
            store::settle(&c, &[(1, 1, Outcome::Retry(Some(1)))]).unwrap(),
            [true]
        );
        assert_eq!(store::settle(&c, &[(1, 1, Outcome::Ack)]).unwrap(), [false]);
        // A rolled-back SDK updates only attempts and visibility on lease.
        storage::NOW.set(1001);
        storage::exec(
            "UPDATE wasmkeep_queue SET attempts=2, visible_at=1200 WHERE id=1",
            &[],
        )
        .unwrap();
        assert_eq!(store::settle(&c, &[(1, 2, Outcome::Ack)]).unwrap(), [true]);
    }

    #[test]
    fn lease_commits_the_whole_batch_once_before_returning() {
        let c = queue().max_attempts(2);
        store::send(&c, &[vec![1], vec![2]], 0).unwrap();
        storage::DURABLE.take();
        let batch = store::lease(&c, 2, 10).unwrap();
        assert_eq!(batch.len(), 2);
        assert_eq!(storage::DURABLE.take(), [("COMMIT".into(), None)]);
        storage::NOW.set(1010);
        assert_eq!(store::lease(&c, 2, 10).unwrap()[0].attempt, 2);
        assert_eq!(store::settle(&c, &[(1, 1, Outcome::Ack)]).unwrap(), [false]);
        storage::NOW.set(1020);
        assert!(store::lease(&c, 2, 10).unwrap().is_empty());
        assert_eq!(store::dead_letters(2).unwrap().len(), 2);
        assert_eq!(
            storage::DURABLE.take().len(),
            2,
            "one re-lease and one burial"
        );
        assert!(store::lease(&c, 2, 10).unwrap().is_empty());
        assert!(storage::DURABLE.take().is_empty());
    }

    #[test]
    fn large_batches_lease_an_ordered_prefix_and_leave_the_rest_ready() {
        let c = queue().max_attempts(1);
        for i in 1..=9 {
            store::send(&c, &[vec![i; 2 << 20]], 10).unwrap();
        }
        storage::NOW.set(1010);
        for ids in [1..=7, 8..=9] {
            let ms = store::lease(&c, 10, 100).unwrap();
            assert_eq!(
                ms.iter().map(|m| m.id).collect::<Vec<_>>(),
                ids.collect::<Vec<_>>()
            );
            assert!(
                ms.iter()
                    .all(|m| m.attempt == 1 && u64::from(m.body[0]) == m.id)
            );
            assert!(encode_messages(&ms).len() <= MAX_BODY);
        }
        storage::NOW.set(1110);
        assert!(store::lease(&c, 10, 100).unwrap().is_empty());
        assert_eq!(store::stats().unwrap().dead, 9);
        assert_eq!(store::dead_letters(10).unwrap().len(), 7);
    }

    #[test]
    fn an_oversize_message_refuses_the_whole_send() {
        let c = queue().consumer("worker/main");
        assert!(matches!(
            store::send(&c, &[vec![1], vec![0; MAX_BODY - 12]], 0),
            Err(Error::Refused(413, _))
        ));
        assert_eq!(store::stats().unwrap().ready, 0);
        assert!(storage::DURABLE.take().is_empty());
    }

    #[test]
    fn a_legacy_large_message_fits_in_one_delivery() {
        let c = queue();
        storage::exec(
            "INSERT INTO wasmkeep_queue(body,enqueued_at,visible_at) VALUES(zeroblob(?1),900,900)",
            &params![(MAX_BODY - 128) as i64],
        )
        .unwrap();
        let ms = store::lease(&c, 10, 100).unwrap();
        assert_eq!(ms[0].body.len(), MAX_BODY - 128);
        assert!(encode_messages(&ms).len() <= MAX_BODY);
        store::record_failure(&ms, &"error".repeat(1000)).unwrap();
        drop(ms);
        storage::NOW.set(1100);
        let c = c.max_attempts(1);
        assert!(store::lease(&c, 10, 100).unwrap().is_empty());
        let dead = store::dead_letters(1).unwrap();
        assert_eq!(dead[0].message.body.len(), MAX_BODY - 128);
        assert!(encode_dead(&dead, true).len() <= MAX_BODY);
    }

    #[test]
    fn backoff_doubles_and_caps() {
        let c = Config::new().retry_backoff(100, 1_000);
        assert_eq!(
            (1..=6).map(|a| c.backoff(a)).collect::<Vec<_>>(),
            vec![100, 200, 400, 800, 1_000, 1_000]
        );
        assert_eq!(c.backoff(0), 100);
        assert_eq!(c.backoff(u32::MAX), 1_000, "no overflow");
        let d = Config::default();
        assert_eq!((d.backoff(1), d.backoff(40)), (1_000, 300_000));
        assert_eq!(Config::new().max_attempts(0).max_attempts, 1);
        assert_eq!(Config::new().batch(0).batch, 1);
    }

    #[test]
    fn frames_round_trip() {
        let messages = vec![
            Message {
                id: 1,
                attempt: 2,
                enqueued_at: 3,
                body: b"x".to_vec(),
            },
            Message {
                id: u64::MAX,
                attempt: u32::MAX,
                enqueued_at: 0,
                body: Vec::new(),
            },
        ];
        assert_eq!(
            decode_messages(&encode_messages(&messages)),
            Some(messages.clone())
        );
        let items = vec![
            (1, 1, Outcome::Ack),
            (2, 3, Outcome::Retry(None)),
            (3, 1, Outcome::Retry(Some(50))),
        ];
        assert_eq!(decode_settlements(&encode_settlements(&items)), Some(items));
        assert_eq!(decode_counts(&encode_counts(&[4, 5])), Some(vec![4, 5]));
        let bodies: [&[u8]; 2] = [b"a", b""];
        assert_eq!(
            decode_bodies(&encode_bodies(&bodies)),
            Some(vec![b"a".to_vec(), Vec::new()])
        );
        let dead = vec![DeadLetter {
            message: messages[0].clone(),
            failed_at: 9,
            reason: "attempts exhausted".into(),
            body_omitted: false,
        }];
        for page in [false, true] {
            assert_eq!(
                decode_dead(&encode_dead(&dead, page), page).as_ref(),
                Some(&dead)
            );
        }
    }

    #[test]
    fn malformed_frames_are_refused() {
        // A count promising more than the buffer holds.
        assert_eq!(decode_messages(&encode_counts(&[])[..0]), None);
        let mut one = encode_counts(&[7]);
        one[7] = 2; // says two counts, holds one
        assert_eq!(decode_counts(&one), None);
        // Trailing bytes are refused too.
        let mut extra = encode_counts(&[1]);
        extra.push(0);
        assert_eq!(decode_counts(&extra), None);
        // An unknown outcome kind.
        let mut w = Writer::default();
        w.u64(1).u64(1).u64(1).u64(9).u64(0);
        assert_eq!(decode_settlements(&w.finish()), None);
    }
}
