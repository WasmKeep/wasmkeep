//! A simulated S3-like bucket on its own madsim node, and the client nodes
//! use to reach it over the simulated network. Shared by the simulations
//! with `#[path]`.
//!
//! Conditional create and replace behave like S3's `If-None-Match: *` and
//! `If-Match`. Requests and replies cross the simulated network, so they
//! can be delayed, held and delivered late, or lost, like the real thing.

#![allow(dead_code)] // each simulation uses part of it

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use madsim::net::Endpoint;
use madsim::time::timeout;
use wasmkeep_cluster::lease::{Bucket, BucketError, Version};

/// The bucket's address.
pub(crate) const BUCKET: &str = "10.0.0.1:9000";
const REQUEST_TAG: u64 = 1;

/// The bucket's contents: key -> (body, version). Ordered, so listings are.
pub(crate) type Store = Arc<Mutex<BTreeMap<String, (Vec<u8>, u64)>>>;

/// Message: `tag\ncmd\nkey\nversion\n` then the body. Reply: `OK\nversion\n`
/// then the body, `NONE\n` or `CONFLICT\n`. `LIST` replies `OK\n0\n` then
/// one `key\tbody\n` line per object under the prefix.
fn encode(tag: u64, cmd: &str, key: &str, version: &str, body: &[u8]) -> Vec<u8> {
    let mut m = format!("{tag}\n{cmd}\n{key}\n{version}\n").into_bytes();
    m.extend_from_slice(body);
    m
}

fn split_lines(buf: &[u8], n: usize) -> (Vec<String>, Vec<u8>) {
    let mut lines = Vec::new();
    let mut rest = buf;
    for _ in 0..n {
        let i = rest.iter().position(|&b| b == b'\n').unwrap_or(rest.len());
        lines.push(String::from_utf8_lossy(&rest[..i]).to_string());
        rest = rest.get(i + 1..).unwrap_or(&[]);
    }
    (lines, rest.to_vec())
}

/// How the simulated bucket misbehaves.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Faults {
    /// One request in `slow_one_in` is applied only after a random delay of
    /// 300..2_500 ms (0: never), like a slow S3 PUT that still succeeds.
    pub(crate) slow_one_in: u64,
    /// One request in `late_reply_one_in` is applied at once and answered
    /// only after 300..1_300 ms (0: never), past the client's timeout: a
    /// write that landed with its reply lost.
    pub(crate) late_reply_one_in: u64,
}

thread_local! {
    /// Keys whose next request the bucket applies late, by how much (ms):
    /// a fault a simulation aims at one request (a simulation runs on one
    /// thread, the bucket's node included). See [`delay_next`].
    static DELAYED: std::cell::RefCell<Vec<(String, u64)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

thread_local! {
    /// When each key was last written, by the simulation's clock (ms since
    /// [`reset_modified`]): what a listing's last-modified time says.
    static MODIFIED: std::cell::RefCell<(Option<madsim::time::Instant>, BTreeMap<String, u64>)> =
        const { std::cell::RefCell::new((None, BTreeMap::new())) };
}

/// Starts the last-modified clock at 0 and forgets every time recorded: a
/// simulation that lists with times holds the returned guard for its run.
#[allow(dead_code, reason = "not every simulation lists with times")]
pub(crate) fn reset_modified() -> ModifiedGuard {
    MODIFIED.with(|m| *m.borrow_mut() = (Some(madsim::time::Instant::now()), BTreeMap::new()));
    ModifiedGuard
}

/// Timestamp history belongs to one seed, not the test thread. Simulations
/// that do not list timestamps never enable it or retain their object keys.
#[must_use]
pub(crate) struct ModifiedGuard;

impl Drop for ModifiedGuard {
    fn drop(&mut self) {
        MODIFIED.with(|m| *m.borrow_mut() = (None, BTreeMap::new()));
    }
}

fn note_modified(key: &str) {
    MODIFIED.with(|m| {
        let mut m = m.borrow_mut();
        let Some(start) = m.0 else {
            return;
        };
        let at = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        m.1.insert(key.to_owned(), at);
    });
}

fn modified(key: &str) -> u64 {
    MODIFIED.with(|m| m.borrow().1.get(key).copied().unwrap_or(0))
}

/// The bucket applies the next request for `key` only `ms` after it
/// arrives (once).
#[allow(dead_code, reason = "not every simulation aims a delay")]
pub(crate) fn delay_next(key: &str, ms: u64) {
    DELAYED.with(|d| d.borrow_mut().push((key.to_owned(), ms)));
}

thread_local! {
    /// Requests (command, key) whose next one the bucket applies at once
    /// and answers only that many ms later: a fault a simulation aims at
    /// one request. See [`late_reply_next`].
    static LATE_REPLIES: std::cell::RefCell<Vec<(String, String, u64)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// The bucket applies the next `cmd` request for `key` (`REPLACE`,
/// `CREATE`, ...) at once, and answers it only `ms` later (once): a write
/// that landed while its sender still waits for the answer.
#[allow(dead_code, reason = "not every simulation aims a late reply")]
pub(crate) fn late_reply_next(cmd: &str, key: &str, ms: u64) {
    LATE_REPLIES.with(|d| d.borrow_mut().push((cmd.to_owned(), key.to_owned(), ms)));
}

/// Forgets every aimed delay and late reply not taken yet: a simulation
/// calls it first, so one whose request was never sent cannot reach the
/// next seed.
#[allow(dead_code, reason = "not every simulation aims a delay")]
pub(crate) fn clear_delays() {
    DELAYED.with(|d| d.borrow_mut().clear());
    LATE_REPLIES.with(|d| d.borrow_mut().clear());
    CALM.with(|c| c.set(false));
}

thread_local! {
    /// The random faults of [`Faults`] are drawn but not applied: a
    /// simulation's quiet end, where only liveness is checked. Aimed
    /// delays and late replies still apply. See [`calm`].
    static CALM: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Stops (or resumes) applying the random faults of [`Faults`], with the
/// same random draws, so a simulation that never calls it keeps its fault
/// schedule. [`clear_delays`] resumes them.
#[allow(dead_code, reason = "not every simulation ends calm")]
pub(crate) fn calm(on: bool) {
    CALM.with(|c| c.set(on));
}

/// An aimed late reply for this request's command and key, taken.
fn aimed_late_reply(request: &[u8]) -> Option<u64> {
    let (h, _) = split_lines(request, 4);
    let (cmd, key) = (h.get(1)?, h.get(2)?);
    LATE_REPLIES.with(|d| {
        let mut d = d.borrow_mut();
        let i = d.iter().position(|(c, k, _)| c == cmd && k == key)?;
        Some(d.remove(i).2)
    })
}

/// An aimed delay for this request's key, taken.
fn aimed_delay(request: &[u8]) -> Option<u64> {
    let (h, _) = split_lines(request, 4);
    let key = h.get(2)?;
    DELAYED.with(|d| {
        let mut d = d.borrow_mut();
        let i = d.iter().position(|(k, _)| k == key)?;
        Some(d.remove(i).1)
    })
}

/// Writes of `live X` the bucket applied for an instance `X` that a
/// `fenced X` or `released X` written earlier under the same key had ended
/// (an instance live again after its own end), each as `key: end -> live`.
/// See [`take_revived`].
#[derive(Debug, Default, Clone)]
pub(crate) struct Revived {
    /// With that end still the last thing written under the key, or
    /// replaced by other writes only: what no node may write (ADR 0020,
    /// section 1; amendment of 2026-11-29).
    pub(crate) over_end: Vec<String>,
    /// With the key deleted since that end: the limit the amendment
    /// documents (a fenced lease deleted out of band, then the instance's
    /// own create, tried again while it got no answer, landing over the
    /// absence).
    pub(crate) after_delete: Vec<String>,
}

/// An end written under a key: its state and date, and whether the key
/// was deleted since.
struct Ended {
    state: String,
    written_at_ms: u64,
    deleted_since: bool,
}

/// The ends written under each key, by (key, instance).
type Ends = BTreeMap<(String, String), Ended>;

thread_local! {
    /// The instances each key's writes ended (`fenced X`, `released X`),
    /// and what [`take_revived`] returns.
    static ENDS: std::cell::RefCell<(Ends, Revived)> =
        std::cell::RefCell::new((BTreeMap::new(), Revived::default()));
}

/// The revivals the bucket applied since the last call, taken, and the
/// history of ends cleared (a simulation calls it before it starts).
/// `madsim_node_lease` asserts `over_end` empty in every variant but the
/// one that breaks the start.
pub(crate) fn take_revived() -> Revived {
    ENDS.with(|e| {
        let mut e = e.borrow_mut();
        e.0.clear();
        std::mem::take(&mut e.1)
    })
}

/// Notes a node lease written under `key`: an end of an instance, or a
/// `live` body of an instance an earlier write under the key ended.
fn note_lease_write(key: &str, now: &[u8]) {
    use wasmkeep_cluster::node_lease::{NodeLeaseObject, NodeState};
    let Some(now) = NodeLeaseObject::decode(now) else {
        return;
    };
    let Some(instance) = now.instance else {
        return;
    };
    ENDS.with(|e| {
        let (ends, revived) = &mut *e.borrow_mut();
        let k = (key.to_owned(), instance);
        if now.state != NodeState::Live {
            ends.insert(
                k,
                Ended {
                    state: format!("{:?}", now.state),
                    written_at_ms: now.written_at_ms,
                    deleted_since: false,
                },
            );
        } else if let Some(end) = ends.get(&k) {
            let line = format!(
                "{key}: {} {} at {} -> live at {}",
                end.state, k.1, end.written_at_ms, now.written_at_ms
            );
            if end.deleted_since {
                revived.after_delete.push(line);
            } else {
                revived.over_end.push(line);
            }
        }
    });
}

/// One write under a watched key: the body it replaced, its own, and when it landed.
#[derive(Debug, Clone)]
#[allow(dead_code, reason = "not every simulation watches a key")]
pub(crate) struct Replaced {
    pub(crate) was: Option<Vec<u8>>,
    pub(crate) now: Vec<u8>,
    pub(crate) at: madsim::time::Instant,
}

thread_local! {
    /// The key [`watch_key`] named, and every write under it since.
    static WATCHED: std::cell::RefCell<(String, Vec<Replaced>)> =
        const { std::cell::RefCell::new((String::new(), Vec::new())) };
}

/// Keeps every write under `key` from now on, and forgets those kept before.
#[allow(dead_code, reason = "not every simulation watches a key")]
pub(crate) fn watch_key(key: &str) {
    WATCHED.with(|w| *w.borrow_mut() = (key.to_owned(), Vec::new()));
}

/// The writes under the watched key, in the order they landed.
#[allow(dead_code, reason = "not every simulation watches a key")]
pub(crate) fn writes_watched() -> Vec<Replaced> {
    WATCHED.with(|w| w.borrow().1.clone())
}

/// What becomes of a DELETE that meets a node's live lease, by hand or by mistake: the
/// limit of leases deleted out of band (ADR 0020).
#[derive(Default)]
struct LiveDeletes {
    /// Not applied, though answered as if.
    spared: bool,
    /// The instances whose live lease one took, and when.
    taken: Vec<(String, madsim::time::Instant)>,
}

thread_local! {
    static LIVE_DELETES: std::cell::RefCell<LiveDeletes> =
        std::cell::RefCell::new(LiveDeletes::default());
}

/// From now on, and for this simulation, a DELETE leaves a live lease alone if `spared`.
#[allow(dead_code, reason = "not every simulation deletes leases")]
pub(crate) fn spare_live_leases(spared: bool) {
    LIVE_DELETES.with(|d| {
        *d.borrow_mut() = LiveDeletes {
            spared,
            taken: Vec::new(),
        }
    });
}

/// The instances whose live lease a DELETE took since [`spare_live_leases`], and when.
#[allow(dead_code, reason = "not every simulation deletes leases")]
pub(crate) fn live_leases_deleted() -> Vec<(String, madsim::time::Instant)> {
    LIVE_DELETES.with(|d| d.borrow().taken.clone())
}

/// Whether a DELETE that finds `body` is applied; one that takes a live lease is noted.
fn deletes(body: Option<&Vec<u8>>) -> bool {
    use wasmkeep_cluster::node_lease::{NodeLeaseObject, NodeState};
    let live = body
        .and_then(|body| NodeLeaseObject::decode(body))
        .filter(|l| l.state == NodeState::Live)
        .and_then(|l| l.instance);
    let Some(instance) = live else {
        return true;
    };
    LIVE_DELETES.with(|d| {
        let mut d = d.borrow_mut();
        if !d.spared {
            d.taken.push((instance, madsim::time::Instant::now()));
        }
        !d.spared
    })
}

/// Notes a delete of `key` for the ends written under it.
fn note_delete(key: &str) {
    ENDS.with(|e| {
        for ((k, _), end) in e.borrow_mut().0.iter_mut() {
            if k == key {
                end.deleted_since = true;
            }
        }
    });
}

/// Serves the bucket forever, keeping its objects in `store`.
pub(crate) async fn bucket_node(store: Store) {
    bucket_node_with(store, Faults::default()).await;
}

/// [`bucket_node`] with faults.
pub(crate) async fn bucket_node_with(store: Store, faults: Faults) {
    // A new bucket: no ends written under its keys yet.
    ENDS.with(|e| e.borrow_mut().0.clear());
    let ep = Arc::new(Endpoint::bind(BUCKET).await.unwrap());
    let next = Arc::new(AtomicU64::new(0));
    let mut buf = vec![0; 1 << 16];
    loop {
        let Ok((n, from)) = ep.recv_from(REQUEST_TAG, &mut buf).await else {
            continue;
        };
        let request = buf[..n].to_vec();
        let calm = CALM.with(std::cell::Cell::get);
        let delay = aimed_delay(&request).or_else(|| {
            (faults.slow_one_in > 0
                && madsim::rand::random::<u64>().is_multiple_of(faults.slow_one_in))
            .then(|| 300 + madsim::rand::random::<u64>() % 2_200)
            .filter(|_| !calm)
        });
        let random_late = (faults.late_reply_one_in > 0
            && madsim::rand::random::<u64>().is_multiple_of(faults.late_reply_one_in))
        .then(|| 300 + madsim::rand::random::<u64>() % 1_000)
        .filter(|_| !calm);
        // After the random draws, so a simulation that aims none keeps its
        // fault schedule.
        let late = aimed_late_reply(&request).or(random_late);
        let (ep, store, next) = (Arc::clone(&ep), Arc::clone(&store), Arc::clone(&next));
        let serve = async move {
            if let Some(ms) = delay {
                madsim::time::sleep(Duration::from_millis(ms)).await;
            }
            let (tag, reply) = apply(&store, &next, &request);
            if let Some(ms) = late {
                madsim::time::sleep(Duration::from_millis(ms)).await;
            }
            let _ = ep.send_to(from, tag, &reply).await;
        };
        if delay.is_some() || late.is_some() {
            madsim::task::spawn(serve);
        } else {
            serve.await;
        }
    }
}

/// What a request is sent under, as the simulation knows it beside the code that sends it.
#[derive(Clone)]
#[allow(dead_code, reason = "not every simulation sends under a lease")]
pub(crate) struct Terms {
    /// Whether the lease that it is sent under is over by now.
    pub(crate) over: Arc<dyn Fn() -> bool + Send + Sync>,
    /// It is one of an upload that was sent before, whose time ends then.
    pub(crate) until: Option<madsim::time::Instant>,
}

impl Terms {
    /// What is wrong with sending `what` now.
    fn broken_by(&self, what: &str) -> Option<String> {
        let now = madsim::time::Instant::now();
        if (self.over)() {
            Some(format!("{what} was sent after its sender's lease ended"))
        } else {
            let until = self.until.filter(|until| now > *until)?;
            let late = now.duration_since(until);
            Some(format!("{what} was sent {late:?} after its time was over"))
        }
    }
}

thread_local! {
    /// What was wrong with the requests under way, by their tag, and with those that arrived.
    static TOO_LATE: std::cell::RefCell<(BTreeMap<u64, String>, Vec<String>)> =
        const { std::cell::RefCell::new((BTreeMap::new(), Vec::new())) };
}

/// The requests that arrived though they were sent against their [`Terms`], since the last
/// call: a simulation calls it before it starts too.
#[allow(dead_code, reason = "not every simulation sends under a lease")]
pub(crate) fn take_sent_too_late() -> Vec<String> {
    TOO_LATE.with(|t| std::mem::take(&mut *t.borrow_mut()).1)
}

/// Applies one request to the store; returns the reply tag and the reply.
fn apply(store: &Store, next: &AtomicU64, request: &[u8]) -> (u64, Vec<u8>) {
    let (h, body) = split_lines(request, 4);
    let (tag, cmd, key, version) = (h[0].parse::<u64>().unwrap(), &h[1], &h[2], &h[3]);
    TOO_LATE.with(|t| {
        let (under_way, arrived) = &mut *t.borrow_mut();
        arrived.extend(under_way.remove(&tag));
    });
    let mut store = store.lock().unwrap();
    let current = store.get(key.as_str()).map(|(_, v)| v.to_string());
    let was = WATCHED
        .with(|w| w.borrow().0 == *key)
        .then(|| store.get(key.as_str()).map(|(b, _)| b.clone()));
    // What a write writes, for [`note_lease_write`].
    let written = matches!(cmd.as_str(), "PUT" | "CREATE" | "REPLACE").then(|| body.clone());
    let bump = || next.fetch_add(1, Ordering::Relaxed) + 1;
    let reply = match cmd.as_str() {
        "GET" => match store.get(key.as_str()) {
            Some((b, v)) => {
                let mut r = format!("OK\n{v}\n").into_bytes();
                r.extend_from_slice(b);
                r
            }
            None => b"NONE\n".to_vec(),
        },
        "LIST" => {
            let mut r = b"OK\n0\n".to_vec();
            for (k, (b, _)) in store.range(key.clone()..) {
                if !k.starts_with(key.as_str()) {
                    break;
                }
                r.extend_from_slice(k.as_bytes());
                r.push(b'\t');
                r.extend_from_slice(b);
                r.push(b'\n');
            }
            r
        }
        // Keys, versions and last-modified times, no bodies: what an S3
        // listing gives (its ETag and LastModified).
        "LISTV" => {
            let mut r = b"OK\n0\n".to_vec();
            for (k, (_, v)) in store.range(key.clone()..) {
                if !k.starts_with(key.as_str()) {
                    break;
                }
                r.extend_from_slice(format!("{k}\t{v}\t{}\n", modified(k)).as_bytes());
            }
            r
        }
        // Removes exactly this key; an absent key is fine (as on S3).
        "DELETE" => {
            if deletes(store.get(key.as_str()).map(|(body, _)| body)) {
                store.remove(key.as_str());
                note_delete(key);
            }
            b"OK\n0\n".to_vec()
        }
        // Unconditional overwrite: only a deliberately broken variant uses
        // it (a fence written without its condition).
        "PUT" => {
            note_modified(key);
            let v = bump();
            store.insert(key.clone(), (body, v));
            format!("OK\n{v}\n").into_bytes()
        }
        "CREATE" if current.is_none() => {
            note_modified(key);
            let v = bump();
            store.insert(key.clone(), (body, v));
            format!("OK\n{v}\n").into_bytes()
        }
        "REPLACE" if current.as_deref() == Some(version.as_str()) => {
            note_modified(key);
            let v = bump();
            store.insert(key.clone(), (body, v));
            format!("OK\n{v}\n").into_bytes()
        }
        _ => b"CONFLICT\n".to_vec(),
    };
    if reply.starts_with(b"OK\n")
        && let Some(now) = &written
    {
        note_lease_write(key, now);
        if let Some(was) = was {
            let (now, at) = (now.clone(), madsim::time::Instant::now());
            WATCHED.with(|w| w.borrow_mut().1.push(Replaced { was, now, at }));
        }
    }
    (tag, reply)
}

/// A node's connection to the bucket. A request without a reply within the
/// timeout is `Unavailable`, though it may still be applied later.
pub(crate) struct EpBucket {
    ep: Endpoint,
    next_tag: AtomicU64,
    timeout: Duration,
}

impl EpBucket {
    /// Binds a client endpoint on the current node.
    pub(crate) async fn connect() -> Self {
        Self::connect_with_timeout(Duration::from_millis(300)).await
    }

    /// Binds a client that waits up to `timeout` for each reply.
    pub(crate) async fn connect_with_timeout(timeout: Duration) -> Self {
        // Tags start at a random offset: a restarted node can get the same
        // port back, and a late reply to its previous incarnation must not
        // match a new request (a real connection never outlives its process).
        let first = u64::from(madsim::rand::random::<u32>()) << 20;
        Self {
            ep: Endpoint::bind("0.0.0.0:0").await.unwrap(),
            next_tag: AtomicU64::new(first),
            timeout,
        }
    }

    async fn call(
        &self,
        cmd: &str,
        key: &str,
        version: &str,
        body: &[u8],
    ) -> Result<(String, Option<String>, Vec<u8>), BucketError> {
        self.call_under(None, cmd, key, version, body).await
    }

    async fn call_under(
        &self,
        terms: Option<&Terms>,
        cmd: &str,
        key: &str,
        version: &str,
        body: &[u8],
    ) -> Result<(String, Option<String>, Vec<u8>), BucketError> {
        let tag = 1_000 + self.next_tag.fetch_add(1, Ordering::Relaxed);
        let addr: SocketAddr = BUCKET.parse().unwrap();
        let exchange = async {
            if let Some(broken) = terms.and_then(|terms| terms.broken_by(&format!("{cmd} {key}"))) {
                TOO_LATE.with(|t| t.borrow_mut().0.insert(tag, broken));
            }
            self.ep
                .send_to(addr, REQUEST_TAG, &encode(tag, cmd, key, version, body))
                .await
                .ok()?;
            let mut buf = vec![0; 1 << 16];
            let (n, _) = self.ep.recv_from(tag, &mut buf).await.ok()?;
            Some(buf[..n].to_vec())
        };
        let Ok(Some(reply)) = timeout(self.timeout, exchange).await else {
            return Err(BucketError::Unavailable("timeout".into()));
        };
        let (status, _) = split_lines(&reply, 1);
        match status[0].as_str() {
            "OK" => {
                let (h, body) = split_lines(&reply, 2);
                Ok(("OK".into(), Some(h[1].clone()), body))
            }
            "NONE" => Ok(("NONE".into(), None, Vec::new())),
            _ => Err(BucketError::Conflict),
        }
    }

    /// Writes `key` unconditionally (for broken variants only).
    pub(crate) async fn put(&self, key: &str, body: Vec<u8>) -> Result<(), BucketError> {
        self.call("PUT", key, "", &body).await.map(drop)
    }

    /// Removes exactly `key` (absent is fine).
    pub(crate) async fn delete(&self, key: &str) -> Result<(), BucketError> {
        self.call("DELETE", key, "", &[]).await.map(drop)
    }

    /// [`Bucket::create`] under `terms` ([`take_sent_too_late`]).
    #[allow(dead_code, reason = "not every simulation sends under a lease")]
    pub(crate) async fn create_under(
        &self,
        terms: &Terms,
        key: &str,
        body: &[u8],
    ) -> Result<(), BucketError> {
        let sent = self.call_under(Some(terms), "CREATE", key, "", body);
        sent.await.map(drop)
    }

    /// [`Self::delete`] under `terms`.
    #[allow(dead_code, reason = "not every simulation sends under a lease")]
    pub(crate) async fn delete_under(
        &self,
        terms: Option<&Terms>,
        key: &str,
    ) -> Result<(), BucketError> {
        let sent = self.call_under(terms, "DELETE", key, "", &[]);
        sent.await.map(drop)
    }

    /// [`Self::put`] under `terms`.
    #[allow(dead_code, reason = "not every simulation sends under a lease")]
    pub(crate) async fn put_under(
        &self,
        terms: Option<&Terms>,
        key: &str,
        body: Vec<u8>,
    ) -> Result<(), BucketError> {
        let sent = self.call_under(terms, "PUT", key, "", &body);
        sent.await.map(drop)
    }

    /// Every object under `prefix`, as a listing shows it: (key, version,
    /// last-modified ms since [`reset_modified`]).
    #[allow(dead_code, reason = "not every simulation lists with times")]
    pub(crate) async fn list_versions(
        &self,
        prefix: &str,
    ) -> Result<Vec<(String, String, u64)>, BucketError> {
        let (_, _, body) = self.call("LISTV", prefix, "", &[]).await?;
        Ok(String::from_utf8_lossy(&body)
            .lines()
            .filter_map(|l| {
                let mut parts = l.split('\t');
                let (k, v, m) = (parts.next()?, parts.next()?, parts.next()?);
                Some((k.to_owned(), v.to_owned(), m.parse().ok()?))
            })
            .collect())
    }

    /// Every object under `prefix`: (key, body). Bodies must not contain
    /// tabs or newlines.
    pub(crate) async fn list(&self, prefix: &str) -> Result<Vec<(String, String)>, BucketError> {
        let (_, _, body) = self.call("LIST", prefix, "", &[]).await?;
        Ok(String::from_utf8_lossy(&body)
            .lines()
            .filter_map(|l| l.split_once('\t'))
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect())
    }
}

impl Bucket for EpBucket {
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
        let (status, version, body) = self.call("GET", key, "", &[]).await?;
        Ok((status == "OK").then(|| (body, Version(version.unwrap_or_default()))))
    }

    async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
        let (_, version, _) = self.call("CREATE", key, "", &body).await?;
        Ok(Version(version.unwrap_or_default()))
    }

    async fn replace(
        &self,
        key: &str,
        body: Vec<u8>,
        expected: &Version,
    ) -> Result<Version, BucketError> {
        let (_, version, _) = self.call("REPLACE", key, &expected.0, &body).await?;
        Ok(Version(version.unwrap_or_default()))
    }
}

/// A client whose writes are refused while `cut` is set (reads still
/// answer): a node's lease client, cut while its other clients' writes
/// still land (a slow or throttled bucket timing the lease write out, an
/// error on that one key).
pub(crate) struct CutWrites {
    pub(crate) inner: EpBucket,
    pub(crate) cut: Arc<AtomicBool>,
}

impl CutWrites {
    /// `inner`, never cut.
    pub(crate) fn uncut(inner: EpBucket) -> Self {
        Self {
            inner,
            cut: Arc::default(),
        }
    }

    fn refused(&self) -> Option<BucketError> {
        self.cut
            .load(Ordering::SeqCst)
            .then(|| BucketError::Unavailable("lease write refused".into()))
    }
}

impl Bucket for CutWrites {
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Version)>, BucketError> {
        self.inner.get(key).await
    }

    async fn create(&self, key: &str, body: Vec<u8>) -> Result<Version, BucketError> {
        if let Some(e) = self.refused() {
            return Err(e);
        }
        self.inner.create(key, body).await
    }

    async fn replace(
        &self,
        key: &str,
        body: Vec<u8>,
        expected: &Version,
    ) -> Result<Version, BucketError> {
        if let Some(e) = self.refused() {
            return Err(e);
        }
        self.inner.replace(key, body, expected).await
    }
}

#[test]
fn modification_history_is_scoped_to_one_simulation() {
    for seed in 0..2 {
        madsim::runtime::Runtime::with_seed_and_config(seed, Default::default()).block_on(async {
            note_modified("untracked");
            MODIFIED.with(|m| assert!(m.borrow().1.is_empty()));
            {
                let _timestamps = reset_modified();
                madsim::time::sleep(Duration::from_millis(10)).await;
                note_modified("tracked");
                assert!(modified("tracked") >= 10);
                MODIFIED.with(|m| assert_eq!(m.borrow().1.len(), 1));
            }
            MODIFIED.with(|m| {
                assert!(m.borrow().0.is_none());
                assert!(m.borrow().1.is_empty());
            });
        });
    }
}
