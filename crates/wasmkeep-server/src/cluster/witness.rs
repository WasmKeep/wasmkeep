//! The witness on a node (ADR 0046): its store and the receiving side of the
//! three calls. The body is signed by wasmkeep-call v4; no header is added
//! to its signed set. Wire actor names are relative to the signed app
//! (`witness_client::witness_actor`); the disk prefixes them with that app
//! to isolate tenants. The sending side is `witness_client`.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::Duration;

use http_body_util::BodyExt;
use hyper::{Request, Response, StatusCode};
use wasmkeep_cluster::witness::{
    ANSWER_WAIT, Answer, BACKLOG_AGE, Disk, Error, STORE_BYTES, Store, StoreId,
    codec::{Message, REQUEST_BYTES},
};
use wasmtime_wasi_http::p2::body::HyperOutgoingBody;

use super::{APP, Cluster, SIGNATURE_WINDOW_MS, Signed, body_sha256, now_ms};

pub(crate) const PATH: &str = "/_wasmkeep/witness";
/// The largest body of a call: an append of the largest segment a store
/// takes.
const BODY_LIMIT: usize = REQUEST_BYTES;
/// How long a drain waits for what the store holds of this app before it
/// reports drained all the same, naming what is left.
const DRAIN_WAIT: Duration = Duration::from_secs(30);
/// How long after its last call a tenure still counts as live for a stop
/// or a drain that waits: the age past which its owner's backlog stops
/// acknowledging (so a write on a live hold waits for its own landing),
/// plus the time the owner takes to tell that landing. A tenure quiet for
/// longer is usually one no owner is landing here now (killed, cut off, its
/// last `landed` lost, or held before this process), though a live owner
/// may still be waiting on a slow upload; either way its bytes stay on disk
/// under the same store id for a takeover that needs them to seal. Safety
/// rests on that, not on the guess: a stop that does not wait removes
/// nothing.
const QUIET: Duration = BACKLOG_AGE.saturating_add(ANSWER_WAIT);

type Stores = BTreeMap<PathBuf, Weak<NodeStore>>;
static STORES: LazyLock<Mutex<Stores>> = LazyLock::new(Mutex::default);

/// One store per data directory, shared by its app runtimes. The OS lock
/// excludes a second process even when both start over the same directory.
#[derive(Debug)]
pub(crate) struct NodeStore {
    state: Mutex<State>,
    changed: tokio::sync::Notify,
    /// Whether a process stop said which bytes it did not wait for: each
    /// app's runtime waits on the same store, and one line says it.
    unwaited_told: std::sync::atomic::AtomicBool,
}

#[derive(Debug)]
struct State {
    store: Store<RealDisk>,
    apps: BTreeMap<String, usize>,
    used: BTreeMap<String, usize>,
    receipts: BTreeMap<(u64, [u8; 32]), (String, Message)>,
    /// When each tenure (its prefixed actor and generation) last had a call
    /// in this process, kept for [`QUIET`]: what a waiting drain waits for.
    calls: BTreeMap<(String, u64), tokio::time::Instant>,
    /// Nanoseconds the disk spent in fsyncs since it was last read: one
    /// call's, read under this state's lock after it.
    fsync_ns: Arc<AtomicU64>,
}

/// An app's membership lasts as long as its runtime. Orphan bytes remain
/// charged to the node after its last runtime leaves; nothing sweeps them.
#[derive(Debug)]
pub(crate) struct Witness {
    node: Arc<NodeStore>,
    app: String,
    draining: std::sync::atomic::AtomicBool,
    /// When the current drain first found the store holding this app's
    /// bytes, and whether what was left was reported.
    drain_waits: Mutex<Option<(tokio::time::Instant, bool)>>,
}

impl Witness {
    pub(crate) fn open(data: &Path, app: &str) -> Result<Self, crate::Error> {
        Self::open_inner(data, app).map_err(|e| {
            crate::Error::Config(format!(
                "cannot open witness store {}: {e:?}",
                data.display()
            ))
        })
    }

    fn open_inner(data: &Path, app: &str) -> Result<Self, Error> {
        let data = fs::canonicalize(data).map_err(|_| Error::Disk)?;
        let root = data.join("witness");
        let mut stores = STORES.lock().unwrap_or_else(|p| p.into_inner());
        stores.retain(|_, v| v.strong_count() != 0);
        let node = match stores.get(&root).and_then(Weak::upgrade) {
            Some(node) => node,
            None => {
                let fsync_ns = Arc::new(AtomicU64::new(0));
                let disk = RealDisk::open(root.clone(), Arc::clone(&fsync_ns))?;
                let mut id = [0; 16];
                ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut id)
                    .map_err(|_| Error::Disk)?;
                let store = Store::open(disk, StoreId(id), STORE_BYTES)?;
                for (actor, generation) in store.ignored_landings() {
                    tracing::warn!(actor = %crate::logging::text(actor), generation, "the witness store held a landing at its tenure's base (written by 0.12.0): ignored, the base covers it");
                }
                let mut used = BTreeMap::new();
                for a in store.entries() {
                    let app = app_of(&a.actor).ok_or(Error::Corrupt)?;
                    *used.entry(app.to_owned()).or_default() += a.bytes.len();
                }
                let node = Arc::new(NodeStore {
                    state: Mutex::new(State {
                        store,
                        apps: BTreeMap::new(),
                        used,
                        receipts: BTreeMap::new(),
                        calls: BTreeMap::new(),
                        fsync_ns,
                    }),
                    changed: tokio::sync::Notify::new(),
                    unwaited_told: std::sync::atomic::AtomicBool::new(false),
                });
                stores.insert(root, Arc::downgrade(&node));
                node
            }
        };
        *node
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .apps
            .entry(app.to_owned())
            .or_default() += 1;
        Ok(Self {
            node,
            app: app.to_owned(),
            draining: std::sync::atomic::AtomicBool::new(false),
            drain_waits: Mutex::new(None),
        })
    }

    pub(crate) fn id(&self) -> StoreId {
        self.node
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .store
            .id()
    }

    pub(crate) fn empty(&self) -> bool {
        self.node
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .used
            .get(&self.app)
            .copied()
            .unwrap_or(0)
            == 0
    }

    pub(crate) fn set_draining(&self, draining: bool) {
        self.draining
            .store(draining, std::sync::atomic::Ordering::Release);
        if !draining {
            *self.drain_waits.lock().unwrap_or_else(|p| p.into_inner()) = None;
        }
    }

    /// Stop new appends, but keep landed and seal available to peers, and
    /// wait for this app's live tenures ([`QUIET`]) to land.
    /// A deadline never deletes bytes or changes the durable store id.
    pub(crate) async fn drain(&self, limit: Duration) -> bool {
        self.wait_live(limit, false).await
    }

    /// A process stop waits on the whole store's live tenures, unserved
    /// apps' included. Bytes no owner is landing here (no call on their
    /// tenure for [`QUIET`]) are not waited for: they stay on disk, under
    /// the same store id, for a takeover that needs them to seal.
    pub(crate) async fn drain_store(&self, limit: Duration) -> bool {
        self.wait_live(limit, true).await
    }

    /// Whether every live tenure (of this app, or of the whole store) is
    /// empty or has gone quiet within `limit`. Never removes a byte.
    async fn wait_live(&self, limit: Duration, whole_store: bool) -> bool {
        self.set_draining(true);
        let app = (!whole_store).then_some(self.app.as_str());
        let waited = tokio::time::timeout(limit, async {
            loop {
                let changed = self.node.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                let Some(until) = self.live_until(app) else {
                    return;
                };
                tokio::select! {
                    () = changed => {}
                    () = tokio::time::sleep_until(until) => {}
                }
            }
        })
        .await
        .is_ok();
        if waited && whole_store {
            let (bytes, tenures) = self.held(None);
            if bytes > 0 && !self.node.unwaited_told.swap(true, Ordering::Relaxed) {
                tracing::info!(bytes, tenures = %tenures, "bytes on this node's witness store were not waited for: no owner has called about their tenures for {QUIET:?} (a lost landing, an owner gone, or held before this process); they stay on disk, where a takeover that needs them seals them");
            }
        }
        waited
    }

    /// When the last tenure still live (holding bytes, of `app` if given,
    /// called about within [`QUIET`]) goes quiet; none if there is none.
    fn live_until(&self, app: Option<&str>) -> Option<tokio::time::Instant> {
        let mut s = self.node.state.lock().unwrap_or_else(|p| p.into_inner());
        let now = tokio::time::Instant::now();
        s.calls.retain(|_, at| *at + QUIET > now);
        let prefix = app.map(|a| format!("{a}/"));
        let held: std::collections::BTreeSet<(&str, u64)> = s
            .store
            .entries()
            .filter(|a| prefix.as_deref().is_none_or(|p| a.actor.starts_with(p)))
            .map(|a| (a.actor.as_str(), a.generation))
            .collect();
        s.calls
            .iter()
            .filter(|((actor, generation), _)| held.contains(&(actor.as_str(), *generation)))
            .map(|(_, at)| *at + QUIET)
            .max()
    }

    /// One pass of a node's drain: whether the store holds nothing more of
    /// this app, without waiting. Bytes can stay behind for good (a
    /// `landed` is best effort, and nothing sweeps a tenure the bucket
    /// covers), so once the drain has found them for [`DRAIN_WAIT`] it
    /// reports drained all the same, and says once what is left: their
    /// tenures wait for a takeover that seals them, or for the loss to be
    /// accepted, if their node is then removed.
    pub(crate) async fn drain_pass(&self) -> bool {
        self.set_draining(true);
        if self.empty() {
            return true;
        }
        let mut waits = self.drain_waits.lock().unwrap_or_else(|p| p.into_inner());
        let (since, reported) = waits.get_or_insert_with(|| (tokio::time::Instant::now(), false));
        if since.elapsed() < DRAIN_WAIT {
            return false;
        }
        if !*reported {
            *reported = true;
            let (bytes, tenures) = self.held(Some(&self.app));
            tracing::warn!(app = %crate::logging::named(&self.app), bytes, tenures = %tenures, "the drain reports drained with bytes left on this node's witness store: writes the bucket may not hold yet (a takeover of their actors seals them here, so keep this node's data directory until they land or the loss is accepted)");
        }
        true
    }

    /// What the store holds of `app` (of every app if none): its bytes, and
    /// its tenures as `actor@generation` (relative to `app` if given).
    fn held(&self, app: Option<&str>) -> (usize, String) {
        let s = self.node.state.lock().unwrap_or_else(|p| p.into_inner());
        let prefix = app.map_or_else(String::new, |a| format!("{a}/"));
        let mut bytes = 0;
        let mut tenures: Vec<String> = s
            .store
            .entries()
            .filter(|a| a.actor.starts_with(&prefix))
            .inspect(|a| bytes += a.bytes.len())
            .map(|a| format!("{}@{}", &a.actor[prefix.len()..], a.generation))
            .collect();
        tenures.dedup();
        let more = tenures.len().saturating_sub(20);
        tenures.truncate(20);
        if more > 0 {
            tenures.push(format!("and {more} more"));
        }
        (bytes, tenures.join(" "))
    }

    /// A call this node makes to its own store: a takeover by the node a
    /// record names as its witness seals here (ADR 0046, section 3.3). No
    /// signature to check; the store id is checked as for any call.
    pub(crate) fn local(&self, message: Message) -> Result<Message, String> {
        self.apply(message, None)
            .map_err(|status| format!("refused locally ({status})"))
    }

    fn apply(
        &self,
        message: Message,
        auth: Option<(&Cluster, &Signed)>,
    ) -> Result<Message, StatusCode> {
        use crate::metrics::{WitnessAnswer, witness_answered};
        let call = call_of(&message);
        let answered = |answer| {
            if let Some(call) = call {
                witness_answered(call, answer);
            }
        };
        let mut s = self.node.state.lock().unwrap_or_else(|p| p.into_inner());
        let now = now_ms();
        while s
            .receipts
            .first_key_value()
            .is_some_and(|((ts, _), _)| ts.saturating_add(SIGNATURE_WINDOW_MS) < now)
        {
            s.receipts.pop_first();
        }
        if let Some((cluster, signed)) = auth {
            let key = (signed.ts, signed.mac);
            let cached = matches!(message, Message::Append { .. })
                .then(|| s.receipts.get(&key))
                .flatten()
                .filter(|(instance, _)| *instance == cluster.instance);
            // A full receipt cache keeps the level: "no room", and the
            // owner's write waits for the bucket. Its signature is not
            // spent, so nothing is answered twice.
            if matches!(message, Message::Append { .. })
                && cached.is_none()
                && s.receipts.len() >= super::signing::MAX_SEEN
            {
                crate::metrics::inc(&crate::metrics::METRICS.witness_no_room);
                answered(WitnessAnswer::NoRoom);
                return Ok(Message::NoRoom {
                    store: s.store.id(),
                });
            }
            // Keep the ordinary start-floor and public-port burn checks.
            // Only Used, with a receipt from this very runtime, may reuse
            // the original answer; no state transition runs a second time.
            if let Some((_, reply)) = cached
                && !cluster.seen_public.holds(&signed.mac, signed.ts)
                && cluster.seen.peek(signed.mac, signed.ts, now) == super::signing::Spent::Used
            {
                answered(answer_of(&Ok(reply.clone())));
                return Ok(reply.clone());
            }
            if let Err(why) = cluster.first_use(signed, false) {
                answered(WitnessAnswer::Refused);
                return Err(why.status());
            }
        }
        let id = s.store.id();
        let before = s.store.bytes();
        // Left by the store's opening or an earlier call: not this call's.
        s.fsync_ns.store(0, Ordering::Relaxed);
        let append = matches!(message, Message::Append { .. });
        // Any call about a tenure, whatever its answer, says its owner (or
        // a takeover) is at work on it now.
        let tenure = match &message {
            Message::Append { append, .. } => Some((append.actor.as_str(), append.generation)),
            Message::Landed {
                actor, generation, ..
            }
            | Message::Seal {
                actor, generation, ..
            } => Some((actor.as_str(), *generation)),
            _ => None,
        }
        .map(|(actor, generation)| (format!("{}/{actor}", self.app), generation));
        if let Some(tenure) = tenure {
            let now = tokio::time::Instant::now();
            s.calls.retain(|_, at| *at + QUIET > now);
            s.calls.insert(tenure, now);
        }
        let result = match message {
            Message::Append { store, mut append } => {
                append.actor = format!("{}/{}", self.app, append.actor);
                let replay = s.store.entries().any(|a| a == &append);
                if let Err(error) = s.store.ready(store) {
                    Err(error)
                } else if !replay
                    && (self.draining.load(std::sync::atomic::Ordering::Acquire)
                        || !s.room(&self.app, append.bytes.len()))
                {
                    Ok(Message::NoRoom { store: id })
                } else {
                    s.store.append(store, append).map(|answer| match answer {
                        Answer::Held => Message::Held { store: id },
                        Answer::NoRoom => Message::NoRoom { store: id },
                    })
                }
            }
            Message::Landed {
                store,
                actor,
                generation,
                head,
            } => s
                .store
                .landed(store, &format!("{}/{actor}", self.app), generation, head)
                .map(|()| Message::LandedOk { store: id }),
            Message::Seal {
                store,
                actor,
                generation,
                head,
            } => s
                .store
                .seal(store, &format!("{}/{actor}", self.app), generation, head)
                .map(|mut entries| {
                    for a in &mut entries {
                        a.actor = a.actor[self.app.len() + 1..].to_owned();
                    }
                    Message::Tail { store: id, entries }
                }),
            _ => return Err(StatusCode::BAD_REQUEST),
        };
        let after = s.store.bytes();
        let used = s.used.entry(self.app.clone()).or_default();
        *used = used
            .saturating_add(after.saturating_sub(before))
            .saturating_sub(before.saturating_sub(after));
        if call.is_some() {
            answered(answer_of(&result));
        }
        let fsync = s.fsync_ns.swap(0, Ordering::Relaxed);
        if fsync > 0 {
            crate::metrics::METRICS
                .witness_fsync_seconds
                .observe(Duration::from_nanos(fsync));
        }
        let reply = result.unwrap_or_else(|_| {
            crate::metrics::inc(&crate::metrics::METRICS.witness_errors);
            Message::Failed { store: id }
        });
        if matches!(reply, Message::NoRoom { .. }) {
            crate::metrics::inc(&crate::metrics::METRICS.witness_no_room);
        }
        if append && let Some((cluster, signed)) = auth {
            // Same cap as the normal call replay record; a full receipt
            // cache refuses new receipts rather than evicting a live one.
            if s.receipts.len() < super::signing::MAX_SEEN {
                s.receipts.insert(
                    (signed.ts, signed.mac),
                    (cluster.instance.clone(), reply.clone()),
                );
            }
        }
        drop(s);
        self.node.changed.notify_waiters();
        Ok(reply)
    }
}

impl State {
    fn room(&self, app: &str, bytes: usize) -> bool {
        let part = STORE_BYTES / self.apps.len().max(1);
        let floor = part / 2;
        let reserved: usize = self
            .apps
            .keys()
            .filter(|a| a.as_str() != app)
            .map(|a| floor.saturating_sub(self.used.get(a).copied().unwrap_or(0)))
            .sum();
        // No waiter is parked: a refused append gets NoRoom immediately.
        // Like uploads, idle shares can be borrowed, never their floors.
        self.store
            .bytes()
            .checked_add(bytes)
            .and_then(|n| n.checked_add(reserved))
            .is_some_and(|n| n <= STORE_BYTES)
    }
}

impl Drop for Witness {
    fn drop(&mut self) {
        let mut s = self.node.state.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(count) = s.apps.get_mut(&self.app) {
            *count -= 1;
            if *count == 0 {
                s.apps.remove(&self.app);
            }
        }
    }
}

/// The call a message asks, for `wasmkeep_witness_calls_total`.
pub(crate) fn call_of(message: &Message) -> Option<crate::metrics::WitnessCall> {
    use crate::metrics::WitnessCall;
    match message {
        Message::Append { .. } => Some(WitnessCall::Append),
        Message::Landed { .. } => Some(WitnessCall::Landed),
        Message::Seal { .. } => Some(WitnessCall::Seal),
        _ => None,
    }
}

/// How the store answered, for `wasmkeep_witness_calls_total`: before an
/// error is flattened into `Failed`, so that "behind" (`Error::Gap`: an
/// append whose parent is not the tenure's head, a seal at a head behind
/// what the store knows landed) and a refusal stay apart from a disk that
/// failed.
fn answer_of(result: &Result<Message, Error>) -> crate::metrics::WitnessAnswer {
    use crate::metrics::WitnessAnswer;
    match result {
        Ok(Message::Held { .. }) => WitnessAnswer::Held,
        Ok(Message::NoRoom { .. }) => WitnessAnswer::NoRoom,
        Ok(Message::LandedOk { .. } | Message::Tail { .. }) => WitnessAnswer::Ok,
        Ok(Message::Failed { .. }) | Err(Error::Disk | Error::Poisoned | Error::Corrupt) => {
            WitnessAnswer::Failed
        }
        Err(Error::Gap) => WitnessAnswer::Behind,
        Ok(_) | Err(Error::Invalid | Error::WrongStore | Error::Sealed | Error::Conflict) => {
            WitnessAnswer::Refused
        }
    }
}

fn app_of(actor: &str) -> Option<&str> {
    let first = actor.find('/')?;
    let second = actor[first + 1..].find('/')? + first + 1;
    Some(&actor[..second])
}

/// Current held bytes and orphan bytes (apps no longer served here).
/// No file is removed by sampling these gauges.
pub(crate) fn gauges() -> (usize, usize) {
    let stores = STORES.lock().unwrap_or_else(|p| p.into_inner());
    let mut total = (0, 0);
    for node in stores.values().filter_map(Weak::upgrade) {
        let s = node.state.lock().unwrap_or_else(|p| p.into_inner());
        total.0 += s.store.bytes();
        total.1 += s
            .used
            .iter()
            .filter(|(app, _)| !s.apps.contains_key(*app))
            .map(|(_, bytes)| bytes)
            .sum::<usize>();
    }
    total
}

/// Each served app's part and usage, using the same units as uploads.
pub(crate) fn each_share(mut f: impl FnMut(&str, usize, usize)) {
    let stores = STORES.lock().unwrap_or_else(|p| p.into_inner());
    for node in stores.values().filter_map(Weak::upgrade) {
        let s = node.state.lock().unwrap_or_else(|p| p.into_inner());
        let part = STORE_BYTES / s.apps.len().max(1);
        for app in s.apps.keys() {
            f(app, part, s.used.get(app).copied().unwrap_or(0));
        }
    }
}

impl Cluster {
    pub(crate) fn witness_started(&self, witness: &Arc<Witness>) {
        self.membership.set_witness_store(witness.id());
        self.set_local_witness(witness);
    }

    pub(crate) fn witness_enabled(&self) -> bool {
        self.membership.witness_enabled()
    }

    fn witness_signed<B>(&self, req: &Request<B>) -> Result<Signed, StatusCode> {
        if !self.witness_enabled() {
            return Err(StatusCode::NOT_FOUND);
        }
        if req
            .extensions()
            .get::<crate::http::ArrivedOnClusterPort>()
            .is_none()
        {
            return Err(StatusCode::NOT_FOUND);
        }
        if req.method() != hyper::Method::POST
            || req.uri().query().is_some()
            || req.headers().get(APP).and_then(|v| v.to_str().ok()) != Some(self.serves())
        {
            return Err(StatusCode::FORBIDDEN);
        }
        // The existing cluster-port check requires a live sender of this
        // app, and binds its identity to the unchanged v4 call signature.
        let signed = self
            .signed_hop(req)
            .map_err(|_| StatusCode::FORBIDDEN)?
            .ok_or(StatusCode::FORBIDDEN)?;
        if signed
            .sender
            .as_deref()
            .and_then(|sender| self.transport.live_app(sender))
            .as_deref()
            != Some(self.serves())
        {
            return Err(StatusCode::FORBIDDEN);
        }
        Ok(signed)
    }

    pub(crate) async fn witness_received<B>(
        self: &Arc<Self>,
        witness: Arc<Witness>,
        req: Request<B>,
    ) -> Response<HyperOutgoingBody>
    where
        B: hyper::body::Body<Data = bytes::Bytes> + Send,
        B::Error: std::error::Error + Send + Sync + 'static,
    {
        let signed = match self.witness_signed(&req) {
            Ok(signed) => signed,
            Err(StatusCode::NOT_FOUND) => {
                return crate::http::text_response(StatusCode::NOT_FOUND, "not found\n");
            }
            Err(status) => return crate::http::text_response(status, "not a witness call\n"),
        };
        let body = match tokio::time::timeout(
            Duration::from_secs(1),
            http_body_util::Limited::new(req.into_body(), BODY_LIMIT).collect(),
        )
        .await
        {
            Ok(Ok(body)) => body.to_bytes(),
            _ => {
                return crate::http::text_response(
                    StatusCode::BAD_REQUEST,
                    "invalid witness body\n",
                );
            }
        };
        if signed.body != body_sha256(&body) {
            return crate::http::text_response(
                StatusCode::FORBIDDEN,
                "body does not match signature\n",
            );
        }
        let cluster = Arc::clone(self);
        let result = tokio::task::spawn_blocking(move || {
            let message = Message::decode(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
            witness
                .apply(message, Some((&cluster, &signed)))?
                .encode()
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
        })
        .await;
        match result {
            Ok(Ok(bytes)) => Response::new(
                http_body_util::Full::new(bytes::Bytes::from(bytes))
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            ),
            Ok(Err(status)) => crate::http::text_response(status, "witness call refused\n"),
            Err(_) => crate::http::text_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "witness task failed\n",
            ),
        }
    }
}

/// Atomic replacement in the destination directory. Only committed names
/// are read. Every parent is synced up through the data directory, so a
/// newly created tenure and its wal directory survive with the file.
#[derive(Debug)]
struct RealDisk {
    root: PathBuf,
    _lock: File,
    pending: Option<Pending>,
    /// Nanoseconds spent in fsyncs (a file's, then its installation's and
    /// its parents'), added up until the store's state reads them.
    fsync_ns: Arc<AtomicU64>,
}
#[derive(Debug)]
enum Pending {
    Write {
        key: PathBuf,
        temp: PathBuf,
        file: File,
        synced: bool,
    },
    Remove(PathBuf),
}
impl RealDisk {
    fn open(root: PathBuf, fsync_ns: Arc<AtomicU64>) -> Result<Self, Error> {
        // A directory left without its id by an interrupted first start
        // is opened again: `Store::open` draws an id only over a directory
        // with no files, and refuses one that holds files without an id.
        match fs::create_dir(&root) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(_) => return Err(Error::Disk),
        }
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(root.join(".lock"))
            .map_err(|_| Error::Disk)?;
        lock.try_lock().map_err(|_| Error::Disk)?;
        Ok(Self {
            root,
            _lock: lock,
            pending: None,
            fsync_ns,
        })
    }

    fn sync_parents(&self, key: &Path) -> Result<(), Error> {
        let mut parent = key.parent();
        while let Some(dir) = parent {
            File::open(dir)
                .and_then(|f| f.sync_all())
                .map_err(|_| Error::Disk)?;
            if Some(dir) == self.root.parent() {
                break;
            }
            parent = dir.parent();
        }
        Ok(())
    }
}
impl Disk for RealDisk {
    fn files(&mut self) -> Result<BTreeMap<String, Vec<u8>>, Error> {
        fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<String, Vec<u8>>) -> Result<(), Error> {
            for entry in fs::read_dir(dir).map_err(|_| Error::Disk)? {
                let entry = entry.map_err(|_| Error::Disk)?;
                let path = entry.path();
                let name = entry.file_name();
                let name = name.to_str().ok_or(Error::Corrupt)?;
                let kind = entry.file_type().map_err(|_| Error::Disk)?;
                if kind.is_file() && (name == ".pending" || (dir == root && name == ".lock")) {
                    continue;
                }
                if kind.is_dir() {
                    walk(root, &path, out)?;
                } else if kind.is_file() {
                    let key = path
                        .strip_prefix(root)
                        .map_err(|_| Error::Corrupt)?
                        .to_str()
                        .ok_or(Error::Corrupt)?
                        .to_owned();
                    out.insert(key, fs::read(&path).map_err(|_| Error::Disk)?);
                } else {
                    return Err(Error::Corrupt);
                }
            }
            Ok(())
        }
        let mut out = BTreeMap::new();
        walk(&self.root, &self.root, &mut out)?;
        // A process can die after rename but before the directory fsync.
        // Stabilize every complete installation found on recovery before
        // a replay can answer Held from the recovered state.
        for key in out.keys() {
            self.sync_parents(&self.root.join(key))?;
        }
        Ok(out)
    }
    fn stage(&mut self, key: &str, bytes: &[u8]) -> Result<(), Error> {
        if self.pending.is_some() {
            return Err(Error::Disk);
        }
        let key = self.root.join(key);
        let parent = key.parent().ok_or(Error::Invalid)?;
        fs::create_dir_all(parent).map_err(|_| Error::Disk)?;
        let temp = parent.join(".pending");
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temp)
            .map_err(|_| Error::Disk)?;
        file.write_all(bytes).map_err(|_| Error::Disk)?;
        self.pending = Some(Pending::Write {
            key,
            temp,
            file,
            synced: false,
        });
        Ok(())
    }
    fn sync_file(&mut self, key: &str) -> Result<(), Error> {
        let started = std::time::Instant::now();
        let synced = self.sync_file_timed(key);
        self.synced_for(started);
        synced
    }
    fn sync_directory(&mut self) -> Result<(), Error> {
        let started = std::time::Instant::now();
        let synced = self.sync_directory_timed();
        self.synced_for(started);
        synced
    }
    fn remove(&mut self, key: &str) -> Result<(), Error> {
        if self.pending.is_some() {
            return Err(Error::Disk);
        }
        self.pending = Some(Pending::Remove(self.root.join(key)));
        Ok(())
    }
}
impl RealDisk {
    fn synced_for(&self, started: std::time::Instant) {
        let ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.fsync_ns.fetch_add(ns, Ordering::Relaxed);
    }
    fn sync_file_timed(&mut self, key: &str) -> Result<(), Error> {
        match &mut self.pending {
            Some(Pending::Write {
                key: target,
                file,
                synced,
                ..
            }) if *target == self.root.join(key) => {
                file.sync_all().map_err(|_| Error::Disk)?;
                *synced = true;
                Ok(())
            }
            _ => Err(Error::Disk),
        }
    }
    fn sync_directory_timed(&mut self) -> Result<(), Error> {
        let key = match self.pending.take().ok_or(Error::Disk)? {
            Pending::Write {
                key,
                temp,
                synced: true,
                ..
            } => {
                fs::rename(temp, &key).map_err(|_| Error::Disk)?;
                key
            }
            Pending::Remove(key) => {
                fs::remove_file(&key).map_err(|_| Error::Disk)?;
                key
            }
            _ => return Err(Error::Disk),
        };
        self.sync_parents(&key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wasmkeep_cluster::witness::{Append, Position};

    fn append(id: StoreId, byte: u8) -> Message {
        Message::Append {
            store: id,
            append: Append {
                actor: "counter/a".into(),
                generation: 1,
                segment: Position {
                    generation: 1,
                    txid: 1,
                },
                parent: Position::default(),
                bytes: vec![byte; 32],
            },
        }
    }
    fn files(dir: &Path) -> Vec<PathBuf> {
        let mut paths = Vec::new();
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                paths.extend(files(&path));
            } else {
                paths.push(path);
            }
        }
        paths.sort();
        paths
    }

    /// `wasmkeep_witness_calls_total` counts each answer by call and kind,
    /// and `wasmkeep_witness_fsync_seconds` observes each call that wrote.
    #[test]
    fn answers_are_counted_by_call_and_kind_and_fsyncs_are_timed() {
        use crate::metrics::{METRICS, WitnessAnswer as A, WitnessCall as C};
        let count =
            |c: C, a: A| METRICS.witness_calls[c as usize][a as usize].load(Ordering::Relaxed);
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let id = w.id();
        let before = [
            count(C::Append, A::Held),
            count(C::Append, A::Behind),
            count(C::Append, A::Refused),
            count(C::Landed, A::Ok),
            count(C::Seal, A::Ok),
            count(C::Seal, A::Behind),
        ];
        let fsyncs = METRICS.witness_fsync_seconds.count();
        assert_eq!(
            w.apply(append(id, 1), None),
            Ok(Message::Held { store: id })
        );
        assert!(
            METRICS.witness_fsync_seconds.count() > fsyncs,
            "a held append synced"
        );
        // Not the child of the tenure's head: behind.
        let Message::Append {
            append: mut append_gap,
            ..
        } = append(id, 2)
        else {
            unreachable!()
        };
        append_gap.segment.txid = 5;
        append_gap.parent = Position {
            generation: 1,
            txid: 4,
        };
        assert_eq!(
            w.apply(
                Message::Append {
                    store: id,
                    append: append_gap
                },
                None
            ),
            Ok(Message::Failed { store: id })
        );
        // Another store's id: refused.
        assert_eq!(
            w.apply(append(StoreId([9; 16]), 1), None),
            Ok(Message::Failed { store: id })
        );
        let at = Position {
            generation: 1,
            txid: 1,
        };
        assert_eq!(
            w.apply(
                Message::Landed {
                    store: id,
                    actor: "counter/a".into(),
                    generation: 1,
                    head: at,
                },
                None
            ),
            Ok(Message::LandedOk { store: id })
        );
        let seal = |head| Message::Seal {
            store: id,
            actor: "counter/a".into(),
            generation: 1,
            head,
        };
        // A head behind what the store knows landed: behind.
        assert_eq!(
            w.apply(seal(Position::default()), None),
            Ok(Message::Failed { store: id })
        );
        assert!(matches!(w.apply(seal(at), None), Ok(Message::Tail { .. })));
        let after = [
            count(C::Append, A::Held),
            count(C::Append, A::Behind),
            count(C::Append, A::Refused),
            count(C::Landed, A::Ok),
            count(C::Seal, A::Ok),
            count(C::Seal, A::Behind),
        ];
        for (i, (b, a)) in before.iter().zip(after).enumerate() {
            assert!(a > *b, "series {i} did not move: {before:?} {after:?}");
        }
        let page = crate::metrics::render(crate::metrics::Gauges::default());
        assert!(
            page.contains("wasmkeep_witness_calls_total{call=\"seal\",answer=\"behind\"} "),
            "{page}"
        );
        assert!(page.contains("wasmkeep_witness_fsync_seconds_bucket{le=\"0.032\"} "));
    }

    #[test]
    fn a_store_directory_left_without_its_id_opens_again() {
        let dir = tempfile::tempdir().unwrap();
        // An earlier start died after creating the directory and its lock,
        // before the id was written.
        fs::create_dir(dir.path().join("witness")).unwrap();
        fs::write(dir.path().join("witness").join(".lock"), b"").unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let id = w.id();
        drop(w);
        assert_eq!(Witness::open(dir.path(), "t/shop").unwrap().id(), id);
    }

    #[test]
    fn a_replayed_append_writes_one_file_and_a_seal_survives_restart() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let id = w.id();
        let request = append(id, 1);
        assert_eq!(
            w.apply(request.clone(), None),
            Ok(Message::Held { store: id })
        );
        let before = files(dir.path());
        assert_eq!(
            w.apply(request.clone(), None),
            Ok(Message::Held { store: id })
        );
        assert_eq!(files(dir.path()), before);
        assert_eq!(
            before
                .iter()
                .filter(|p| p.extension().is_some_and(|s| s == "ltx"))
                .count(),
            1
        );
        let seal = Message::Seal {
            store: id,
            actor: "counter/a".into(),
            generation: 1,
            head: Position::default(),
        };
        let tail = w.apply(seal.clone(), None).unwrap();
        assert!(matches!(&tail, Message::Tail { entries, .. } if entries.len() == 1));
        drop(w);
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        assert_eq!(w.id(), id);
        assert_eq!(w.apply(seal, None), Ok(tail));
        assert_eq!(w.apply(request, None), Ok(Message::Failed { store: id }));
        assert!(!w.empty());
    }

    #[test]
    fn actor_directories_named_like_temporary_files_survive_restart() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let id = w.id();
        for name in [".pending/a", ".lock/a"] {
            let mut request = append(id, 1);
            if let Message::Append { append, .. } = &mut request {
                append.actor = name.into();
            }
            assert_eq!(w.apply(request, None), Ok(Message::Held { store: id }));
        }
        drop(w);
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        assert_eq!(w.node.state.lock().unwrap().store.bytes(), 64);
    }

    #[test]
    fn a_missing_or_unknown_store_id_is_never_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        drop(w);
        let id = dir.path().join("witness/id");
        fs::write(&id, b"wasmkeep-witness-store 2\nunknown").unwrap();
        assert!(Witness::open(dir.path(), "t/shop").is_err());
        assert_eq!(fs::read(&id).unwrap(), b"wasmkeep-witness-store 2\nunknown");
        // A store that holds entries is never given a new id: without its
        // id it refuses to open. (An empty one draws a new id, which no
        // record names, so a taker asking for the old one waits.)
        fs::remove_file(&id).unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let fresh = w.id();
        assert!(matches!(
            w.apply(append(fresh, 1), None),
            Ok(Message::Held { .. })
        ));
        drop(w);
        fs::remove_file(&id).unwrap();
        assert!(Witness::open(dir.path(), "t/shop").is_err());
        assert!(!id.exists());
    }

    /// A failed installation (here a rename refused: a directory where the
    /// base goes) poisons the store until it is reopened: it never answers
    /// "held" after it.
    #[test]
    fn a_disk_failure_poisoning_the_store_never_answers_held() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let blocker = dir
            .path()
            .join("witness/tenures/t/shop/counter/a@0000000000000001/base");
        fs::create_dir_all(blocker.join("in-the-way")).unwrap();
        let request = append(w.id(), 1);
        assert!(matches!(
            w.apply(request.clone(), None),
            Ok(Message::Failed { .. })
        ));
        fs::remove_dir_all(&blocker).unwrap();
        assert!(matches!(w.apply(request, None), Ok(Message::Failed { .. })));
        assert!(w.empty());
    }

    #[test]
    fn apps_have_shares_recovered_bytes_and_counted_orphans() {
        let dir = tempfile::tempdir().unwrap();
        let a = Witness::open(dir.path(), "t/a").unwrap();
        let b = Witness::open(dir.path(), "t/b").unwrap();
        assert_eq!(a.id(), b.id());
        {
            let s = a.node.state.lock().unwrap();
            assert!(s.room("t/a", STORE_BYTES * 3 / 4));
            assert!(!s.room("t/a", STORE_BYTES * 3 / 4 + 1));
            assert!(!s.room("t/a", STORE_BYTES + 1));
        }
        assert!(matches!(
            a.apply(append(a.id(), 1), None),
            Ok(Message::Held { .. })
        ));
        assert!(matches!(
            b.apply(append(b.id(), 2), None),
            Ok(Message::Held { .. })
        ));
        drop(a);
        assert_eq!(gauges(), (64, 32));
        drop(b);
        let a = Witness::open(dir.path(), "t/a").unwrap();
        assert_eq!(gauges(), (64, 32));
        assert_eq!(a.node.state.lock().unwrap().used["t/a"], 32);
    }

    #[tokio::test]
    async fn drain_is_bounded_and_landed_wakes_it_without_sweeping() {
        let dir = tempfile::tempdir().unwrap();
        let w = Arc::new(Witness::open(dir.path(), "t/shop").unwrap());
        let id = w.id();
        w.apply(append(id, 1), None).unwrap();
        assert!(!w.drain(Duration::from_millis(10)).await);
        assert!(!w.empty());
        let mut new = append(id, 2);
        if let Message::Append { append, .. } = &mut new {
            append.actor = "counter/b".into();
        }
        assert_eq!(w.apply(new, None), Ok(Message::NoRoom { store: id }));
        let wait = Arc::clone(&w);
        let waiting = tokio::spawn(async move { wait.drain(Duration::from_secs(1)).await });
        tokio::task::yield_now().await;
        w.apply(
            Message::Landed {
                store: id,
                actor: "counter/a".into(),
                generation: 1,
                head: Position {
                    generation: 1,
                    txid: 1,
                },
            },
            None,
        )
        .unwrap();
        assert!(waiting.await.unwrap());
        assert!(w.empty());
        drop(w);
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        assert_eq!(w.id(), id);
        assert!(w.empty());
    }

    /// Bytes a previous process left (a `landed` that never arrived) are
    /// not waited for by a stop: no owner calls about them in this process.
    /// They stay on disk, under the same store id, for a takeover to seal.
    #[tokio::test(start_paused = true)]
    async fn a_stop_does_not_wait_for_bytes_a_previous_process_left() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let id = w.id();
        w.apply(append(id, 1), None).unwrap();
        drop(w);
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        assert_eq!(w.id(), id);
        let started = tokio::time::Instant::now();
        assert!(w.drain_store(Duration::from_secs(10)).await);
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "the stop waited {:?} for bytes nobody will land",
            started.elapsed()
        );
        assert!(w.drain(Duration::from_secs(10)).await);
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(!w.empty(), "nothing swept");
        assert_eq!(w.node.state.lock().unwrap().store.bytes(), 32);
    }

    /// A tenure of this process whose last call is older than
    /// [`QUIET`] (its owner killed, its last `landed` lost) is not waited
    /// for either; one still being called about is, until it lands.
    #[tokio::test(start_paused = true)]
    async fn a_stop_waits_for_live_tenures_only() {
        let dir = tempfile::tempdir().unwrap();
        let w = Arc::new(Witness::open(dir.path(), "t/shop").unwrap());
        let id = w.id();
        w.apply(append(id, 1), None).unwrap();
        tokio::time::advance(QUIET + Duration::from_millis(1)).await;
        let started = tokio::time::Instant::now();
        assert!(w.drain_store(Duration::from_secs(10)).await);
        assert!(
            started.elapsed() < Duration::from_millis(100),
            "waited {:?}",
            started.elapsed()
        );
        assert!(!w.empty(), "nothing swept");
        w.set_draining(false);

        // A live tenure beside the orphan: the stop waits for its landing.
        let mut live = append(id, 2);
        if let Message::Append { append, .. } = &mut live {
            append.actor = "counter/b".into();
        }
        assert_eq!(w.apply(live, None), Ok(Message::Held { store: id }));
        assert!(!w.drain_store(Duration::from_millis(10)).await);
        let wait = Arc::clone(&w);
        let started = tokio::time::Instant::now();
        let waiting = tokio::spawn(async move { wait.drain_store(Duration::from_secs(10)).await });
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(!waiting.is_finished(), "a live tenure is waited for");
        w.apply(
            Message::Landed {
                store: id,
                actor: "counter/b".into(),
                generation: 1,
                head: Position {
                    generation: 1,
                    txid: 1,
                },
            },
            None,
        )
        .unwrap();
        assert!(waiting.await.unwrap());
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(w.node.state.lock().unwrap().store.bytes(), 32);

        // A live tenure that never lands is waited for until it has been
        // quiet for [`QUIET`], not for the whole limit.
        w.set_draining(false);
        let mut quiet = append(id, 3);
        if let Message::Append { append, .. } = &mut quiet {
            append.actor = "counter/c".into();
        }
        assert_eq!(w.apply(quiet, None), Ok(Message::Held { store: id }));
        let started = tokio::time::Instant::now();
        assert!(w.drain_store(Duration::from_secs(10)).await);
        assert!(
            started.elapsed() >= QUIET - Duration::from_millis(1)
                && started.elapsed() < QUIET + Duration::from_millis(100),
            "waited {:?}",
            started.elapsed()
        );
    }

    /// A tenant named like the store's own file, and an actor's name the
    /// disk cannot hold: refused for that call, never poisoning the store
    /// that holds every other app's writes.
    #[test]
    fn one_bad_path_poisons_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let odd = Witness::open(dir.path(), "id/shop").unwrap();
        let other = Witness::open(dir.path(), "t/shop").unwrap();
        let id = odd.id();
        assert_eq!(
            odd.apply(append(id, 1), None),
            Ok(Message::Held { store: id })
        );
        let mut long = append(id, 2);
        if let Message::Append { append, .. } = &mut long {
            append.actor = format!("counter/{}", "x".repeat(300));
        }
        assert!(matches!(
            other.apply(long, None),
            Ok(Message::Failed { .. })
        ));
        assert_eq!(
            other.apply(append(id, 3), None),
            Ok(Message::Held { store: id })
        );
        drop((odd, other));
        let w = Witness::open(dir.path(), "id/shop").unwrap();
        assert_eq!(w.node.state.lock().unwrap().store.bytes(), 64);
    }

    /// Bytes left on the store (a `landed` that never arrived) never keep a
    /// drain from reporting: a pass does not wait for them, and once the
    /// drain has waited its bound it reports, saying what is left.
    #[tokio::test(start_paused = true)]
    async fn a_drain_with_leftover_bytes_reports_once_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        w.apply(append(w.id(), 1), None).unwrap();
        let started = tokio::time::Instant::now();
        assert!(!w.drain_pass().await);
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "a pass waited {:?}",
            started.elapsed()
        );
        tokio::time::advance(DRAIN_WAIT + Duration::from_secs(1)).await;
        let started = tokio::time::Instant::now();
        assert!(w.drain_pass().await, "reported once its bound passed");
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(!w.empty(), "nothing swept");
    }

    // Invoked only by the parent test, which kills this process between
    // writing a partial temporary segment and syncing/installing it.
    #[test]
    fn kill_writer() {
        let Some(dir) = std::env::var_os("WASMKEEP_WITNESS_KILL_DIR") else {
            return;
        };
        let root = PathBuf::from(dir).join("witness");
        let mut store = Store::open(
            RealDisk::open(root.clone(), Arc::default()).unwrap(),
            StoreId([3; 16]),
            STORE_BYTES,
        )
        .unwrap();
        let Message::Append { mut append, .. } = append(store.id(), 1) else {
            unreachable!()
        };
        append.actor = "t/shop/counter/a".into();
        store.append(store.id(), append).unwrap();
        let mut disk = store.into_disk();
        disk.stage("tenures/t/shop/counter/a@0000000000000001/wal/0000000000000002-0000000000000001-0000000000000001.ltx", b"torn").unwrap();
        fs::write(root.join("../ready"), b"ready").unwrap();
        loop {
            std::thread::park();
        }
    }

    #[test]
    fn a_torn_file_after_a_kill_is_not_held() {
        let dir = tempfile::tempdir().unwrap();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "cluster::witness::tests::kill_writer",
                "--test-threads",
                "1",
            ])
            .env("WASMKEEP_WITNESS_KILL_DIR", dir.path())
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !dir.path().join("ready").exists() && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        let ready = dir.path().join("ready").exists();
        child.kill().unwrap();
        child.wait().unwrap();
        assert!(ready, "child reached the partial write");
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        assert_eq!(w.id(), StoreId([3; 16]));
        let tail = w
            .apply(
                Message::Seal {
                    store: w.id(),
                    actor: "counter/a".into(),
                    generation: 1,
                    head: Position::default(),
                },
                None,
            )
            .unwrap();
        assert!(
            matches!(tail, Message::Tail { entries, .. } if entries.len() == 1 && entries[0].segment.txid == 1)
        );
        assert_eq!(w.node.state.lock().unwrap().store.bytes(), 32);
    }
}
