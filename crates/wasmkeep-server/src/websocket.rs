//! WebSocket connections owned by the host.
//!
//! Sockets live here, not in the actor's instance, so they survive the actor
//! hibernating: each incoming message is delivered as an event that wakes it.

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use wasmkeep_runtime::ActorAddress;

use crate::socket_limits::{ByteBudget, ClientBudgets, QueuedBytes};

/// Messages queued per connection before `send` reports backpressure.
const SEND_QUEUE: usize = 256;
/// Bytes queued per connection before `send` reports backpressure: a client
/// that stops reading cannot make the host hold more than this for it.
pub(crate) const MAX_QUEUED_BYTES: usize = 4 * 1024 * 1024;
/// Largest message (and frame) a client may send.
pub(crate) const MAX_MESSAGE_BYTES: usize = 1024 * 1024;
/// A silent client is pinged after this long, and closed if still silent
/// after [`PONG_WAIT`] more (half-open connections otherwise never end).
/// Under a load balancer's usual idle timeout (60 s for nginx and AWS
/// ALB), so an idle socket carries a frame before the balancer cuts it.
pub(crate) const PING_AFTER: Duration = Duration::from_secs(25);
pub(crate) const PONG_WAIT: Duration = Duration::from_secs(30);
/// How long a socket the server closed waits for the client's close frame
/// before it is dropped. A client that never answers (and keeps sending
/// pings, say) cannot keep it, and its slot, any longer.
pub(crate) const CLOSE_WAIT: Duration = Duration::from_secs(5);

/// The protocol limits for every socket the host accepts.
pub(crate) fn config() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(Some(MAX_MESSAGE_BYTES))
        .max_frame_size(Some(MAX_MESSAGE_BYTES))
        .max_write_buffer_size(2 * MAX_QUEUED_BYTES)
}

/// Something to write to a socket.
pub(crate) enum Outgoing {
    Message(WsMessage),
    Close(u16, String),
}

/// The data queue and an independent, single-use close slot. A close takes
/// priority even when every data permit or queued byte is occupied.
pub(crate) struct OutgoingQueue {
    data: mpsc::Receiver<Outgoing>,
    close: oneshot::Receiver<(u16, String)>,
    close_done: bool,
    queued: Arc<QueuedBytes>,
}

impl OutgoingQueue {
    fn discard(&mut self) {
        self.data.close();
        while let Ok(Outgoing::Message(msg)) = self.data.try_recv() {
            self.queued.release(queued_size(&msg));
        }
    }

    fn closed(&mut self, code: u16, reason: String) -> Outgoing {
        // The actor asked to close: discard stale queued frames. The client
        // reconnects and catches up instead of waiting behind its backlog.
        self.discard();
        Outgoing::Close(code, reason)
    }

    /// Waits for the close slot alone, leaving the data queue as it is
    /// until a close comes: then what is queued is discarded, as
    /// [`Self::recv`] discards it. Never resolves if no close will come.
    pub(crate) async fn close_requested(&mut self) -> (u16, String) {
        if !self.close_done
            && let Ok((code, reason)) = (&mut self.close).await
        {
            self.close_done = true;
            self.discard();
            return (code, reason);
        }
        self.close_done = true;
        std::future::pending().await
    }

    pub(crate) async fn recv(&mut self) -> Option<Outgoing> {
        if !self.close_done {
            tokio::select! {
                biased;
                close = &mut self.close => {
                    self.close_done = true;
                    if let Ok((code, reason)) = close {
                        return Some(self.closed(code, reason));
                    }
                }
                msg = self.data.recv() => return match msg {
                    Some(msg) => Some(msg),
                    // The close slot was looked at first, but a close sent
                    // from another thread between the two looks is there
                    // now: [`Sockets::close_conn`] publishes it before it
                    // drops the data sender. Taken for the end of the
                    // queue, it would close the socket with no code.
                    None => self.close_after_end(),
                },
            }
        }
        self.data.recv().await
    }

    /// The data queue ended: the close published with that end, if any.
    fn close_after_end(&mut self) -> Option<Outgoing> {
        if self.close_done {
            return None;
        }
        self.close_done = true;
        match self.close.try_recv() {
            Ok((code, reason)) => Some(self.closed(code, reason)),
            Err(_) => None,
        }
    }

    #[cfg(test)]
    pub(crate) fn try_recv(&mut self) -> Result<Outgoing, mpsc::error::TryRecvError> {
        if !self.close_done {
            match self.close.try_recv() {
                Ok((code, reason)) => {
                    self.close_done = true;
                    return Ok(self.closed(code, reason));
                }
                Err(oneshot::error::TryRecvError::Closed) => self.close_done = true,
                Err(oneshot::error::TryRecvError::Empty) => {}
            }
        }
        self.data.try_recv()
    }
}

impl Drop for OutgoingQueue {
    fn drop(&mut self) {
        self.discard();
    }
}

/// Releases an in-flight frame's bytes even if the writer is aborted.
pub(crate) struct WritingBytes(pub(crate) Arc<QueuedBytes>, pub(crate) usize);

impl Drop for WritingBytes {
    fn drop(&mut self) {
        self.0.release(self.1);
    }
}

/// Bytes a message holds while queued.
pub(crate) fn queued_size(msg: &WsMessage) -> usize {
    msg.len()
}

/// The `Sec-WebSocket-Key` of a complete client handshake (RFC 6455,
/// section 4.2.1), or `None`: a `GET` over HTTP/1.1, `Connection` naming
/// `upgrade`, one `Upgrade: websocket`, one `Sec-WebSocket-Version: 13`,
/// and one key that is the Base64 of 16 bytes. Checked whole before
/// anything routes, acquires or wakes the actor: an upgrade's open hook
/// runs before its 101, so a handshake the connection cannot complete
/// (HTTP/1.0 has no upgrade) would otherwise run guest work for nothing.
pub(crate) fn handshake_key<'a>(
    method: &hyper::Method,
    version: hyper::Version,
    headers: &'a hyper::HeaderMap,
) -> Option<&'a str> {
    let one = |name: hyper::header::HeaderName| {
        let mut values = headers.get_all(name).iter();
        match (values.next(), values.next()) {
            (Some(v), None) => v.to_str().ok(),
            _ => None,
        }
    };
    // `Connection` and `Upgrade` are lists (RFC 9110, sections 7.6.1 and
    // 7.8): one field or several, each comma-separated. A client may offer
    // other protocols beside `websocket`.
    let has_token = |name: hyper::header::HeaderName, token: &str| {
        headers
            .get_all(name)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .flat_map(|v| v.split(','))
            .any(|t| t.trim().eq_ignore_ascii_case(token))
    };
    let complete = method == hyper::Method::GET
        && version == hyper::Version::HTTP_11
        && has_token(hyper::header::CONNECTION, "upgrade")
        && has_token(hyper::header::UPGRADE, "websocket")
        && one(hyper::header::SEC_WEBSOCKET_VERSION) == Some("13");
    let key = one(hyper::header::SEC_WEBSOCKET_KEY).filter(|_| complete)?;
    sixteen_bytes_base64(key).then_some(key)
}

const BASE64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Whether `key` is the canonical padded Base64 of exactly 16 bytes: it
/// decodes to 16 bytes, and encoding those gives `key` back, so stray
/// bits in its last character are refused too.
fn sixteen_bytes_base64(key: &str) -> bool {
    let Some(body) = key.strip_suffix("==").filter(|b| b.len() == 22) else {
        return false;
    };
    // 22 characters carry 132 bits: the 128 of the key, then 4 that a
    // canonical encoding leaves zero.
    let mut bits: u128 = 0;
    let mut extra = 0;
    for (i, c) in body.bytes().enumerate() {
        let Some(v) = BASE64.iter().position(|&a| a == c) else {
            return false;
        };
        let v = v as u128;
        if i < 21 {
            bits = (bits << 6) | v;
        } else {
            bits = (bits << 2) | (v >> 4);
            extra = v & 0xf;
        }
    }
    let decoded = bits.to_be_bytes();
    // Encoding the 16 bytes again: 21 full characters, then the last two
    // bits shifted up, and the padding.
    let mut encoded = Vec::with_capacity(24);
    for i in 0..21 {
        encoded.push(BASE64[((bits >> (128 - 6 * (i + 1))) & 0x3f) as usize]);
    }
    encoded.push(BASE64[((bits & 0x3) << 4) as usize]);
    encoded.extend_from_slice(b"==");
    decoded.len() == 16 && extra == 0 && encoded == key.as_bytes()
}

/// Who opened a socket (ADR 0027): its events admit as that caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Opener {
    /// A client, at `/actor/<class>/<name>`: outside (ADR 0010).
    Outside,
    /// The app's front handed it to the actor: inside.
    Front,
}

struct Conn {
    owner: ActorAddress,
    /// Set once, at open: kept with the host's socket, so it survives the
    /// actor hibernating.
    opener: Opener,
    // Taking the sender closes and hides the socket. Its registry slot is
    // retained until run_socket finishes delivering the guest close event.
    tx: Option<mpsc::Sender<Outgoing>>,
    close: Option<oneshot::Sender<(u16, String)>>,
    /// Bytes queued and not yet written, charged to the socket, its app
    /// and its process.
    queued: Arc<QueuedBytes>,
    /// `on-websocket-open` accepted it: until then it is invisible to the
    /// actor's other events (no broadcast reaches a socket it may refuse).
    accepted: bool,
    /// Notified when the server closes it, so its reader stops delivering
    /// frames and waits for the client's close for a bounded time only.
    closing: Arc<tokio::sync::Notify>,
    /// Its actor was deleted while it was accepted or closing: its close
    /// event is not delivered, so it cannot create the actor again.
    deleted: bool,
}

/// What a move or a drain's hand-over gives an actor's slots to keep alive
/// (its resident pin, ADR 0040, section 14).
pub(crate) type Keep = Arc<dyn std::any::Any + Send + Sync>;

/// Why `send` failed.
pub(crate) enum SendError {
    UnknownConnection,
    Backpressure,
}

/// Why `open` refused a socket.
#[derive(Debug)]
pub(crate) enum OpenError {
    RestorePending,
    /// A move or a drain's hand-over is closing the actor's sockets here
    /// (ADR 0040, section 14).
    Moving,
    ActorFull,
    NodeFull,
}

#[derive(Default)]
struct Registry {
    conns: HashMap<u64, Conn>,
    by_owner: HashMap<ActorAddress, BTreeSet<u64>>,
    /// Per actor, what a move or a drain's hand-over gave its slots to keep
    /// ([`Sockets::close_accepted_keeping`]): kept while one of its slots is
    /// closing or not yet accepted, whatever way the attempt ended.
    keeps: HashMap<ActorAddress, Keep>,
}

impl Registry {
    /// Takes `owner`'s keep once none of its slots is closing or pending
    /// (not yet accepted): an open socket keeps nothing, and a socket opened
    /// before the move's mark that closes after the move's last look still
    /// does. The caller drops it with the lock released.
    fn settle_keep(&mut self, owner: &ActorAddress) -> Option<Keep> {
        let busy = self.by_owner.get(owner).is_some_and(|ids| {
            ids.iter().any(|id| {
                self.conns
                    .get(id)
                    .is_some_and(|c| c.tx.is_none() || !c.accepted)
            })
        });
        if busy { None } else { self.keeps.remove(owner) }
    }

    fn remove(&mut self, id: u64) -> Option<Conn> {
        let conn = self.conns.remove(&id)?;
        if let Some(ids) = self.by_owner.get_mut(&conn.owner) {
            ids.remove(&id);
            if ids.is_empty() {
                self.by_owner.remove(&conn.owner);
            }
        }
        Some(conn)
    }
}

/// All open connections on this node.
pub(crate) struct Sockets {
    next_id: AtomicU64,
    pub(crate) limits: crate::SocketLimits,
    pub(crate) budget: Arc<crate::SocketBudget>,
    app_budget: Arc<crate::SocketBudget>,
    /// The bytes this app's sockets may hold queued toward their clients
    /// (beneath the process's, in [`Self::budget`]).
    app_queued: Arc<ByteBudget>,
    /// Each client address's share of [`Self::app_queued`], if any
    /// ([`crate::SocketLimits::queued_bytes_per_client`]).
    clients: Option<ClientBudgets>,
    registry: Mutex<Registry>,
    /// Told the actor whose last slot was freed ([`Self::on_vacated`]).
    vacated: std::sync::OnceLock<mpsc::UnboundedSender<ActorAddress>>,
}

/// A connection's queue, for its writer.
pub(crate) struct Opened {
    pub(crate) id: u64,
    pub(crate) outgoing: OutgoingQueue,
    pub(crate) queued: Arc<QueuedBytes>,
    /// Notified once the server closes it ([`Self::close_all`] and the like).
    pub(crate) closing: Arc<tokio::sync::Notify>,
}

impl Default for Sockets {
    fn default() -> Self {
        Self::new(
            crate::SocketLimits::default(),
            crate::SocketBudget::new(50_000, 50_000),
        )
    }
}

impl Sockets {
    pub(crate) fn new(limits: crate::SocketLimits, budget: Arc<crate::SocketBudget>) -> Self {
        let app_queued = Arc::new(ByteBudget::new(limits.queued_bytes_in(&budget)));
        let clients = limits
            .client_queued_bytes(app_queued.cap())
            .map(ClientBudgets::new);
        Self {
            next_id: AtomicU64::new(0),
            limits,
            budget,
            app_budget: crate::SocketBudget::new(limits.per_app, limits.per_app),
            app_queued,
            clients,
            registry: Mutex::default(),
            vacated: std::sync::OnceLock::new(),
        }
    }

    pub(crate) fn reserve(&self) -> Option<crate::socket_limits::SessionPermit> {
        let process = self.budget.reserve()?;
        let app = self.app_budget.reserve()?;
        Some(crate::socket_limits::SessionPermit {
            _process: process,
            _app: app,
        })
    }

    /// How many more sessions this app could open on this node now (ADR
    /// 0041, section 2): its ceiling and the process's, with what each has
    /// in use.
    pub(crate) fn session_room(&self) -> u64 {
        let n = |v: usize| u64::try_from(v).unwrap_or(u64::MAX);
        wasmkeep_cluster::placement::socket_room(
            n(self.app_budget.effective()),
            n(self.app_budget.in_use()),
            n(self.budget.effective()),
            n(self.budget.in_use()),
        )
    }

    /// The queued-byte ceiling of `client`'s address, when the app keeps
    /// one per client address.
    fn client_budget(&self, client: Option<std::net::IpAddr>) -> Option<Arc<ByteBudget>> {
        Some(self.clients.as_ref()?.of(client?))
    }

    /// Bytes charged to `cap`, this app's and the process's ceilings and
    /// `share`: a relayed channel's buffer (ADR 0050).
    pub(crate) fn queue(
        &self,
        cap: usize,
        share: Option<Arc<dyn crate::socket_limits::ShareCharge>>,
        client: Option<std::net::IpAddr>,
    ) -> Arc<QueuedBytes> {
        Arc::new(
            QueuedBytes::new(cap, Arc::clone(&self.app_queued), Arc::clone(&self.budget))
                .with_share(share)
                .with_client(self.client_budget(client)),
        )
    }

    /// This app's queued-byte ceiling and what its sockets hold now.
    #[cfg(test)]
    pub(crate) fn app_queued(&self) -> &ByteBudget {
        &self.app_queued
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Registry> {
        self.registry.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Whether `owner` may open another socket now (checked again by
    /// [`Self::open`]): answered before the upgrade is accepted.
    pub(crate) fn can_open(&self, owner: &ActorAddress) -> Result<(), OpenError> {
        self.room(&self.lock(), owner)
    }

    fn room(&self, registry: &Registry, owner: &ActorAddress) -> Result<(), OpenError> {
        if registry.conns.len() >= self.budget.effective() {
            return Err(OpenError::NodeFull);
        }
        if registry.by_owner.get(owner).map_or(0, BTreeSet::len) >= self.limits.per_actor {
            return Err(OpenError::ActorFull);
        }
        Ok(())
    }

    /// Registers a connection, pending until [`Self::accept`]; refused when
    /// the actor or the node has too many.
    #[cfg(test)]
    pub(crate) fn open(&self, owner: ActorAddress) -> Result<Opened, OpenError> {
        self.open_as(owner, Opener::Outside)
    }

    /// [`Self::open`], for a socket `opener` opened.
    #[cfg(test)]
    pub(crate) fn open_as(&self, owner: ActorAddress, opener: Opener) -> Result<Opened, OpenError> {
        self.open_leg(owner, opener, None, None)
    }

    /// [`Self::open_as`], its queued bytes also charged to `share` (a
    /// channel's local leg, ADR 0050).
    pub(crate) fn open_leg(
        &self,
        owner: ActorAddress,
        opener: Opener,
        share: Option<Arc<dyn crate::socket_limits::ShareCharge>>,
        client: Option<std::net::IpAddr>,
    ) -> Result<Opened, OpenError> {
        let client = self.client_budget(client);
        let mut registry = self.lock();
        self.room(&registry, &owner)?;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
        let (tx, data) = mpsc::channel(SEND_QUEUE);
        let (close_tx, close) = oneshot::channel();
        let queued = Arc::new(
            QueuedBytes::new(
                MAX_QUEUED_BYTES,
                Arc::clone(&self.app_queued),
                Arc::clone(&self.budget),
            )
            .with_share(share)
            .with_client(client),
        );
        let closing = Arc::new(tokio::sync::Notify::new());
        registry
            .by_owner
            .entry(owner.clone())
            .or_default()
            .insert(id);
        registry.conns.insert(
            id,
            Conn {
                owner,
                opener,
                tx: Some(tx),
                close: Some(close_tx),
                queued: Arc::clone(&queued),
                accepted: false,
                closing: Arc::clone(&closing),
                deleted: false,
            },
        );
        Ok(Opened {
            id,
            outgoing: OutgoingQueue {
                data,
                close,
                close_done: false,
                queued: Arc::clone(&queued),
            },
            queued,
            closing,
        })
    }

    /// Who opened `id`: [`Opener::Outside`] for a connection this registry
    /// does not know, so nothing unknown passes for the front.
    pub(crate) fn opener(&self, id: u64) -> Opener {
        self.lock()
            .conns
            .get(&id)
            .map_or(Opener::Outside, |c| c.opener)
    }

    /// `on-websocket-open` accepted the connection: the actor's events now
    /// see it.
    pub(crate) fn accept(&self, id: u64) {
        let settled = {
            let mut registry = self.lock();
            let Some(conn) = registry.conns.get_mut(&id) else {
                return;
            };
            if conn.tx.is_none() {
                return;
            }
            conn.accepted = true;
            let owner = conn.owner.clone();
            registry.settle_keep(&owner)
        };
        // Dropped with the lock released.
        drop(settled);
    }

    /// Forgets a connection (its writer then drains and stops). If it was
    /// its actor's last slot, the receiver of [`Self::on_vacated`] is told.
    pub(crate) fn remove(&self, id: u64) {
        let mut registry = self.lock();
        let Some(conn) = registry.remove(id) else {
            return;
        };
        let vacated = !registry.by_owner.contains_key(&conn.owner);
        let settled = registry.settle_keep(&conn.owner);
        drop(registry);
        drop(settled);
        if vacated && let Some(tx) = self.vacated.get() {
            let _ = tx.send(conn.owner);
        }
    }

    /// The actors whose last slot is freed from now on, one message each
    /// (ADR 0024: a parked record is released then). Once per registry;
    /// `None` if already taken.
    pub(crate) fn on_vacated(&self) -> Option<mpsc::UnboundedReceiver<ActorAddress>> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.vacated.set(tx).ok().map(|()| rx)
    }

    /// Whether `owner` has a connection here that is not closing (accepted,
    /// or being opened): a hibernation then parks its record (ADR 0024).
    pub(crate) fn has_open(&self, owner: &ActorAddress) -> bool {
        let registry = self.lock();
        registry.by_owner.get(owner).is_some_and(|ids| {
            ids.iter()
                .any(|id| registry.conns.get(id).is_some_and(|c| c.tx.is_some()))
        })
    }

    /// Hides a closing connection until its close event has been delivered.
    pub(crate) fn begin_close(&self, id: u64) {
        if let Some(conn) = self.lock().conns.get_mut(&id) {
            conn.accepted = false;
            conn.tx.take();
        }
    }

    /// Queues a message, if `id` is one of `owner`'s accepted connections
    /// (or `opening`, the one being opened in this event).
    pub(crate) fn send(
        &self,
        owner: &ActorAddress,
        id: u64,
        msg: WsMessage,
        opening: Option<u64>,
    ) -> Result<(), SendError> {
        let registry = self.lock();
        let conn = registry
            .conns
            .get(&id)
            .filter(|c| &c.owner == owner && (c.accepted || opening == Some(id)))
            .ok_or(SendError::UnknownConnection)?;
        let tx = conn.tx.as_ref().ok_or(SendError::UnknownConnection)?;
        let size = queued_size(&msg);
        // Past the socket's cap, its app's or its process's ceiling, the
        // actor sees backpressure, as for a slow client: a slow reader
        // cannot make the host hold memory without bound (the room's edge
        // then sends `behind` and closes, ADR 0040).
        if let Err(over) = conn.queued.charge(size) {
            crate::metrics::socket_queue_refused(over);
            return Err(SendError::Backpressure);
        }
        tx.try_send(Outgoing::Message(msg)).map_err(|e| {
            conn.queued.release(size);
            match e {
                mpsc::error::TrySendError::Full(_) => SendError::Backpressure,
                mpsc::error::TrySendError::Closed(_) => SendError::UnknownConnection,
            }
        })
    }

    /// Asks the writer to close `id` (if it is `owner`'s) and hides it.
    /// Its slot stays reserved until its close event finishes.
    pub(crate) fn close(&self, owner: &ActorAddress, id: u64, code: u16, reason: String) {
        let mut registry = self.lock();
        if let Some(conn) = registry.conns.get_mut(&id)
            && &conn.owner == owner
        {
            Self::close_conn(conn, code, &reason);
        }
    }

    /// Closes every connection on the node (shutdown, a lapsed node
    /// lease). Each task releases its own slot after finishing cleanup.
    /// Returns how many were open (not closing already).
    pub(crate) fn close_all(&self, code: u16, reason: &str) -> usize {
        let mut registry = self.lock();
        let mut closed = 0;
        for conn in registry.conns.values_mut() {
            closed += usize::from(Self::close_conn(conn, code, reason));
        }
        closed
    }

    /// Closes every connection of `owner`, pending ones included (this
    /// node no longer owns the actor). Returns how many were open.
    pub(crate) fn close_owner(&self, owner: &ActorAddress, code: u16, reason: &str) -> usize {
        let mut registry = self.lock();
        let Registry {
            conns, by_owner, ..
        } = &mut *registry;
        let mut closed = 0;
        for id in by_owner.get(owner).into_iter().flatten() {
            if let Some(conn) = conns.get_mut(id) {
                closed += usize::from(Self::close_conn(conn, code, reason));
            }
        }
        closed
    }

    /// `owner` was deleted (`delete-self`): closes its accepted sockets
    /// with `code` and `reason`, and marks them, closing ones included, so
    /// that none of their close events runs. In a cluster the deleted
    /// actor's lease outlives the delete, so a close event would pass the
    /// existence check and run on a new, empty instance (ADR 0010, ADR
    /// 0027). A socket still being opened is left alone: its open runs
    /// after the delete, and decides on its own.
    pub(crate) fn close_deleted(&self, owner: &ActorAddress, code: u16, reason: &str) {
        let mut registry = self.lock();
        let Registry {
            conns, by_owner, ..
        } = &mut *registry;
        for id in by_owner.get(owner).into_iter().flatten() {
            if let Some(conn) = conns.get_mut(id)
                && (conn.accepted || conn.tx.is_none())
            {
                Self::close_conn(conn, code, reason);
                conn.deleted = true;
            }
        }
    }

    /// Whether `id`'s actor was deleted under it ([`Self::close_deleted`]).
    pub(crate) fn deleted(&self, id: u64) -> bool {
        self.lock().conns.get(&id).is_some_and(|c| c.deleted)
    }

    /// Asks the writer to close `conn` and hides it; false if it was
    /// closing already.
    fn close_conn(conn: &mut Conn, code: u16, reason: &str) -> bool {
        conn.accepted = false;
        // Publish the close before dropping the data sender so the writer
        // cannot mistake the disconnected queue for an ordinary EOF.
        match conn.tx.take() {
            Some(tx) => {
                if let Some(close) = conn.close.take() {
                    let _ = close.send((code, reason.to_owned()));
                }
                drop(tx);
                // Kept as a permit if the reader is not waiting yet.
                conn.closing.notify_one();
                true
            }
            None => false,
        }
    }

    /// Whether `id` is one of `owner`'s accepted connections, not closing:
    /// a frame read from it may still be delivered.
    pub(crate) fn is_open(&self, owner: &ActorAddress, id: u64) -> bool {
        self.lock()
            .conns
            .get(&id)
            .is_some_and(|c| &c.owner == owner && c.accepted && c.tx.is_some())
    }

    /// The actors with at least one connection on this node that is not
    /// closing.
    pub(crate) fn open_owners(&self) -> Vec<ActorAddress> {
        let registry = self.lock();
        registry
            .by_owner
            .iter()
            .filter(|(_, ids)| {
                ids.iter()
                    .any(|id| registry.conns.get(id).is_some_and(|c| c.tx.is_some()))
            })
            .map(|(owner, _)| owner.clone())
            .collect()
    }

    /// The actors with at least one slot on this node, closing sockets
    /// included.
    pub(crate) fn owners(&self) -> Vec<ActorAddress> {
        self.lock().by_owner.keys().cloned().collect()
    }

    /// `owner`'s accepted connections (and `opening`, if it is one of its
    /// own), oldest first.
    pub(crate) fn of(&self, owner: &ActorAddress, opening: Option<u64>) -> Vec<u64> {
        let registry = self.lock();
        registry
            .by_owner
            .get(owner)
            .map(|ids| {
                ids.iter()
                    .copied()
                    .filter(|id| {
                        registry
                            .conns
                            .get(id)
                            .is_some_and(|c| c.tx.is_some() && (c.accepted || opening == Some(*id)))
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Closes `owner`'s accepted connections with `code` (as [`Self::close`]
    /// does), and has `owner`'s slots keep `keep` (replacing what they
    /// kept) for as long as one of them is closing or not yet accepted: a
    /// pending socket that closes later, after the attempt that gave it,
    /// still keeps it. All under one lock. How many it closed, and how many
    /// slots `owner` still reserves.
    pub(crate) fn close_accepted_keeping(
        &self,
        owner: &ActorAddress,
        code: u16,
        reason: &str,
        keep: &Keep,
    ) -> (usize, usize) {
        let (counts, replaced) = {
            let mut registry = self.lock();
            let Registry {
                conns,
                by_owner,
                keeps,
            } = &mut *registry;
            let ids = by_owner.get(owner);
            let mut closed = 0;
            for id in ids.into_iter().flatten() {
                if let Some(conn) = conns.get_mut(id)
                    && conn.accepted
                    && Self::close_conn(conn, code, reason)
                {
                    closed += 1;
                }
            }
            let reserved = ids.map_or(0, BTreeSet::len);
            // Every slot left is closing or pending now. The new keep goes
            // in before the old one goes: never none between.
            let replaced = if reserved == 0 {
                keeps.remove(owner)
            } else {
                keeps.insert(owner.clone(), Arc::clone(keep))
            };
            ((closed, reserved), replaced)
        };
        // Dropped with the lock released.
        drop(replaced);
        counts
    }

    /// Has `owner`'s slots keep `keep` (replacing what they kept) if one of
    /// them is closing or not yet accepted; otherwise does nothing. A move
    /// or a hand-over job calls it whichever way it ends: a socket accepted
    /// after the attempt's last look (its keep dropped then) and closed by
    /// an event queued before the job still keeps it.
    pub(crate) fn keep_closing(&self, owner: &ActorAddress, keep: &Keep) {
        let replaced = {
            let mut registry = self.lock();
            let busy = registry.by_owner.get(owner).is_some_and(|ids| {
                ids.iter().any(|id| {
                    registry
                        .conns
                        .get(id)
                        .is_some_and(|c| c.tx.is_none() || !c.accepted)
                })
            });
            if !busy {
                return;
            }
            registry.keeps.insert(owner.clone(), Arc::clone(keep))
        };
        // Dropped with the lock released.
        drop(replaced);
    }

    /// `owner`'s reserved slots, closing ones included: 0 once every close
    /// event has run.
    pub(crate) fn reserved_by(&self, owner: &ActorAddress) -> usize {
        self.lock().by_owner.get(owner).map_or(0, BTreeSet::len)
    }

    /// Number of reserved socket slots, including pending close delivery.
    pub(crate) fn len(&self) -> usize {
        self.lock().conns.len()
    }
}

/// Builds the close frame for an `Outgoing::Close`.
pub(crate) fn close_frame(code: u16, reason: String) -> WsMessage {
    WsMessage::Close(Some(CloseFrame {
        code: CloseCode::from(code),
        reason: reason.into(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn actor(name: &str) -> ActorAddress {
        ActorAddress::new("t", "c", name).unwrap()
    }

    #[test]
    fn configured_actor_zero_and_app_and_process_limits() {
        let shared = crate::SocketBudget::new(2, 2);
        let first = Sockets::new(
            crate::SocketLimits {
                per_actor: 0,
                per_app: 1,
                queued_bytes_per_app: None,
                queued_bytes_per_client: None,
            },
            Arc::clone(&shared),
        );
        let second = Sockets::new(
            crate::SocketLimits {
                per_actor: 1,
                per_app: 2,
                queued_bytes_per_app: None,
                queued_bytes_per_client: None,
            },
            Arc::clone(&shared),
        );
        assert!(matches!(first.open(actor("a")), Err(OpenError::ActorFull)));
        let a = first.reserve().unwrap();
        assert!(first.reserve().is_none(), "app cap below process cap");
        assert_eq!(
            shared.in_use(),
            1,
            "failed app reservation returns process permit"
        );
        let b = second.reserve().unwrap();
        assert!(second.reserve().is_none(), "shared process cap");
        drop(a);
        assert!(second.reserve().is_some());
        drop(b);
        assert_eq!(shared.in_use(), 0);
        let opened = second.open(actor("a")).unwrap();
        assert!(matches!(second.open(actor("a")), Err(OpenError::ActorFull)));
        second.begin_close(opened.id);
        assert!(second.open(actor("a")).is_err());
        second.remove(opened.id);
        assert!(second.open(actor("a")).is_ok());
    }

    #[test]
    fn each_socket_keeps_who_opened_it_until_removed() {
        let sockets = Sockets::default();
        let a = actor("a");
        let outside = sockets.open(a.clone()).unwrap();
        let front = sockets.open_as(a.clone(), Opener::Front).unwrap();
        sockets.accept(front.id);
        assert_eq!(sockets.opener(outside.id), Opener::Outside);
        assert_eq!(sockets.opener(front.id), Opener::Front);
        // Still the front's while its close is delivered.
        sockets.begin_close(front.id);
        assert_eq!(sockets.opener(front.id), Opener::Front);
        sockets.remove(front.id);
        assert_eq!(sockets.opener(front.id), Opener::Outside);
        assert_eq!(sockets.opener(12_345), Opener::Outside);
    }

    #[test]
    fn pending_sockets_are_invisible_until_accepted() {
        let sockets = Sockets::default();
        let a = actor("a");
        let first = sockets.open(a.clone()).unwrap();
        sockets.accept(first.id);
        let pending = sockets.open(a.clone()).unwrap();
        assert_eq!(sockets.of(&a, None), vec![first.id]);
        assert!(matches!(
            sockets.send(&a, pending.id, WsMessage::text("x"), None),
            Err(SendError::UnknownConnection)
        ));
        // Its own open event sees it and may send to it.
        assert_eq!(sockets.of(&a, Some(pending.id)), vec![first.id, pending.id]);
        assert!(
            sockets
                .send(&a, pending.id, WsMessage::text("x"), Some(pending.id))
                .is_ok()
        );
        sockets.accept(pending.id);
        assert_eq!(sockets.of(&a, None), vec![first.id, pending.id]);
    }

    // ADR 0040 R3 requires the slow close to survive a full data queue.
    #[test]
    fn room_slow_close_survives_full_frame_queue() {
        let sockets = Sockets::default();
        let owner = actor("room-edge");
        let mut conn = sockets.open(owner.clone()).unwrap();
        sockets.accept(conn.id);
        for _ in 0..SEND_QUEUE {
            assert!(
                sockets
                    .send(&owner, conn.id, WsMessage::text("data"), None)
                    .is_ok()
            );
        }
        assert!(matches!(
            sockets.send(&owner, conn.id, WsMessage::text("behind"), None),
            Err(SendError::Backpressure)
        ));
        sockets.close(&owner, conn.id, 4802, "slow".into());
        let mut received_close = false;
        while let Ok(outgoing) = conn.outgoing.try_recv() {
            if let Outgoing::Close(4802, _) = outgoing {
                received_close = true;
            }
        }
        assert!(
            received_close,
            "4802 is lost when the 256-frame data queue is full"
        );
    }

    #[tokio::test]
    async fn close_discards_a_full_byte_queue_and_releases_its_budget() {
        let sockets = Sockets::default();
        let owner = actor("slow-bytes");
        let mut conn = sockets.open(owner.clone()).unwrap();
        sockets.accept(conn.id);
        assert!(
            sockets
                .send(
                    &owner,
                    conn.id,
                    WsMessage::binary(vec![0; MAX_QUEUED_BYTES]),
                    None
                )
                .is_ok()
        );
        assert!(matches!(
            sockets.send(&owner, conn.id, WsMessage::text("x"), None),
            Err(SendError::Backpressure)
        ));
        sockets.close(&owner, conn.id, 4802, "slow".into());
        sockets.close_all(1012, "shutdown"); // The first close wins.
        assert!(matches!(conn.outgoing.recv().await,
            Some(Outgoing::Close(4802, reason)) if reason == "slow"));
        assert!(conn.outgoing.recv().await.is_none());
        assert_eq!(conn.queued.load(), 0);
        sockets.remove(conn.id);
        assert_eq!(sockets.len(), 0);
    }

    #[test]
    fn an_actors_slots_keep_what_they_were_given_while_one_closes_or_is_pending() {
        let sockets = Sockets::default();
        let owner = actor("keeping");
        let (open, closing, pending) = (
            sockets.open(owner.clone()).unwrap(),
            sockets.open(owner.clone()).unwrap(),
            sockets.open(owner.clone()).unwrap(),
        );
        sockets.accept(open.id);
        sockets.accept(closing.id);
        sockets.close(&owner, closing.id, 1000, "bye".into());
        let first: Keep = Arc::new(());
        // `open` is closed now; `closing` already was; `pending` (not
        // accepted) is not closed, and still keeps it.
        assert_eq!(
            sockets.close_accepted_keeping(&owner, 1012, "moving", &first),
            (1, 3)
        );
        assert_eq!(Arc::strong_count(&first), 2, "kept for the actor");
        assert!(sockets.has_open(&owner), "the pending one is still open");
        // A later attempt replaces it: never fewer holders meanwhile.
        let second: Keep = Arc::new(());
        assert_eq!(
            sockets.close_accepted_keeping(&owner, 1012, "moving", &second),
            (0, 3)
        );
        assert_eq!(Arc::strong_count(&first), 1, "replaced");
        assert_eq!(Arc::strong_count(&second), 2);
        sockets.remove(open.id);
        sockets.remove(closing.id);
        assert_eq!(Arc::strong_count(&second), 2, "kept for the pending one");
        // Accepted, it is an open socket: nothing is kept for it.
        sockets.accept(pending.id);
        assert_eq!(Arc::strong_count(&second), 1, "dropped once none closes");
        sockets.remove(pending.id);
        assert_eq!(sockets.len(), 0);
    }

    #[test]
    fn a_pending_socket_closing_after_the_attempt_keeps_it_until_its_slot_goes() {
        let sockets = Sockets::default();
        let owner = actor("late");
        let pending = sockets.open(owner.clone()).unwrap();
        let keep: Keep = Arc::new(());
        assert_eq!(
            sockets.close_accepted_keeping(&owner, 1012, "moving", &keep),
            (0, 1)
        );
        // Its open hook closes it (an ordinary close), after the attempt.
        sockets.close(&owner, pending.id, 1000, "refused".into());
        assert_eq!(Arc::strong_count(&keep), 2);
        sockets.remove(pending.id);
        assert_eq!(Arc::strong_count(&keep), 1, "dropped with the last slot");
        // Nothing reserved: nothing kept.
        assert_eq!(
            sockets.close_accepted_keeping(&owner, 1012, "moving", &keep),
            (0, 0)
        );
        assert_eq!(Arc::strong_count(&keep), 1);
    }

    #[test]
    fn dropped_writer_releases_queued_and_in_flight_bytes() {
        let sockets = Sockets::default();
        let owner = actor("aborted");
        let mut conn = sockets.open(owner.clone()).unwrap();
        sockets.accept(conn.id);
        for _ in 0..2 {
            assert!(
                sockets
                    .send(&owner, conn.id, WsMessage::text("data"), None)
                    .is_ok()
            );
        }
        let Outgoing::Message(msg) = conn.outgoing.try_recv().unwrap() else {
            panic!()
        };
        let writing = WritingBytes(Arc::clone(&conn.queued), queued_size(&msg));
        drop(conn.outgoing);
        assert_eq!(conn.queued.load(), 4);
        drop(writing);
        assert_eq!(conn.queued.load(), 0);
    }

    #[test]
    fn queued_bytes_are_capped_per_connection() {
        let sockets = Sockets::default();
        let a = actor("a");
        let mut conn = sockets.open(a.clone()).unwrap();
        sockets.accept(conn.id);
        let big = vec![0u8; MAX_QUEUED_BYTES / 2];
        assert!(
            sockets
                .send(&a, conn.id, WsMessage::binary(big.clone()), None)
                .is_ok()
        );
        assert!(
            sockets
                .send(&a, conn.id, WsMessage::binary(big.clone()), None)
                .is_ok()
        );
        assert!(matches!(
            sockets.send(&a, conn.id, WsMessage::binary(big.clone()), None),
            Err(SendError::Backpressure)
        ));
        // The writer took and wrote one: room again.
        assert!(matches!(conn.outgoing.try_recv(), Ok(Outgoing::Message(_))));
        conn.queued.release(big.len());
        assert!(
            sockets
                .send(&a, conn.id, WsMessage::binary(big), None)
                .is_ok()
        );
        // Another actor cannot reach it.
        assert!(matches!(
            sockets.send(&actor("b"), conn.id, WsMessage::text("x"), None),
            Err(SendError::UnknownConnection)
        ));
    }

    /// Many slow readers cannot make an app, or the process, hold more
    /// queued bytes than its ceiling: past it every `send` is refused with
    /// backpressure, whatever socket or actor it is for, and what is held
    /// never grows. Writing or closing gives the bytes back.
    #[test]
    fn queued_bytes_are_bounded_per_app_and_per_process() {
        // Past the floor an empty socket may always queue.
        const MSG: usize = crate::socket_limits::QUEUE_FLOOR + 1024;
        let process = crate::SocketBudget::with_queued_bytes(10_000, 10_000, 64 * MSG);
        let limits = |app: usize| crate::SocketLimits {
            queued_bytes_per_app: Some(app),
            ..Default::default()
        };
        let first = Sockets::new(limits(40 * MSG), Arc::clone(&process));
        let second = Sockets::new(limits(40 * MSG), Arc::clone(&process));
        assert_eq!(first.app_queued().cap(), 40 * MSG);
        // Fifty slow readers on ten actors of the first app, each sent to
        // until refused, and then some.
        let mut conns = Vec::new();
        for i in 0..50 {
            let owner = actor(&format!("a{}", i % 10));
            let conn = first.open(owner.clone()).unwrap();
            first.accept(conn.id);
            conns.push((owner, conn));
        }
        let mut sent = 0;
        let mut refused = 0;
        for round in 0..20 {
            for (owner, conn) in &conns {
                match first.send(owner, conn.id, WsMessage::binary(vec![round; MSG]), None) {
                    Ok(()) => sent += 1,
                    Err(SendError::Backpressure) => refused += 1,
                    Err(SendError::UnknownConnection) => panic!("open"),
                }
                assert!(first.app_queued().in_use() <= 40 * MSG);
            }
        }
        assert_eq!(sent, 40, "the app's ceiling, not 50 sockets of 4 MiB");
        assert_eq!(refused, 50 * 20 - 40);
        assert_eq!(process.queued_bytes().in_use(), 40 * MSG);
        // The second app finds what the process has left, not its own 40.
        let owner = actor("b");
        let other = second.open(owner.clone()).unwrap();
        second.accept(other.id);
        let mut theirs = 0;
        while second
            .send(&owner, other.id, WsMessage::binary(vec![0; MSG]), None)
            .is_ok()
        {
            theirs += 1;
        }
        assert_eq!(theirs, 24, "the process's ceiling is shared");
        assert_eq!(process.queued_bytes().in_use(), 64 * MSG);
        // A ping still goes: it holds no bytes.
        assert!(
            second
                .send(&owner, other.id, WsMessage::Ping(bytes::Bytes::new()), None)
                .is_ok()
        );
        // A writer that took one gives its bytes back...
        let (owner0, conn0) = &mut conns[0];
        let Ok(Outgoing::Message(msg)) = conn0.outgoing.try_recv() else {
            panic!("queued")
        };
        drop(WritingBytes(Arc::clone(&conn0.queued), queued_size(&msg)));
        assert_eq!(process.queued_bytes().in_use(), 63 * MSG);
        // ...and so does a close, which discards what was queued.
        first.close(owner0, conn0.id, 1000, "bye".into());
        while conn0.outgoing.try_recv().is_ok() {}
        // As does a socket that goes with its queue.
        drop(conns);
        assert_eq!(first.app_queued().in_use(), 0);
        assert_eq!(process.queued_bytes().in_use(), 24 * MSG);
        drop(other);
        assert_eq!(process.queued_bytes().in_use(), 0);
    }

    /// Behind a load balancer every socket has the balancer's address:
    /// with the per-client ceiling off, one address reaches the app's
    /// ceiling, which then refuses (scope `app`, not `client`); a set
    /// ceiling is kept to.
    #[test]
    fn the_client_ceiling_can_be_set_or_turned_off() {
        const MSG: usize = crate::socket_limits::QUEUE_FLOOR + 1;
        let process = crate::SocketBudget::with_queued_bytes(10_000, 10_000, 80 * MSG);
        let balancer: std::net::IpAddr = "10.0.0.2".parse().unwrap();
        let fill = |limits: crate::SocketLimits| {
            let sockets = Sockets::new(limits, Arc::clone(&process));
            // One socket with room for the app's whole ceiling, sent
            // messages past the floor until refused.
            let q = sockets.queue(1_000 * MSG, None, Some(balancer));
            let mut sent = 0;
            loop {
                match q.charge(MSG) {
                    Ok(()) => sent += 1,
                    Err(over) => break (sent, over),
                }
            }
        };
        let off = crate::SocketLimits {
            queued_bytes_per_client: Some(0),
            ..Default::default()
        };
        let (sent, over) = fill(off);
        assert_eq!(over, crate::socket_limits::Over::App);
        assert_eq!(sent, 80, "the app's ceiling, not an eighth");
        let set = crate::SocketLimits {
            queued_bytes_per_client: Some(20 * MSG),
            ..Default::default()
        };
        let (sent, over) = fill(set);
        assert_eq!(over, crate::socket_limits::Over::Client);
        assert_eq!(sent, 20, "the set ceiling");
        let (sent, over) = fill(crate::SocketLimits::default());
        assert_eq!(over, crate::socket_limits::Over::Client);
        assert_eq!(sent, 10, "an eighth by default");
        assert_eq!(process.queued_bytes().in_use(), 0);
    }

    /// One client address cannot take its app's queued bytes from
    /// another: it holds an eighth at most. And a socket holding nothing
    /// may always queue one small message, even with every shared ceiling
    /// reached by others.
    #[test]
    fn a_client_address_holds_its_share_and_an_empty_socket_one_message() {
        const MSG: usize = crate::socket_limits::QUEUE_FLOOR + 1;
        let process = crate::SocketBudget::with_queued_bytes(10_000, 10_000, 80 * MSG);
        let sockets = Sockets::new(crate::SocketLimits::default(), Arc::clone(&process));
        let greedy: std::net::IpAddr = "192.0.2.1".parse().unwrap();
        let other: std::net::IpAddr = "192.0.2.2".parse().unwrap();
        let open = |name: &str, ip| {
            let conn = sockets
                .open_leg(actor(name), Opener::Outside, None, Some(ip))
                .unwrap();
            sockets.accept(conn.id);
            conn
        };
        // The greedy address: twenty sockets sent to until refused.
        let mut held = Vec::new();
        let mut sent = 0;
        for i in 0..20 {
            let conn = open(&format!("g{i}"), greedy);
            while sockets
                .send(
                    &actor(&format!("g{i}")),
                    conn.id,
                    WsMessage::binary(vec![0; MSG]),
                    None,
                )
                .is_ok()
            {
                sent += 1;
            }
            held.push(conn);
        }
        assert_eq!(sent, 10, "an eighth of the app's 80 messages");
        // Another address is not held back.
        let fair = open("fair", other);
        for _ in 0..10 {
            assert!(
                sockets
                    .send(
                        &actor("fair"),
                        fair.id,
                        WsMessage::binary(vec![0; MSG]),
                        None
                    )
                    .is_ok()
            );
        }
        // Fill the app to its ceiling from many addresses...
        let mut more = Vec::new();
        for i in 0..20u8 {
            let ip: std::net::IpAddr = format!("198.51.100.{i}").parse().unwrap();
            let name = format!("m{i}");
            let conn = open(&name, ip);
            while sockets
                .send(
                    &actor(&name),
                    conn.id,
                    WsMessage::binary(vec![0; MSG]),
                    None,
                )
                .is_ok()
            {}
            more.push(conn);
        }
        assert!(process.queued_bytes().in_use() >= 80 * MSG - MSG);
        // ...and a socket holding nothing still sends one small message,
        // one only, and nothing big.
        let quiet = open("quiet", "203.0.113.9".parse().unwrap());
        let small = WsMessage::binary(vec![0; crate::socket_limits::QUEUE_FLOOR]);
        assert!(matches!(
            sockets.send(
                &actor("quiet"),
                quiet.id,
                WsMessage::binary(vec![0; MSG]),
                None
            ),
            Err(SendError::Backpressure)
        ));
        assert!(
            sockets
                .send(&actor("quiet"), quiet.id, small.clone(), None)
                .is_ok()
        );
        assert!(matches!(
            sockets.send(&actor("quiet"), quiet.id, small, None),
            Err(SendError::Backpressure)
        ));
        drop((held, fair, more, quiet));
        assert_eq!(process.queued_bytes().in_use(), 0);
        assert_eq!(sockets.app_queued().in_use(), 0);
    }

    #[test]
    fn sockets_per_actor_are_capped() {
        const CAP: usize = 2;
        let sockets = Sockets::new(
            crate::SocketLimits {
                per_actor: CAP,
                ..Default::default()
            },
            crate::SocketBudget::new(3, 3),
        );
        let a = actor("a");
        for _ in 0..CAP {
            sockets.open(a.clone()).unwrap();
        }
        assert!(matches!(sockets.open(a.clone()), Err(OpenError::ActorFull)));
        assert!(
            sockets.open(actor("b")).is_ok(),
            "other actors are not affected"
        );
        assert_eq!(sockets.len(), CAP + 1);
    }

    #[test]
    fn closing_sockets_keep_their_capacity_until_the_close_event_finishes() {
        const CAP: usize = 2;
        let sockets = Sockets::new(
            crate::SocketLimits {
                per_actor: CAP,
                ..Default::default()
            },
            crate::SocketBudget::new(3, 3),
        );
        let a = actor("a");
        let first = sockets.open(a.clone()).unwrap();
        sockets.accept(first.id);
        for _ in 1..CAP {
            sockets.open(a.clone()).unwrap();
        }
        sockets.close(&a, first.id, 1000, "done".into());
        assert_eq!(sockets.len(), CAP);
        assert!(matches!(sockets.can_open(&a), Err(OpenError::ActorFull)));
        assert!(sockets.of(&a, Some(first.id)).is_empty());
        sockets.accept(first.id);
        assert!(sockets.of(&a, None).is_empty());
        assert!(matches!(
            sockets.send(&a, first.id, WsMessage::text("late"), Some(first.id)),
            Err(SendError::UnknownConnection)
        ));
        sockets.remove(first.id);
        assert!(sockets.can_open(&a).is_ok());
    }

    #[test]
    fn a_delete_marks_its_actors_sockets_but_not_one_being_opened() {
        let sockets = Sockets::default();
        let (a, b) = (actor("a"), actor("b"));
        let mut open = sockets.open(a.clone()).unwrap();
        sockets.accept(open.id);
        // The client closed it; its close event has not run yet.
        let closing = sockets.open(a.clone()).unwrap();
        sockets.accept(closing.id);
        sockets.begin_close(closing.id);
        let mut pending = sockets.open(a.clone()).unwrap();
        let other = sockets.open(b.clone()).unwrap();
        sockets.accept(other.id);
        sockets.close_deleted(&a, 1000, "actor deleted");
        assert!(matches!(
            open.outgoing.try_recv(),
            Ok(Outgoing::Close(1000, _))
        ));
        assert!(sockets.deleted(open.id));
        assert!(sockets.deleted(closing.id));
        assert!(!sockets.deleted(pending.id), "its open decides");
        assert!(matches!(
            pending.outgoing.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        assert!(!sockets.deleted(other.id));
        // Gone from the registry: nothing to skip.
        sockets.remove(open.id);
        assert!(!sockets.deleted(open.id));
    }

    #[test]
    fn a_peer_close_hides_the_connection_without_releasing_its_slot() {
        let sockets = Sockets::default();
        let a = actor("a");
        let mut opened = sockets.open(a.clone()).unwrap();
        sockets.accept(opened.id);
        sockets.begin_close(opened.id);
        assert_eq!(sockets.len(), 1);
        assert!(sockets.of(&a, Some(opened.id)).is_empty());
        assert!(matches!(
            opened.outgoing.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        ));
        sockets.remove(opened.id);
        assert_eq!(sockets.len(), 0);
    }

    #[test]
    fn closing_an_actors_sockets_leaves_other_actors_alone() {
        let sockets = Sockets::default();
        let (a, b) = (actor("a"), actor("b"));
        let mut first = sockets.open(a.clone()).unwrap();
        sockets.accept(first.id);
        // Pending: its open event has not run yet. Closed too.
        let mut pending = sockets.open(a.clone()).unwrap();
        let mut other = sockets.open(b.clone()).unwrap();
        sockets.accept(other.id);
        assert_eq!(sockets.owners().len(), 2);
        assert_eq!(sockets.close_owner(&a, 1012, "moved"), 2);
        assert_eq!(sockets.close_owner(&a, 1012, "moved"), 0, "closed once");
        for conn in [&mut first, &mut pending] {
            assert!(matches!(
                conn.outgoing.try_recv(),
                Ok(Outgoing::Close(1012, _))
            ));
        }
        assert!(matches!(
            other.outgoing.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        assert_eq!(sockets.of(&b, None), vec![other.id]);
        // Slots stay until each close event ran.
        assert_eq!(sockets.reserved_by(&a), 2);
    }

    #[test]
    fn shutdown_closes_senders_but_keeps_slots_until_tasks_finish() {
        let sockets = Sockets::default();
        let a = actor("a");
        let mut opened = sockets.open(a.clone()).unwrap();
        sockets.accept(opened.id);
        sockets.close_all(1012, "shutdown");
        assert_eq!(sockets.len(), 1);
        assert!(sockets.of(&a, None).is_empty());
        assert!(matches!(
            opened.outgoing.try_recv(),
            Ok(Outgoing::Close(1012, _))
        ));
        assert!(matches!(
            opened.outgoing.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        ));
        sockets.remove(opened.id);
        assert_eq!(sockets.len(), 0);
    }

    #[test]
    fn a_handshake_is_checked_whole() {
        use hyper::header::{CONNECTION, SEC_WEBSOCKET_KEY, SEC_WEBSOCKET_VERSION, UPGRADE};
        let good = || {
            let mut h = hyper::HeaderMap::new();
            h.insert(CONNECTION, "keep-alive, Upgrade".parse().unwrap());
            h.insert(UPGRADE, "websocket".parse().unwrap());
            h.insert(SEC_WEBSOCKET_VERSION, "13".parse().unwrap());
            h.insert(
                SEC_WEBSOCKET_KEY,
                "dGhlIHNhbXBsZSBub25jZQ==".parse().unwrap(),
            );
            h
        };
        let get = hyper::Method::GET;
        let v11 = hyper::Version::HTTP_11;
        assert_eq!(
            handshake_key(&get, v11, &good()),
            Some("dGhlIHNhbXBsZSBub25jZQ==")
        );
        assert_eq!(handshake_key(&get, hyper::Version::HTTP_10, &good()), None);
        assert_eq!(handshake_key(&get, hyper::Version::HTTP_2, &good()), None);
        assert_eq!(handshake_key(&hyper::Method::POST, v11, &good()), None);
        type Change = fn(&mut hyper::HeaderMap);
        let broken: [(&str, Change); 8] = [
            ("no connection upgrade", |h| {
                h.insert(CONNECTION, "close".parse().unwrap());
            }),
            ("no websocket upgrade", |h| {
                h.insert(UPGRADE, "h2c".parse().unwrap());
            }),
            ("two versions", |h| {
                h.append(SEC_WEBSOCKET_VERSION, "13".parse().unwrap());
            }),
            ("two keys", |h| {
                h.append(
                    SEC_WEBSOCKET_KEY,
                    "dGhlIHNhbXBsZSBub25jZQ==".parse().unwrap(),
                );
            }),
            ("short key", |h| {
                h.insert(SEC_WEBSOCKET_KEY, "x".parse().unwrap());
            }),
            ("15 bytes", |h| {
                h.insert(SEC_WEBSOCKET_KEY, "dGhlIHNhbXBsZSBub25j".parse().unwrap());
            }),
            ("not base64", |h| {
                h.insert(
                    SEC_WEBSOCKET_KEY,
                    "dGhlIHNhbXBsZSBub25j*Q==".parse().unwrap(),
                );
            }),
            ("old version", |h| {
                h.insert(SEC_WEBSOCKET_VERSION, "8".parse().unwrap());
            }),
        ];
        for (what, change) in broken {
            let mut h = good();
            change(&mut h);
            assert_eq!(handshake_key(&get, v11, &h), None, "{what}");
        }
        // Upgrade is a list too: a protocol beside websocket, or several
        // fields, is still a handshake; without the websocket token it is
        // not.
        let mut h = good();
        h.insert(UPGRADE, "h2c, WebSocket".parse().unwrap());
        assert!(handshake_key(&get, v11, &h).is_some());
        let mut h = good();
        h.insert(UPGRADE, "h2c".parse().unwrap());
        h.append(UPGRADE, "websocket".parse().unwrap());
        assert!(handshake_key(&get, v11, &h).is_some());
        let mut h = good();
        h.insert(UPGRADE, "h2c, websocket2".parse().unwrap());
        assert_eq!(handshake_key(&get, v11, &h), None);
        // The key's encoding is canonical: its last character carries two
        // bits and four zero bits ("Q" here, "R" sets a stray one).
        for (key, ok) in [
            ("dGhlIHNhbXBsZSBub25jZQ==", true),
            ("AAAAAAAAAAAAAAAAAAAAAA==", true),
            ("/////////////////////w==", true),
            ("dGhlIHNhbXBsZSBub25jZR==", false),
            ("/////////////////////x==", false),
            ("dGhlIHNhbXBsZSBub25jZQ=", false),
            ("dGhlIHNhbXBsZSBub25jZQ===", false),
        ] {
            assert_eq!(sixteen_bytes_base64(key), ok, "{key}");
        }
        // Connection tokens may span several header lines.
        let mut h = good();
        h.insert(CONNECTION, "keep-alive".parse().unwrap());
        h.append(CONNECTION, "upgrade".parse().unwrap());
        assert!(handshake_key(&get, v11, &h).is_some());
    }
}
