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
    /// The actor was restored, and waits this long before it runs again
    /// (ADR 0058, section 1.2).
    Restored(std::time::Duration),
    /// A move or a drain's hand-over is closing the actor's sockets here
    /// (ADR 0040, section 14).
    Moving,
    /// The actor's mailbox is full.
    Busy,
    /// The node cannot run the open event now.
    Unavailable,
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
mod tests;
