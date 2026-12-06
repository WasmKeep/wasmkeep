//! Socket admission shared by all actor services belonging to one process.
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

/// Bytes all of a process's sockets may hold queued toward their clients,
/// unless configured: 1 GiB. Each socket also keeps its own cap (4 MiB).
pub const DEFAULT_QUEUED_BYTES: usize = 1024 * 1024 * 1024;

/// Owner-side limits. Zero refuses every WebSocket at that scope; pending and closing sockets count.
#[derive(Debug, Clone, Copy)]
pub struct SocketLimits {
    pub per_actor: usize,
    /// Application ceiling beneath the process ceiling. Includes relays.
    pub per_app: usize,
    /// Bytes this app's sockets may hold queued toward their clients,
    /// beneath the process's ([`SocketBudget::queued_bytes`]). `None`: the
    /// app's share of the process's bytes in proportion to its sessions
    /// (`per_app` of the process's requested sessions), the whole when the
    /// two are equal, as they are by default.
    pub queued_bytes_per_app: Option<usize>,
    /// Bytes the sockets of one client address may hold queued toward
    /// their clients, beneath the app's. `None`: an eighth of the app's
    /// ([`CLIENT_SHARE`]). `Some(0)`: no ceiling per client address, only
    /// the app's and the process's: behind a load balancer, where every
    /// socket has the balancer's address.
    pub queued_bytes_per_client: Option<usize>,
}

impl Default for SocketLimits {
    fn default() -> Self {
        Self {
            per_actor: 1_000,
            per_app: 50_000,
            queued_bytes_per_app: None,
            queued_bytes_per_client: None,
        }
    }
}

impl SocketLimits {
    /// This app's queued-byte ceiling within `process`.
    pub(crate) fn queued_bytes_in(&self, process: &SocketBudget) -> usize {
        let whole = process.queued.cap;
        self.queued_bytes_per_app
            .unwrap_or_else(|| {
                let sessions = process.requested.max(1);
                if self.per_app >= sessions {
                    return whole;
                }
                // In u128: no product overflows.
                let share = (whole as u128) * (self.per_app as u128) / (sessions as u128);
                usize::try_from(share).unwrap_or(whole)
            })
            .min(whole)
    }

    /// The queued-byte ceiling of one client address beneath an app's
    /// `app` bytes; `None` when there is none.
    pub(crate) fn client_queued_bytes(&self, app: usize) -> Option<usize> {
        match self.queued_bytes_per_client {
            None => Some(app / CLIENT_SHARE),
            Some(0) => None,
            Some(n) => Some(n.min(app)),
        }
    }
}

/// A ceiling on bytes, charged and released by [`QueuedBytes`].
#[derive(Debug)]
pub struct ByteBudget {
    cap: usize,
    used: AtomicUsize,
}

impl ByteBudget {
    pub(crate) fn new(cap: usize) -> Self {
        Self {
            cap,
            used: AtomicUsize::new(0),
        }
    }
    /// Its ceiling.
    pub fn cap(&self) -> usize {
        self.cap
    }
    /// Bytes charged now.
    pub fn in_use(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }
    /// Charges `n` bytes whatever the ceiling: an empty socket's one
    /// message ([`QUEUE_FLOOR`]).
    fn force(&self, n: usize) {
        self.used.fetch_add(n, Ordering::AcqRel);
    }
    /// Charges `n` bytes if they fit; false (nothing charged) otherwise.
    fn charge(&self, n: usize) -> bool {
        self.used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(n).filter(|total| *total <= self.cap)
            })
            .is_ok()
    }
    fn release(&self, n: usize) {
        self.used.fetch_sub(n, Ordering::AcqRel);
    }
}

/// A process's socket session allowance. Clone this into every app's config
/// when embedding multiple services in one process. A relay costs one session
/// here and one on its owner; the descriptor budget charges two FDs per session.
///
/// It also holds the process's ceiling on bytes queued toward clients,
/// shared by every app's sockets ([`DEFAULT_QUEUED_BYTES`] unless set).
#[derive(Debug)]
pub struct SocketBudget {
    requested: usize,
    effective: usize,
    used: AtomicUsize,
    queued: ByteBudget,
}

impl SocketBudget {
    pub fn new(requested: usize, effective: usize) -> Arc<Self> {
        Self::with_queued_bytes(requested, effective, DEFAULT_QUEUED_BYTES)
    }
    /// [`Self::new`], with `queued_bytes` for the process's queued-byte
    /// ceiling.
    pub fn with_queued_bytes(requested: usize, effective: usize, queued_bytes: usize) -> Arc<Self> {
        Arc::new(Self {
            requested,
            effective: effective.min(requested),
            used: AtomicUsize::new(0),
            queued: ByteBudget::new(queued_bytes),
        })
    }
    /// The process's queued-byte ceiling and what is charged to it.
    pub fn queued_bytes(&self) -> &ByteBudget {
        &self.queued
    }
    pub fn requested(&self) -> usize {
        self.requested
    }
    pub fn effective(&self) -> usize {
        self.effective
    }
    pub fn in_use(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }
    pub(crate) fn reserve(self: &Arc<Self>) -> Option<SocketPermit> {
        self.used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < self.effective).then(|| n + 1)
            })
            .ok()?;
        Some(SocketPermit(Arc::clone(self)))
    }
}

pub(crate) struct SocketPermit(Arc<SocketBudget>);
impl Drop for SocketPermit {
    fn drop(&mut self) {
        self.0.used.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Both reservations follow the transport, including while it is opening.
pub(crate) struct SessionPermit {
    pub(crate) _process: SocketPermit,
    pub(crate) _app: SocketPermit,
}

/// The bytes one socket holds queued toward its client, charged at once to
/// the socket's own cap, its app's ceiling and its process's. Every byte
/// charged is released exactly once: when written, when discarded, and at
/// the latest when this is dropped, so no exit path can leak budget.
/// The one message a socket holding nothing may always queue, beyond its
/// client's, its app's and its process's ceilings (never beyond its own):
/// a client pinning those ceilings cannot keep another socket from
/// sending a message. The overshoot is at most this per socket session.
pub const QUEUE_FLOOR: usize = 16 * 1024;

/// The share of an app's queued bytes one client address may hold (an
/// IPv4 address, or an IPv6 /64, as rate limits key them) unless
/// [`SocketLimits::queued_bytes_per_client`] says otherwise: an eighth.
pub(crate) const CLIENT_SHARE: usize = 8;

/// The queued-byte ceilings of an app's client addresses, each kept while
/// a socket of that address holds it.
#[derive(Debug)]
pub(crate) struct ClientBudgets {
    cap: usize,
    map: std::sync::Mutex<(
        std::collections::HashMap<std::net::IpAddr, std::sync::Weak<ByteBudget>>,
        usize,
    )>,
}

impl ClientBudgets {
    pub(crate) fn new(cap: usize) -> Self {
        Self {
            cap,
            map: std::sync::Mutex::default(),
        }
    }
    /// The ceiling of `ip`'s address (its /64 for IPv6).
    pub(crate) fn of(&self, ip: std::net::IpAddr) -> Arc<ByteBudget> {
        let key = match ip {
            std::net::IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
                Some(v4) => std::net::IpAddr::V4(v4),
                None => std::net::IpAddr::V6(std::net::Ipv6Addr::from(
                    u128::from(v6) & (u128::MAX << 64),
                )),
            },
            v4 => v4,
        };
        let mut guard = self.map.lock().unwrap_or_else(|p| p.into_inner());
        let (map, inserts) = &mut *guard;
        if let Some(live) = map.get(&key).and_then(std::sync::Weak::upgrade) {
            return live;
        }
        let budget = Arc::new(ByteBudget::new(self.cap));
        map.insert(key, Arc::downgrade(&budget));
        *inserts += 1;
        // Addresses whose sockets are all gone are forgotten now and then.
        if *inserts >= 1024 {
            *inserts = 0;
            map.retain(|_, w| w.strong_count() > 0);
        }
        budget
    }
}

#[derive(Debug)]
pub(crate) struct QueuedBytes {
    conn: AtomicUsize,
    cap: usize,
    /// The ceiling of the socket's client address, if known.
    client: Option<Arc<ByteBudget>>,
    app: Arc<ByteBudget>,
    process: Arc<SocketBudget>,
    /// A channel's part of its channel socket's allowance, when this
    /// socket is a channel's local leg (ADR 0050, section 6).
    share: Option<Arc<dyn ShareCharge>>,
}

/// One more allowance a socket's queued bytes are charged to: a channel's
/// share of its channel socket's bytes.
pub(crate) trait ShareCharge: Send + Sync + std::fmt::Debug {
    /// Charges `n` bytes if they fit; false (nothing charged) otherwise.
    fn charge(&self, n: usize) -> bool;
    /// Releases `n` bytes charged by [`Self::charge`].
    fn release(&self, n: usize);
}

/// Why bytes were not charged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Over {
    /// The socket's own cap.
    Socket,
    /// The app's ceiling.
    App,
    /// The process's ceiling.
    Process,
    /// The channel socket's allowance, past the channel's share.
    Channel,
    /// The ceiling of the socket's client address.
    Client,
}

impl QueuedBytes {
    pub(crate) fn new(cap: usize, app: Arc<ByteBudget>, process: Arc<SocketBudget>) -> Self {
        Self {
            conn: AtomicUsize::new(0),
            cap,
            client: None,
            app,
            process,
            share: None,
        }
    }
    /// [`Self::new`], also charged to its client address's ceiling.
    pub(crate) fn with_client(mut self, client: Option<Arc<ByteBudget>>) -> Self {
        self.client = client;
        self
    }
    /// [`Self::new`], also charged to `share`.
    pub(crate) fn with_share(mut self, share: Option<Arc<dyn ShareCharge>>) -> Self {
        self.share = share;
        self
    }
    /// Bytes queued on this socket now.
    #[cfg(test)]
    pub(crate) fn load(&self) -> usize {
        self.conn.load(Ordering::Acquire)
    }
    /// Charges `n` bytes to the socket, its app and its process, all or
    /// nothing. Zero bytes always pass: a ping or an empty message costs no
    /// memory to speak of, and must not be refused by a full budget.
    pub(crate) fn charge(&self, n: usize) -> Result<(), Over> {
        self.charge_with(n, false)
    }
    /// [`Self::charge`], one message always passing the socket's own cap
    /// when nothing is queued (the app's, the process's and the share's
    /// still apply): a relayed channel's buffer (ADR 0050).
    pub(crate) fn charge_first(&self, n: usize) -> Result<(), Over> {
        self.charge_with(n, true)
    }
    fn charge_with(&self, n: usize, first: bool) -> Result<(), Over> {
        if n == 0 {
            return Ok(());
        }
        let mut was_empty = false;
        self.conn
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                was_empty = used == 0;
                used.checked_add(n)
                    .filter(|total| *total <= self.cap || (first && used == 0))
            })
            .map_err(|_| Over::Socket)?;
        // A socket holding nothing always queues one message of up to
        // QUEUE_FLOOR bytes: charged to the shared ceilings, past them.
        let floor = was_empty && n <= QUEUE_FLOOR;
        let pools: [(&ByteBudget, Over); 3] = [
            (self.client.as_deref().unwrap_or(&self.app), Over::Client),
            (&self.app, Over::App),
            (&self.process.queued, Over::Process),
        ];
        let pools = if self.client.is_some() {
            &pools[..]
        } else {
            &pools[1..]
        };
        for (i, (pool, over)) in pools.iter().enumerate() {
            if floor {
                pool.force(n);
            } else if !pool.charge(n) {
                for (done, _) in &pools[..i] {
                    done.release(n);
                }
                self.conn.fetch_sub(n, Ordering::AcqRel);
                return Err(*over);
            }
        }
        if let Some(share) = &self.share
            && !share.charge(n)
        {
            for (pool, _) in pools {
                pool.release(n);
            }
            self.conn.fetch_sub(n, Ordering::AcqRel);
            return Err(Over::Channel);
        }
        Ok(())
    }
    /// Releases `n` bytes charged by [`Self::charge`].
    pub(crate) fn release(&self, n: usize) {
        if n == 0 {
            return;
        }
        self.conn.fetch_sub(n, Ordering::AcqRel);
        self.release_pools(n);
    }
    fn release_pools(&self, n: usize) {
        if let Some(client) = &self.client {
            client.release(n);
        }
        self.app.release(n);
        self.process.queued.release(n);
        if let Some(share) = &self.share {
            share.release(n);
        }
    }
}

impl Drop for QueuedBytes {
    fn drop(&mut self) {
        let left = self.conn.swap(0, Ordering::AcqRel);
        if left > 0 {
            self.release_pools(left);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn zero_and_drop_and_shared_boundary() {
        assert!(SocketBudget::new(0, 0).reserve().is_none());
        let budget = SocketBudget::new(10, 1);
        let permit = budget.reserve().unwrap();
        assert!(Arc::clone(&budget).reserve().is_none());
        assert_eq!(budget.in_use(), 1);
        drop(permit);
        assert_eq!(budget.in_use(), 0);
        assert!(budget.reserve().is_some());
    }
    fn queued(
        cap: usize,
        app: usize,
        process: usize,
    ) -> (QueuedBytes, Arc<ByteBudget>, Arc<SocketBudget>) {
        let process = SocketBudget::with_queued_bytes(10, 10, process);
        let app = Arc::new(ByteBudget::new(app));
        (
            QueuedBytes::new(cap, Arc::clone(&app), Arc::clone(&process)),
            app,
            process,
        )
    }

    #[test]
    fn queued_bytes_are_charged_to_the_socket_its_app_and_its_process() {
        // Past the floor, which an empty socket may always queue.
        const K: usize = QUEUE_FLOOR;
        let (a, app, process) = queued(100 * K, 150 * K, 1_000 * K);
        let b = QueuedBytes::new(100 * K, Arc::clone(&app), Arc::clone(&process));
        assert_eq!(a.charge(100 * K), Ok(()));
        assert_eq!(a.charge(1), Err(Over::Socket));
        // The app's ceiling: b has room of its own, the app has 50 left.
        assert_eq!(b.charge(60 * K), Err(Over::App));
        assert_eq!(b.charge(50 * K), Ok(()));
        assert_eq!(app.in_use(), 150 * K);
        assert_eq!(process.queued_bytes().in_use(), 150 * K);
        // A refusal charged nothing anywhere.
        assert_eq!(b.load(), 50 * K);
        // Zero bytes always pass.
        assert_eq!(b.charge(0), Ok(()));
        a.release(40 * K);
        assert_eq!((a.load(), app.in_use()), (60 * K, 110 * K));
        // A dropped socket gives back what it still held.
        drop(a);
        drop(b);
        assert_eq!(app.in_use(), 0);
        assert_eq!(process.queued_bytes().in_use(), 0);
    }

    #[test]
    fn the_process_ceiling_is_shared_by_every_app() {
        const K: usize = QUEUE_FLOOR;
        let process = SocketBudget::with_queued_bytes(10, 10, 100 * K);
        let first = Arc::new(ByteBudget::new(100 * K));
        let second = Arc::new(ByteBudget::new(100 * K));
        let a = QueuedBytes::new(100 * K, first, Arc::clone(&process));
        let b = QueuedBytes::new(100 * K, Arc::clone(&second), Arc::clone(&process));
        assert_eq!(a.charge(80 * K), Ok(()));
        assert_eq!(b.charge(30 * K), Err(Over::Process));
        assert_eq!(second.in_use(), 0, "the app's charge is undone");
        assert_eq!(b.charge(20 * K), Ok(()));
    }

    /// An empty socket queues one message of up to the floor past every
    /// shared ceiling, and nothing more until it holds nothing again.
    #[test]
    fn an_empty_socket_always_queues_one_small_message() {
        let process = SocketBudget::with_queued_bytes(10, 10, 10);
        let app = Arc::new(ByteBudget::new(10));
        let full = QueuedBytes::new(1 << 20, Arc::clone(&app), Arc::clone(&process));
        assert_eq!(full.charge(10), Ok(()));
        let quiet = QueuedBytes::new(1 << 20, Arc::clone(&app), Arc::clone(&process));
        assert_eq!(quiet.charge(QUEUE_FLOOR + 1), Err(Over::App));
        assert_eq!(quiet.charge(QUEUE_FLOOR), Ok(()));
        assert_eq!(quiet.charge(1), Err(Over::App));
        quiet.release(QUEUE_FLOOR);
        assert_eq!(app.in_use(), 10, "the overshoot is given back");
        drop((full, quiet));
        assert_eq!(process.queued_bytes().in_use(), 0);
    }

    #[test]
    fn an_apps_default_byte_ceiling_follows_its_share_of_sessions() {
        let process = SocketBudget::with_queued_bytes(50_000, 50_000, 1_000);
        let whole = SocketLimits::default();
        assert_eq!(whole.queued_bytes_in(&process), 1_000);
        let quarter = SocketLimits {
            per_app: 12_500,
            ..SocketLimits::default()
        };
        assert_eq!(quarter.queued_bytes_in(&process), 250);
        let set = SocketLimits {
            queued_bytes_per_app: Some(5_000),
            ..SocketLimits::default()
        };
        assert_eq!(
            set.queued_bytes_in(&process),
            1_000,
            "never above the process"
        );
    }

    #[test]
    fn a_client_addresss_byte_ceiling_is_an_eighth_unless_set() {
        let default = SocketLimits::default();
        assert_eq!(default.client_queued_bytes(800), Some(100));
        let off = SocketLimits {
            queued_bytes_per_client: Some(0),
            ..SocketLimits::default()
        };
        assert_eq!(off.client_queued_bytes(800), None, "0 turns it off");
        let set = SocketLimits {
            queued_bytes_per_client: Some(300),
            ..SocketLimits::default()
        };
        assert_eq!(set.client_queued_bytes(800), Some(300));
        let above = SocketLimits {
            queued_bytes_per_client: Some(5_000),
            ..SocketLimits::default()
        };
        assert_eq!(
            above.client_queued_bytes(800),
            Some(800),
            "never above the app"
        );
    }

    #[test]
    fn concurrent_charges_never_pass_the_ceiling() {
        let (_, app, process) = queued(1, 1_000, 1_000);
        std::thread::scope(|scope| {
            for _ in 0..16 {
                let (app, process) = (Arc::clone(&app), Arc::clone(&process));
                scope.spawn(move || {
                    let conn = QueuedBytes::new(usize::MAX, app, process);
                    for _ in 0..1_000 {
                        if conn.charge(7).is_ok() {
                            assert!(conn.process.queued_bytes().in_use() <= 1_000);
                            conn.release(7);
                        }
                    }
                });
            }
        });
        assert_eq!(app.in_use(), 0);
        assert_eq!(process.queued_bytes().in_use(), 0);
    }

    #[test]
    fn simultaneous_reservations_cannot_exceed_limit() {
        let budget = SocketBudget::new(1, 1);
        let barrier = Arc::new(std::sync::Barrier::new(16));
        std::thread::scope(|scope| {
            for _ in 0..16 {
                let budget = &budget;
                let barrier = &barrier;
                scope.spawn(move || {
                    let permit = budget.reserve();
                    barrier.wait();
                    assert_eq!(budget.in_use(), 1);
                    barrier.wait();
                    drop(permit);
                });
            }
        });
        assert_eq!(budget.in_use(), 0);
    }
}
