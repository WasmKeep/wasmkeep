//! Outbound HTTP from guests, restricted to public addresses.
//!
//! Actors run code the operator may not have written (other teams, other
//! tenants). Without a policy, `wasi:http/outgoing-handler` reaches any
//! address the node can: `localhost`, the private network, other nodes'
//! plain-HTTP ports, and cloud metadata endpoints (`169.254.169.254`) that
//! hand out credentials. That is server-side request forgery.
//!
//! So the host resolves the name itself, keeps only the addresses the
//! [`EgressPolicy`] allows (public ones, plus ranges the operator allows
//! explicitly), and connects to *that* address, with TLS verified against
//! the original host name. Checking the name and then letting the connector
//! resolve it again would let a name that changes its answer in between
//! ("DNS rebinding") through.
//!
//! The node's own addresses are refused even when public: traffic a machine
//! sends to itself passes no firewall in front of it, so a guest would
//! reach services the operator closed only there (the metrics listener,
//! another server on the machine).
//!
//! The sender follows `wasmtime_wasi_http::default_send_request` (Apache-2.0)
//! for everything after the connection.

pub(crate) mod http_stream;

use std::collections::{HashMap, HashSet};
use std::future::{Future, poll_fn};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use ::http::uri::Scheme;
use bytes::Bytes;
use http_body_util::BodyExt;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use wasmtime_wasi_http::{Error, RequestOptions, WasiBody, WasiHttpHooks};

/// Wait for a step the guest set no timeout for.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
/// Longest wait a guest may ask for, per step.
const MAX_TIMEOUT: Duration = Duration::from_secs(60);
/// Outbound requests one actor (one store) may have open at once.
pub const PER_ACTOR_REQUESTS: usize = 16;
/// Outbound requests the whole node may have open at once.
pub const PER_NODE_REQUESTS: usize = 256;
/// Name lookups in flight on the node. Lookups run on the blocking thread
/// pool and cannot be cancelled; bounding them keeps a slow name server
/// from starving the pool other work needs (opening databases).
pub const PER_NODE_LOOKUPS: usize = 32;
/// Name lookups one actor (one store) may have in flight at once. A lookup
/// keeps its permits until its blocking thread returns, even after the
/// request gave up on it, so a store cannot start a fifth while four are
/// still resolving.
pub const PER_ACTOR_LOOKUPS: usize = 4;
/// Addresses tried per request.
const MAX_ADDRESSES: usize = 4;
/// Bytes of a response's head (status line and headers) on the wire; past
/// it the request fails with `HTTP-response-header-section-size`. A guest
/// may hold a response's headers as long as it keeps the response, so
/// this bounds each like a `fields` it builds (`MAX_GUEST_FIELDS_BYTES`),
/// instead of the HTTP parser's default of about 400 KiB. The client has
/// one limit for the head and the trailers, so this also raises the
/// trailers' from its 16 KiB default to 64 KiB (past it, reading the
/// body fails).
pub const MAX_RESPONSE_HEAD_BYTES: usize = crate::guest_tables::MAX_GUEST_FIELDS_BYTES;
/// Largest write a guest may make to an outgoing body (a request's or a
/// response's), and so the size of one queued chunk (`wasi:http`'s default
/// is 1 MiB). The SDKs write 4 KiB at a time.
const OUTGOING_BODY_CHUNK_BYTES: usize = 32 * 1024;
/// Chunks an outgoing body queues past the one being sent (the default).
const OUTGOING_BODY_BUFFER_CHUNKS: usize = 1;
/// What a body the guest wrote holds in the host until it is sent: its
/// queue of chunks (one slot more than the buffered ones). A guest can
/// keep a request or response it never sends, with its body's queue
/// full, so with [`crate::MAX_GUEST_RESOURCES`] this bounds what unsent
/// bodies hold: 4,096 × 64 KiB, 256 MiB.
pub const MAX_UNSENT_BODY_BYTES: usize =
    OUTGOING_BODY_CHUNK_BYTES * (OUTGOING_BODY_BUFFER_CHUNKS + 1);

/// Ports no outbound request may use unless the operator allows them: the
/// Fetch standard's "bad ports" (fetch.spec.whatwg.org, "port blocking"),
/// which browsers and Cloudflare Workers refuse too. They belong to
/// protocols other than HTTP (mail, FTP, SSH, IRC, name and file
/// services); a crafted HTTP request can drive some of those servers, as
/// in sending mail through an SMTP relay.
pub const BAD_PORTS: &[u16] = &[
    0, 1, 7, 9, 11, 13, 15, 17, 19, 20, 21, 22, 23, 25, 37, 42, 43, 53, 69, 77, 79, 87, 95, 101,
    102, 103, 104, 109, 110, 111, 113, 115, 117, 119, 123, 135, 137, 139, 143, 161, 179, 389, 427,
    465, 512, 513, 514, 515, 526, 530, 531, 532, 540, 548, 554, 556, 563, 587, 601, 636, 989, 990,
    993, 995, 1719, 1720, 1723, 2049, 3659, 4045, 4190, 5060, 5061, 6000, 6566, 6665, 6666, 6667,
    6668, 6669, 6679, 6697, 10080,
];

/// An IP range, `address/prefix`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IpRange {
    addr: IpAddr,
    prefix: u8,
}

impl IpRange {
    /// Whether `ip` is in the range (an IPv4 address carried in IPv6 is
    /// judged as that IPv4 address): the connectors' allowlist uses it too.
    pub(crate) fn contains_ip(&self, ip: IpAddr) -> bool {
        self.contains(ip)
    }

    /// Whether no bit of the address is set past the prefix
    /// (`10.0.0.0/24`, not `10.0.0.5/24`): the one spelling of a range.
    pub(crate) fn is_network(&self) -> bool {
        match self.addr {
            IpAddr::V4(net) => {
                let bits = u32::from(self.prefix.min(32));
                let host = if bits >= 32 { 0 } else { u32::MAX >> bits };
                u32::from(net) & host == 0
            }
            IpAddr::V6(net) => {
                let bits = u32::from(self.prefix.min(128));
                let host = if bits >= 128 { 0 } else { u128::MAX >> bits };
                u128::from(net) & host == 0
            }
        }
    }

    fn contains(&self, ip: IpAddr) -> bool {
        match (self.addr, normalize(ip)) {
            (IpAddr::V4(net), IpAddr::V4(ip)) => {
                let bits = u32::from(self.prefix.min(32));
                let mask = if bits == 0 {
                    0
                } else {
                    u32::MAX << (32 - bits)
                };
                u32::from(net) & mask == u32::from(ip) & mask
            }
            (IpAddr::V6(net), IpAddr::V6(ip)) => {
                let bits = u32::from(self.prefix.min(128));
                let mask = if bits == 0 {
                    0
                } else {
                    u128::MAX << (128 - bits)
                };
                u128::from(net) & mask == u128::from(ip) & mask
            }
            _ => false,
        }
    }
}

impl std::str::FromStr for IpRange {
    type Err = String;

    /// `10.0.0.0/8`, `fd00::/8`, or a single address (`127.0.0.1`).
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (addr, prefix) = match s.split_once('/') {
            Some((a, p)) => (a, Some(p)),
            None => (s, None),
        };
        let addr: IpAddr = addr
            .parse()
            .map_err(|_| format!("{s}: not an IP address or range"))?;
        let max = if addr.is_ipv4() { 32 } else { 128 };
        let prefix = match prefix {
            Some(p) => p
                .parse::<u8>()
                .ok()
                .filter(|p| *p <= max)
                .ok_or_else(|| format!("{s}: bad prefix length"))?,
            None => max,
        };
        Ok(Self { addr, prefix })
    }
}

impl std::fmt::Display for IpRange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.addr, self.prefix)
    }
}

/// Own addresses whose refusal one app logs, at most: a machine may have a
/// whole range routed to it, which a guest could walk to fill the log.
const MAX_OWN_LOGGED: usize = 64;

pub(crate) const TRIAL_DENIED: &str = "outbound calls are disabled in a trial";

/// Which addresses guests' outbound HTTP may connect to: every public
/// address but the node's own, plus the `allow` ranges. Everything else
/// (loopback, private, link-local, shared, documentation, multicast,
/// reserved; IPv6 included, and IPv4 addresses embedded in IPv6) is
/// refused.
#[derive(Debug, Clone)]
pub struct EgressPolicy {
    pub(crate) trial: bool,
    /// Ranges guests may reach anyway: non-public ones (a private API, a
    /// local test server) or an address of the node's own.
    pub allow: Vec<IpRange>,
    /// The app whose guests this policy is for, named in its log lines.
    app_name: Arc<str>,
    /// Addresses the node was told are its own, besides those the machine
    /// has ([`EgressPolicy::on_node`]).
    told: Vec<IpAddr>,
    /// The refusals logged, once each.
    logged: Arc<Mutex<Logged>>,
    /// Ports in [`BAD_PORTS`] guests may reach anyway (a mail relay).
    allow_ports: Vec<u16>,
    /// Node-wide budgets, shared by every actor using this policy (and
    /// by other policies given the same [`NodeLimits`]).
    limits: NodeLimits,
    /// This app's share of the node's budgets, taken before the node's:
    /// with several apps sharing [`NodeLimits`], one app cannot hold all
    /// of them. Clones of the policy (the app's classes and its front)
    /// share it.
    app: AppShare,
    /// Certificate authorities trusted besides the public ones (a private
    /// CA for an internal API).
    extra_roots: Vec<rustls::pki_types::CertificateDer<'static>>,
    /// The TLS client configuration, built once on first use: the root
    /// store alone is about 150 certificates.
    tls: Arc<std::sync::OnceLock<Result<Arc<rustls::ClientConfig>, String>>>,
}

impl Default for EgressPolicy {
    fn default() -> Self {
        Self::allowing(Vec::new())
    }
}

/// The node's outbound budgets: requests open at once and name lookups in
/// flight. Every policy built with [`EgressPolicy::allowing`] has its own;
/// a process serving several apps gives each app's policy the same one
/// ([`EgressPolicy::sharing`]), so the node's limit holds for the process
/// and not once per app. Clones share the budgets.
#[derive(Debug, Clone)]
pub struct NodeLimits {
    requests: Arc<tokio::sync::Semaphore>,
    lookups: Arc<tokio::sync::Semaphore>,
    /// How much of each budget one app may hold: all of it while one app
    /// draws on them, half once several do ([`NodeLimits::shared_by`]).
    app_requests: usize,
    app_lookups: usize,
}

impl Default for NodeLimits {
    fn default() -> Self {
        Self {
            requests: Arc::new(tokio::sync::Semaphore::new(PER_NODE_REQUESTS)),
            lookups: Arc::new(tokio::sync::Semaphore::new(PER_NODE_LOOKUPS)),
            app_requests: PER_NODE_REQUESTS,
            app_lookups: PER_NODE_LOOKUPS,
        }
    }
}

impl NodeLimits {
    /// Budgets for a process serving `apps` apps: with more than one, each
    /// app may hold at most half of the node's requests and lookups, so
    /// one app cannot refuse outbound HTTP to every other.
    #[must_use]
    pub fn shared_by(apps: usize) -> Self {
        let mut limits = Self::default();
        if apps > 1 {
            limits.app_requests = PER_NODE_REQUESTS / 2;
            limits.app_lookups = PER_NODE_LOOKUPS / 2;
        }
        limits
    }

    /// A fresh app share of these budgets.
    fn app_share(&self) -> AppShare {
        AppShare {
            requests: Arc::new(tokio::sync::Semaphore::new(self.app_requests)),
            lookups: Arc::new(tokio::sync::Semaphore::new(self.app_lookups)),
        }
    }
}

/// One app's share of the node's outbound budgets.
#[derive(Debug, Clone)]
struct AppShare {
    requests: Arc<tokio::sync::Semaphore>,
    lookups: Arc<tokio::sync::Semaphore>,
}

impl EgressPolicy {
    /// Public addresses but this machine's, plus `allow`.
    pub fn allowing(allow: Vec<IpRange>) -> Self {
        let limits = NodeLimits::default();
        Self {
            allow,
            trial: false,
            app_name: "default".into(),
            told: Vec::new(),
            logged: Arc::default(),
            allow_ports: Vec::new(),
            app: limits.app_share(),
            limits,
            extra_roots: Vec::new(),
            tls: Arc::default(),
        }
    }

    /// For the guests of `app` (`tenant/app`, for the log), on a node told
    /// that `told` are its addresses (those it listens on or advertises):
    /// refused like the ones the machine has, which are always asked of the
    /// kernel. They matter where no interface shows them (behind NAT).
    #[must_use]
    pub fn on_node(mut self, app: &str, told: &[IpAddr]) -> Self {
        self.app_name = app.into();
        self.told = told.iter().copied().map(normalize).collect();
        self.logged = Arc::default();
        self
    }

    /// Takes its node budgets from `limits` instead of its own: every app
    /// a process serves draws on the same requests and lookups, each app
    /// (each policy given them) within its own share of them.
    #[must_use]
    pub fn sharing(mut self, limits: &NodeLimits) -> Self {
        self.limits = limits.clone();
        self.app = limits.app_share();
        self
    }

    /// Also trusts these certificate authorities for HTTPS (DER), besides
    /// the public ones: for an internal API behind a private CA.
    #[must_use]
    pub fn trusting(mut self, roots: Vec<rustls::pki_types::CertificateDer<'static>>) -> Self {
        self.extra_roots.extend(roots);
        self.tls = Arc::default();
        self
    }

    /// The TLS client configuration: public roots plus `extra_roots`.
    fn tls_config(&self) -> Result<Arc<rustls::ClientConfig>, Error> {
        self.tls
            .get_or_init(|| {
                let mut roots = rustls::RootCertStore {
                    roots: webpki_roots::TLS_SERVER_ROOTS.into(),
                };
                for cert in &self.extra_roots {
                    roots.add(cert.clone()).map_err(|e| e.to_string())?;
                }
                let config = rustls::ClientConfig::builder_with_provider(Arc::new(
                    rustls::crypto::ring::default_provider(),
                ))
                .with_safe_default_protocol_versions()
                .map_err(|e| e.to_string())?
                .with_root_certificates(roots)
                .with_no_client_auth();
                Ok(Arc::new(config))
            })
            .clone()
            .map_err(|e| Error::Tls(std::io::Error::other(e)))
    }

    /// Also allows these ports, which [`BAD_PORTS`] would refuse.
    #[must_use]
    pub fn allowing_ports(mut self, ports: Vec<u16>) -> Self {
        self.allow_ports.extend(ports);
        self
    }

    /// Whether a request to `port` is allowed: any port but the
    /// [`BAD_PORTS`], unless the operator allowed it.
    pub fn permits_port(&self, port: u16) -> bool {
        !BAD_PORTS.contains(&port) || self.allow_ports.contains(&port)
    }

    /// Whether a connection to `ip` is allowed.
    pub fn permits(&self, ip: IpAddr) -> bool {
        self.refusal(normalize(ip)).is_none()
    }

    /// Why a connection to `ip` (normalized) is refused, if it is.
    fn refusal(&self, ip: IpAddr) -> Option<Refusal> {
        if self.allow.iter().any(|r| r.contains(ip)) {
            return None;
        }
        if !is_public(ip) {
            return Some(Refusal::NotPublic);
        }
        if self.told.contains(&ip) {
            return Some(Refusal::Own);
        }
        match crate::own_addresses::is_local(ip) {
            Ok(true) => Some(Refusal::Own),
            Ok(false) => None,
            Err(e) => Some(Refusal::Unknown(e)),
        }
    }

    /// [`EgressPolicy::permits`] for a request to `host`, which logs, once
    /// per app and address, a refusal only for being the node's own.
    fn admits(&self, ip: IpAddr, host: &str) -> bool {
        let ip = normalize(ip);
        let Some(refusal) = self.refusal(ip) else {
            return true;
        };
        let mut logged = self.logged.lock().unwrap_or_else(PoisonError::into_inner);
        // The guest's text: a DNS name's length at most, and escaped.
        let host: String = host.chars().take(253).collect();
        match refusal {
            Refusal::NotPublic => {}
            Refusal::Own => {
                if logged.own.len() < MAX_OWN_LOGGED && logged.own.insert(ip) {
                    tracing::warn!(
                        app = &*self.app_name,
                        address = %ip,
                        "outbound HTTP to {host:?} refused: {ip} is this node's own address; \
                         to let this app's guests reach every service on it, start the node \
                         with --allow-outbound {ip} (in a node file, the app's \
                         allow-outbound = [\"{ip}\"])"
                    );
                }
            }
            Refusal::Unknown(error) => {
                if logged.unknown.insert(error.raw_os_error()) {
                    tracing::warn!(
                        app = &*self.app_name,
                        address = %ip,
                        %error,
                        "outbound HTTP to {host:?} refused: cannot tell whether {ip} is this \
                         node's own address (logged once per app and error)"
                    );
                }
            }
        }
        false
    }
}

/// Why [`EgressPolicy`] refuses an address.
enum Refusal {
    /// Loopback, private or special.
    NotPublic,
    /// The node's own.
    Own,
    /// The kernel did not say whether it is the node's own.
    Unknown(std::io::Error),
}

/// The refusals an app's policy has logged.
#[derive(Debug, Default)]
struct Logged {
    own: HashSet<IpAddr>,
    /// By the system's error number, so one a guest can cause does not hide
    /// another.
    unknown: HashSet<Option<i32>>,
}

/// Reads certificate authorities (PEM, one or more `CERTIFICATE` blocks)
/// for [`EgressPolicy::trusting`].
///
/// # Errors
/// The file cannot be read, or holds no certificate.
pub fn read_ca_file(
    path: &std::path::Path,
) -> Result<Vec<rustls::pki_types::CertificateDer<'static>>, String> {
    use rustls::pki_types::pem::PemObject as _;
    let shown = path.display();
    let certs = rustls::pki_types::CertificateDer::pem_file_iter(path)
        .map_err(|e| format!("{shown}: {e}"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("{shown}: {e}"))?;
    if certs.is_empty() {
        return Err(format!("{shown}: no PEM CERTIFICATE in it"));
    }
    Ok(certs)
}

/// An IPv4 address carried in an IPv6 one (mapped, `::ffff:a.b.c.d`, or
/// NAT64, `64:ff9b::a.b.c.d`) is judged as that IPv4 address.
fn normalize(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return IpAddr::V4(v4);
            }
            let s = v6.segments();
            if s[..6] == [0x64, 0xff9b, 0, 0, 0, 0] {
                let [a, b] = s[6].to_be_bytes();
                let [c, d] = s[7].to_be_bytes();
                return IpAddr::V4(Ipv4Addr::new(a, b, c, d));
            }
            IpAddr::V6(v6)
        }
        v4 => v4,
    }
}

/// Whether `ip` is a globally routable unicast address (IANA special-purpose
/// registries, RFC 6890 and successors).
pub fn is_public(ip: IpAddr) -> bool {
    match normalize(ip) {
        IpAddr::V4(ip) => is_public_v4(ip),
        IpAddr::V6(ip) => is_public_v6(ip),
    }
}

fn is_public_v4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    !(a == 0                                        // "this network"
        || a == 10                                  // private
        || a == 127                                 // loopback
        || (a == 100 && (64..=127).contains(&b))    // shared (carrier-grade NAT)
        || (a == 169 && b == 254)                   // link-local, cloud metadata
        || (a == 172 && (16..=31).contains(&b))     // private
        || (a == 192 && b == 0 && c == 0)           // IETF protocol assignments
        || (a == 192 && b == 0 && c == 2)           // documentation
        || (a == 192 && b == 88 && c == 99)         // 6to4 relay anycast
        || (a == 192 && b == 168)                   // private
        || (a == 198 && (b == 18 || b == 19))       // benchmarking
        || (a == 198 && b == 51 && c == 100)        // documentation
        || (a == 203 && b == 0 && c == 113)         // documentation
        || a >= 224) // multicast, reserved, broadcast
}

/// An allow-list: only global unicast (`2000::/3`), minus the special
/// ranges inside it. Everything else (loopback, unique-local, link-local,
/// multicast, IPv4-embedding forms such as SIIT `::ffff:0:0/96` or local
/// NAT64 `64:ff9b:1::/48`, and space not yet allocated) is refused.
fn is_public_v6(ip: Ipv6Addr) -> bool {
    let s = ip.segments();
    (s[0] & 0xe000) == 0x2000                       // global unicast
        && !(s[0] == 0x2001 && s[1] < 0x0200        // IETF protocol assignments (Teredo, ...)
            || (s[0] == 0x2001 && s[1] == 0x0db8)   // documentation
            || s[0] == 0x2002                       // 6to4 (embeds any IPv4)
            || (s[0] & 0xfff0) == 0x3ff0) // documentation (3fff::/20)
}

/// The WASI context every guest gets: no arguments, environment, stdio or
/// preopened directories (so `wasi:filesystem` reaches nothing), and every
/// `wasi:sockets` use off with all addresses refused. Toolchains import
/// these interfaces whether or not the code uses them (the WASI 0.1
/// adapter, ComponentizeJS, componentize-py), so they are linked, and inert.
/// Outbound HTTP is the only way out, under the egress policy.
/// Their stdout and stderr are discarded here; [`crate::GuestLog`] logs
/// them.
pub(crate) fn guest_wasi() -> wasmtime_wasi::WasiCtx {
    guest_wasi_builder().build()
}

/// [`guest_wasi`] before it is built.
pub(crate) fn guest_wasi_builder() -> wasmtime_wasi::WasiCtxBuilder {
    let mut builder = wasmtime_wasi::WasiCtx::builder();
    builder
        .allow_tcp(false)
        .allow_udp(false)
        .allow_ip_name_lookup(false)
        .socket_addr_check(|_, _| Box::pin(async { false }));
    builder
}

/// `wasi:http` hooks that send guests' outbound requests under a policy.
/// One per store (actor instance): it carries that store's request and
/// lookup budgets.
///
/// A request lasts no longer than the event that sent it: at the event's
/// end ([`EgressHooks::end_event`]) every request it left open is cut,
/// whether still connecting or with its response or body still held by
/// the guest, and gives its permits back, and a body the guest kept reads
/// nothing more (past a frame its stream had fetched). A store stays resident between events, so a response
/// the guest kept in a global would otherwise hold its budgets for as
/// long as the actor stays resident.
#[derive(Debug, Clone)]
pub struct EgressHooks {
    usage: Option<Arc<crate::metrics::usage::Usage>>,
    readers: Arc<Mutex<http_stream::Readers>>,
    pub(crate) replica_stop: Option<tokio::sync::watch::Receiver<Option<crate::replica::Stop>>>,
    policy: Arc<EgressPolicy>,
    requests: Arc<tokio::sync::Semaphore>,
    lookups: Arc<tokio::sync::Semaphore>,
    /// Bumped at each event's end; a request ends once it moves past the
    /// value it was sent under.
    events: Arc<tokio::sync::watch::Sender<u64>>,
    /// The request permits of the requests still open, which the event's
    /// end takes back itself.
    open: Arc<Mutex<OpenRequests>>,
}

/// A request's store, app and node permits.
type RequestPermits = (
    tokio::sync::OwnedSemaphorePermit,
    tokio::sync::OwnedSemaphorePermit,
    tokio::sync::OwnedSemaphorePermit,
);

/// The permits of a store's open requests, by request. Ids are never
/// reused, so a request of an ended event cannot give back a permit of
/// the next one.
#[derive(Debug, Default)]
struct OpenRequests {
    next: u64,
    held: HashMap<u64, RequestPermits>,
}

fn open_requests(open: &Mutex<OpenRequests>) -> MutexGuard<'_, OpenRequests> {
    open.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A request's claim on its permits: gives them back when dropped (the
/// request done or given up), unless its event's end already took them.
struct OpenRequest {
    open: Arc<Mutex<OpenRequests>>,
    id: u64,
}

impl Drop for OpenRequest {
    fn drop(&mut self) {
        let mut open = open_requests(&self.open);
        let permits = open.held.remove(&self.id);
        #[cfg(test)]
        tests::RELEASING.with(|pause| {
            if let Some(pause) = &*pause.borrow() {
                pause();
            }
        });
        // Given back before the lock is: `end_event`, which takes it,
        // must not return while a permit it no longer finds is still held
        // by a worker finishing on another thread.
        drop(permits);
        drop(open);
    }
}

/// The event a request was sent in, to tell when it has ended.
#[derive(Debug)]
struct SentIn {
    usage: Option<Arc<crate::metrics::usage::Usage>>,
    events: tokio::sync::watch::Receiver<u64>,
    event: u64,
}

impl SentIn {
    fn ended(&self) -> bool {
        *self.events.borrow() != self.event
    }
}

/// What a request or a body of an event that has ended gives.
fn ended_error() -> Error {
    Error::InternalError(Some("the event that sent this request ended".into()))
}

impl Default for EgressHooks {
    fn default() -> Self {
        Self::new(Arc::new(EgressPolicy::default()))
    }
}

impl EgressHooks {
    pub(crate) fn with_usage(mut self, usage: &Arc<crate::metrics::usage::Usage>) -> Self {
        self.usage = Some(Arc::clone(usage));
        self
    }

    /// Hooks enforcing `policy`, with a fresh per-store budget.
    pub fn new(policy: Arc<EgressPolicy>) -> Self {
        Self {
            policy,
            usage: None,
            readers: Arc::default(),
            replica_stop: None,
            requests: Arc::new(tokio::sync::Semaphore::new(PER_ACTOR_REQUESTS)),
            lookups: Arc::new(tokio::sync::Semaphore::new(PER_ACTOR_LOOKUPS)),
            events: Arc::new(tokio::sync::watch::channel(0).0),
            open: Arc::default(),
        }
    }

    /// Ends the event: every outbound request it sent and left open is cut:
    /// its permits come back now and its connection closes. A body the
    /// guest still holds reads nothing more, even what had arrived, past
    /// the one frame its stream may have fetched in the event.
    pub fn end_event(&self) {
        // Taken back here rather than when each request's future or
        // worker is next polled: those run on `wasi:http`'s tasks, and the
        // next event, queued right behind this one, could otherwise be
        // refused for permits that only look held. The connections close
        // as soon as their workers run, woken by the same end, so a
        // socket can briefly outlive its permit.
        self.readers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        let held = std::mem::take(&mut open_requests(&self.open).held);
        self.events.send_modify(|n| *n = n.wrapping_add(1));
        drop(held);
    }

    /// The event current now.
    fn sent_in(&self) -> SentIn {
        let mut events = self.events.subscribe();
        let event = *events.borrow_and_update();
        SentIn {
            events,
            event,
            usage: self.usage.clone(),
        }
    }

    /// Resolves once the event current now has ended (or the hooks are
    /// gone).
    fn event_end(&self) -> impl Future<Output = ()> + Send + 'static {
        let SentIn {
            mut events, event, ..
        } = self.sent_in();
        async move {
            let _ = events.wait_for(|n| *n != event).await;
        }
    }

    fn reserve(&self) -> Result<OpenRequest, tokio::sync::TryAcquireError> {
        Arc::clone(&self.requests)
            .try_acquire_owned()
            .and_then(|mine| {
                let app = Arc::clone(&self.policy.app.requests).try_acquire_owned()?;
                let node = Arc::clone(&self.policy.limits.requests).try_acquire_owned()?;
                Ok((mine, app, node))
            })
            .map(|permits| self.open(permits))
    }

    /// Records `permits` as held by a request open in this event.
    fn open(&self, permits: RequestPermits) -> OpenRequest {
        let mut open = open_requests(&self.open);
        let id = open.next;
        open.next += 1;
        open.held.insert(id, permits);
        OpenRequest {
            open: Arc::clone(&self.open),
            id,
        }
    }
}

/// Runs `fut` until the event that started it ends; then it is dropped,
/// with what it holds (its permits, its connection), and gives `cut`.
async fn within_event<T>(
    fut: impl Future<Output = Result<T, Error>>,
    event_end: impl Future<Output = ()>,
    cut: impl FnOnce() -> Result<T, Error>,
) -> Result<T, Error> {
    tokio::select! {
        biased;
        () = event_end => {
            tracing::debug!("outbound request cut: the event that sent it ended");
            cut()
        }
        out = fut => out,
    }
}

/// What a request still waiting for its head gives when its event ends.
fn event_ended<T>() -> Result<T, Error> {
    Err(ended_error())
}

type SendResult = wasmtime_wasi_http::Result<(
    ::http::Response<WasiBody>,
    Box<dyn Future<Output = Result<(), Error>> + Send>,
)>;

impl WasiHttpHooks for EgressHooks {
    fn p2_outgoing_body_chunk_size(&mut self) -> usize {
        OUTGOING_BODY_CHUNK_BYTES
    }

    fn p2_outgoing_body_buffer_chunks(&mut self) -> usize {
        OUTGOING_BODY_BUFFER_CHUNKS
    }

    fn send_request(
        &mut self,
        request: ::http::Request<WasiBody>,
        options: Option<RequestOptions>,
        fut: Box<dyn Future<Output = Result<(), Error>> + Send>,
    ) -> Box<dyn Future<Output = SendResult> + Send> {
        drop(fut);
        if crate::replica::stopped(self.replica_stop.as_ref()) {
            tracing::debug!("outbound request refused: replication stopped");
            return Box::new(async { Err(Error::DestinationUnavailable) });
        }
        let policy = Arc::clone(&self.policy);
        // The store's, the app's and the node's budgets are taken now, in
        // that order, or the request fails at once; they are held until the
        // connection is done (the response body read or dropped, or the
        // event over), not just until the response head arrives.
        let open = self.reserve();
        let lookups = Arc::clone(&self.lookups);
        let sent_in = self.sent_in();
        // Both the wait for the head and the connection's worker end with
        // the event: the guest may keep the future or the response past it.
        let (sending_ends, io_ends) = (self.event_end(), self.event_end());
        Box::new(within_event(
            async move {
                let Ok(open) = open else {
                    tracing::debug!("outbound request refused: too many in flight");
                    return Err(Error::ConnectionLimitReached);
                };
                let (response, io) = send(&policy, &lookups, request, options, sent_in).await?;
                let io = within_event(
                    async move {
                        let _open = open;
                        io.await
                    },
                    io_ends,
                    // The connection is dropped either way; `wasi:http`
                    // logs a worker's error as a warning, and a cut is
                    // expected, not a fault. A kept body fails when read
                    // ([`ResponseBody`]).
                    || Ok(()),
                );
                Ok((
                    response.map(BodyExt::boxed_unsync),
                    Box::new(io) as Box<dyn Future<Output = Result<(), Error>> + Send>,
                ))
            },
            sending_ends,
            event_ended,
        ))
    }
}

trait Stream: AsyncRead + AsyncWrite + Send + Sync + Unpin + 'static {}
impl<T: AsyncRead + AsyncWrite + Send + Sync + Unpin + 'static> Stream for T {}

fn dns_error() -> Error {
    Error::DnsError {
        rcode: None,
        info_code: None,
    }
}

/// Resolves `host` (bounded by the store's, the app's and the node's
/// lookup budgets), keeps the addresses the policy allows, and connects to
/// the first that answers, all within `timeout`.
async fn connect(
    policy: &EgressPolicy,
    store_lookups: &Arc<tokio::sync::Semaphore>,
    host: &str,
    port: u16,
    timeout: Duration,
) -> Result<TcpStream, Error> {
    let deadline = tokio::time::Instant::now() + timeout;
    let bare = host
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_owned();
    if let Ok(ip) = bare.parse::<IpAddr>() {
        // A literal address reveals nothing: say plainly why it fails.
        if !policy.admits(ip, host) {
            tracing::debug!(host, "outbound request refused: address not allowed");
            return Err(Error::DestinationIpProhibited);
        }
        return tokio::time::timeout_at(deadline, TcpStream::connect(SocketAddr::new(ip, port)))
            .await
            .map_err(|_| Error::ConnectionTimeout)?
            .map_err(Error::Connect);
    }
    let addrs = lookup(policy, store_lookups, deadline, move || {
        std::net::ToSocketAddrs::to_socket_addrs(&(bare.as_str(), port))
            .map(Iterator::collect::<Vec<_>>)
    })
    .await?;
    let allowed: Vec<SocketAddr> = addrs
        .iter()
        .copied()
        .filter(|a| policy.admits(a.ip(), host))
        .take(MAX_ADDRESSES)
        .collect();
    if allowed.is_empty() {
        // The same error as a name that does not resolve, so a guest
        // cannot use refusals to map internal names.
        tracing::debug!(host, addresses = ?addrs, "outbound request refused: no allowed address");
        return Err(dns_error());
    }
    connect_first(&allowed, deadline, TcpStream::connect).await
}

/// Runs `resolve` on a blocking thread under the store's, the app's and
/// the node's lookup budgets, waiting for it until `deadline`.
async fn lookup(
    policy: &EgressPolicy,
    store_lookups: &Arc<tokio::sync::Semaphore>,
    deadline: tokio::time::Instant,
    resolve: impl FnOnce() -> std::io::Result<Vec<SocketAddr>> + Send + 'static,
) -> Result<Vec<SocketAddr>, Error> {
    // The lookup holds its permits until its blocking thread finishes, even
    // if this request gives up waiting for it. The store's and the app's
    // are taken before queueing for the node's, so a store or an app with
    // lookups stuck on a slow name server waits behind its own, not ahead
    // of everyone else's.
    let permits = tokio::time::timeout_at(deadline, async {
        let store = Arc::clone(store_lookups).acquire_owned().await?;
        let app = Arc::clone(&policy.app.lookups).acquire_owned().await?;
        let node = Arc::clone(&policy.limits.lookups).acquire_owned().await?;
        Ok::<_, tokio::sync::AcquireError>((store, app, node))
    })
    .await
    .map_err(|_| Error::ConnectionTimeout)?
    .map_err(|_| dns_error())?;
    let lookup = tokio::task::spawn_blocking(move || {
        let _permits = permits;
        resolve()
    });
    tokio::time::timeout_at(deadline, lookup)
        .await
        .map_err(|_| Error::ConnectionTimeout)?
        .map_err(|_| dns_error())?
        .map_err(|_| dns_error())
}

/// Connects to the first of `addrs` that answers before `deadline`. Each
/// address gets an equal share of the time left (the last one all of it),
/// so one that never answers cannot spend the whole deadline.
async fn connect_first<S, F>(
    addrs: &[SocketAddr],
    deadline: tokio::time::Instant,
    mut connect: impl FnMut(SocketAddr) -> F,
) -> Result<S, Error>
where
    F: Future<Output = std::io::Result<S>>,
{
    let mut last = Error::ConnectionRefused;
    for (i, &addr) in addrs.iter().enumerate() {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(Error::ConnectionTimeout);
        }
        let left = u32::try_from(addrs.len() - i).unwrap_or(u32::MAX);
        let until = now + (deadline - now) / left;
        match tokio::time::timeout_at(until, connect(addr)).await {
            Ok(Ok(stream)) => return Ok(stream),
            Ok(Err(e)) => last = Error::Connect(e),
            Err(_) => last = Error::ConnectionTimeout,
        }
    }
    Err(last)
}

// A fresh HTTP/1 connection per request. No pool, redirect or retry.
// Observe the socket below TLS. A TLS write can fail after writing part
// of a record. Only a positive socket write can put bytes on the wire.
struct Observed<T> {
    socket: T,
    wrote: Arc<AtomicBool>,
}

impl<T: AsyncRead + Unpin> AsyncRead for Observed<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.socket).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Observed<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let n = ready!(Pin::new(&mut self.socket).poll_write(cx, buf))?;
        if n > 0 {
            self.wrote.store(true, Ordering::Relaxed);
        }
        Poll::Ready(Ok(n))
    }

    fn is_write_vectored(&self) -> bool {
        self.socket.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        let n = ready!(Pin::new(&mut self.socket).poll_write_vectored(cx, bufs))?;
        if n > 0 {
            self.wrote.store(true, Ordering::Relaxed);
        }
        Poll::Ready(Ok(n))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.socket).poll_shutdown(cx)
    }
}

// The first-byte timer includes sending the request. The same task
// drives both futures. Once it returns an error the socket is dropped.
fn before_head(error: Error, wrote: bool) -> Error {
    match error {
        Error::ConnectionReadTimeout if !wrote => Error::ConnectionTimeout,
        Error::Hyper(e) if e.is_timeout() => {
            if wrote {
                Error::HttpResponseTimeout
            } else {
                Error::ConnectionTimeout
            }
        }
        Error::Hyper(_) if !wrote => Error::DestinationUnavailable,
        // Keep Wasmtime's default for Hyper, even if a nested error
        // would otherwise be downcast to a pre-send code.
        Error::Hyper(_) => Error::HttpProtocolError,
        other => other,
    }
}

async fn send(
    policy: &EgressPolicy,
    lookups: &Arc<tokio::sync::Semaphore>,
    req: ::http::Request<WasiBody>,
    options: Option<RequestOptions>,
    sent_in: SentIn,
) -> Result<
    (
        ::http::Response<ResponseBody>,
        impl Future<Output = Result<(), Error>> + Send + 'static,
    ),
    Error,
> {
    // Shared by WASI HTTP and http-stream. No DNS, even with an allow rule.
    if policy.trial {
        return Err(Error::InternalError(Some(TRIAL_DENIED.into())));
    }
    let uri = req.uri();
    let authority = uri.authority().ok_or(Error::HttpRequestUriInvalid)?;
    let use_tls = uri.scheme() == Some(&Scheme::HTTPS);
    let host = authority.host().to_owned();
    let port = authority
        .port_u16()
        .unwrap_or(if use_tls { 443 } else { 80 });
    // Guests choose their timeouts, up to a cap.
    let pick = |t: Option<Duration>| t.unwrap_or(DEFAULT_TIMEOUT).min(MAX_TIMEOUT);
    let connect_timeout = pick(options.and_then(|o| o.connect_timeout));
    let first_byte_timeout = pick(options.and_then(|o| o.first_byte_timeout));
    let between_bytes_timeout =
        pick(options.and_then(|o| o.between_bytes_timeout)).max(Duration::from_nanos(1));

    if !policy.permits_port(port) {
        tracing::debug!(host, port, "outbound request refused: port blocked");
        return Err(Error::HttpRequestDenied);
    }
    let tcp = connect(policy, lookups, &host, port, connect_timeout).await?;
    let wrote = Arc::new(AtomicBool::new(false));
    let tcp = Observed {
        socket: tcp,
        wrote: Arc::clone(&wrote),
    };
    let stream: Box<dyn Stream> = if use_tls {
        let connector = tokio_rustls::TlsConnector::from(policy.tls_config()?);
        let bare = host.trim_start_matches('[').trim_end_matches(']');
        let name = match bare.parse::<IpAddr>() {
            Ok(ip) => rustls::pki_types::ServerName::from(ip),
            Err(_) => rustls::pki_types::ServerName::try_from(bare.to_owned())?,
        };
        let tls = tokio::time::timeout(connect_timeout, connector.connect(name, tcp))
            .await
            .map_err(|_| Error::ConnectionTimeout)?
            .map_err(Error::Tls)?;
        Box::new(tls)
    } else {
        Box::new(tcp)
    };
    // Discard handshake traffic. Any further TLS traffic counts
    // conservatively, even if it was only a control record.
    wrote.store(false, Ordering::Relaxed);
    exchange(
        stream,
        wrote,
        req,
        sent_in,
        connect_timeout,
        first_byte_timeout,
        between_bytes_timeout,
    )
    .await
}

async fn exchange(
    stream: Box<dyn Stream>,
    wrote: Arc<AtomicBool>,
    mut req: ::http::Request<WasiBody>,
    sent_in: SentIn,
    connect_timeout: Duration,
    first_byte_timeout: Duration,
    between_bytes_timeout: Duration,
) -> Result<
    (
        ::http::Response<ResponseBody>,
        impl Future<Output = Result<(), Error>> + Send + 'static,
    ),
    Error,
> {
    let (mut sender, conn) = tokio::time::timeout(
        connect_timeout,
        hyper::client::conn::http1::Builder::new()
            .max_header_size(MAX_RESPONSE_HEAD_BYTES)
            .handshake(TokioIo::new(stream)),
    )
    .await
    .map_err(|_| Error::ConnectionTimeout)?
    .map_err(|_| Error::DestinationUnavailable)?;

    // Origin form on the wire: the scheme and authority only go to proxies.
    *req.uri_mut() = ::http::Uri::builder()
        .path_and_query(req.uri().path_and_query().map_or("/", |p| p.as_str()))
        .build()
        .map_err(|_| Error::HttpRequestUriInvalid)?;

    let sent = sent_in.usage.as_ref().map(|u| Arc::clone(&u.service.sent));
    let req = req.map(|body| crate::metrics::usage::CountBody::new(body, sent));
    let send = async move {
        let mut res = tokio::time::timeout(first_byte_timeout, sender.send_request(req))
            .await
            .map_err(|_| Error::ConnectionReadTimeout)?
            .map_err(head_error)?;
        // The host's range never reaches a guest from outside, as from
        // `actors.call` answers: an upstream cannot speak for the host
        // (a front passing its answer on to an upgrade would otherwise
        // let it hand the socket off, ADR 0027). Trailers too, below.
        crate::front::strip_wasmkeep_headers(res.headers_mut());
        let mut timeout = tokio::time::interval(between_bytes_timeout);
        timeout.reset();
        Ok::<_, Error>(res.map(|incoming| ResponseBody {
            incoming,
            timeout,
            sent_in,
        }))
    };
    let mut send = pin!(send);
    let mut conn = Some(conn);
    let mut ended = Ok(());
    // Wait for the response while driving the connection's I/O.
    let response = poll_fn(|cx| match send.as_mut().poll(cx) {
        Poll::Ready(result) => Poll::Ready(result),
        Poll::Pending => {
            let Some(fut) = conn.as_mut() else {
                return Poll::Pending;
            };
            let result = ready!(Pin::new(fut).poll(cx));
            conn = None;
            // A server may answer before it has the whole request, and hang
            // up: the response came first, in this same poll.
            let response = send.as_mut().poll(cx);
            match (result, response) {
                (Ok(()), response) => response,
                (Err(e), Poll::Ready(Ok(response))) => {
                    ended = Err(e);
                    Poll::Ready(Ok(response))
                }
                (Err(e), _) => Poll::Ready(Err(head_error(e))),
            }
        }
    })
    .await
    .map_err(|e| before_head(e, wrote.load(Ordering::Relaxed)))?;
    Ok((response, async move {
        let ended = match conn.take() {
            Some(conn) => conn.await,
            None => ended,
        };
        ended.map_err(|e| {
            if e.is_timeout() {
                Error::HttpResponseTimeout
            } else {
                Error::from(e)
            }
        })
    }))
}

/// `e`, while reading a response's head: a head past
/// [`MAX_RESPONSE_HEAD_BYTES`] is reported as such to the guest.
fn head_error(e: hyper::Error) -> Error {
    if e.is_parse_too_large() {
        Error::HttpResponseHeaderSectionSize(u32::try_from(MAX_RESPONSE_HEAD_BYTES).ok())
    } else {
        Error::from(e)
    }
}

/// A response body that fails when the server pauses longer than the
/// between-bytes timeout or once the event that sent its request has
/// ended, its trailers without the host's range.
struct ResponseBody {
    incoming: hyper::body::Incoming,
    timeout: tokio::time::Interval,
    sent_in: SentIn,
}

impl http_body::Body for ResponseBody {
    type Data = Bytes;
    type Error = Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Bytes>, Error>>> {
        // A body kept past its event reads nothing more, not even what had
        // arrived and waits in the connection's buffers: the response is
        // the event's, as its permits are. A frame already fetched in the
        // event (by a read or by a wait for the stream to be ready) is held
        // in `wasi:http`'s own input stream, which no hook reaches: the
        // guest can still read that one frame.
        if self.sent_in.ended() {
            return Poll::Ready(Some(Err(ended_error())));
        }
        match Pin::new(&mut self.incoming).poll_frame(cx) {
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(if e.is_timeout() {
                Error::HttpResponseTimeout
            } else {
                Error::from(e)
            }))),
            Poll::Ready(Some(Ok(frame))) => {
                self.timeout.reset();
                if let Some(data) = frame.data_ref()
                    && let Some(usage) = &self.sent_in.usage
                {
                    usage
                        .service
                        .received
                        .fetch_add(data.len() as u64, Ordering::Relaxed);
                }
                Poll::Ready(Some(Ok(crate::front::strip_wasmkeep_trailers(frame))))
            }
            Poll::Pending => {
                ready!(self.timeout.poll_tick(cx));
                Poll::Ready(Some(Err(Error::ConnectionReadTimeout)))
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.incoming.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.incoming.size_hint()
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code

    use super::*;

    // Run the real Hyper driver against a socket with room for zero,
    // one or all request bytes. No network or scheduling race.
    #[tokio::test]
    async fn a_first_byte_timeout_depends_on_socket_progress() {
        use tokio::io::AsyncWriteExt as _;
        for capacity in [0, 1, 4096] {
            let (mut socket, _peer) = tokio::io::duplex(capacity.max(1));
            if capacity == 0 {
                socket.write_all(b"x").await.unwrap();
            }
            let wrote = Arc::default();
            let stream = Box::new(Observed {
                socket,
                wrote: Arc::clone(&wrote),
            });
            let result = exchange(
                stream,
                wrote,
                request_to("http://example.test/"),
                EgressHooks::default().sent_in(),
                DEFAULT_TIMEOUT,
                Duration::from_millis(20),
                DEFAULT_TIMEOUT,
            )
            .await
            .err();
            if capacity == 0 {
                assert!(
                    matches!(result, Some(Error::ConnectionTimeout)),
                    "{result:?}"
                );
            } else {
                assert!(
                    matches!(result, Some(Error::ConnectionReadTimeout)),
                    "{result:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn a_broken_socket_before_and_after_writing() {
        use tokio::io::AsyncReadExt as _;
        for bytes in [0, 1, 4096] {
            let (socket, mut peer) = tokio::io::duplex(bytes.max(1));
            let wrote = Arc::default();
            let stream = Box::new(Observed {
                socket,
                wrote: Arc::clone(&wrote),
            });
            let request = exchange(
                stream,
                wrote,
                request_to("http://example.test/"),
                EgressHooks::default().sent_in(),
                DEFAULT_TIMEOUT,
                DEFAULT_TIMEOUT,
                DEFAULT_TIMEOUT,
            );
            let close = async move {
                if bytes > 0 {
                    let mut seen = Vec::new();
                    while seen.len() < bytes && !seen.ends_with(b"\r\n\r\n") {
                        seen.push(peer.read_u8().await.unwrap());
                    }
                }
                drop(peer);
            };
            let ((), result) = tokio::join!(biased; close, request);
            let err = result.err().unwrap();
            if bytes == 0 {
                assert!(matches!(err, Error::DestinationUnavailable), "{err:?}");
            } else {
                assert!(matches!(err, Error::HttpProtocolError), "{err:?}");
            }
        }
    }

    /// A server may answer as soon as a request begins and hang up. With the
    /// request's body not all sent, the answer and the end of the connection
    /// can come at once: the answer counts.
    #[tokio::test]
    async fn an_answer_counts_if_the_server_hangs_up_before_the_whole_body() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        for answer in [
            "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n",
            "HTTP/1.1 413 Too Large\r\nConnection: close\r\nContent-Length: 2\r\n\r\nno",
            // Cut short: the head counts, and its body says so.
            "HTTP/1.1 400 Bad\r\nConnection: close\r\nContent-Length: 9\r\n\r\nno",
        ] {
            let (socket, mut peer) = tokio::io::duplex(4096);
            let wrote = Arc::default();
            let stream = Box::new(Observed {
                socket,
                wrote: Arc::clone(&wrote),
            });
            // Its guest is still writing it.
            let body = http_body_util::StreamBody::new(futures_util::stream::pending::<
                Result<http_body::Frame<Bytes>, Error>,
            >())
            .boxed_unsync();
            let mut request = request_to("http://example.test/").map(|_| body);
            *request.method_mut() = ::http::Method::POST;
            let request = exchange(
                stream,
                wrote,
                request,
                EgressHooks::default().sent_in(),
                DEFAULT_TIMEOUT,
                DEFAULT_TIMEOUT,
                DEFAULT_TIMEOUT,
            );
            let serve = async move {
                peer.read_u8().await.unwrap();
                peer.write_all(answer.as_bytes()).await.unwrap();
                drop(peer);
            };
            let ((), result) = tokio::join!(biased; serve, request);
            let (response, rest) = result.unwrap();
            tokio::spawn(rest);
            assert_eq!(response.status().as_str(), &answer[9..12]);
            let status = response.status().as_u16();
            let body = response.into_body().collect().await;
            match status {
                204 => assert!(body.unwrap().to_bytes().is_empty()),
                413 => assert_eq!(&body.unwrap().to_bytes()[..], b"no"),
                _ => assert!(body.is_err(), "a part of a body passed for the whole"),
            }
        }
    }

    #[tokio::test]
    async fn resolver_failure_has_no_connection() {
        let policy = EgressPolicy::default();
        let budget = Arc::new(tokio::sync::Semaphore::new(1));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        let result = lookup(&policy, &budget, deadline, || {
            Err(std::io::ErrorKind::NotFound.into())
        })
        .await;
        assert!(matches!(result, Err(Error::DnsError { .. })));
    }

    #[tokio::test]
    async fn body_timeout_as_seen_by_wasi_io() {
        use wasmtime_wasi::p2::{InputStream as _, StreamError};
        let body = http_body_util::StreamBody::new(futures_util::stream::once(async {
            Err::<http_body::Frame<Bytes>, _>(Error::ConnectionReadTimeout)
        }))
        .boxed_unsync();
        let mut incoming = wasmtime_wasi_http::p2::body::HostIncomingBody::new(body);
        let mut stream = incoming.take_stream().unwrap();
        let Err(StreamError::LastOperationFailed(err)) = stream.read(1) else {
            panic!("expected stream error")
        };
        // Wasmtime 50 stores Error here, while http-error-code
        // downcasts to p2::ErrorCode. Verify its debug fallback.
        assert!(
            err.downcast_ref::<wasmtime_wasi_http::p2::bindings::http::types::ErrorCode>()
                .is_none()
        );
        assert_eq!(format!("{err:?}"), "connection read timeout");
    }

    thread_local! {
        /// Run on this thread by a request giving its permits back, between
        /// taking them from the open requests and giving them back.
        pub(super) static RELEASING: std::cell::RefCell<Option<Box<dyn Fn()>>> =
            const { std::cell::RefCell::new(None) };
    }

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    #[test]
    fn private_and_special_addresses_are_refused() {
        for s in [
            "0.0.0.0",
            "10.1.2.3",
            "127.0.0.1",
            "127.255.255.254",
            "100.64.0.1",
            "169.254.169.254",
            "172.16.0.1",
            "172.31.255.255",
            "192.0.0.8",
            "192.0.2.1",
            "192.168.1.1",
            "198.18.0.1",
            "198.51.100.7",
            "203.0.113.9",
            "224.0.0.1",
            "240.0.0.1",
            "255.255.255.255",
            "::",
            "::1",
            "fc00::1",
            "fd12:3456::1",
            "fe80::1",
            "fec0::1",
            "ff02::1",
            "2001:db8::1",
            "100::1",
            "2002:a00:1::",
            // IPv4 hidden in IPv6 is judged as IPv4.
            "::ffff:127.0.0.1",
            "::ffff:169.254.169.254",
            "64:ff9b::a9fe:a9fe",
            "::127.0.0.1",
            // IPv6 outside global unicast, or forms carrying IPv4 that are
            // not decoded: refused by construction.
            "64:ff9b:1::a9fe:a9fe",
            "::ffff:0:a9fe:a9fe",
            "::ffff:0:7f00:1",
            "::1:0:0:1",
            "4000::1",
            "5f00::1",
            "3fff::1",
            "2001:0:4136:e378::1",
        ] {
            assert!(!is_public(ip(s)), "{s} must be refused");
        }
    }

    #[test]
    fn public_addresses_are_allowed() {
        for s in [
            "1.1.1.1",
            "8.8.8.8",
            "93.184.216.34",
            "100.63.255.255",
            "100.128.0.1",
            "172.15.255.255",
            "172.32.0.1",
            "192.169.0.1",
            "2606:4700::1111",
            "2a00:1450:4001::200e",
            "::ffff:8.8.8.8",
            "64:ff9b::808:808",
        ] {
            assert!(is_public(ip(s)), "{s} must be allowed");
        }
    }

    #[test]
    fn allowed_ranges_open_specific_private_addresses() {
        let policy = EgressPolicy::allowing(vec![
            "10.0.0.0/8".parse().unwrap(),
            "127.0.0.1".parse().unwrap(),
            "fd00::/8".parse().unwrap(),
        ]);
        assert!(policy.permits(ip("10.9.8.7")));
        assert!(policy.permits(ip("127.0.0.1")));
        assert!(policy.permits(ip("::ffff:127.0.0.1")));
        assert!(!policy.permits(ip("127.0.0.2")));
        assert!(policy.permits(ip("fd12::1")));
        assert!(!policy.permits(ip("169.254.169.254")));
        assert!(policy.permits(ip("8.8.8.8")));
    }

    /// A public address the node was told is its own is refused in every
    /// form a guest can write it, and only `allow` opens it.
    #[tokio::test]
    async fn the_nodes_own_addresses_are_refused() {
        let own = [ip("8.8.8.8"), ip("2606:4700::1111")];
        let policy = EgressPolicy::default().on_node("acme/shop", &own);
        for own in [
            "8.8.8.8",
            "::ffff:8.8.8.8",
            "64:ff9b::8.8.8.8",
            "2606:4700::1111",
        ] {
            assert!(!policy.permits(ip(own)), "{own}");
        }
        assert!(policy.permits(ip("8.8.4.4")));
        assert!(policy.permits(ip("2606:4700::1112")));
        for url in ["http://8.8.8.8:9100/metrics", "http://[::ffff:8.8.8.8]/"] {
            assert!(
                matches!(
                    send_to(policy.clone(), url).await,
                    Some(Error::DestinationIpProhibited)
                ),
                "{url}"
            );
        }

        let policy =
            EgressPolicy::allowing(vec!["8.8.8.8".parse().unwrap()]).on_node("acme/shop", &own);
        assert!(policy.permits(ip("8.8.8.8")));
        assert!(policy.permits(ip("::ffff:8.8.8.8")));
        assert!(!policy.permits(ip("2606:4700::1111")));
    }

    /// The refusal is logged once per app and address, with the value that
    /// opens it; a private address, refused for what it is, is not.
    #[test]
    fn an_own_address_is_logged_once_with_the_flag_that_allows_it() {
        #[derive(Clone, Default)]
        struct Log(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Log {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let log = Log::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            let own = [ip("8.8.8.8"), ip("8.8.4.4"), ip("10.0.0.1")];
            let shop = EgressPolicy::default().on_node("acme/shop", &own);
            // The app's classes and its front have clones of one policy.
            for policy in [shop.clone(), shop] {
                assert!(!policy.admits(ip("8.8.8.8"), "shop.example.com"));
                assert!(!policy.admits(ip("::ffff:8.8.8.8"), "[::ffff:8.8.8.8]"));
                assert!(!policy.admits(ip("10.0.0.1"), "10.0.0.1"));
            }
            let blog = EgressPolicy::default().on_node("acme/blog", &own);
            assert!(!blog.admits(ip("8.8.8.8"), "8.8.8.8"));
            assert!(!blog.admits(ip("8.8.4.4"), "a\nb"));
        });
        let log = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        let lines: Vec<&str> = log.lines().collect();
        assert_eq!(lines.len(), 3, "{log}");
        for (line, app, host, ip) in [
            (lines[0], "acme/shop", "shop.example.com", "8.8.8.8"),
            (lines[1], "acme/blog", "8.8.8.8", "8.8.8.8"),
            (lines[2], "acme/blog", r"a\nb", "8.8.4.4"),
        ] {
            assert!(line.contains(app), "{line}");
            assert!(line.contains(&format!("to \"{host}\" refused")), "{line}");
            assert!(line.contains(&format!("--allow-outbound {ip} ")), "{line}");
        }
    }

    /// A request to `url` through hooks for `policy`; its error, if any
    /// (none listens on 127.0.0.1:25, :6667 or :9999 here, so a request let
    /// through fails to connect instead).
    async fn send_to(policy: EgressPolicy, url: &str) -> Option<Error> {
        let mut hooks = EgressHooks::new(Arc::new(policy));
        let req = ::http::Request::builder()
            .uri(url)
            .body(
                http_body_util::Empty::<Bytes>::new()
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            )
            .unwrap();
        Pin::from(hooks.send_request(req, None, Box::new(async { Ok(()) })))
            .await
            .err()
    }

    /// A response from a local server whose one header is `bytes` long:
    /// its status, or the request's error.
    async fn fetch_with_header(bytes: usize) -> Result<u16, Error> {
        let reply = format!(
            "HTTP/1.1 200 OK\r\nx-big: {}\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok",
            "v".repeat(bytes)
        );
        fetch_reply(reply).await.map(|(status, _)| status)
    }

    /// A chunked response from a local server whose one trailer is `bytes`
    /// long: its status and how reading the body to its end went.
    async fn fetch_with_trailer(bytes: usize) -> Result<(u16, Result<(), Error>), Error> {
        let reply = format!(
            "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\ntrailer: x-big\r\nconnection: close\r\n\r\n2\r\nok\r\n0\r\nx-big: {}\r\n\r\n",
            "v".repeat(bytes)
        );
        fetch_reply(reply).await
    }

    /// What a local server answering `reply` gives: the status, and how
    /// reading the body to its end went; or the request's error.
    async fn fetch_reply(reply: String) -> Result<(u16, Result<(), Error>), Error> {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut head = Vec::new();
            let mut buf = [0u8; 1024];
            while !head.ends_with(b"\r\n\r\n") {
                let n = stream.read(&mut buf).await.unwrap();
                if n == 0 {
                    return;
                }
                head.extend_from_slice(&buf[..n]);
            }
            // The client may hang up partway through a head it refuses.
            let _ = stream.write_all(reply.as_bytes()).await;
        });
        let mut hooks = EgressHooks::new(Arc::new(EgressPolicy::allowing(vec![
            "127.0.0.1".parse().unwrap(),
        ])));
        let req = ::http::Request::builder()
            .uri(format!("http://127.0.0.1:{port}/"))
            .body(
                http_body_util::Empty::<Bytes>::new()
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            )
            .unwrap();
        let sent = Pin::from(hooks.send_request(req, None, Box::new(async { Ok(()) }))).await;
        let result = match sent {
            Ok((res, worker)) => {
                let worker = tokio::spawn(Pin::from(worker));
                let status = res.status().as_u16();
                let read = res.into_body().collect().await.map(|_| ());
                worker.abort();
                Ok((status, read))
            }
            Err(e) => Err(e),
        };
        let _ = server.await;
        result
    }

    /// What a body the guest writes and never sends holds in the host: its
    /// queue, at most [`MAX_UNSENT_BODY_BYTES`] whatever the guest does.
    #[tokio::test]
    async fn an_unsent_body_queues_at_most_its_cap() {
        use wasmtime_wasi_http::p2::body::{HostOutgoingBody, StreamContext};
        let mut hooks = EgressHooks::default();
        let (chunk, chunks) = (
            hooks.p2_outgoing_body_chunk_size(),
            hooks.p2_outgoing_body_buffer_chunks(),
        );
        let (mut body, _unsent) =
            HostOutgoingBody::new(StreamContext::Request, None, chunks, chunk);
        let mut out = body.take_output_stream().unwrap();
        let mut queued = 0;
        loop {
            let n = out.check_write().unwrap();
            if n == 0 {
                break;
            }
            out.write(Bytes::from(vec![0u8; n])).unwrap();
            queued += n;
        }
        assert_eq!(queued, MAX_UNSENT_BODY_BYTES);
    }

    #[tokio::test]
    async fn a_response_head_past_the_limit_fails_the_request() {
        assert_eq!(fetch_with_header(16 * 1024).await.unwrap(), 200);
        let refused = fetch_with_header(MAX_RESPONSE_HEAD_BYTES).await;
        assert!(
            matches!(
                refused,
                Err(Error::HttpResponseHeaderSectionSize(Some(n))) if n as usize == MAX_RESPONSE_HEAD_BYTES
            ),
            "{refused:?}"
        );
    }

    /// Trailers are held to the same size as the head (the HTTP client
    /// has one limit for both): 32 KiB passes, past its 16 KiB default.
    #[tokio::test]
    async fn trailers_past_the_limit_fail_the_body() {
        let (status, read) = fetch_with_trailer(32 * 1024).await.unwrap();
        assert_eq!(status, 200);
        read.unwrap();
        let (status, read) = fetch_with_trailer(MAX_RESPONSE_HEAD_BYTES).await.unwrap();
        assert_eq!(status, 200);
        // The client reports it as a body error, not by its own kind.
        assert!(read.is_err(), "{read:?}");
    }

    #[tokio::test]
    async fn batched_failure_refuses_outgoing_http_but_strict_failure_keeps_policy() {
        use crate::replica::{Stop, UploadFailure};
        for batched in [true, false] {
            let (_sender, flag) = tokio::sync::watch::channel(Some(Stop {
                reason: UploadFailure::Late,
                batched,
            }));
            let mut hooks = EgressHooks {
                replica_stop: Some(flag),
                ..EgressHooks::default()
            };
            let req = ::http::Request::builder()
                .uri("http://127.0.0.1:25/")
                .body(
                    http_body_util::Empty::<Bytes>::new()
                        .map_err(|never| match never {})
                        .boxed_unsync(),
                )
                .unwrap();
            let result = Pin::from(hooks.send_request(req, None, Box::new(async { Ok(()) }))).await;
            if batched {
                assert!(matches!(result, Err(Error::DestinationUnavailable)));
            } else {
                assert!(matches!(result, Err(Error::HttpRequestDenied)));
            }
        }
    }

    #[tokio::test]
    async fn requests_to_ports_browsers_block_are_denied() {
        let loopback = || EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]);
        // SMTP and IRC: a crafted HTTP request can drive such servers.
        for url in ["http://127.0.0.1:25/", "https://127.0.0.1:6667/"] {
            assert!(
                matches!(
                    send_to(loopback(), url).await,
                    Some(Error::HttpRequestDenied)
                ),
                "{url}"
            );
        }
        // An ordinary port is only refused by the (absent) server.
        assert!(!matches!(
            send_to(loopback(), "http://127.0.0.1:9999/").await,
            Some(Error::HttpRequestDenied)
        ));
        // The operator can open one.
        let open = loopback().allowing_ports(vec![25]);
        assert!(!matches!(
            send_to(open, "http://127.0.0.1:25/").await,
            Some(Error::HttpRequestDenied)
        ));
    }

    #[test]
    fn the_bad_port_list_is_the_fetch_standards() {
        for port in [25, 465, 587, 21, 22, 23, 110, 143, 6667, 10080] {
            assert!(!EgressPolicy::default().permits_port(port), "{port}");
        }
        for port in [80, 443, 8080, 8443, 3000, 5432] {
            assert!(EgressPolicy::default().permits_port(port), "{port}");
        }
    }

    #[tokio::test]
    async fn one_actor_cannot_hold_more_than_its_share_of_requests() {
        // Budgets are taken when a request starts, so requests a guest
        // starts and never awaits count too.
        let mut hooks = EgressHooks::new(Arc::new(EgressPolicy::allowing(vec![
            "127.0.0.1".parse().unwrap(),
        ])));
        let request = || {
            ::http::Request::builder()
                .uri("http://127.0.0.1:9999/")
                .body(
                    http_body_util::Empty::<Bytes>::new()
                        .map_err(|never| match never {})
                        .boxed_unsync(),
                )
                .unwrap()
        };
        let held: Vec<_> = (0..PER_ACTOR_REQUESTS)
            .map(|_| hooks.send_request(request(), None, Box::new(async { Ok(()) })))
            .collect();
        let extra = Pin::from(hooks.send_request(request(), None, Box::new(async { Ok(()) })));
        assert!(matches!(extra.await, Err(Error::ConnectionLimitReached)));
        // Another actor (another store) has its own budget.
        let mut other = EgressHooks::new(Arc::clone(&hooks.policy));
        let fresh = Pin::from(other.send_request(request(), None, Box::new(async { Ok(()) })));
        assert!(!matches!(fresh.await, Err(Error::ConnectionLimitReached)));
        drop(held);
    }

    fn request_to(url: &str) -> ::http::Request<WasiBody> {
        ::http::Request::builder()
            .uri(url)
            .body(
                http_body_util::Empty::<Bytes>::new()
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            )
            .unwrap()
    }

    #[tokio::test]
    async fn policies_sharing_node_limits_share_one_budget() {
        // A process serving several apps gives each app's policy the same
        // node budgets: the node's limit holds once, not once per app, and
        // each app holds at most its share of it.
        let limits = NodeLimits::shared_by(3);
        let allow = || vec!["127.0.0.1".parse().unwrap()];
        let apps: Vec<Arc<EgressPolicy>> = (0..3)
            .map(|_| Arc::new(EgressPolicy::allowing(allow()).sharing(&limits)))
            .collect();
        let request = || request_to("http://127.0.0.1:9999/");
        // The first app fills its share, PER_ACTOR_REQUESTS actors at a
        // time; one request more is refused.
        let share = PER_NODE_REQUESTS / 2;
        let mut held = Vec::new();
        for _ in 0..share / PER_ACTOR_REQUESTS {
            let mut hooks = EgressHooks::new(Arc::clone(&apps[0]));
            for _ in 0..PER_ACTOR_REQUESTS {
                held.push(hooks.send_request(request(), None, Box::new(async { Ok(()) })));
            }
        }
        let mut more = EgressHooks::new(Arc::clone(&apps[0]));
        let refused = Pin::from(more.send_request(request(), None, Box::new(async { Ok(()) })));
        assert!(matches!(refused.await, Err(Error::ConnectionLimitReached)));
        // A clone of its policy (its front, another class) is the same app.
        let mut front = EgressHooks::new(Arc::new((*apps[0]).clone()));
        let refused = Pin::from(front.send_request(request(), None, Box::new(async { Ok(()) })));
        assert!(matches!(refused.await, Err(Error::ConnectionLimitReached)));
        // The second app still sends: it fills the rest of the node.
        for _ in 0..share / PER_ACTOR_REQUESTS {
            let mut hooks = EgressHooks::new(Arc::clone(&apps[1]));
            for _ in 0..PER_ACTOR_REQUESTS {
                let sent = hooks.send_request(request(), None, Box::new(async { Ok(()) }));
                held.push(sent);
            }
        }
        // Now the node's budget is spent: the third app is refused.
        let mut third = EgressHooks::new(Arc::clone(&apps[2]));
        let refused = Pin::from(third.send_request(request(), None, Box::new(async { Ok(()) })));
        assert!(matches!(refused.await, Err(Error::ConnectionLimitReached)));
        assert_eq!(limits.requests.available_permits(), 0);
        // A policy with its own budgets is not held back by them.
        let mut alone = EgressHooks::new(Arc::new(EgressPolicy::allowing(allow())));
        let fresh = Pin::from(alone.send_request(request(), None, Box::new(async { Ok(()) })));
        assert!(!matches!(fresh.await, Err(Error::ConnectionLimitReached)));
        drop(held);
    }

    #[test]
    fn one_app_keeps_the_whole_node_budget() {
        let limits = NodeLimits::shared_by(1);
        let policy = EgressPolicy::allowing(Vec::new()).sharing(&limits);
        assert_eq!(policy.app.requests.available_permits(), PER_NODE_REQUESTS);
        assert_eq!(policy.app.lookups.available_permits(), PER_NODE_LOOKUPS);
        let policy = EgressPolicy::allowing(Vec::new()).sharing(&NodeLimits::shared_by(2));
        assert_eq!(
            policy.app.requests.available_permits(),
            PER_NODE_REQUESTS / 2
        );
        assert_eq!(policy.app.lookups.available_permits(), PER_NODE_LOOKUPS / 2);
    }

    /// A request by name to `localhost` (which resolves to 127.0.0.1,
    /// allowed here, where nothing listens on port 2) through `hooks`,
    /// with this long to look up and connect: its error.
    async fn lookup_through(hooks: &mut EgressHooks, within: Duration) -> Option<Error> {
        let options = RequestOptions {
            connect_timeout: Some(within),
            first_byte_timeout: None,
            between_bytes_timeout: None,
        };
        Pin::from(hooks.send_request(
            request_to("http://localhost:2/"),
            Some(options),
            Box::new(async { Ok(()) }),
        ))
        .await
        .err()
    }

    #[tokio::test]
    async fn lookups_are_bounded_per_store_and_per_app() {
        let limits = NodeLimits::shared_by(2);
        // Those that must wait do so for as long as `held` is, however short this is.
        let short = Duration::from_millis(200);
        let allow = || vec!["127.0.0.1".parse().unwrap(), "::1".parse().unwrap()];
        let first = Arc::new(EgressPolicy::allowing(allow()).sharing(&limits));
        let second = Arc::new(EgressPolicy::allowing(allow()).sharing(&limits));
        // A store whose lookups are all in flight (stuck on a slow name
        // server) waits for one of them, up to its deadline.
        let mut stuck = EgressHooks::new(Arc::clone(&first));
        let held = Arc::clone(&stuck.lookups)
            .acquire_many_owned(u32::try_from(PER_ACTOR_LOOKUPS).unwrap())
            .await
            .unwrap();
        assert!(matches!(
            lookup_through(&mut stuck, short).await,
            Some(Error::ConnectionTimeout)
        ));
        drop(held);
        // So does every store of an app whose share is all in flight...
        let held = Arc::clone(&first.app.lookups)
            .acquire_many_owned(u32::try_from(PER_NODE_LOOKUPS / 2).unwrap())
            .await
            .unwrap();
        let mut sibling = EgressHooks::new(Arc::clone(&first));
        assert!(matches!(
            lookup_through(&mut sibling, short).await,
            Some(Error::ConnectionTimeout)
        ));
        // ...but another app's lookups go on, while the first one's are all held: a real
        // one, on a thread of its own, which a busy machine may start late.
        let mut other = EgressHooks::new(Arc::clone(&second));
        assert!(!matches!(
            lookup_through(&mut other, Duration::from_secs(60)).await,
            Some(Error::ConnectionTimeout)
        ));
        drop(held);
    }

    /// A response the guest keeps past its event, its body stalled, gives
    /// its permits back when the event ends, and its body then fails.
    #[tokio::test]
    async fn the_end_of_an_event_cuts_the_requests_it_left_open() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut head = Vec::new();
            let mut buf = [0u8; 1024];
            while !head.ends_with(b"\r\n\r\n") {
                let n = stream.read(&mut buf).await.unwrap();
                head.extend_from_slice(&buf[..n]);
            }
            stream
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\npart")
                .await
                .unwrap();
            // The rest never comes; wait for the client to hang up.
            while stream.read(&mut buf).await.is_ok_and(|n| n > 0) {}
            let _ = closed_tx.send(());
        });
        let policy = Arc::new(EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]));
        let mut hooks = EgressHooks::new(Arc::clone(&policy));
        let url = format!("http://127.0.0.1:{port}/");
        let (response, worker) =
            Pin::from(hooks.send_request(request_to(&url), None, Box::new(async { Ok(()) })))
                .await
                .unwrap();
        // As wasi:http does: the connection's worker runs on its own task
        // for as long as the guest holds the response.
        let worker = tokio::spawn(Pin::from(worker));
        // Nothing reads the body: a guest that keeps the response in a
        // global between events.
        let held = |hooks: &EgressHooks| PER_ACTOR_REQUESTS - hooks.requests.available_permits();
        assert_eq!(held(&hooks), 1);
        assert_eq!(
            policy.app.requests.available_permits(),
            PER_NODE_REQUESTS - 1
        );
        // A request still waiting for its head when the event ends is cut
        // too.
        let pending = hooks.send_request(
            request_to("http://127.0.0.1:2/"),
            None,
            Box::new(async { Ok(()) }),
        );
        assert_eq!(held(&hooks), 2);
        hooks.end_event();
        assert!(matches!(
            Pin::from(pending).await,
            Err(Error::InternalError(Some(_)))
        ));
        // The worker ends, quietly: wasi:http would log an error.
        assert!(matches!(worker.await.unwrap(), Ok(())));
        assert_eq!(held(&hooks), 0);
        assert_eq!(policy.app.requests.available_permits(), PER_NODE_REQUESTS);
        assert_eq!(
            policy.limits.requests.available_permits(),
            PER_NODE_REQUESTS
        );
        // The connection was closed, and the kept body, incomplete, fails.
        tokio::time::timeout(Duration::from_secs(5), closed_rx)
            .await
            .unwrap()
            .unwrap();
        assert!(response.into_body().collect().await.is_err());
        server.await.unwrap();
        // The next event sends as before.
        let next = Pin::from(hooks.send_request(
            request_to("http://127.0.0.1:2/"),
            None,
            Box::new(async { Ok(()) }),
        ));
        assert!(!matches!(
            next.await,
            Err(Error::ConnectionLimitReached | Error::InternalError(_))
        ));
    }

    /// A local server for one connection: it reads the request's head
    /// (then `head` fires), writes `reply` and waits for the client to
    /// hang up (then `closed` fires).
    async fn one_connection(
        reply: &'static [u8],
    ) -> (
        u16,
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Receiver<()>,
    ) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (head_tx, head) = tokio::sync::oneshot::channel();
        let (closed_tx, closed) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut seen = Vec::new();
            let mut buf = [0u8; 1024];
            while !seen.ends_with(b"\r\n\r\n") {
                let n = stream.read(&mut buf).await.unwrap();
                seen.extend_from_slice(&buf[..n]);
            }
            let _ = head_tx.send(());
            stream.write_all(reply).await.unwrap();
            while stream.read(&mut buf).await.is_ok_and(|n| n > 0) {}
            let _ = closed_tx.send(());
        });
        (port, head, closed)
    }

    /// The next event, queued right behind the one that left requests open,
    /// finds their permits back as soon as the event has ended: before the
    /// connection's worker or the request's future is polled again.
    #[tokio::test]
    async fn the_next_event_finds_the_permits_back_at_once() {
        let (port, _, _closed) =
            one_connection(b"HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\npart").await;
        let policy = Arc::new(EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]));
        let mut hooks = EgressHooks::new(Arc::clone(&policy));
        let url = format!("http://127.0.0.1:{port}/");
        let (response, worker) =
            Pin::from(hooks.send_request(request_to(&url), None, Box::new(async { Ok(()) })))
                .await
                .unwrap();
        // On this test's one thread, the worker's task does not run before
        // the next `.await`, nor do the requests below.
        let worker = tokio::spawn(Pin::from(worker));
        let pending: Vec<_> = (1..PER_ACTOR_REQUESTS)
            .map(|_| {
                hooks.send_request(
                    request_to("http://127.0.0.1:2/"),
                    None,
                    Box::new(async { Ok(()) }),
                )
            })
            .collect();
        assert_eq!(hooks.requests.available_permits(), 0);
        hooks.end_event();
        // No `.await` since the end: the permits came back with it.
        assert_eq!(hooks.requests.available_permits(), PER_ACTOR_REQUESTS);
        assert_eq!(policy.app.requests.available_permits(), PER_NODE_REQUESTS);
        assert_eq!(
            policy.limits.requests.available_permits(),
            PER_NODE_REQUESTS
        );
        let next = Pin::from(hooks.send_request(
            request_to("http://127.0.0.1:2/"),
            None,
            Box::new(async { Ok(()) }),
        ));
        assert!(!matches!(
            next.await,
            Err(Error::ConnectionLimitReached | Error::InternalError(_))
        ));
        // What the ended event left gives back nothing twice when it goes.
        assert!(matches!(worker.await.unwrap(), Ok(())));
        drop((pending, response));
        assert_eq!(hooks.requests.available_permits(), PER_ACTOR_REQUESTS);
        assert_eq!(policy.app.requests.available_permits(), PER_NODE_REQUESTS);
    }

    /// A body kept past its event reads nothing more, even a response the
    /// server had sent in full before the event ended.
    #[tokio::test]
    async fn a_body_kept_past_its_event_reads_nothing_more() {
        let (port, _, closed) = one_connection(
            b"HTTP/1.1 200 OK\r\ncontent-length: 8\r\nconnection: close\r\n\r\nall here",
        )
        .await;
        let policy = Arc::new(EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]));
        let mut hooks = EgressHooks::new(policy);
        let url = format!("http://127.0.0.1:{port}/");
        let (response, worker) =
            Pin::from(hooks.send_request(request_to(&url), None, Box::new(async { Ok(()) })))
                .await
                .unwrap();
        // The worker reads the whole response into the connection's buffers
        // and ends: nothing was left to wait for when the event ends.
        tokio::time::timeout(Duration::from_secs(5), Pin::from(worker))
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), closed)
            .await
            .unwrap()
            .unwrap();
        hooks.end_event();
        let read = response.into_body().collect().await;
        assert!(
            matches!(read, Err(Error::InternalError(Some(_)))),
            "{:?}",
            read.map(|b| b.to_bytes())
        );
    }

    /// A request on an established connection, waiting for the response's
    /// head when its event ends, is cut: it fails at once and its
    /// connection closes.
    #[tokio::test]
    async fn a_request_waiting_for_its_head_is_cut_with_its_event() {
        let (port, head, closed) = one_connection(b"").await;
        let policy = Arc::new(EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]));
        let mut hooks = EgressHooks::new(Arc::clone(&policy));
        let url = format!("http://127.0.0.1:{port}/");
        let waiting = tokio::spawn(Pin::from(hooks.send_request(
            request_to(&url),
            None,
            Box::new(async { Ok(()) }),
        )));
        // Connected, the request sent: it waits for the head.
        tokio::time::timeout(Duration::from_secs(5), head)
            .await
            .unwrap()
            .unwrap();
        assert!(!waiting.is_finished());
        hooks.end_event();
        let cut = tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(cut, Err(Error::InternalError(Some(_)))));
        tokio::time::timeout(Duration::from_secs(5), closed)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(hooks.requests.available_permits(), PER_ACTOR_REQUESTS);
        assert_eq!(policy.app.requests.available_permits(), PER_NODE_REQUESTS);
    }

    /// Through `wasi:http`'s own input stream: a frame the stream fetched in
    /// the event (here by a wait for readiness) is out of the host's reach
    /// and can still be read; what had arrived after it cannot, although
    /// the server had sent the whole response.
    #[tokio::test]
    async fn a_kept_body_stream_reads_only_the_frame_it_had_fetched() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        use wasmtime_wasi::p2::{InputStream as _, Pollable as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (more_tx, more) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut seen = Vec::new();
            let mut buf = [0u8; 1024];
            while !seen.ends_with(b"\r\n\r\n") {
                let n = stream.read(&mut buf).await.unwrap();
                seen.extend_from_slice(&buf[..n]);
            }
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\ncontent-length: 10\r\nconnection: close\r\n\r\nfirst",
                )
                .await
                .unwrap();
            let _ = more.await;
            stream.write_all(b"rest!").await.unwrap();
            while stream.read(&mut buf).await.is_ok_and(|n| n > 0) {}
        });
        let mut hooks = EgressHooks::new(Arc::new(EgressPolicy::allowing(vec![
            "127.0.0.1".parse().unwrap(),
        ])));
        let url = format!("http://127.0.0.1:{port}/");
        let (response, worker) =
            Pin::from(hooks.send_request(request_to(&url), None, Box::new(async { Ok(()) })))
                .await
                .unwrap();
        let worker = tokio::spawn(Pin::from(worker));
        let mut body = wasmtime_wasi_http::p2::body::HostIncomingBody::new(response.into_body());
        let mut stream = body.take_stream().unwrap();
        // The guest waits for its stream: the first frame is fetched.
        tokio::time::timeout(Duration::from_secs(5), stream.ready())
            .await
            .unwrap();
        // The rest arrives and the connection is done: all of it is here
        // when the event ends.
        more_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), worker)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        hooks.end_event();
        assert_eq!(&stream.read(64).unwrap()[..], b"first");
        let rest = stream.read(64);
        assert!(rest.is_err(), "{rest:?}");
    }

    /// The end of an event does not return while a request finishing on
    /// another thread has taken its permits from the open requests but
    /// not yet given them back: the next event would find them held.
    #[test]
    fn the_end_of_an_event_waits_for_a_request_giving_its_permits_back() {
        use std::sync::mpsc;
        let policy = Arc::new(EgressPolicy::allowing(Vec::new()));
        let hooks = EgressHooks::new(Arc::clone(&policy));
        let open = hooks.open((
            Arc::clone(&hooks.requests).try_acquire_owned().unwrap(),
            Arc::clone(&policy.app.requests)
                .try_acquire_owned()
                .unwrap(),
            Arc::clone(&policy.limits.requests)
                .try_acquire_owned()
                .unwrap(),
        ));
        let (taken_tx, taken) = mpsc::channel();
        let (go, gate) = mpsc::channel::<()>();
        // A worker finishing: it stops between taking its permits and
        // giving them back, until `go`.
        let worker = std::thread::spawn(move || {
            RELEASING.with(|pause| {
                *pause.borrow_mut() = Some(Box::new(move || {
                    taken_tx.send(()).unwrap();
                    let _ = gate.recv();
                }));
            });
            drop(open);
        });
        taken.recv().unwrap();
        let (ended_tx, ended) = mpsc::channel();
        let ending = hooks.clone();
        let ender = std::thread::spawn(move || {
            ending.end_event();
            ended_tx.send(ending.requests.available_permits()).unwrap();
        });
        // Returning now, it would see the worker's permit still held.
        let early = ended.recv_timeout(Duration::from_millis(200));
        go.send(()).unwrap();
        let seen = early.unwrap_or_else(|_| ended.recv().unwrap());
        worker.join().unwrap();
        ender.join().unwrap();
        assert_eq!(seen, PER_ACTOR_REQUESTS);
        assert_eq!(policy.app.requests.available_permits(), PER_NODE_REQUESTS);
    }

    /// A lookup whose blocking thread is still running keeps its store's,
    /// its app's and the node's lookup permits after its request gave up
    /// waiting (a timeout) or was cut (its event ended), and gives each
    /// back once, when the thread ends.
    #[tokio::test]
    async fn a_running_lookup_keeps_its_permits_until_its_thread_ends() {
        let limits = NodeLimits::shared_by(1);
        let policy = Arc::new(EgressPolicy::allowing(Vec::new()).sharing(&limits));
        let hooks = EgressHooks::new(Arc::clone(&policy));
        let free = || {
            (
                hooks.lookups.available_permits(),
                policy.app.lookups.available_permits(),
                limits.lookups.available_permits(),
            )
        };
        let all = (PER_ACTOR_LOOKUPS, PER_NODE_LOOKUPS, PER_NODE_LOOKUPS);
        assert_eq!(free(), all);
        // A resolver that answers when released; dropping its sender (as a
        // failed assertion does) releases it too, so no thread outlives
        // the test.
        let gated = || {
            let (release, gate) = std::sync::mpsc::channel::<()>();
            let resolve = move || {
                let _ = gate.recv();
                Ok(vec![SocketAddr::from(([127, 0, 0, 1], 2))])
            };
            (release, resolve)
        };
        // Given up at its deadline.
        let (release_timed_out, resolve) = gated();
        let deadline = tokio::time::Instant::now() + Duration::from_millis(100);
        let timed_out = lookup(&policy, &hooks.lookups, deadline, resolve).await;
        assert!(matches!(timed_out, Err(Error::ConnectionTimeout)));
        assert_eq!(free(), (all.0 - 1, all.1 - 1, all.2 - 1));
        // Cut by the end of its event, as `send_request` cuts a request.
        let (release_cut, resolve) = gated();
        let (p, l) = (Arc::clone(&policy), Arc::clone(&hooks.lookups));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        let cut = tokio::spawn(within_event(
            async move { lookup(&p, &l, deadline, resolve).await },
            hooks.event_end(),
            event_ended,
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            while free().0 != all.0 - 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        hooks.end_event();
        assert!(matches!(
            cut.await.unwrap(),
            Err(Error::InternalError(Some(_)))
        ));
        assert_eq!(free(), (all.0 - 2, all.1 - 2, all.2 - 2));
        // Each thread, released, gives its permits back: once.
        release_timed_out.send(()).unwrap();
        release_cut.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while free() != all {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(free(), all);
    }

    #[tokio::test]
    async fn an_address_that_never_answers_leaves_time_for_the_next() {
        let silent: SocketAddr = "192.0.2.1:80".parse().unwrap();
        let answers: SocketAddr = "192.0.2.2:80".parse().unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_millis(600);
        let connected = connect_first(&[silent, answers], deadline, |addr| async move {
            if addr == silent {
                std::future::pending::<()>().await;
            }
            Ok(addr)
        })
        .await;
        assert_eq!(connected.ok(), Some(answers));
        assert!(tokio::time::Instant::now() < deadline);

        // When none answers, the whole deadline is spent and no more.
        let deadline = tokio::time::Instant::now() + Duration::from_millis(300);
        let failed = connect_first(&[silent, silent], deadline, |_| async {
            std::future::pending::<std::io::Result<()>>().await
        })
        .await;
        assert!(matches!(failed, Err(Error::ConnectionTimeout)));
        assert!(tokio::time::Instant::now() >= deadline);
    }

    #[test]
    fn ranges_parse_and_reject_garbage() {
        assert_eq!(
            "10.0.0.0/8".parse::<IpRange>().unwrap().to_string(),
            "10.0.0.0/8"
        );
        assert_eq!("::1".parse::<IpRange>().unwrap().to_string(), "::1/128");
        for bad in ["10.0.0.0/33", "fd00::/129", "nope", "10.0.0.0/x", ""] {
            assert!(bad.parse::<IpRange>().is_err(), "{bad}");
        }
    }
}
