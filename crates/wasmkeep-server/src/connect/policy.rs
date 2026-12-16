//! Where a connector may connect (ADR 0032, section 9).
//!
//! A binding reaches public addresses, and the private ones the operator
//! names with `--allow-connection RANGE[:PORT]`. `--allow-outbound` is not
//! consulted: opening a database's subnet to connections opens nothing to
//! guests' HTTP requests, and an HTTP range does not become reachable by a
//! binding. The host resolves the name itself, keeps the allowed addresses
//! and connects to the checked one, on every connect, as outbound HTTP does
//! (`egress.rs`): a name whose answer changes between a check and a
//! connect (DNS rebinding) cannot slip a private address through. Plain
//! TCP (`sslmode=disable`) is allowed only to an address inside an
//! `--allow-connection` range: a private network the operator opened,
//! never the internet.
//!
//! A binding may narrow this further with its own `allow-connection`
//! (0.16, #627; ADR 0032, "where a binding's credentials may go"): the
//! binding's pool dials under [`ConnectPolicy::scoped`], which admits an
//! address only when the node's
//! policy admits it *and* one of the binding's entries contains it. It
//! only ever narrows: an entry opens no private range, no blocked port and
//! no plain TCP the node refuses. Every socket of the binding (its URL's
//! hosts, a sentinel, the primary a sentinel names, a cluster's node, a
//! cancel's second connection) goes through it, so an address outside the
//! binding's set never receives a byte, its credentials included.

use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use tokio::net::TcpStream;

use crate::egress::{BAD_PORTS, IpRange, is_public};

/// Calls in flight per node, every binding of every app (ADR 0032,
/// section 8).
pub const PER_NODE_CALLS: usize = 256;
/// Name lookups in flight per node for connectors.
const PER_NODE_LOOKUPS: usize = 32;
/// Addresses of one name tried, at most.
const MAX_ADDRESSES: usize = 4;
/// Connections per binding a node holds at most, whatever the version asks
/// (ADR 0032, section 7): a built-in bound, not a flag; tests lower it with
/// [`ConnectPolicy::with_max_per_binding`].
pub const DEFAULT_MAX_PER_BINDING: u32 = 32;
/// A call's longest timeout, the event's wall: what `statement_timeout`
/// is set from (plus a second).
const DEFAULT_MAX_CALL: Duration = Duration::from_secs(30);

/// One `--allow-connection` value: a range, and the one port it opens, or
/// every port.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AllowConnection {
    range: IpRange,
    port: Option<u16>,
}

impl AllowConnection {
    fn contains(&self, addr: SocketAddr) -> bool {
        self.range.contains_ip(addr.ip()) && self.port.is_none_or(|p| p == addr.port())
    }

    /// Whether `text` is this entry's one spelling on a manifest line:
    /// what [`std::fmt::Display`] writes (`10.0.0.0/24`,
    /// `[10.0.0.5/32]:6379`), its range a network address (no bit set
    /// past the prefix). A binding's `allow-connection` is written so
    /// (#627).
    #[must_use]
    pub fn is_canonical(&self, text: &str) -> bool {
        self.range.is_network() && self.to_string() == text
    }
}

impl std::str::FromStr for AllowConnection {
    type Err = String;

    /// `10.0.0.0/8`, `10.0.0.5:5432`, `10.1.0.0/16:5432`, `fd00::/8`, or
    /// `[fd00::/8]:5432` (an IPv6 range with a port, in brackets).
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let bad_port = || format!("{s}: the port must be 1 to 65535");
        let port_of = |p: &str| {
            p.bytes()
                .all(|b| b.is_ascii_digit())
                .then(|| p.parse::<u16>().ok())
                .flatten()
                .filter(|p| *p > 0)
                .ok_or_else(bad_port)
        };
        if let Some(rest) = s.strip_prefix('[') {
            let (range, after) = rest
                .split_once(']')
                .ok_or_else(|| format!("{s}: a `[` without its `]`"))?;
            let port = match after {
                "" => None,
                p => {
                    Some(port_of(p.strip_prefix(':').ok_or_else(|| {
                        format!("{s}: expected `:PORT` after `]`")
                    })?)?)
                }
            };
            return Ok(Self {
                range: range.parse()?,
                port,
            });
        }
        // An IPv6 range without brackets has no port.
        if s.matches(':').count() > 1 {
            return Ok(Self {
                range: s.parse()?,
                port: None,
            });
        }
        match s.split_once(':') {
            Some((range, port)) => Ok(Self {
                range: range.parse()?,
                port: Some(port_of(port)?),
            }),
            None => Ok(Self {
                range: s.parse()?,
                port: None,
            }),
        }
    }
}

impl std::fmt::Display for AllowConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.port {
            Some(p) => write!(f, "[{}]:{p}", self.range),
            None => write!(f, "{}", self.range),
        }
    }
}

/// An address a connection was opened to, as [`ConnectPolicy::connect`]
/// checked it: where a second connection to the same server (a PostgreSQL
/// cancel request, a MySQL `KILL QUERY`) goes, without a second lookup.
/// Made only by the policy, and dialled only through it again
/// ([`Checked::dial`]): every socket a connector opens goes through the
/// policy by construction. Its `Debug` holds no address.
#[derive(Clone)]
pub(crate) struct Checked {
    addr: SocketAddr,
    plain: bool,
    policy: ConnectPolicy,
}

impl std::fmt::Debug for Checked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Checked")
    }
}

impl Checked {
    /// The address, as checked.
    #[cfg(test)]
    pub(crate) fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// `addr` under `policy`, checked only when dialled (tests).
    #[cfg(test)]
    pub(crate) fn under(policy: &ConnectPolicy, addr: SocketAddr, plain: bool) -> Self {
        Self {
            addr,
            plain,
            policy: policy.clone(),
        }
    }

    /// Connects to the checked address again once the policy still
    /// permits it (the blocked ports, the ranges, plain TCP only inside a
    /// range); `Refused`, before any socket is opened, otherwise.
    pub(crate) async fn dial(&self) -> Result<TcpStream, ConnectFailure> {
        if !self.policy.permits(self.addr, self.plain) {
            return Err(ConnectFailure::Refused);
        }
        let stream = TcpStream::connect(self.addr)
            .await
            .map_err(|_| ConnectFailure::Failed)?;
        // Revoked while the socket opened (#627): closed unused.
        if !self.permitted() {
            return Err(ConnectFailure::Refused);
        }
        let _ = stream.set_nodelay(true);
        Ok(stream)
    }

    /// Whether the policy still permits this address: the check made
    /// again right before credentials are written on a socket opened to
    /// it ([`Gated`]).
    pub(crate) fn permitted(&self) -> bool {
        self.policy.permits(self.addr, self.plain)
    }
}

/// A socket whose writes are refused while armed once its [`Checked`]
/// address is no longer permitted (#627): what a connection's handshake
/// runs on, so a revocation between the socket opening and the
/// credentials (a TLS hello, a startup message, a login, `AUTH`,
/// `CONNECT`) stops the write. Disarmed once the connection has
/// authenticated: a call already running on it may finish.
pub(crate) struct Gated<S> {
    inner: S,
    checked: Checked,
    armed: Arc<std::sync::atomic::AtomicBool>,
}

impl<S> Gated<S> {
    /// `inner` gated on `checked`, armed; the flag disarms it.
    pub(crate) fn new(inner: S, checked: &Checked) -> (Self, Arc<std::sync::atomic::AtomicBool>) {
        let armed = Arc::new(std::sync::atomic::AtomicBool::new(true));
        (
            Self {
                inner,
                checked: checked.clone(),
                armed: Arc::clone(&armed),
            },
            armed,
        )
    }

    fn refused(&self) -> bool {
        self.armed.load(std::sync::atomic::Ordering::SeqCst) && !self.checked.permitted()
    }
}

fn revoked_write() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::PermissionDenied,
        "the binding's allow-connection changed: nothing more is written",
    )
}

impl<S: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for Gated<S> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for Gated<S> {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if self.refused() {
            return std::task::Poll::Ready(Err(revoked_write()));
        }
        std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if self.refused() {
            return std::task::Poll::Ready(Err(revoked_write()));
        }
        std::pin::Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// A name lookup: the host's resolver, or a test's.
pub(crate) type Resolver = Arc<dyn Fn(&str, u16) -> std::io::Result<Vec<SocketAddr>> + Send + Sync>;

/// Which addresses connectors may reach, and the node's connector budgets.
/// Clones share the budgets: a process serving several apps gives each the
/// same policy.
#[derive(Clone)]
pub struct ConnectPolicy {
    allow: Vec<AllowConnection>,
    /// A binding's own `allow-connection` (#627): checked as well as
    /// `allow` and the rest, never instead. `None` for the node's policy.
    scope: Option<Arc<Scope>>,
    /// Set once a deploy changed the binding's list (#627): from then on
    /// this policy and every clone of it (a lent transaction's cancel, a
    /// sentinel question in the background) allows nothing. Each
    /// [`Self::scoped`] policy has its own.
    revoked: Arc<std::sync::atomic::AtomicBool>,
    allow_ports: Vec<u16>,
    extra_roots: Vec<rustls::pki_types::CertificateDer<'static>>,
    tls: Arc<OnceLock<Result<Arc<rustls::ClientConfig>, String>>>,
    pub(crate) max_per_binding: u32,
    pub(crate) max_call: Duration,
    pub(crate) calls: Arc<tokio::sync::Semaphore>,
    /// This app's part of `calls` in a process serving several apps.
    pub(crate) app_calls: Arc<tokio::sync::Semaphore>,
    /// The process's connector sockets: every pool connection, of every
    /// app and every pool generation, holds one through `closing` (its
    /// cancel's connection uses it). Reserved from the descriptor budget
    /// at start (`fds::connector_reserve`).
    pub(crate) sockets: Arc<tokio::sync::Semaphore>,
    lookups: Arc<tokio::sync::Semaphore>,
    resolver: Option<Resolver>,
}

impl std::fmt::Debug for ConnectPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectPolicy")
            .field("allow", &self.allow)
            .field("allow_ports", &self.allow_ports)
            .field("max_per_binding", &self.max_per_binding)
            .field("scope", &self.scope)
            .finish_non_exhaustive()
    }
}

/// A binding's own set of addresses ([`ConnectPolicy::scoped`]).
#[derive(Debug)]
struct Scope {
    binding: Arc<str>,
    allow: Vec<AllowConnection>,
}

impl Default for ConnectPolicy {
    fn default() -> Self {
        Self::allowing(Vec::new())
    }
}

/// Why a connect failed, for the operator's log and
/// `wasmkeep_connect_connects_total` (`refused`, `tls`, `auth`, `failed`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConnectFailure {
    /// No address of the name is allowed, or the port is blocked, or plain
    /// TCP to an address outside the `--allow-connection` ranges.
    Refused,
    /// The node's policy admits an address of the name, but none is in
    /// the binding's own `allow-connection` (#627): nothing was opened.
    /// Counted as `refused`.
    OutsideBinding,
    /// The TLS handshake failed, or the server does not speak TLS.
    Tls,
    /// The server refused the credentials, or asked for a password in a
    /// way this host does not answer (cleartext or MD5 over plain TCP).
    Auth,
    /// A MySQL server asked for `caching_sha2_password`'s full exchange,
    /// which sends the password, over plain TCP: counted as `auth`, and
    /// logged with what to do.
    AuthNeedsTls,
    /// A MySQL server asked for an authentication method this host does
    /// not answer (a cleartext or old password, a plugin): counted as
    /// `auth`, and logged so.
    AuthMethod,
    /// Unreachable, timed out, or a protocol error.
    Failed,
}

impl ConnectFailure {
    /// What the operator's log line adds to the label, if anything.
    pub(crate) fn hint(self) -> &'static str {
        match self {
            Self::AuthNeedsTls => {
                ": the server asked for caching_sha2_password's full exchange, which sends the \
                 password, and this host sends it only over TLS; use TLS, or let the server's \
                 cache hold the user (one login over TLS after each start fills it)"
            }
            Self::AuthMethod => {
                ": the server asked for an authentication method this host does not answer \
                 (only caching_sha2_password and mysql_native_password); nothing was sent"
            }
            Self::OutsideBinding => {
                ": the address is outside the binding's allow-connection; nothing was sent"
            }
            _ => "",
        }
    }

    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Refused | Self::OutsideBinding => "refused",
            Self::Tls => "tls",
            Self::Auth | Self::AuthNeedsTls | Self::AuthMethod => "auth",
            Self::Failed => "failed",
        }
    }
}

impl ConnectPolicy {
    /// Public addresses plus the `allow` ranges.
    pub fn allowing(allow: Vec<AllowConnection>) -> Self {
        Self {
            allow,
            scope: None,
            revoked: Arc::default(),
            allow_ports: Vec::new(),
            extra_roots: Vec::new(),
            tls: Arc::default(),
            max_per_binding: DEFAULT_MAX_PER_BINDING,
            max_call: DEFAULT_MAX_CALL,
            calls: Arc::new(tokio::sync::Semaphore::new(PER_NODE_CALLS)),
            app_calls: Arc::new(tokio::sync::Semaphore::new(PER_NODE_CALLS)),
            sockets: Arc::new(tokio::sync::Semaphore::new(
                usize::try_from(crate::fds::CONNECTOR_SOCKETS_PER_APP).unwrap_or(usize::MAX),
            )),
            lookups: Arc::new(tokio::sync::Semaphore::new(PER_NODE_LOOKUPS)),
            resolver: None,
        }
    }

    /// Takes its node budgets (calls in flight, lookups) from `other`: every
    /// app a process serves draws on the same ones (ADR 0038).
    #[must_use]
    pub fn sharing(mut self, other: &Self) -> Self {
        self.calls = Arc::clone(&other.calls);
        self.lookups = Arc::clone(&other.lookups);
        self.sockets = Arc::clone(&other.sockets);
        self
    }

    /// Holds at most `n` connector sockets in the process (what
    /// `fds::connector_reserve` reserved).
    #[must_use]
    pub fn with_sockets(mut self, n: u64) -> Self {
        // Zero is zero: no socket the descriptor budget did not reserve.
        self.sockets = Arc::new(tokio::sync::Semaphore::new(
            usize::try_from(n)
                .unwrap_or(usize::MAX)
                .min(tokio::sync::Semaphore::MAX_PERMITS),
        ));
        self
    }

    /// This app's part of the node's calls in flight, in a process serving
    /// `apps` apps: an equal part each, so one app cannot take the calls
    /// of the others (ADR 0038). Not lent between apps.
    #[must_use]
    pub fn one_of(mut self, apps: usize) -> Self {
        let share = (PER_NODE_CALLS / apps.max(1)).max(1);
        self.app_calls = Arc::new(tokio::sync::Semaphore::new(share));
        self
    }

    /// Also allows these ports, which outbound HTTP's blocked list would
    /// refuse (`--allow-outbound-port` lifts it for both).
    #[must_use]
    pub fn allowing_ports(mut self, ports: Vec<u16>) -> Self {
        self.allow_ports.extend(ports);
        self
    }

    /// Also trusts these certificate authorities (`--outbound-ca`).
    #[must_use]
    pub fn trusting(mut self, roots: Vec<rustls::pki_types::CertificateDer<'static>>) -> Self {
        self.extra_roots.extend(roots);
        self.tls = Arc::default();
        self
    }

    /// The longest a call may run, the event's wall: `statement_timeout`
    /// is this plus a second.
    #[must_use]
    pub fn with_max_call(mut self, wall: Duration) -> Self {
        self.max_call = wall;
        self
    }

    /// Holds at most `n` connections per binding, whatever a version asks.
    #[must_use]
    pub fn with_max_per_binding(mut self, n: u32) -> Self {
        self.max_per_binding = n.max(1);
        self
    }

    /// Resolves names with `resolver` instead of the system's (tests).
    #[doc(hidden)]
    #[must_use]
    pub fn resolving_with(
        mut self,
        resolver: impl Fn(&str, u16) -> std::io::Result<Vec<SocketAddr>> + Send + Sync + 'static,
    ) -> Self {
        self.resolver = Some(Arc::new(resolver));
        self
    }

    /// The ranges opened with `--allow-connection`.
    pub fn allowed(&self) -> &[AllowConnection] {
        &self.allow
    }

    /// This policy narrowed to `binding`'s own `allow-connection` (#627):
    /// an address is then allowed only when this policy allows it and one
    /// of `allow` contains it. Budgets and TLS are this policy's. An empty
    /// `allow` narrows nothing. It has a revocation of its own
    /// ([`Self::revoke`]), shared by its clones only.
    #[must_use]
    pub fn scoped(&self, binding: &str, allow: &[AllowConnection]) -> Self {
        let mut scoped = self.clone();
        scoped.scope = Some(Arc::new(Scope {
            binding: Arc::from(binding),
            allow: allow.to_vec(),
        }));
        scoped.revoked = Arc::default();
        scoped
    }

    /// The binding this policy was scoped to, if any.
    pub(crate) fn scope_binding(&self) -> Option<&str> {
        self.scope.as_deref().map(|s| &*s.binding)
    }

    /// Whether the binding's own `allow-connection` narrows this policy.
    #[cfg(test)]
    pub(crate) fn narrowed(&self) -> bool {
        self.scope.as_ref().is_some_and(|s| !s.allow.is_empty())
    }

    /// From now on this policy and every clone of it allow nothing: the
    /// binding's list changed (#627). A socket already open is not
    /// touched here; its holder closes it.
    pub(crate) fn revoke(&self) {
        self.revoked
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether another clone of this policy (sharing its revocation) is
    /// still held.
    pub(crate) fn held_elsewhere(&self) -> bool {
        Arc::strong_count(&self.revoked) > 1
    }

    /// Whether [`Self::revoke`] ran.
    pub(crate) fn is_revoked(&self) -> bool {
        self.revoked.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Whether a connection to `addr` is allowed: inside an
    /// `--allow-connection` range (with its port), or public on a port
    /// that is not blocked. Plain TCP (`plain`) only inside a range. A
    /// scoped policy also asks the binding's own set, and a revoked one
    /// allows nothing.
    pub(crate) fn permits(&self, addr: SocketAddr, plain: bool) -> bool {
        self.permits_node(addr, plain) && self.in_scope(addr)
    }

    /// Whether the binding's own set (if any) contains `addr`, and this
    /// policy was not revoked.
    fn in_scope(&self, addr: SocketAddr) -> bool {
        !self.is_revoked()
            && self
                .scope
                .as_ref()
                .is_none_or(|s| s.allow.is_empty() || s.allow.iter().any(|a| a.contains(addr)))
    }

    /// The node's rule alone.
    fn permits_node(&self, addr: SocketAddr, plain: bool) -> bool {
        // The blocked ports apply inside an opened range too.
        if !self.permits_port(addr.port()) {
            return false;
        }
        if self.allow.iter().any(|a| a.contains(addr)) {
            return true;
        }
        !plain && is_public(addr.ip())
    }

    fn permits_port(&self, port: u16) -> bool {
        !BAD_PORTS.contains(&port) || self.allow_ports.contains(&port)
    }

    /// The TLS client configuration: public roots plus `--outbound-ca`.
    pub(crate) fn tls_config(&self) -> Result<Arc<rustls::ClientConfig>, String> {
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
    }

    /// Resolves `host` (bounded by the node's lookup budget), keeps the
    /// addresses this policy allows, and connects to the first that
    /// answers before `deadline`. Returns the stream and the address it
    /// was checked for ([`Checked`]), where the cancel request (or `KILL
    /// QUERY`) of the same connection goes without a second lookup, and
    /// through this policy again.
    pub(crate) async fn connect(
        &self,
        host: &str,
        port: u16,
        plain: bool,
        deadline: tokio::time::Instant,
    ) -> Result<(TcpStream, Checked), ConnectFailure> {
        let allowed = self.allowed_addresses(host, port, plain, deadline).await?;
        let mut last = ConnectFailure::Failed;
        for (i, &addr) in allowed.iter().enumerate() {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break;
            }
            // An equal share of the time left for each address, so one
            // that never answers cannot spend the whole deadline.
            let left = u32::try_from(allowed.len() - i).unwrap_or(u32::MAX);
            let until = now + (deadline - now) / left;
            // The check is on this address, and this address is what the
            // socket connects to: nothing resolves the name again. Made
            // again for each address, in every build: a revocation (#627)
            // while an earlier one was tried stops here.
            if !self.permits(addr, plain) {
                return Err(ConnectFailure::Refused);
            }
            match tokio::time::timeout_at(until, TcpStream::connect(addr)).await {
                Ok(Ok(stream)) => {
                    // Revoked while the socket opened: closed unused.
                    if !self.permits(addr, plain) {
                        return Err(ConnectFailure::Refused);
                    }
                    let _ = stream.set_nodelay(true);
                    let checked = Checked {
                        addr,
                        plain,
                        policy: self.clone(),
                    };
                    return Ok((stream, checked));
                }
                Ok(Err(_)) | Err(_) => last = ConnectFailure::Failed,
            }
        }
        Err(last)
    }

    /// Whether `host` has an address this policy allows, resolved as
    /// [`Self::connect`] resolves it: the check before a node a server
    /// named (a cluster's redirect, a sentinel's primary) is dialled, so
    /// that it answers `not-allowed`. The connect checks the
    /// address it dials again. Says which rule refused: the node's, or
    /// only the binding's own `allow-connection`.
    pub(crate) async fn admission(
        &self,
        host: &str,
        port: u16,
        plain: bool,
        deadline: tokio::time::Instant,
    ) -> Admission {
        match self.allowed_addresses(host, port, plain, deadline).await {
            Ok(_) => Admission::Admitted,
            Err(ConnectFailure::OutsideBinding) => Admission::OutsideBinding,
            Err(_) => Admission::Outside,
        }
    }

    /// `host`'s addresses (an IP literal as it is; a name resolved,
    /// bounded by the node's lookup budget) that this policy allows, at
    /// most [`MAX_ADDRESSES`], never none: `OutsideBinding` when the
    /// node's rule allows one and the binding's own set none, `Refused`
    /// when the node's rule allows none.
    async fn allowed_addresses(
        &self,
        host: &str,
        port: u16,
        plain: bool,
        deadline: tokio::time::Instant,
    ) -> Result<Vec<SocketAddr>, ConnectFailure> {
        let addrs: Vec<SocketAddr> = if let Ok(ip) = host.parse::<IpAddr>() {
            vec![SocketAddr::new(ip, port)]
        } else {
            let permit =
                tokio::time::timeout_at(deadline, Arc::clone(&self.lookups).acquire_owned())
                    .await
                    .map_err(|_| ConnectFailure::Failed)?
                    .map_err(|_| ConnectFailure::Failed)?;
            let name = host.to_owned();
            let resolver = self.resolver.clone();
            let lookup = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                match resolver {
                    Some(r) => r(&name, port),
                    None => std::net::ToSocketAddrs::to_socket_addrs(&(name.as_str(), port))
                        .map(Iterator::collect),
                }
            });
            tokio::time::timeout_at(deadline, lookup)
                .await
                .map_err(|_| ConnectFailure::Failed)?
                .map_err(|_| ConnectFailure::Failed)?
                .map_err(|_| ConnectFailure::Failed)?
        };
        let node: Vec<SocketAddr> = addrs
            .iter()
            .copied()
            .filter(|a| self.permits_node(*a, plain))
            .collect();
        if node.is_empty() {
            return Err(ConnectFailure::Refused);
        }
        let allowed: Vec<SocketAddr> = node
            .into_iter()
            .filter(|a| self.in_scope(*a))
            .take(MAX_ADDRESSES)
            .collect();
        if allowed.is_empty() {
            return Err(ConnectFailure::OutsideBinding);
        }
        Ok(allowed)
    }
}

/// What [`ConnectPolicy::admission`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Admission {
    /// An address of the name is allowed.
    Admitted,
    /// The node's policy allows none.
    Outside,
    /// The node's policy allows one, the binding's `allow-connection`
    /// none.
    OutsideBinding,
}

/// A listener whose accept queue is full, so a connect to it stays under
/// way (its SYN dropped, retried a second later) until [`Stalled::release`]
/// empties the queue: what lets a test revoke a policy while a connect is
/// in flight (#627).
#[cfg(test)]
pub(crate) mod stall {
    #![allow(clippy::unwrap_used, clippy::panic)]

    use std::net::SocketAddr;
    use std::time::Duration;

    use tokio::io::AsyncReadExt;
    use tokio::net::{TcpListener, TcpStream};

    pub(crate) struct Stalled {
        pub(crate) addr: SocketAddr,
        listener: TcpListener,
        _fillers: Vec<TcpStream>,
    }

    /// A loopback listener with a full accept queue.
    pub(crate) async fn stalled() -> Stalled {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(1).unwrap();
        let addr = listener.local_addr().unwrap();
        let mut fillers = Vec::new();
        for _ in 0..16 {
            match tokio::time::timeout(Duration::from_millis(300), TcpStream::connect(addr)).await {
                Ok(Ok(s)) => fillers.push(s),
                // The queue is full: this connect would wait.
                _ => break,
            }
        }
        Stalled {
            addr,
            listener,
            _fillers: fillers,
        }
    }

    impl Stalled {
        /// Empties the queue and takes every connection that arrives for
        /// `for_`: the bytes each one sent, at most 4 KiB, read until it
        /// closes or for `for_`. The fillers send nothing.
        pub(crate) async fn release(self, for_: Duration) -> Vec<Vec<u8>> {
            let until = tokio::time::Instant::now() + for_;
            let mut reads = Vec::new();
            while let Ok(Ok((mut s, _))) =
                tokio::time::timeout_at(until, self.listener.accept()).await
            {
                reads.push(tokio::spawn(async move {
                    let mut got = Vec::new();
                    let mut buf = [0u8; 4096];
                    while let Ok(Ok(n)) = tokio::time::timeout_at(until, s.read(&mut buf)).await {
                        if n == 0 || got.len() > 4096 {
                            break;
                        }
                        got.extend_from_slice(&buf[..n]);
                    }
                    got
                }));
            }
            let mut out = Vec::new();
            for r in reads {
                out.push(r.await.unwrap());
            }
            out
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)]

    use super::*;

    #[tokio::test]
    async fn a_revocation_during_a_connect_stops_at_the_next_address() {
        // #627: the first address does not answer; the policy is revoked
        // while its connect waits. The second address is checked again
        // before it is dialled, and never is (in release builds too).
        let stuck = stall::stalled().await;
        let (next, next_addr) = listener().await;
        let both = [stuck.addr, next_addr];
        let policy = ConnectPolicy::allowing(vec!["127.0.0.0/8".parse().unwrap()])
            .resolving_with(move |_, _| Ok(both.to_vec()))
            .scoped("main", &[]);
        let dialling = {
            let policy = policy.clone();
            tokio::spawn(async move {
                let deadline = tokio::time::Instant::now() + Duration::from_millis(1_200);
                policy.connect("db", 0, true, deadline).await.map(|_| ())
            })
        };
        tokio::time::sleep(Duration::from_millis(200)).await;
        policy.revoke();
        assert_eq!(dialling.await.unwrap(), Err(ConnectFailure::Refused));
        assert!(!accepted(&next).await, "the next address was dialled");
        drop(stuck);
    }

    #[tokio::test]
    async fn a_socket_that_opens_after_a_revocation_is_closed_unused() {
        // #627: the connect was under way when the policy was revoked; the
        // socket that opens after is dropped, for a connect and for a
        // checked address dialled again (a cancel, a `KILL QUERY`).
        for through_checked in [false, true] {
            let stuck = stall::stalled().await;
            let policy =
                ConnectPolicy::allowing(vec!["127.0.0.0/8".parse().unwrap()]).scoped("main", &[]);
            let addr = stuck.addr;
            let dialling = {
                let policy = policy.clone();
                tokio::spawn(async move {
                    if through_checked {
                        Checked::under(&policy, addr, true).dial().await.map(|_| ())
                    } else {
                        let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
                        policy
                            .connect("127.0.0.1", addr.port(), true, deadline)
                            .await
                            .map(|_| ())
                    }
                })
            };
            tokio::time::sleep(Duration::from_millis(200)).await;
            policy.revoke();
            let reads = stuck.release(Duration::from_millis(2_500)).await;
            assert_eq!(
                dialling.await.unwrap(),
                Err(ConnectFailure::Refused),
                "checked: {through_checked}"
            );
            assert!(reads.iter().all(Vec::is_empty), "{reads:?}");
        }
    }

    /// A loopback listener: private, so reachable only through an
    /// `--allow-connection` range.
    async fn listener() -> (tokio::net::TcpListener, SocketAddr) {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        (l, addr)
    }

    /// Whether `l` accepts a connection within a short while.
    async fn accepted(l: &tokio::net::TcpListener) -> bool {
        tokio::time::timeout(Duration::from_millis(200), l.accept())
            .await
            .is_ok()
    }

    #[tokio::test]
    async fn a_checked_address_is_dialled_through_the_policy_again() {
        let (l, addr) = listener().await;
        let open = ConnectPolicy::allowing(vec![addr.to_string().parse().unwrap()]);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let (_first, checked) = open
            .connect(&addr.ip().to_string(), addr.port(), true, deadline)
            .await
            .unwrap();
        assert!(accepted(&l).await);
        assert_eq!(checked.addr(), addr);
        assert!(!format!("{checked:?}").contains(&addr.port().to_string()));
        // Allowed: the second connection (a cancel's) reaches the server.
        let _second = checked.dial().await.unwrap();
        assert!(accepted(&l).await);
    }

    #[tokio::test]
    async fn a_dial_the_policy_does_not_permit_opens_no_socket() {
        // #597: a second connection to a server dialled outside the policy
        // would reach whatever address it holds. A private address under a
        // policy without its range, plain TCP to a public address and a
        // blocked port inside an opened range are refused before any
        // socket opens.
        let (l, addr) = listener().await;
        let closed = Checked::under(&ConnectPolicy::default(), addr, false);
        assert_eq!(closed.dial().await.unwrap_err(), ConnectFailure::Refused);
        assert!(!accepted(&l).await);
        let plain_public = Checked::under(
            &ConnectPolicy::default(),
            SocketAddr::from(([1, 1, 1, 1], 5432)),
            true,
        );
        assert_eq!(
            plain_public.dial().await.unwrap_err(),
            ConnectFailure::Refused
        );
        let range: AllowConnection = "127.0.0.0/8".parse().unwrap();
        let blocked = Checked::under(
            &ConnectPolicy::allowing(vec![range]),
            SocketAddr::from(([127, 0, 0, 1], 25)),
            true,
        );
        assert_eq!(blocked.dial().await.unwrap_err(), ConnectFailure::Refused);
    }

    #[tokio::test]
    async fn a_binding_scope_only_narrows_the_node_policy() {
        // #627: the node opens the loopback range; the binding allows one
        // of the two servers in it. The other is refused before any
        // socket opens, and named as the binding's refusal.
        let (inside, inside_addr) = listener().await;
        let (outside, outside_addr) = listener().await;
        let node = ConnectPolicy::allowing(vec!["127.0.0.0/8".parse().unwrap()]);
        let scope: AllowConnection = format!("[127.0.0.1/32]:{}", inside_addr.port())
            .parse()
            .unwrap();
        let binding = node.scoped("main", &[scope]);
        assert_eq!(binding.scope_binding(), Some("main"));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let e = binding
            .connect("127.0.0.1", outside_addr.port(), true, deadline)
            .await
            .unwrap_err();
        assert_eq!(e, ConnectFailure::OutsideBinding);
        assert_eq!(e.label(), "refused");
        assert!(e.hint().contains("allow-connection"), "{}", e.hint());
        assert!(
            !accepted(&outside).await,
            "a server outside the binding was dialled"
        );
        assert_eq!(
            binding
                .admission("127.0.0.1", outside_addr.port(), true, deadline)
                .await,
            Admission::OutsideBinding
        );
        // The node's own policy still reaches it.
        let _ = node
            .connect("127.0.0.1", outside_addr.port(), true, deadline)
            .await
            .unwrap();
        assert!(accepted(&outside).await);
        // The one inside the binding's set opens, and its second
        // connection (a cancel's) is dialled under the binding again.
        let (_c, checked) = binding
            .connect("127.0.0.1", inside_addr.port(), true, deadline)
            .await
            .unwrap();
        assert!(accepted(&inside).await);
        let _second = checked.dial().await.unwrap();
        assert!(accepted(&inside).await);
        let stray = Checked::under(&binding, outside_addr, true);
        assert_eq!(stray.dial().await.unwrap_err(), ConnectFailure::Refused);
        assert!(!accepted(&outside).await);
        // An empty set narrows nothing.
        assert!(!node.scoped("main", &[]).narrowed());
    }

    #[tokio::test]
    async fn a_binding_scope_never_widens_the_node_policy() {
        // #627: a binding's entry opens no private range, no blocked port
        // and no plain TCP the node refuses: those stay the node's
        // refusal, not the binding's.
        let (l, addr) = listener().await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let all: AllowConnection = "0.0.0.0/0".parse().unwrap();
        let closed = ConnectPolicy::default().scoped("main", &[all]);
        let e = closed
            .connect(&addr.ip().to_string(), addr.port(), true, deadline)
            .await
            .unwrap_err();
        assert_eq!(e, ConnectFailure::Refused);
        assert!(!accepted(&l).await);
        assert!(!closed.permits(SocketAddr::from(([1, 1, 1, 1], 5432)), true));
        let opened = ConnectPolicy::allowing(vec!["127.0.0.0/8".parse().unwrap()])
            .scoped("main", &["127.0.0.0/8".parse().unwrap()]);
        assert!(!opened.permits(SocketAddr::from(([127, 0, 0, 1], 25)), true));
    }

    #[tokio::test]
    async fn a_name_keeps_only_its_addresses_inside_the_binding() {
        // #627: a name that resolves to an address inside the binding's set
        // and one outside it dials only the one inside, whatever the order
        // the resolver gives.
        let (inside, inside_addr) = listener().await;
        let (outside, outside_addr) = listener().await;
        let both = [outside_addr, inside_addr];
        let node = ConnectPolicy::allowing(vec!["127.0.0.0/8".parse().unwrap()])
            .resolving_with(move |_, _| Ok(both.to_vec()));
        let scope: AllowConnection = format!("[127.0.0.1/32]:{}", inside_addr.port())
            .parse()
            .unwrap();
        let binding = node.scoped("main", &[scope]);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let (_c, checked) = binding.connect("db", 0, true, deadline).await.unwrap();
        assert_eq!(checked.addr(), inside_addr);
        assert!(accepted(&inside).await);
        assert!(!accepted(&outside).await);
        assert_eq!(
            binding.admission("db", 0, true, deadline).await,
            Admission::Admitted
        );
    }

    #[tokio::test]
    async fn a_revoked_policy_and_its_clones_open_nothing() {
        // #627: a pool whose binding's list changed is revoked; whatever
        // holds a clone of its policy (a cancel's checked address, a
        // sentinel question) opens no socket. Another pool's is untouched.
        let (l, addr) = listener().await;
        let node = ConnectPolicy::allowing(vec!["127.0.0.0/8".parse().unwrap()]);
        let old = node.scoped("main", &[]);
        let held = old.clone();
        let checked = Checked::under(&old, addr, true);
        let new = node.scoped("main", &[]);
        old.revoke();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        assert!(
            held.connect("127.0.0.1", addr.port(), true, deadline)
                .await
                .is_err()
        );
        assert_eq!(checked.dial().await.unwrap_err(), ConnectFailure::Refused);
        assert!(!accepted(&l).await);
        let _ = new
            .connect("127.0.0.1", addr.port(), true, deadline)
            .await
            .unwrap();
        assert!(accepted(&l).await);
    }

    #[test]
    fn an_entry_has_one_spelling_on_a_manifest_line() {
        for (text, canonical) in [
            ("10.0.0.0/24", true),
            ("[10.0.0.5/32]:6379", true),
            ("[fd00::/8]:5432", true),
            ("fd00::/8", true),
            ("10.0.0.5", false),
            ("10.0.0.5/24", false),
            ("10.0.0.5/32:6379", false),
            ("10.0.0.5:6379", false),
            ("[fd00::1/8]:5432", false),
        ] {
            let entry: AllowConnection = text.parse().unwrap();
            assert_eq!(entry.is_canonical(text), canonical, "{text}");
        }
    }
}
