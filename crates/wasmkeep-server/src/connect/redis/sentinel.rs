//! Redis and Valkey through Sentinel (`mode = "sentinel"` and `master` on
//! a binding; ADR 0032, section 4 and the amendment of 2026-12-12).
//!
//! The URL's hosts are sentinels. The binding's primary is the address
//! the sentinels give for the name the binding names:
//!
//! - **Asked in order.** Before a call, unless the binding already knows
//!   its primary, the sentinels are asked one after another
//!   (`SENTINEL get-master-addr-by-name <master>`), each over a connection
//!   of its own that the connection policy checked, with the URL's
//!   credentials and TLS; the first that names a primary the policy
//!   admits is followed. One call asks at a time; the others wait for its
//!   answer.
//! - **Every address a sentinel names is checked** against the connection
//!   policy before anything is sent to it (its name resolved, at least one
//!   address allowed): an answer outside it is never followed, and when no
//!   sentinel named an admitted primary the call answers `not-allowed`.
//!   The connect then checks the address it dials again, as for every
//!   connection. No address a sentinel gives reaches the guest, a log line
//!   or a metric.
//! - **The primary is confirmed.** A new connection asks its server
//!   `ROLE` in its handshake and is kept only on a primary; a pooled one
//!   asks again before a call once its last answer is a second old
//!   ([`ROLE_RECHECK`]). A connection that meets `READONLY` (its server
//!   became a replica) or a role other than primary is closed, never
//!   reused, and the sentinels are asked again. So is every idle
//!   connection to an address that is no longer the primary.
//! - **Asked again.** After a call that met trouble (a connect that
//!   failed, a connection that broke, a timeout), and every
//!   [`REFRESH`] in the background while calls come, so a failover the
//!   old primary does not show (it still answers as a primary for a
//!   while) moves the binding within seconds. At most one question at a
//!   time per binding, and after trouble at most one every [`RETRY`].
//!
//! Commands are sent as to one server: a command, a pipeline and an atomic
//! block behave as without a mode. A call cut by a failover after a byte
//! left answers `unknown-outcome`, before `unavailable`; a `READONLY`
//! reply is the server's error (the command did not run) and is never
//! sent again, since a script's own error can read the same after it
//! wrote.

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;
use wasmkeep_wit::wasmkeep::connect::redis::Node;

use super::super::Failure;
use super::super::endpoints::{Endpoints, Fit};
use super::super::policy::{Admission, ConnectFailure, ConnectPolicy, Gated};
use super::super::pool::{Answer, Conn, Link, Work};
use super::Startup;
use crate::secrets::{ConnectionUrl, Endpoint};

/// How long a connection's last `ROLE` answer holds before a call asks
/// again.
pub(crate) const ROLE_RECHECK: Duration = Duration::from_secs(1);

/// How often the sentinels are asked again while calls come and all is
/// well (in the background: no call waits for it).
pub(crate) const REFRESH: Duration = Duration::from_secs(2);

/// After trouble, the sentinels are asked at most this often.
pub(crate) const RETRY: Duration = Duration::from_millis(250);

/// The budget of a sentinel's answer: an address and a port.
pub(crate) const ANSWER_BUDGET: (u64, u64) = (8, 1024);

/// The budget of a `ROLE` answer: a primary lists its replicas.
pub(crate) const ROLE_BUDGET: (u64, u64) = (4096, 256 << 10);

/// How long a background question may take.
const BACKGROUND: Duration = Duration::from_secs(5);

/// What a call answers when its connection's server is no longer the
/// primary: nothing of it was sent.
pub(crate) const NOT_PRIMARY: &str =
    "the server is no longer the primary: nothing of the call was sent";

/// What a call answers when no sentinel named a primary the connection
/// policy admits, and one named one outside it.
pub(crate) const OUTSIDE: &str =
    "a sentinel named a primary outside the connections this node allows";

/// What a call answers when no sentinel named a primary.
pub(crate) const NO_PRIMARY: &str = "no sentinel named the primary: nothing of the call was sent";

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// What a sentinel binding knows of its primary.
#[derive(Default)]
struct State {
    /// The primary the sentinels last named, admitted by the policy.
    at: Option<Endpoint>,
    /// When the sentinels were last asked.
    asked: Option<Instant>,
    /// A call met trouble since: asked again before the next call.
    suspect: bool,
    /// The last question found only primaries outside the policy (or
    /// could reach no sentinel inside the binding's own set), and which
    /// rule refused.
    outside: Option<Outside>,
    /// A background question is running.
    refreshing: bool,
}

/// A sentinel binding's primary: the name it asks for, its sentinels,
/// and what they said.
pub(crate) struct Primary {
    master: Arc<str>,
    sentinels: Vec<Endpoint>,
    state: Mutex<State>,
    /// One question at a time.
    asking: tokio::sync::Mutex<()>,
}

impl std::fmt::Debug for Primary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Primary(..)")
    }
}

/// Which rule kept the binding from a primary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outside {
    /// The node's policy refused every primary named.
    Node,
    /// The binding's own `allow-connection` refused a primary named
    /// (#627).
    Binding,
    /// The binding's own `allow-connection` refused the sentinels: none
    /// was asked, and no other answered (#627).
    Sentinels,
}

/// What asking the sentinels gave.
#[derive(Debug, PartialEq)]
enum Asked {
    /// A primary the policy admits.
    Primary(Endpoint),
    /// Only primaries outside the policy, or only sentinels outside the
    /// binding's own set.
    Outside(Outside),
    /// No sentinel answered with a primary.
    Nothing,
    /// The node had no socket to ask with.
    Busy,
}

impl Primary {
    fn new(sentinels: Vec<Endpoint>, master: Arc<str>) -> Self {
        Self {
            master,
            sentinels,
            state: Mutex::default(),
            asking: tokio::sync::Mutex::new(()),
        }
    }

    /// A connection found its server is not the primary, or a call met
    /// trouble: the sentinels are asked again before the next call.
    pub(crate) fn suspect(&self) {
        lock(&self.state).suspect = true;
    }

    /// Does this connection still point to the primary?
    pub(super) fn is_current(&self, at: Option<&Endpoint>) -> bool {
        at.is_some() && lock(&self.state).at.as_ref() == at
    }

    /// The primary the sentinels last named, if any.
    fn current(&self) -> Option<Endpoint> {
        lock(&self.state).at.clone()
    }

    /// What a call answers from what is known now. `binding` names the
    /// binding whose own `allow-connection` narrows its policy, if any.
    fn answer(state: &State, binding: Option<&str>) -> Result<(), Failure> {
        let binding = binding.unwrap_or_default();
        match (&state.at, state.outside) {
            (Some(_), _) => Ok(()),
            (None, Some(Outside::Node)) => Err(Failure::NotAllowed(OUTSIDE.into())),
            (None, Some(Outside::Binding)) => Err(Failure::NotAllowed(
                super::super::pool::outside_binding(binding, "a sentinel named a primary"),
            )),
            (None, Some(Outside::Sentinels)) => Err(Failure::NotAllowed(
                super::super::pool::outside_binding(binding, "its URL names sentinels"),
            )),
            (None, None) => Err(Failure::Unavailable(NO_PRIMARY.into())),
        }
    }

    #[cfg(test)]
    pub(super) fn name_primary(&self, at: Endpoint) {
        self.record(Asked::Primary(at), Instant::now());
    }

    fn record(&self, asked: Asked, at: Instant) {
        let mut state = lock(&self.state);
        match asked {
            Asked::Primary(p) => {
                state.at = Some(p);
                state.outside = None;
                state.suspect = false;
            }
            Asked::Outside(why) => {
                // Never followed: what was known before is dropped too.
                state.at = None;
                state.outside = Some(why);
                state.suspect = false;
            }
            // Nothing said: what was known stands, and is asked about
            // again after trouble.
            Asked::Nothing | Asked::Busy => {}
        }
        state.asked = Some(at);
    }

    /// Makes sure the binding knows a primary before a call: known and
    /// trusted, the call goes on (and a background question starts when
    /// the last is [`REFRESH`] old); otherwise the call asks, or waits
    /// for the question already running.
    async fn ensure(self: &Arc<Self>, ask: &Ask<'_>) -> Result<(), Failure> {
        let now = Instant::now();
        {
            let mut state = lock(&self.state);
            if state.at.is_some() && !state.suspect {
                if !state.refreshing && state.asked.is_none_or(|t| now - t >= REFRESH) {
                    state.refreshing = true;
                    self.refresh(ask);
                }
                return Ok(());
            }
        }
        let Ok(_turn) = tokio::time::timeout_at(ask.end, self.asking.lock()).await else {
            return Err(Failure::Unavailable("no connection in time".into()));
        };
        {
            let state = lock(&self.state);
            // Asked while this call waited, or asked less than [`RETRY`]
            // ago, whatever the answer (none included): that answer
            // stands, so calls never ask the sentinels faster than that.
            let fresh = state.asked.is_some_and(|t| t >= now);
            let recent = state.asked.is_some_and(|t| now - t < RETRY);
            if fresh || recent {
                return Self::answer(&state, ask.policy.scope_binding());
            }
        }
        let asked = self.ask(ask.policy, ask.url, ask.end).await;
        let busy = asked == Asked::Busy;
        self.record(asked, Instant::now());
        if busy {
            return Err(Failure::Unavailable("node busy".into()));
        }
        Self::answer(&lock(&self.state), ask.policy.scope_binding())
    }

    /// Asks the sentinels in the background, under its own deadline.
    fn refresh(self: &Arc<Self>, ask: &Ask<'_>) {
        let (me, policy, url) = (Arc::clone(self), ask.policy.clone(), ask.url.clone());
        tokio::spawn(async move {
            {
                let _turn = me.asking.lock().await;
                let asked = me.ask(&policy, &url, Instant::now() + BACKGROUND).await;
                me.record(asked, Instant::now());
            }
            lock(&me.state).refreshing = false;
        });
    }

    /// Asks the sentinels in the URL's order, an equal share of the time
    /// left each, until one names a primary the policy admits.
    async fn ask(&self, policy: &ConnectPolicy, url: &ConnectionUrl, end: Instant) -> Asked {
        // A socket of the node's connector budget, held while asking.
        let Ok(_socket) = Arc::clone(&policy.sockets).try_acquire_owned() else {
            return Asked::Busy;
        };
        let mut outside: Option<Outside> = None;
        let mut sentinels_outside = 0usize;
        for (i, sentinel) in self.sentinels.iter().enumerate() {
            let now = Instant::now();
            if now >= end {
                break;
            }
            let left = u32::try_from(self.sentinels.len() - i).unwrap_or(u32::MAX);
            let until = now + (end - now) / left;
            // A sentinel gets the URL's credentials too: dialled under
            // the binding's own set as well (#627), never asked outside it.
            let tcp = match policy
                .connect(&sentinel.host, sentinel.port, url.plain, until)
                .await
            {
                // Every write to it checks the address again (#627): a
                // revocation since the socket opened stops `AUTH`.
                Ok((tcp, checked)) => Gated::new(tcp, &checked).0,
                Err(ConnectFailure::OutsideBinding) => {
                    sentinels_outside += 1;
                    continue;
                }
                Err(_) => continue,
            };
            let Some(at) = self.ask_one(policy, url, sentinel, tcp, until).await else {
                continue;
            };
            // Checked before anything is sent to it, never followed
            // outside the policy (the binding's own set included).
            match policy.admission(&at.host, at.port, url.plain, end).await {
                Admission::Admitted => return Asked::Primary(at),
                Admission::OutsideBinding => outside = Some(Outside::Binding),
                Admission::Outside => {
                    outside.get_or_insert(Outside::Node);
                }
            }
        }
        match outside {
            Some(why) => Asked::Outside(why),
            None if sentinels_outside > 0 && sentinels_outside == self.sentinels.len() => {
                Asked::Outside(Outside::Sentinels)
            }
            None => Asked::Nothing,
        }
    }

    /// One sentinel's answer on `tcp`, a connection the policy opened to
    /// it: the primary it names, or `None` (TLS or the credentials
    /// refused, it does not know the name, or it answered something
    /// else). Its connection is closed after the answer.
    async fn ask_one(
        &self,
        policy: &ConnectPolicy,
        url: &ConnectionUrl,
        sentinel: &Endpoint,
        tcp: Gated<tokio::net::TcpStream>,
        until: Instant,
    ) -> Option<Endpoint> {
        let tls = if url.plain {
            None
        } else {
            let config = policy.tls_config().ok()?;
            let name = match sentinel.host.parse::<std::net::IpAddr>() {
                Ok(ip) => rustls::pki_types::ServerName::from(ip),
                Err(_) => rustls::pki_types::ServerName::try_from(sentinel.host.clone()).ok()?,
            };
            Some((config, name))
        };
        let io = tokio::time::timeout_at(until, super::secure(tcp, tls.as_ref()))
            .await
            .ok()?
            .ok()?;
        let startup = Startup {
            user: &url.user,
            password: &url.password,
            db: "0",
            at: sentinel,
            cluster: None,
            sentinel: None,
            sentinel_auth: true,
        };
        let mut conn = tokio::time::timeout_at(until, super::Conn::start(io, &startup))
            .await
            .ok()?
            .ok()?;
        let answer = tokio::time::timeout_at(until, conn.ask_sentinel(&self.master))
            .await
            .ok()?
            .ok()?
            .ok()?;
        master_address(&answer).ok().flatten()
    }
}

/// A sentinel's answer to `SENTINEL get-master-addr-by-name`: the
/// primary's address and port (`Some`), nil for a name it does not
/// monitor (`None`), or an error for anything else. The address is a
/// name or an IP literal: nothing that could be read as another part of
/// a URL.
pub(crate) fn master_address(nodes: &[Node]) -> Result<Option<Endpoint>, ()> {
    match nodes {
        [Node::Nil] | [Node::Array(0)] => Ok(None),
        [Node::Array(2), Node::Bulk(host), Node::Bulk(port)] => {
            let host = std::str::from_utf8(host).map_err(|_| ())?;
            let port = std::str::from_utf8(port).map_err(|_| ())?;
            let port: u16 = port.parse().map_err(|_| ())?;
            let ok_host = (1..=253).contains(&host.len())
                && host
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b':' | b'_'))
                && !host.starts_with(['-', '.']);
            if port == 0 || !ok_host {
                return Err(());
            }
            // A `:` only in an IPv6 literal.
            if host.contains(':') && host.parse::<std::net::Ipv6Addr>().is_err() {
                return Err(());
            }
            Ok(Some(Endpoint {
                host: host.to_owned(),
                port,
            }))
        }
        _ => Err(()),
    }
}

/// Whether a `ROLE` answer is a primary's: an array whose first element
/// is `master` (or `primary`).
pub(crate) fn is_primary_role(nodes: &[Node]) -> bool {
    match nodes {
        [Node::Array(n), Node::Bulk(role), ..] if *n >= 1 => {
            role.eq_ignore_ascii_case(b"master") || role.eq_ignore_ascii_case(b"primary")
        }
        _ => false,
    }
}

/// Whether a sentinel's answer to `AUTH` says it has no password at all
/// (Redis and Valkey: "AUTH ... called without any password configured
/// for the default user"): it is then asked without one.
pub(crate) fn no_password(error: &str) -> bool {
    error.starts_with("ERR") && error.contains("without any password configured")
}

/// A sentinel binding's [`Endpoints`]: every call to the primary the
/// sentinels named.
pub(crate) struct Sentinel {
    primary: Arc<Primary>,
}

impl Sentinel {
    pub(crate) fn new(url: &ConnectionUrl, master: Arc<str>) -> Self {
        Self {
            primary: Arc::new(Primary::new(url.hosts.clone(), master)),
        }
    }
}

impl Endpoints for Sentinel {
    /// The primary alone: never a host of the URL, which are sentinels
    /// and get no data command and no data credentials beyond their own
    /// question.
    fn to_try(&self, _: &ConnectionUrl, _: &Work) -> Vec<Endpoint> {
        self.primary.current().into_iter().collect()
    }

    fn fit(&self, conn: &Conn, _: &Work) -> Fit {
        if let Link::Redis(c) = &conn.link
            && c.on_replica()
        {
            return Fit::Close;
        }
        match self.primary.current() {
            Some(at) if at == conn.at => Fit::Use,
            // A failover since, or no primary the policy admits: the old
            // primary's connections go.
            _ => Fit::Close,
        }
    }

    /// A connection opened to the primary the sentinels name now: one
    /// whose connect began before they named another is closed.
    fn accept(&self, conn: &Conn, _: usize) -> bool {
        self.primary.current().as_ref() == Some(&conn.at)
    }

    fn sentinel(&self) -> Option<&Arc<Primary>> {
        Some(&self.primary)
    }
}

/// What asking the sentinels needs: the policy that checks every address,
/// the URL (credentials, TLS) and when the call must end.
pub(crate) struct Ask<'a> {
    pub(crate) policy: &'a ConnectPolicy,
    pub(crate) url: &'a ConnectionUrl,
    pub(crate) end: Instant,
}

/// One call to a sentinel binding: the primary made known (asked of the
/// sentinels when it is not), then the call through `call` (a checkout of
/// the binding's pool and the call's run). A call that met trouble on
/// the primary has the sentinels asked again before the next.
pub(crate) async fn run<F, Fut>(
    primary: &Arc<Primary>,
    ask: Ask<'_>,
    call: F,
) -> Result<Answer, Failure>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<Answer, Failure>>,
{
    primary.ensure(&ask).await?;
    let answer = call().await;
    if matches!(
        answer,
        Err(Failure::Unavailable(_) | Failure::Unknown(_) | Failure::Timeout)
    ) {
        primary.suspect();
    }
    answer
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    fn bulk(s: &str) -> Node {
        Node::Bulk(s.as_bytes().to_vec())
    }

    #[test]
    fn a_sentinel_answer_is_an_address_and_a_port_or_nothing() {
        let at = master_address(&[Node::Array(2), bulk("10.0.0.5"), bulk("6380")]).unwrap();
        assert_eq!(
            at,
            Some(Endpoint {
                host: "10.0.0.5".into(),
                port: 6380
            })
        );
        let at = master_address(&[Node::Array(2), bulk("redis-1.internal"), bulk("6379")]);
        assert_eq!(at.unwrap().unwrap().host, "redis-1.internal");
        let at = master_address(&[Node::Array(2), bulk("::1"), bulk("6379")]);
        assert_eq!(at.unwrap().unwrap().host, "::1");
        // A name it does not monitor.
        assert_eq!(master_address(&[Node::Nil]), Ok(None));
        for bad in [
            vec![Node::Array(2), bulk("10.0.0.5"), bulk("0")],
            vec![Node::Array(2), bulk("10.0.0.5"), bulk("70000")],
            vec![Node::Array(2), bulk("10.0.0.5"), bulk("x")],
            vec![Node::Array(2), bulk(""), bulk("6379")],
            vec![Node::Array(2), bulk("a@b"), bulk("6379")],
            vec![Node::Array(2), bulk("a/b"), bulk("6379")],
            vec![Node::Array(2), bulk("a:b"), bulk("6379")],
            vec![Node::Array(2), bulk("[::1]"), bulk("6379")],
            vec![Node::Array(2), bulk("-h"), bulk("6379")],
            vec![Node::Array(2), Node::Integer(1), bulk("6379")],
            vec![Node::Array(3), bulk("10.0.0.5"), bulk("6379"), bulk("x")],
            vec![Node::Status("OK".into())],
            vec![Node::Error("ERR no".into())],
        ] {
            assert!(master_address(&bad).is_err(), "{bad:?}");
        }
        let long = "a".repeat(254);
        assert!(master_address(&[Node::Array(2), bulk(&long), bulk("1")]).is_err());
    }

    #[test]
    fn a_role_is_a_primary_s_only_when_it_says_so() {
        assert!(is_primary_role(&[
            Node::Array(3),
            bulk("master"),
            Node::Integer(10),
            Node::Array(0),
        ]));
        assert!(!is_primary_role(&[
            Node::Array(5),
            bulk("slave"),
            bulk("10.0.0.5"),
            Node::Integer(6379),
            bulk("connected"),
            Node::Integer(10),
        ]));
        assert!(!is_primary_role(&[
            Node::Array(2),
            bulk("sentinel"),
            Node::Array(0)
        ]));
        assert!(!is_primary_role(&[Node::Nil]));
        assert!(!is_primary_role(&[]));
    }

    #[test]
    fn only_a_sentinel_without_a_password_is_asked_without_one() {
        assert!(no_password(
            "ERR AUTH <password> called without any password configured for the default user. \
             Are you sure your configuration is correct?"
        ));
        assert!(!no_password(
            "WRONGPASS invalid username-password pair or user is disabled."
        ));
        assert!(!no_password("ERR invalid password"));
    }

    fn at(host: &str) -> Endpoint {
        Endpoint {
            host: host.into(),
            port: 6379,
        }
    }

    /// What the sentinels said, and what a call answers from it.
    #[test]
    fn an_answer_outside_the_policy_is_never_kept() {
        let p = Primary::new(vec![at("s1")], Arc::from("m"));
        let t = Instant::now();
        assert!(matches!(
            Primary::answer(&lock(&p.state), None),
            Err(Failure::Unavailable(_))
        ));
        p.record(Asked::Primary(at("a")), t);
        assert_eq!(p.current(), Some(at("a")));
        assert_eq!(Primary::answer(&lock(&p.state), None), Ok(()));
        // No sentinel answered: what was known stands.
        p.suspect();
        p.record(Asked::Nothing, t);
        assert_eq!(p.current(), Some(at("a")));
        assert!(lock(&p.state).suspect);
        // Only an address outside the policy: dropped, and the calls are
        // refused, the old primary included.
        p.record(Asked::Outside(Outside::Node), t);
        assert_eq!(p.current(), None);
        assert!(matches!(
            Primary::answer(&lock(&p.state), None),
            Err(Failure::NotAllowed(e)) if e == OUTSIDE
        ));
        p.record(Asked::Primary(at("b")), t);
        assert_eq!(p.current(), Some(at("b")));
        assert!(!lock(&p.state).suspect);
    }
}
