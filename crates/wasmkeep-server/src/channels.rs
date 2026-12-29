//! Channels: several actors over one WebSocket (ADR 0050).
//!
//! A client offers the `wasmkeep.channels.v1` subprotocol on an upgrade
//! the app's front accepts; the socket then carries many channels, each a
//! subscription to one actor. To its actor a channel is a socket like any
//! other: it is opened as the front's hand-off is opened (ADR 0027), here
//! or relayed to the actor's owner, and the actor cannot tell.
//!
//! **Authorisation, in one place.** Accepting the socket authorises no
//! actor. Each `sub` goes through [`socket`]'s one entry point, in this
//! order: the path must be one the front's accept listed and never under
//! `/actor/` or `/_wasmkeep/` ([`Accept::may_name`]); the socket's and the
//! node's ceilings; the app's rate limits, charged as a `GET` of the path;
//! then the front, run on a request the host builds from the path, the
//! handshake's `Host` and `Origin`, and only the headers the front named
//! to keep, marked `x-wasmkeep-upgrade: channel`. Only the front's
//! hand-off opens a channel; any other answer refuses it.

pub(crate) mod frame;
mod leg;
mod socket;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use hyper::header::{HeaderMap, HeaderName, HeaderValue};

pub(crate) use leg::{Item, LegIn, LegServer, from_client};
pub(crate) use socket::{Handshake, accept as accept_socket};

/// What a handshake the front accepted leaves the socket; `front_deploy`
/// is the deploy of the front version that accepted it.
pub(crate) fn socket_handshake(
    headers: &HeaderMap,
    accept: Accept,
    peer: Option<crate::http::PeerAddress>,
    actors: &crate::ActorService,
    front_deploy: Option<std::sync::Arc<crate::env::Vars>>,
) -> Handshake {
    Handshake::of(headers, accept, peer, actors, front_deploy)
}

/// The subprotocol (a second version would be a second token).
pub(crate) const PROTOCOL: &str = "wasmkeep.channels.v1";
/// The largest message on a channel, as on any socket.
pub(crate) const MAX_MESSAGE: usize = crate::websocket::MAX_MESSAGE_BYTES;
/// The longest path a `sub` may name.
pub(crate) const MAX_PATH: usize = 8_192;
/// The longest close reason the protocol carries.
pub(crate) const MAX_REASON: usize = 123;
/// The most channels a socket may be configured for.
pub const MAX_CHANNELS_PER_SOCKET: usize = 256;
/// The front's answer accepting a channel socket: `v1`.
pub(crate) const ACCEPT: &str = "x-wasmkeep-channels";
/// A path a `sub` may name; one to eight times.
pub(crate) const ACCEPT_PATH: &str = "x-wasmkeep-channels-path";
/// Names of the handshake's headers shown to the front again at each `sub`.
pub(crate) const ACCEPT_KEEP: &str = "x-wasmkeep-channels-keep";
/// The most `channels-path` and `channels-keep` values.
const MAX_LISTED: usize = 8;

/// Channel limits and timings of one app's node (ADR 0050, section 6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChannelLimits {
    /// Channels per socket, pending and closing ones included: 32, at
    /// most [`MAX_CHANNELS_PER_SOCKET`]. Zero turns channels off on the
    /// node: the subprotocol is selected for nobody.
    pub per_socket: usize,
    /// Bytes one channel socket may hold queued toward its client, shared
    /// by its channels: 16 MiB. Each channel has a reserved share of it
    /// (this over `per_socket`).
    pub bytes_per_socket: usize,
    /// A socket with no channel for this long is closed (1000, `idle`).
    pub idle: Duration,
    /// A channel with messages waiting and no credit for this long is
    /// closed (1008, `stalled`).
    pub stalled: Duration,
    /// Grace from flushing `going` to closing (1012), rounded up to the
    /// whole seconds advertised on the wire.
    pub going: Duration,
    /// How often a socket checks for a drain, a new front and a stop.
    pub check_every: Duration,
    /// A relayed channel's buffer here: messages and bytes read from the
    /// owner and not yet written to the client.
    pub relay_buffer_messages: usize,
    pub relay_buffer_bytes: usize,
    /// The window the host gives each channel for the client's messages.
    pub inbound_bytes: u32,
    pub inbound_messages: u32,
}

impl Default for ChannelLimits {
    fn default() -> Self {
        Self {
            per_socket: 32,
            bytes_per_socket: 16 * 1024 * 1024,
            idle: Duration::from_secs(30),
            stalled: crate::http::WRITE_IDLE_TIMEOUT,
            going: Duration::from_secs(30),
            check_every: Duration::from_secs(1),
            relay_buffer_messages: 64,
            relay_buffer_bytes: 2 * 1024 * 1024,
            inbound_bytes: 65_536,
            inbound_messages: 16,
        }
    }
}

impl ChannelLimits {
    /// Whether this node selects the subprotocol at all.
    pub(crate) fn on(&self) -> bool {
        self.per_socket > 0
    }
    /// The channels a socket may hold, within the protocol's ceiling.
    pub(crate) fn max(&self) -> usize {
        self.per_socket.min(MAX_CHANNELS_PER_SOCKET)
    }
}

/// Whether a client's handshake offers the subprotocol.
pub(crate) fn offered(headers: &HeaderMap) -> bool {
    headers
        .get_all(hyper::header::SEC_WEBSOCKET_PROTOCOL)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|token| token.trim() == PROTOCOL)
}

/// The front's acceptance of a channel socket: the paths its `sub`s may
/// name and the handshake headers it wants again at each one.
#[derive(Debug, Clone)]
pub(crate) struct Accept {
    paths: Vec<crate::apps::limits::Policy>,
    keep: Vec<HeaderName>,
}

/// Headers a front may not ask to keep: they describe one connection, or
/// are the host's.
const NEVER_KEPT: &[&str] = &[
    "host",
    "origin",
    "connection",
    "upgrade",
    "content-length",
    "transfer-encoding",
    "te",
    "trailer",
    "keep-alive",
    "proxy-authorization",
    "proxy-authenticate",
    "proxy-connection",
    "sec-websocket-key",
    "sec-websocket-version",
    "sec-websocket-protocol",
    "sec-websocket-extensions",
    "sec-websocket-accept",
];

impl Accept {
    /// Reads the front's answer to a handshake marked `channels`: `None`
    /// when it does not accept (no `x-wasmkeep-channels`), `Err` when it
    /// accepts with a broken list.
    pub(crate) fn read(headers: &HeaderMap) -> Result<Option<Self>, &'static str> {
        let mut accept = headers.get_all(ACCEPT).iter();
        match (accept.next(), accept.next()) {
            (None, _) => return Ok(None),
            (Some(v), None) if v.as_bytes() == b"v1" => {}
            _ => return Err("x-wasmkeep-channels is not one v1"),
        }
        let paths = headers
            .get_all(ACCEPT_PATH)
            .iter()
            .map(|v| {
                let path = v.to_str().map_err(|_| "a channels path is not text")?;
                crate::apps::limits::Policy::parse(path, "ip", None, "1/s", 1).map_err(
                    |_| "a channels path is not an absolute path, or a prefix ending in /*",
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        if paths.is_empty() || paths.len() > MAX_LISTED {
            return Err("one to eight channels paths");
        }
        let keep = headers
            .get_all(ACCEPT_KEEP)
            .iter()
            .flat_map(|v| v.to_str().map(|v| v.split(',')).into_iter().flatten())
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(|name| {
                let name = HeaderName::from_bytes(name.to_ascii_lowercase().as_bytes())
                    .map_err(|_| "a channels-keep name is not a header name")?;
                if name.as_str().starts_with("x-wasmkeep-") || NEVER_KEPT.contains(&name.as_str()) {
                    return Err("a channels-keep name the host does not keep");
                }
                Ok(name)
            })
            .collect::<Result<Vec<_>, _>>()?;
        if keep.len() > MAX_LISTED {
            return Err("at most eight channels-keep names");
        }
        Ok(Some(Self { paths, keep }))
    }

    /// Whether a `sub` may name `path` (a path and query) on this socket:
    /// never under `/actor/` or `/_wasmkeep/`, and only within a path the
    /// front listed. Both are tested on the raw and on the resolved form
    /// (dot segments, escapes), with ADR 0036's matcher: closed if either
    /// form is closed, allowed only if both are allowed.
    pub(crate) fn may_name(&self, path: &str) -> bool {
        let path = path.split_once('?').map_or(path, |(p, _)| p);
        // Forms a front, a proxy or a file server may read otherwise than
        // the matcher: a backslash, an empty segment, an escaped slash or
        // backslash. Never needed by a path an app lists.
        let lower = path.to_ascii_lowercase();
        if path.contains('\\')
            || path.contains("//")
            || lower.contains("%2f")
            || lower.contains("%5c")
        {
            return false;
        }
        let closed = ["/actor", "/actor/*", "/_wasmkeep", "/_wasmkeep/*"]
            .iter()
            .filter_map(|p| crate::apps::limits::Policy::parse(p, "ip", None, "1/s", 1).ok());
        for rule in closed {
            if rule.matches("GET", path) {
                return false;
            }
        }
        // Allowed only when the raw form and the resolved form both are.
        self.paths
            .iter()
            .any(|rule| rule.matches_every_form("GET", path))
    }

    /// The handshake's headers the front named, as they came.
    pub(crate) fn kept(&self, handshake: &HeaderMap) -> HeaderMap {
        let mut out = HeaderMap::new();
        for name in &self.keep {
            for value in handshake.get_all(name) {
                out.append(name.clone(), value.clone());
            }
        }
        out
    }
}

/// The socket's allowance for what its channels queue toward the client
/// (ADR 0050, section 6): each channel may always queue its reserved share
/// (the allowance over the channel limit), and one message when it holds
/// nothing; past its share it takes from what is not reserved for a
/// channel that exists.
#[derive(Debug)]
pub(crate) struct Allowance {
    share: usize,
    total: usize,
    state: Mutex<AllowanceState>,
}

#[derive(Debug, Default)]
struct AllowanceState {
    /// Channels that exist (each reserves a share).
    channels: usize,
    /// Bytes channels hold past their shares.
    over: usize,
}

impl Allowance {
    pub(crate) fn new(total: usize, channels: usize) -> Arc<Self> {
        Arc::new(Self {
            share: total / channels.max(1),
            total,
            state: Mutex::default(),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, AllowanceState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// A channel's share, reserved until it is dropped.
    pub(crate) fn channel(self: &Arc<Self>) -> Arc<ChannelShare> {
        self.lock().channels += 1;
        Arc::new(ChannelShare {
            socket: Arc::clone(self),
            used: Mutex::new(0),
        })
    }
}

/// One channel's part of its socket's [`Allowance`].
#[derive(Debug)]
pub(crate) struct ChannelShare {
    socket: Arc<Allowance>,
    used: Mutex<usize>,
}

impl ChannelShare {
    /// Bytes the channel holds now.
    #[cfg(test)]
    pub(crate) fn used(&self) -> usize {
        *self.used.lock().unwrap_or_else(|p| p.into_inner())
    }
}

impl crate::socket_limits::ShareCharge for ChannelShare {
    fn charge(&self, n: usize) -> bool {
        // Even the first message must fit a channel data frame. A local
        // actor gets the usual send backpressure before it can queue it.
        if n > MAX_MESSAGE {
            return false;
        }
        let mut used = self.used.lock().unwrap_or_else(|p| p.into_inner());
        let mut socket = self.socket.lock();
        let share = self.socket.share;
        let before = used.saturating_sub(share);
        let after = (*used + n).saturating_sub(share);
        let pool = self
            .socket
            .total
            .saturating_sub(socket.channels.saturating_mul(share));
        let fits = after == 0 || *used == 0 || socket.over - before + after <= pool;
        if fits {
            socket.over = socket.over - before + after;
            *used += n;
        }
        fits
    }

    fn release(&self, n: usize) {
        let mut used = self.used.lock().unwrap_or_else(|p| p.into_inner());
        let mut socket = self.socket.lock();
        let share = self.socket.share;
        let before = used.saturating_sub(share);
        *used = used.saturating_sub(n);
        let after = used.saturating_sub(share);
        socket.over = socket.over - before + after;
    }
}

impl Drop for ChannelShare {
    fn drop(&mut self) {
        let used = *self.used.get_mut().unwrap_or_else(|p| p.into_inner());
        let mut socket = self.socket.lock();
        socket.over -= used.saturating_sub(self.socket.share);
        socket.channels -= 1;
    }
}

/// A `sub`'s virtual upgrade, carried as an extension of the request the
/// host builds for the front and, after the front's hand-off, of the
/// hand-off itself: what the open needs that a client's upgrade would
/// have carried (ADR 0050, section 1).
#[derive(Clone)]
pub(crate) struct SubRequest(pub(crate) Arc<SubSlot>);

/// Claims an actor (class, name) for a channel: false if held already.
pub(crate) type Claim = Box<dyn Fn(&str, &str) -> bool + Send + Sync>;

/// What a channel's open takes from, and gives back to, the channel.
pub(crate) struct SubSlot {
    /// The headers of the hand-off: `Host`, `Origin`, the kept ones, and a
    /// WebSocket handshake of the host's own making.
    pub(crate) headers: HeaderMap,
    /// The socket's TCP peer.
    pub(crate) peer: Option<crate::http::PeerAddress>,
    /// The rate limits charged this `sub`: a relayed leg is not charged
    /// again.
    pub(crate) charged: bool,
    /// The channel's session, reserved at its `sub`, taken by the leg.
    permit: Mutex<Option<crate::socket_limits::SessionPermit>>,
    /// The host's side of a local leg, taken when the actor is here.
    local: Mutex<Option<LegServer>>,
    /// Where a relayed leg's connection to the owner goes.
    relayed: Mutex<Option<tokio::sync::oneshot::Sender<leg::Relayed>>>,
    /// The channel's part of the socket's byte allowance.
    pub(crate) share: Arc<ChannelShare>,
    /// Adds the actor the front named to the socket's held actors: false
    /// if the socket already has a channel on it (409).
    claim: Claim,
}

impl SubSlot {
    /// The channel's session, once.
    pub(crate) fn take_permit(&self) -> Option<crate::socket_limits::SessionPermit> {
        self.permit.lock().unwrap_or_else(|p| p.into_inner()).take()
    }
    /// The host's side of a local leg, once.
    pub(crate) fn take_local(&self) -> Option<LegServer> {
        self.local.lock().unwrap_or_else(|p| p.into_inner()).take()
    }
    /// Gives a relayed leg its connection to the owner, and its session.
    pub(crate) fn give_relayed(
        &self,
        io: Box<dyn leg::Io>,
        permit: crate::socket_limits::SessionPermit,
    ) {
        if let Some(tx) = self
            .relayed
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
        {
            let _ = tx.send(leg::Relayed { io, permit });
        }
    }
    /// Claims `class/name` for this channel (one channel per actor on a
    /// socket, ADR 0050, section 6).
    pub(crate) fn claim(&self, class: &str, name: &str) -> bool {
        (self.claim)(class, name)
    }
}

/// A `Sec-WebSocket-Key` of the host's own making, for a leg's handshake.
fn own_key() -> HeaderValue {
    let key = tokio_tungstenite::tungstenite::handshake::client::generate_key();
    HeaderValue::from_str(&key)
        .unwrap_or_else(|_| HeaderValue::from_static("dGhlIHNhbXBsZSBub25jZQ=="))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::socket_limits::ShareCharge;

    fn accept(paths: &[&str], keep: &str) -> Result<Option<Accept>, &'static str> {
        let mut h = HeaderMap::new();
        h.insert(ACCEPT, HeaderValue::from_static("v1"));
        for p in paths {
            h.append(ACCEPT_PATH, HeaderValue::from_str(p).unwrap());
        }
        if !keep.is_empty() {
            h.insert(ACCEPT_KEEP, HeaderValue::from_str(keep).unwrap());
        }
        Accept::read(&h)
    }

    #[test]
    fn a_sub_names_only_listed_paths_never_under_actor() {
        let a = accept(&["/rooms/*", "/inbox"], "").unwrap().unwrap();
        for ok in [
            "/rooms/a",
            "/rooms/a?x=1",
            "/inbox",
            "/inbox/",
            "/rooms/%61",
        ] {
            assert!(a.may_name(ok), "{ok}");
        }
        for no in [
            "/other",
            "/rooms",
            "/inboxes",
            "/rooms/../other",
            "/rooms/%2e%2e/other",
            "/rooms/./../actor/t/x",
            // Forms a front or a proxy may read otherwise.
            "/rooms/a\\b",
            "/rooms//a",
            "/rooms/a%2fb",
            "/rooms/a%2Fb",
            "/rooms/a%5cb",
            "/rooms/a%5C..%5Cb",
        ] {
            assert!(!a.may_name(no), "{no}");
        }
        // Even a front that lists everything never reaches `/actor/`.
        let all = accept(&["/*"], "").unwrap().unwrap();
        for no in [
            "/actor/t/x",
            "/actor",
            "/%61ctor/t/x",
            "/x/../actor/t/x",
            "/x/%2E%2E/actor/t/x",
            "//actor/t/x",
            "/_wasmkeep/health",
        ] {
            assert!(!all.may_name(no), "{no}");
        }
        assert!(all.may_name("/actors"));
    }

    #[test]
    fn an_accept_must_be_well_formed() {
        assert!(accept(&["/a"], "authorization, cookie").unwrap().is_some());
        assert!(Accept::read(&HeaderMap::new()).unwrap().is_none());
        assert!(accept(&[], "").is_err(), "no path");
        assert!(accept(&["relative"], "").is_err());
        assert!(accept(&["/a", "/b", "/c", "/d", "/e", "/f", "/g", "/h", "/i"], "").is_err());
        assert!(accept(&["/a"], "x-wasmkeep-caller").is_err());
        assert!(accept(&["/a"], "host").is_err());
        assert!(accept(&["/a"], "a,b,c,d,e,f,g,h,i").is_err());
        let mut h = HeaderMap::new();
        h.insert(ACCEPT, HeaderValue::from_static("v2"));
        h.insert(ACCEPT_PATH, HeaderValue::from_static("/a"));
        assert!(Accept::read(&h).is_err());
        let a = accept(&["/a"], "Cookie").unwrap().unwrap();
        let mut hs = HeaderMap::new();
        hs.insert("cookie", HeaderValue::from_static("s=1"));
        hs.insert("authorization", HeaderValue::from_static("Bearer x"));
        let kept = a.kept(&hs);
        assert_eq!(kept.len(), 1);
        assert_eq!(kept["cookie"], "s=1");
    }

    #[test]
    fn the_protocol_is_found_among_those_offered() {
        let mut h = HeaderMap::new();
        h.insert(
            hyper::header::SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_static("chat, wasmkeep.channels.v1"),
        );
        assert!(offered(&h));
        h.insert(
            hyper::header::SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_static("wasmkeep.channels.v2"),
        );
        assert!(!offered(&h));
    }

    #[test]
    fn a_busy_channel_cannot_take_another_channels_share() {
        // 4 channels at most, 400 bytes: 100 reserved each.
        let socket = Allowance::new(400, 4);
        let busy = socket.channel();
        let quiet = socket.channel();
        // Its share, then what no existing channel reserves (400 - 2*100).
        assert!(busy.charge(100));
        assert!(busy.charge(200));
        assert!(!busy.charge(1), "the quiet channel's share is kept");
        assert!(quiet.charge(100));
        assert!(!quiet.charge(1), "nothing unreserved is left");
        // A third channel reserves its share out of the pool: the busy one
        // keeps what it holds, but cannot grow.
        let third = socket.channel();
        assert!(third.charge(50));
        busy.release(150);
        assert!(!busy.charge(60), "100 over the share is all the pool has");
        assert!(busy.charge(50));
        drop(third);
        // A channel holding nothing may always queue one message.
        let fresh = socket.channel();
        assert!(fresh.charge(1_000));
        assert_eq!(fresh.used(), 1_000);
        drop((busy, quiet, fresh));
        assert_eq!(socket.lock().channels, 0);
        assert_eq!(socket.lock().over, 0);
    }
}
