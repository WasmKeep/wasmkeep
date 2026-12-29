//! One channel socket (ADR 0050): its reader (validation, the control
//! budget, the inbound windows), its writer (control frames first within
//! their turn, then one data message of a channel with credit, in turn),
//! its table of live channels with the mark, its held actors, and each
//! channel's task, which owns the channel's open to its end.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use hyper::header::{HeaderMap, HeaderValue};
use hyper::{Request, Response, StatusCode};
use tokio::sync::Notify;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use wasmtime_wasi_http::p2::body::HyperOutgoingBody;

use super::frame::{self, ClientFrame, Kind, ServerFrame, Violation};
use super::leg::{self, LegEnd, LegIn};
use super::{Accept, ChannelLimits, SubRequest, SubSlot};
use crate::ActorService;
use crate::front::HttpComponent;

/// Subscribes in flight per socket: each holds a front slot until the
/// front's answer, and may wake an actor.
pub(crate) const SUBS_IN_FLIGHT: usize = 4;
/// Control frames a client may send at once, and per second after that.
const CONTROL_BURST: f64 = 64.0;
const CONTROL_PER_SECOND: f64 = 16.0;
/// The window a channel starts with toward the client when its `sub`
/// names none.
const DEFAULT_WINDOW_BYTES: i64 = 65_536;
const DEFAULT_WINDOW_MESSAGES: i64 = 32;
/// Control frames the writer sends before one data message.
const CONTROL_TURN: usize = 8;
/// How long a relayed leg's connection may take to reach the channel
/// after the owner's 101.
const RELAY_ARRIVAL: Duration = Duration::from_secs(10);

/// What the handshake leaves the socket: what each `sub` shows the front
/// again, and what it is charged by.
pub(crate) struct Handshake {
    pub(crate) accept: Accept,
    /// `Host`, `Origin` and the headers the front named in
    /// `channels-keep`: all a `sub`'s request carries of the client's.
    pub(crate) front_headers: HeaderMap,
    /// The handshake's headers the app's rate-limit rules name, kept for
    /// those rules alone (shown to the front only if also kept).
    pub(crate) rate_headers: HeaderMap,
    pub(crate) peer: Option<crate::http::PeerAddress>,
    /// The deployed configuration of the front version that accepted (not
    /// the one serving when the socket is set up): a new deploy tells the
    /// socket `going`, so the new front accepts it again.
    pub(crate) front_deploy: Option<Arc<crate::env::Vars>>,
}

impl Handshake {
    /// What a handshake request leaves, once the front accepted it:
    /// `front_deploy` is the deploy of the front version that accepted.
    pub(crate) fn of(
        headers: &HeaderMap,
        accept: Accept,
        peer: Option<crate::http::PeerAddress>,
        actors: &ActorService,
        front_deploy: Option<Arc<crate::env::Vars>>,
    ) -> Self {
        let mut front_headers = accept.kept(headers);
        for name in [hyper::header::HOST, hyper::header::ORIGIN] {
            front_headers.remove(&name);
            if let Some(v) = headers.get(&name) {
                front_headers.insert(name, v.clone());
            }
        }
        let mut rate_headers = HeaderMap::new();
        for name in actors.rate_limit_headers() {
            // Several paths can key on the same field. Keep its original
            // values once, including any duplicates sent by the client.
            if rate_headers.contains_key(&name) {
                continue;
            }
            for v in headers.get_all(&name) {
                rate_headers.append(name.clone(), v.clone());
            }
        }
        Self {
            accept,
            front_headers,
            rate_headers,
            peer,
            front_deploy,
        }
    }
}

/// Answers a handshake the front accepted: 101 with the protocol
/// selected, and the socket runs in its own task from the upgrade on.
pub(crate) fn accept(
    key: &HeaderValue,
    on_upgrade: hyper::upgrade::OnUpgrade,
    front: HttpComponent,
    actors: ActorService,
    handshake: Handshake,
) -> Response<HyperOutgoingBody> {
    use crate::http::text_response;
    let Some(permit) = actors.reserve_session() else {
        crate::metrics::channel_handshake("refused");
        crate::metrics::refused(crate::metrics::Refusal::Capacity);
        return crate::cluster::unavailable("socket capacity exhausted; retry\n");
    };
    crate::metrics::channel_handshake("accepted");
    let accept = tokio_tungstenite::tungstenite::handshake::derive_accept_key(key.as_bytes());
    tokio::spawn(async move {
        let Ok(upgraded) = on_upgrade.await else {
            return;
        };
        let mut config = crate::websocket::config();
        config = config
            .max_message_size(Some(super::MAX_MESSAGE + 5))
            .max_frame_size(Some(super::MAX_MESSAGE + 5));
        let ws = tokio_tungstenite::WebSocketStream::from_raw_socket(
            hyper_util::rt::TokioIo::new(upgraded),
            tokio_tungstenite::tungstenite::protocol::Role::Server,
            Some(config),
        )
        .await;
        run(ws, front, actors, handshake, permit).await;
    });
    let mut response = text_response(StatusCode::SWITCHING_PROTOCOLS, "");
    let headers = response.headers_mut();
    headers.remove(hyper::header::CONTENT_TYPE);
    headers.insert(
        hyper::header::UPGRADE,
        HeaderValue::from_static("websocket"),
    );
    headers.insert(
        hyper::header::CONNECTION,
        HeaderValue::from_static("upgrade"),
    );
    headers.insert(
        hyper::header::SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_static(super::PROTOCOL),
    );
    if let Ok(v) = HeaderValue::from_str(&accept) {
        headers.insert(hyper::header::SEC_WEBSOCKET_ACCEPT, v);
    }
    response
}

/// One turn of the writer.
struct Batch {
    frames: Vec<WsMessage>,
    /// Grace advertised by a `going` in this batch, starting at flush.
    going: Option<Duration>,
    /// The charges of the data messages in `frames`, released once flushed.
    written: Vec<crate::websocket::WritingBytes>,
    close: Option<(u16, String)>,
    done: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Pending,
    Open,
    Closing,
}

/// One channel in the socket's table, from its `sub` until its cleanup.
struct Entry {
    phase: Phase,
    /// Wakes the channel's task: a credit, an unsub, a violation, the
    /// writer taking its message, the socket going.
    ctl: Arc<Notify>,
    /// The client's window for this channel's messages toward it.
    out_bytes: i64,
    out_messages: i64,
    /// The host's window for the client's messages on this channel.
    in_bytes: i64,
    in_messages: i64,
    to_leg: Option<tokio::sync::mpsc::Sender<LegIn>>,
    consumed: Option<Arc<leg::Consumed>>,
    /// A data message the writer has not taken yet (at most one), its
    /// bytes charged until written.
    ready: Option<(Vec<u8>, crate::websocket::WritingBytes)>,
    /// The client's `unsub`, or the host's own close for the channel.
    ending: Option<(u16, String, &'static str)>,
    /// The writer has taken this channel's open into an ordered batch.
    open_sent: bool,
    terminal_sent: bool,
    /// The actor this channel holds on the socket, once the front named it.
    held: Option<(String, String)>,
}

#[derive(Default)]
struct State {
    /// The highest number a `sub` used.
    mark: u32,
    channels: HashMap<u32, Entry>,
    held: HashSet<(String, String)>,
    in_flight: usize,
    control: VecDeque<ServerFrame>,
    ready: VecDeque<u32>,
    /// No new channel from the moment `going` is queued.
    going: bool,
    /// The socket is closing with this code and reason.
    close: Option<(u16, String)>,
    /// The writer should ping the client.
    ping: bool,
    /// The socket went: every channel ends without a frame.
    gone: bool,
    /// The most control frames the host may owe the client: three per
    /// channel and a few more ([`control_cap`]); `None` at the protocol's
    /// ceiling of channels.
    control_cap: Option<usize>,
}

/// The control frames a socket of `channels` channels may owe its client:
/// one `open`, one terminal frame and one credit per channel, `hello` and
/// `going`, and room for refusals of subscribes that never got a place
/// (each one sent before the next is read is the norm).
fn control_cap(channels: usize) -> usize {
    3 * channels + 64
}

struct Shared {
    state: Mutex<State>,
    /// Wakes the writer.
    wake: Arc<Notify>,
    limits: ChannelLimits,
    allowance: Arc<super::Allowance>,
    front: HttpComponent,
    actors: ActorService,
    handshake: Handshake,
}

impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }
}

impl State {
    fn control(&mut self, frame: ServerFrame, wake: &Notify) {
        if self.gone || self.close.is_some() {
            return;
        }
        // A client that reads too slowly to take what it is owed (while it
        // keeps sending subscribes the host refuses) cannot grow this
        // queue: past its bound the socket is closed.
        let cap = self
            .control_cap
            .unwrap_or_else(|| control_cap(crate::MAX_CHANNELS_PER_SOCKET));
        if self.control.len() >= cap {
            self.close_socket(1008, "control", "control", wake);
            return;
        }
        self.control.push_back(frame);
        wake.notify_one();
    }

    /// The channel's one terminal frame, if it has not had it.
    fn terminal(&mut self, c: u32, frame: ServerFrame, wake: &Notify) {
        if let Some(e) = self.channels.get_mut(&c)
            && !e.terminal_sent
        {
            e.terminal_sent = true;
            // The terminal frame is the channel's last: a data message the
            // writer has not taken yet is dropped (its bytes given back),
            // since control frames go first in the writer's turn.
            if e.ready.take().is_some() {
                self.ready.retain(|r| *r != c);
            }
            self.control(frame, wake);
        }
    }

    /// The writer's next turn: at most [`CONTROL_TURN`] control frames (a
    /// ping, the queue, then credits), then one data message of the next
    /// channel in turn.
    fn batch(&mut self, wake: &Notify) -> Batch {
        let mut frames: Vec<WsMessage> = Vec::new();
        let mut written = Vec::new();
        if std::mem::take(&mut self.ping) {
            frames.push(WsMessage::Ping(bytes::Bytes::new()));
        }
        let mut going = None;
        while frames.len() < CONTROL_TURN
            && let Some(frame) = self.control.pop_front()
        {
            match frame {
                ServerFrame::Open { c } => {
                    if let Some(e) = self.channels.get_mut(&c) {
                        e.open_sent = true;
                        if e.ready.is_some() {
                            self.ready.push_back(c);
                        }
                    }
                }
                ServerFrame::Going { d } => going = Some(Duration::from_secs(d.into())),
                _ => {}
            }
            frames.push(WsMessage::Text(frame.to_json().into()));
        }
        // The window given back for the client's messages: one credit per
        // channel, its counts added since the last.
        if frames.len() < CONTROL_TURN {
            let mut credits = Vec::new();
            for (c, e) in self.channels.iter_mut() {
                if credits.len() + frames.len() >= CONTROL_TURN {
                    wake.notify_one();
                    break;
                }
                if !e.open_sent || e.terminal_sent || e.phase != Phase::Open || e.ending.is_some() {
                    continue;
                }
                let Some(consumed) = &e.consumed else {
                    continue;
                };
                let (n, m) = consumed.take();
                if n == 0 && m == 0 {
                    continue;
                }
                let n = u32::try_from(n)
                    .unwrap_or(u32::MAX)
                    .min(frame::MAX_WINDOW_BYTES);
                let m = u32::try_from(m)
                    .unwrap_or(u32::MAX)
                    .min(frame::MAX_WINDOW_MESSAGES);
                e.in_bytes = (e.in_bytes + i64::from(n)).min(i64::from(frame::MAX_WINDOW_BYTES));
                e.in_messages =
                    (e.in_messages + i64::from(m)).min(i64::from(frame::MAX_WINDOW_MESSAGES));
                credits.push(ServerFrame::Credit { c: *c, n, m }.to_json());
            }
            frames.extend(credits.into_iter().map(|t| WsMessage::Text(t.into())));
        } else {
            // A credit notification may have coalesced with the controls.
            wake.notify_one();
        }
        // One data message, the next channel in turn.
        while let Some(c) = self.ready.pop_front() {
            if let Some(e) = self.channels.get_mut(&c)
                && let Some((data, charge)) = e.ready.take()
            {
                e.ctl.notify_one();
                frames.push(WsMessage::Binary(data.into()));
                written.push(charge);
                break;
            }
        }
        if !self.control.is_empty() || !self.ready.is_empty() {
            wake.notify_one();
        }
        Batch {
            frames,
            going,
            written,
            close: self.close.clone(),
            done: self.gone,
        }
    }

    /// Closes the socket (the first close wins).
    fn close_socket(&mut self, code: u16, reason: &str, metric: &'static str, wake: &Notify) {
        if self.close.is_none() {
            crate::metrics::channel_socket_close(metric);
            self.close = Some((code, reason.to_owned()));
            wake.notify_one();
        }
    }
}

/// Runs one channel socket to its end.
async fn run<S>(
    ws: tokio_tungstenite::WebSocketStream<S>,
    front: HttpComponent,
    actors: ActorService,
    handshake: Handshake,
    permit: crate::socket_limits::SessionPermit,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let _permit = permit;
    let limits = actors.channel_limits();
    let shared = Arc::new(Shared {
        state: Mutex::new(State {
            control_cap: Some(control_cap(limits.max())),
            ..State::default()
        }),
        wake: Arc::new(Notify::new()),
        limits,
        allowance: super::Allowance::new(limits.bytes_per_socket, limits.max()),
        front,
        actors,
        handshake,
    });
    let _gauge = crate::metrics::ChannelSocketGauge::new();
    let (sink, mut stream) = ws.split();
    shared.lock().control(
        ServerFrame::Hello {
            max: u32::try_from(limits.max()).unwrap_or(u32::MAX),
            pending: SUBS_IN_FLIGHT as u32,
            w: limits.inbound_bytes,
            m: limits.inbound_messages,
        },
        &shared.wake,
    );
    let mut writer = tokio::spawn(write(Arc::clone(&shared), sink));
    let close_wait = shared.actors.websocket_close_wait();
    let ping_after = shared.actors.websocket_ping_after();
    let mut tokens = CONTROL_BURST;
    let mut refilled = Instant::now();
    let mut pinged = false;
    let mut last_heard = Instant::now();
    let mut empty_since = Some(Instant::now());
    let mut closing_since: Option<Instant> = None;
    // Set once the writer ended on its own: its handle is not polled again.
    let mut writer_ended = false;
    let mut tick = tokio::time::interval(limits.check_every);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        if closing_since.is_none() && shared.lock().close.is_some() {
            closing_since = Some(Instant::now());
        }
        if let Some(since) = closing_since
            && since.elapsed() >= close_wait
        {
            break;
        }
        let next = tokio::select! {
            biased;
            _ = &mut writer, if !writer_ended => {
                // The socket could not be written (or closed): it ends.
                writer_ended = true;
                let mut st = shared.lock();
                st.close_socket(1006, "", "transport", &shared.wake);
                break;
            }
            _ = tick.tick() => {
                let now = Instant::now();
                let mut st = shared.lock();
                if shared.actors.stopping() {
                    st.close_socket(1012, "node stopping", "going", &shared.wake);
                    continue;
                }
                if !st.going
                    && (shared.actors.channels_draining()
                        || !same_deploy(
                            shared.actors.front_deploy().as_ref(),
                            shared.handshake.front_deploy.as_ref(),
                        ))
                {
                    st.going = true;
                    let d = u32::try_from(limits.going.as_nanos().div_ceil(1_000_000_000)).unwrap_or(u32::MAX);
                    st.control(ServerFrame::Going { d }, &shared.wake);
                }
                // An empty socket still gets the advertised migration time.
                if !st.going && st.channels.is_empty() {
                    let since = *empty_since.get_or_insert(now);
                    if now.duration_since(since) >= limits.idle {
                        st.close_socket(1000, "idle", "idle", &shared.wake);
                    }
                } else {
                    empty_since = None;
                }
                if st.close.is_none() && now.duration_since(last_heard) >= ping_after {
                    if pinged && now.duration_since(last_heard) >= ping_after + crate::websocket::PONG_WAIT {
                        st.close_socket(1001, "idle", "idle", &shared.wake);
                    } else if !pinged {
                        pinged = true;
                        st.ping = true;
                        shared.wake.notify_one();
                    }
                }
                continue;
            }
            next = stream.next() => next,
        };
        let frame = match next {
            Some(Ok(frame)) => frame,
            Some(Err(e)) => {
                use tokio_tungstenite::tungstenite::Error;
                let mut st = shared.lock();
                if matches!(e, Error::Capacity(_)) {
                    st.close_socket(1009, "message too big", "protocol", &shared.wake);
                    continue;
                }
                st.close_socket(1006, "", "transport", &shared.wake);
                break;
            }
            None => {
                shared
                    .lock()
                    .close_socket(1006, "", "transport", &shared.wake);
                break;
            }
        };
        last_heard = Instant::now();
        pinged = false;
        if closing_since.is_some() {
            if matches!(frame, WsMessage::Close(_)) {
                break;
            }
            continue;
        }
        match frame {
            WsMessage::Text(text) => {
                let now = Instant::now();
                tokens = (tokens + now.duration_since(refilled).as_secs_f64() * CONTROL_PER_SECOND)
                    .min(CONTROL_BURST);
                refilled = now;
                if tokens < 1.0 {
                    shared
                        .lock()
                        .close_socket(1008, "control", "control", &shared.wake);
                    continue;
                }
                tokens -= 1.0;
                match frame::parse_client(&text) {
                    Ok(control) => on_control(&shared, control),
                    Err(v) => violation(&shared, v),
                }
            }
            WsMessage::Binary(bytes) => match frame::parse_data(&bytes) {
                Ok((c, kind, rest)) => on_data(&shared, c, kind, rest),
                Err(v) => violation(&shared, v),
            },
            WsMessage::Close(_) => {
                shared
                    .lock()
                    .close_socket(1000, "", "transport", &shared.wake);
                break;
            }
            _ => {}
        }
    }
    // The socket is gone: every channel ends without a frame, each leg
    // closing as a client gone.
    let ctls: Vec<Arc<Notify>> = {
        let mut st = shared.lock();
        st.gone = true;
        st.channels.values().map(|e| Arc::clone(&e.ctl)).collect()
    };
    for ctl in ctls {
        ctl.notify_one();
    }
    shared.wake.notify_one();
    if !writer_ended && tokio::time::timeout(close_wait, &mut writer).await.is_err() {
        writer.abort();
    }
}

/// Whether two reads of the front's deploy are the same deploy.
fn same_deploy(a: Option<&Arc<crate::env::Vars>>, b: Option<&Arc<crate::env::Vars>>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
        (None, None) => true,
        _ => false,
    }
}

fn violation(shared: &Shared, v: Violation) {
    shared
        .lock()
        .close_socket(v.code(), v.reason(), "protocol", &shared.wake);
}

/// Whether `c` is stale: at or below the mark and not in the table (the
/// two ends can cross); `Err` when above the mark (a protocol error).
fn known(st: &State, c: u32) -> Result<bool, Violation> {
    if st.channels.contains_key(&c) {
        Ok(true)
    } else if c <= st.mark {
        Ok(false)
    } else {
        Err(Violation::Protocol(
            "a frame for a channel never subscribed",
        ))
    }
}

fn on_control(shared: &Arc<Shared>, control: ClientFrame) {
    let mut st = shared.lock();
    match control {
        ClientFrame::Ignored => {}
        ClientFrame::Sub { c, p, w, m } => {
            if c <= st.mark {
                drop(st);
                return violation(shared, Violation::Protocol("a sub not above the mark"));
            }
            st.mark = c;
            let refuse = |st: &mut State, s: u16, a: u32, r: &str, metric: &'static str| {
                crate::metrics::channel_subscribe(metric);
                st.control(
                    ServerFrame::Refused {
                        c,
                        s,
                        a,
                        r: r.to_owned(),
                    },
                    &shared.wake,
                );
            };
            if shared.actors.refuse_subscription() {
                return refuse(&mut st, 429, 1, "", "rate");
            }
            if st.going || st.close.is_some() || shared.actors.channels_draining() {
                return refuse(&mut st, 503, 1, "node draining; reconnect", "unavailable");
            }
            if st.channels.len() >= shared.limits.max() {
                return refuse(&mut st, 503, 1, "too many channels", "capacity");
            }
            if st.in_flight >= SUBS_IN_FLIGHT {
                return refuse(&mut st, 503, 1, "too many subscribes in flight", "capacity");
            }
            let ctl = Arc::new(Notify::new());
            st.channels.insert(
                c,
                Entry {
                    phase: Phase::Pending,
                    ctl: Arc::clone(&ctl),
                    out_bytes: w.map_or(DEFAULT_WINDOW_BYTES, i64::from),
                    out_messages: m.map_or(DEFAULT_WINDOW_MESSAGES, i64::from),
                    in_bytes: i64::from(shared.limits.inbound_bytes),
                    in_messages: i64::from(shared.limits.inbound_messages),
                    to_leg: None,
                    consumed: None,
                    ready: None,
                    ending: None,
                    open_sent: false,
                    terminal_sent: false,
                    held: None,
                },
            );
            st.in_flight += 1;
            drop(st);
            tokio::spawn(channel(Arc::clone(shared), c, p, ctl));
        }
        ClientFrame::Unsub { c, code, r } => match known(&st, c) {
            Ok(true) => {
                if let Some(e) = st.channels.get_mut(&c)
                    && e.ending.is_none()
                {
                    e.ending = Some((code.unwrap_or(1000), r.unwrap_or_default(), "client"));
                    e.ctl.notify_one();
                }
            }
            Ok(false) => {}
            Err(v) => {
                drop(st);
                violation(shared, v);
            }
        },
        ClientFrame::Credit { c, n, m } => match known(&st, c) {
            Ok(true) => {
                if let Some(e) = st.channels.get_mut(&c) {
                    let cap = i64::from(frame::MAX_WINDOW_BYTES);
                    e.out_bytes = e.out_bytes.saturating_add(i64::from(n)).min(cap);
                    e.out_messages = e
                        .out_messages
                        .saturating_add(i64::from(m))
                        .min(i64::from(frame::MAX_WINDOW_MESSAGES));
                    e.ctl.notify_one();
                }
            }
            Ok(false) => {}
            Err(v) => {
                drop(st);
                violation(shared, v);
            }
        },
    }
}

fn on_data(shared: &Shared, c: u32, kind: Kind, rest: &[u8]) {
    let mut st = shared.lock();
    match known(&st, c) {
        Ok(true) => {}
        Ok(false) => return,
        Err(v) => {
            drop(st);
            return violation(shared, v);
        }
    }
    let Some(e) = st.channels.get_mut(&c) else {
        return;
    };
    match e.phase {
        Phase::Pending => {
            drop(st);
            violation(shared, Violation::Protocol("data for a pending channel"));
        }
        Phase::Closing => {}
        Phase::Open if e.ending.is_some() => {}
        Phase::Open => {
            // A side sends only while both counts are above zero; the
            // bytes may go below by one message.
            let over = e.in_messages <= 0 || e.in_bytes <= 0;
            let msg = match kind {
                Kind::Binary => WsMessage::Binary(bytes::Bytes::copy_from_slice(rest)),
                // Checked UTF-8 by the parse.
                Kind::Text => match std::str::from_utf8(rest) {
                    Ok(t) => WsMessage::Text(t.into()),
                    Err(_) => return,
                },
            };
            if !over && let Some(tx) = &e.to_leg {
                use tokio::sync::mpsc::error::TrySendError;
                match tx.try_send(LegIn::Message(msg)) {
                    Ok(()) => {
                        e.in_messages -= 1;
                        e.in_bytes -= rest.len() as i64;
                        return;
                    }
                    // The leg ended. Let carry read its close code, in
                    // particular 1012 when the actor moved.
                    Err(TrySendError::Closed(_)) => return,
                    Err(TrySendError::Full(_)) => {}
                }
            }
            e.ending = Some((1008, "credit".into(), "credit"));
            e.ctl.notify_one();
        }
    }
}

/// The writer: control frames first, at most [`CONTROL_TURN`] of them,
/// then one data message of a channel with credit, in turn.
async fn write<S>(
    shared: Arc<Shared>,
    mut sink: futures_util::stream::SplitSink<tokio_tungstenite::WebSocketStream<S>, WsMessage>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let mut going_at = None;
    loop {
        let wake = shared.wake.notified();
        // Charges of the data messages written in this turn: released once
        // they are flushed.
        let Batch {
            frames,
            going,
            written,
            close,
            done,
        } = shared.lock().batch(&shared.wake);
        for f in frames {
            if sink.feed(f).await.is_err() {
                return;
            }
        }
        if sink.flush().await.is_err() {
            return;
        }
        if let Some(grace) = going {
            going_at = Some(Instant::now() + grace);
        }
        drop(written);
        if let Some((code, reason)) = close {
            let _ = sink
                .send(crate::websocket::close_frame(
                    code,
                    frame::cut_reason(&reason),
                ))
                .await;
            let _ = sink.close().await;
            return;
        }
        if done {
            let _ = sink.close().await;
            return;
        }
        // The writer knows exactly when the client was told. Do not
        // round the end of its grace to the reader's next drain check.
        if let Some(at) = going_at {
            tokio::select! {
                biased;
                () = tokio::time::sleep_until(at) => {
                    shared.lock().close_socket(1012, "going", "going", &shared.wake);
                }
                () = wake => {}
            }
        } else {
            wake.await;
        }
    }
}

/// What a channel's open came to.
enum Opened {
    Leg(LegEnd),
    Refused {
        s: u16,
        a: u32,
        r: String,
        metric: &'static str,
    },
}

/// One channel's task: it owns the channel's open to its end (a cancel
/// does not abandon it), then carries the leg's messages to the writer as
/// the client's window allows, and does the channel's cleanup.
async fn channel(shared: Arc<Shared>, c: u32, path: String, ctl: Arc<Notify>) {
    let share = shared.allowance.channel();
    let open = open(&shared, c, &path, Arc::clone(&share));
    tokio::pin!(open);
    let mut cancelled = false;
    let opened = loop {
        tokio::select! {
            opened = &mut open => break opened,
            () = ctl.notified() => {
                let mut st = shared.lock();
                let gone = st.gone;
                if let Some(e) = st.channels.get_mut(&c)
                    && (e.ending.is_some() || gone)
                    && !cancelled
                {
                    cancelled = true;
                    // `closed` with 1000 at once (no frame if the socket
                    // went); the open goes on to its end.
                    st.terminal(c, ServerFrame::Closed { c, code: 1000, r: String::new() }, &shared.wake);
                }
            }
        }
    };
    shared.lock().in_flight -= 1;
    match opened {
        Opened::Refused { s, a, r, metric } => {
            crate::metrics::channel_subscribe(if cancelled { "cancelled" } else { metric });
            shared
                .lock()
                .terminal(c, ServerFrame::Refused { c, s, a, r }, &shared.wake);
        }
        Opened::Leg(mut leg) => {
            let _gauge = crate::metrics::ChannelGauge::new(leg.relayed);
            if cancelled {
                crate::metrics::channel_subscribe("cancelled");
                if let Some(close) = leg.close_leg.take() {
                    let _ = close.send((1000, "cancelled".into()));
                }
                drop_sender(&shared, c, &mut leg);
                discard(&mut leg);
                let _ = (&mut leg.done).await;
            } else {
                crate::metrics::channel_subscribe("open");
                carry(&shared, c, &ctl, leg).await;
            }
        }
    }
    // The cleanup: the channel's place, its session (held by the leg until
    // its close event ran), its hold on the actor and its share go now.
    let mut st = shared.lock();
    if let Some(e) = st.channels.remove(&c)
        && let Some(held) = e.held
    {
        st.held.remove(&held);
    }
    drop(st);
    drop(share);
}

/// The open of channel `c`, in the one order every `sub` takes: the path,
/// the ceilings, the rate limits, the front; the front's hand-off opens
/// the leg, any other answer refuses the channel.
async fn open(shared: &Arc<Shared>, c: u32, path: &str, share: Arc<super::ChannelShare>) -> Opened {
    let refused = |s: u16, a: u32, r: &str, metric| Opened::Refused {
        s,
        a,
        r: r.to_owned(),
        metric,
    };
    // 1. A path this socket may name: never under `/actor/`, and only
    //    one the front's accept listed. Before any front runs.
    if !shared.handshake.accept.may_name(path) {
        return refused(403, 0, "path not allowed on this socket", "path");
    }
    // 2. The channel's session, from now until its cleanup is done.
    let Some(permit) = shared.actors.reserve_session() else {
        return refused(503, 5, "socket capacity exhausted", "capacity");
    };
    // 3. The app's rate limits, charged as a GET of the path, with the
    //    socket's peer and the handshake's headers the rules name.
    let Ok(uri) = path.parse::<hyper::Uri>() else {
        return refused(400, 0, "bad path", "refused");
    };
    let mut req = Request::new(());
    *req.uri_mut() = uri;
    for (name, value) in &shared.handshake.rate_headers {
        req.headers_mut().append(name.clone(), value.clone());
    }
    if let Some(peer) = shared.handshake.peer {
        req.extensions_mut().insert(peer);
    }
    if let Some(answer) = shared.actors.admit_ingress(&mut req) {
        let (s, a) = status_of(&answer);
        let metric = if s == 429 { "rate" } else { "unavailable" };
        return refused(s, a, "", metric);
    }
    let charged = req
        .extensions()
        .get::<crate::cluster::IngressCharged>()
        .is_some();
    let pinned = req.extensions_mut().remove::<crate::front::IngressFront>();
    // 4. The front, on a request of the host's making: the path, `Host`,
    //    `Origin` and the kept headers, nothing else of the client's.
    let mut headers = shared.handshake.front_headers.clone();
    headers.insert(
        hyper::header::UPGRADE,
        HeaderValue::from_static("websocket"),
    );
    headers.insert(
        hyper::header::CONNECTION,
        HeaderValue::from_static("upgrade"),
    );
    headers.insert(
        hyper::header::SEC_WEBSOCKET_VERSION,
        HeaderValue::from_static("13"),
    );
    headers.insert(hyper::header::SEC_WEBSOCKET_KEY, super::own_key());
    let wake = Arc::clone(&shared.wake);
    let (server, local_end) = leg::pair(
        1,
        shared.limits.inbound_messages as usize + 1,
        leg::Consumed::new(Arc::clone(&wake)),
    );
    let (relayed_tx, relayed_rx) = tokio::sync::oneshot::channel();
    let weak: Weak<Shared> = Arc::downgrade(shared);
    let slot = Arc::new(SubSlot {
        headers,
        peer: shared.handshake.peer,
        charged,
        permit: Mutex::new(Some(permit)),
        local: Mutex::new(Some(server)),
        relayed: Mutex::new(Some(relayed_tx)),
        share: Arc::clone(&share),
        claim: Box::new(move |class, name| claim(&weak, c, class, name)),
    });
    let mut front_req = Request::new(http_body_util::Empty::<bytes::Bytes>::new());
    *front_req.uri_mut() = req.uri().clone();
    *front_req.headers_mut() = slot.headers.clone();
    // The WebSocket headers are the hand-off's, not the front's to read.
    for name in [
        hyper::header::UPGRADE,
        hyper::header::CONNECTION,
        hyper::header::SEC_WEBSOCKET_VERSION,
        hyper::header::SEC_WEBSOCKET_KEY,
    ] {
        front_req.headers_mut().remove(name);
    }
    if let Some(pinned) = pinned {
        front_req.extensions_mut().insert(pinned);
    }
    if let Some(peer) = shared.handshake.peer {
        front_req.extensions_mut().insert(peer);
    }
    front_req
        .extensions_mut()
        .insert(SubRequest(Arc::clone(&slot)));
    let answer = shared.front.serve(front_req, Some(&shared.actors)).await;
    if answer.status() != StatusCode::SWITCHING_PROTOCOLS {
        let (s, a) = status_of(&answer);
        let metric = match s {
            409 => "duplicate",
            429 => "rate",
            503 => "unavailable",
            _ => "refused",
        };
        let r = reason_of(answer).await;
        return refused(s, a, &r, metric);
    }
    // 5. The leg: local if the open took the local side, else relayed.
    if slot.take_local().is_none() {
        let mut end = local_end;
        end.relayed = false;
        return Opened::Leg(end);
    }
    drop(local_end);
    match tokio::time::timeout(RELAY_ARRIVAL, relayed_rx).await {
        Ok(Ok(relayed)) => Opened::Leg(leg::relayed_leg(
            relayed,
            shared.actors.channel_buffer(
                shared.limits.relay_buffer_bytes,
                share,
                shared.handshake.peer.map(|p| p.0.ip()),
            ),
            shared.limits.relay_buffer_messages,
            shared.limits.inbound_messages as usize + 1,
            wake,
            leg::Timings {
                close_wait: shared.actors.websocket_close_wait(),
                ping_after: shared.actors.websocket_ping_after(),
                pong_wait: crate::websocket::PONG_WAIT,
            },
        )),
        _ => refused(503, 1, "actor unavailable", "unavailable"),
    }
}

/// Adds `class/name` to the socket's held actors for channel `c`, in one
/// step under the socket's lock: false if a channel holds it already.
fn claim(shared: &Weak<Shared>, c: u32, class: &str, name: &str) -> bool {
    let Some(shared) = shared.upgrade() else {
        return false;
    };
    let mut st = shared.lock();
    let key = (class.to_owned(), name.to_owned());
    if st.held.contains(&key) {
        return false;
    }
    let Some(e) = st.channels.get_mut(&c) else {
        return false;
    };
    e.held = Some(key.clone());
    st.held.insert(key);
    true
}

/// A refusal's status and `Retry-After` in seconds (0: none).
fn status_of(answer: &Response<HyperOutgoingBody>) -> (u16, u32) {
    let a = answer
        .headers()
        .get(hyper::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok()?.trim().parse::<u32>().ok())
        .unwrap_or(0);
    (answer.status().as_u16(), a)
}

/// The first line of a host refusal's text (a front's own answer carries
/// none), cut within 123 bytes.
async fn reason_of(answer: Response<HyperOutgoingBody>) -> String {
    use http_body_util::BodyExt;
    let body = http_body_util::Limited::new(answer.into_body(), 1024);
    let Ok(Ok(collected)) = tokio::time::timeout(Duration::from_secs(1), body.collect()).await
    else {
        return String::new();
    };
    let text = String::from_utf8_lossy(&collected.to_bytes()).into_owned();
    frame::cut_reason(text.lines().next().unwrap_or("").trim())
}

/// Carries an open channel's leg: messages toward the client as its
/// window allows; the leg's close at once; an `unsub`, a stall or a
/// window broken by the client close the leg; the socket going drops it.
async fn carry(shared: &Arc<Shared>, c: u32, ctl: &Notify, mut leg: LegEnd) {
    {
        let mut st = shared.lock();
        if let Some(e) = st.channels.get_mut(&c) {
            e.phase = Phase::Open;
            e.to_leg = Some(leg.to_leg.clone());
            e.consumed = Some(Arc::clone(&leg.consumed));
            if !e.terminal_sent && !e.open_sent {
                st.control(ServerFrame::Open { c }, &shared.wake);
            }
        }
    }
    let mut stalled_since: Option<Instant> = None;
    loop {
        // What the channel may do now.
        let (can_take, ending, gone) = {
            let st = shared.lock();
            let Some(e) = st.channels.get(&c) else {
                return;
            };
            (
                e.ready.is_none() && e.out_messages > 0 && e.out_bytes > 0,
                e.ending.clone(),
                st.gone,
            )
        };
        if gone {
            // A client gone, to each leg: dropping the sender is its 1006.
            drop_sender(shared, c, &mut leg);
            discard(&mut leg);
            let _ = (&mut leg.done).await;
            crate::metrics::channel_close("socket");
            return;
        }
        if let Some((code, reason, metric)) = ending {
            crate::metrics::channel_close(metric);
            {
                let mut st = shared.lock();
                if let Some(e) = st.channels.get_mut(&c) {
                    e.phase = Phase::Closing;
                    e.to_leg = None;
                }
                st.terminal(
                    c,
                    ServerFrame::Closed {
                        c,
                        code,
                        r: reason.clone(),
                    },
                    &shared.wake,
                );
            }
            if let Some(close) = leg.close_leg.take() {
                let _ = close.send((code, reason));
            }
            drop_sender(shared, c, &mut leg);
            discard(&mut leg);
            let _ = (&mut leg.done).await;
            return;
        }
        // Messages wait and the client gives no credit: a stall.
        let waiting = !leg.data.is_empty();
        let blocked = waiting && !can_take && {
            let st = shared.lock();
            st.channels.get(&c).is_some_and(|e| e.ready.is_none())
        };
        if blocked {
            let since = *stalled_since.get_or_insert_with(Instant::now);
            if since.elapsed() >= shared.limits.stalled {
                set_ending(shared, c, 1008, "stalled", "stalled");
                continue;
            }
        } else {
            stalled_since = None;
        }
        // Without credit nothing wakes the channel when its leg queues a
        // message, so it looks again a few times within the stall limit.
        let stall_at = stalled_since
            .map(|s| s + shared.limits.stalled)
            .or_else(|| {
                (!can_take).then(|| {
                    Instant::now() + (shared.limits.stalled / 8).max(Duration::from_millis(10))
                })
            });
        tokio::select! {
            biased;
            ((code, reason), done) = leg::closed(&mut leg.close, &mut leg.done) => {
                // What waits and the window covers now is sent first.
                flush_covered(shared, c, ctl, &mut leg).await;
                let metric = if code == 1012 {
                    "moved"
                } else if code == 1013 && leg.relayed && reason == "slow" {
                    "slow"
                } else if code == 1013 && leg.relayed && reason == "busy" {
                    "budget"
                } else {
                    "actor"
                };
                crate::metrics::channel_close(metric);
                {
                    let mut st = shared.lock();
                    if let Some(e) = st.channels.get_mut(&c) {
                        e.phase = Phase::Closing;
                        e.to_leg = None;
                    }
                    st.terminal(c, ServerFrame::Closed { c, code, r: reason }, &shared.wake);
                }
                discard(&mut leg);
                if !done {
                    let _ = (&mut leg.done).await;
                }
                return;
            }
            () = ctl.notified() => {}
            item = leg.data.recv(), if can_take => {
                if let Some(item) = item {
                    take(shared, c, item);
                }
            }
            () = async {
                match stall_at {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            } => {}
        }
    }
}

fn set_ending(shared: &Shared, c: u32, code: u16, reason: &str, metric: &'static str) {
    let mut st = shared.lock();
    if let Some(e) = st.channels.get_mut(&c)
        && e.ending.is_none()
    {
        e.ending = Some((code, reason.to_owned(), metric));
    }
}

fn drop_sender(shared: &Shared, c: u32, leg: &mut LegEnd) {
    if let Some(e) = shared.lock().channels.get_mut(&c) {
        e.to_leg = None;
    }
    let (dead, _) = tokio::sync::mpsc::channel(1);
    leg.to_leg = dead;
    // The client gone: the leg closes as a client gone (1006) at once.
    leg.close_leg = None;
}

/// A message from the leg becomes the channel's ready data message.
fn take(shared: &Shared, c: u32, item: leg::Item) {
    let leg::Item { msg, charge } = item;
    let (kind, payload) = match msg {
        WsMessage::Text(t) => (Kind::Text, bytes::Bytes::from(t)),
        WsMessage::Binary(b) => (Kind::Binary, b),
        _ => return,
    };
    let mut st = shared.lock();
    if let Some(e) = st.channels.get_mut(&c) {
        e.out_messages -= 1;
        e.out_bytes -= payload.len() as i64;
        e.ready = Some((frame::encode_data(c, kind, &payload), charge));
        // If open is still queued, the writer will put us in the rotation
        // when it takes that frame. Other channels can keep flowing.
        if e.open_sent {
            st.ready.push_back(c);
            shared.wake.notify_one();
        }
    }
}

/// When a leg closes, the messages it queued that the window covers now
/// go before `closed`; the rest are dropped.
async fn flush_covered(shared: &Shared, c: u32, ctl: &Notify, leg: &mut LegEnd) {
    loop {
        let (can_take, gone) = {
            let st = shared.lock();
            let Some(e) = st.channels.get(&c) else {
                return;
            };
            (e.out_messages > 0 && e.out_bytes > 0, st.gone)
        };
        if gone || !can_take {
            break;
        }
        // Wait for the writer to take the message before.
        let busy = shared
            .lock()
            .channels
            .get(&c)
            .is_some_and(|e| e.ready.is_some());
        if busy {
            ctl.notified().await;
            continue;
        }
        match leg.data.try_recv() {
            Ok(item) => take(shared, c, item),
            Err(_) => break,
        }
    }
    // The last message taken goes out before `closed` is queued.
    loop {
        let waiting = {
            let st = shared.lock();
            !st.gone && st.channels.get(&c).is_some_and(|e| e.ready.is_some())
        };
        if !waiting {
            break;
        }
        ctl.notified().await;
    }
    discard(leg);
}

/// Nothing more of the leg reaches the client: what waits is dropped (its
/// bytes given back) and the leg's sends stop, so its cleanup goes on.
fn discard(leg: &mut LegEnd) {
    leg.data.close();
    // Each item dropped gives its bytes back.
    while leg.data.try_recv().is_ok() {}
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry() -> Entry {
        Entry {
            phase: Phase::Open,
            ctl: Arc::new(Notify::new()),
            out_bytes: 1000,
            out_messages: 10,
            in_bytes: 1000,
            in_messages: 10,
            to_leg: None,
            consumed: None,
            ready: None,
            ending: None,
            open_sent: true,
            terminal_sent: false,
            held: None,
        }
    }

    fn charge(
        n: usize,
    ) -> (
        crate::websocket::WritingBytes,
        Arc<crate::socket_limits::QueuedBytes>,
    ) {
        let process = crate::SocketBudget::new(10, 10);
        let app = Arc::new(crate::socket_limits::ByteBudget::new(1 << 20));
        let q = Arc::new(crate::socket_limits::QueuedBytes::new(
            1 << 20,
            app,
            process,
        ));
        q.charge(n).unwrap();
        (crate::websocket::WritingBytes(Arc::clone(&q), n), q)
    }

    /// A client that reads slowly while it keeps the host refusing its
    /// subscribes cannot grow the control frames the host owes it: past a
    /// bound the socket is closed (1008, `control`).
    #[test]
    fn the_control_frames_owed_are_bounded() {
        let wake = Notify::new();
        let mut st = State::default();
        for c in 1..=10_000u32 {
            st.control(
                ServerFrame::Refused {
                    c,
                    s: 403,
                    a: 0,
                    r: "path not allowed on this socket".into(),
                },
                &wake,
            );
        }
        assert!(
            st.control.len() <= 3 * crate::MAX_CHANNELS_PER_SOCKET + 64,
            "{} frames owed",
            st.control.len()
        );
        assert_eq!(st.close, Some((1008, "control".to_owned())));
    }

    /// No data frame follows a channel's terminal frame: what the writer
    /// had not taken when the terminal frame was queued is dropped, its
    /// bytes given back.
    #[test]
    fn no_data_follows_a_terminal_frame() {
        let wake = Notify::new();
        let mut st = State::default();
        st.channels.insert(7, entry());
        let (bytes, queued) = charge(5);
        st.channels.get_mut(&7).unwrap().ready =
            Some((frame::encode_data(7, Kind::Text, b"late!"), bytes));
        st.ready.push_back(7);
        st.terminal(
            7,
            ServerFrame::Closed {
                c: 7,
                code: 1000,
                r: String::new(),
            },
            &wake,
        );
        let mut sent = Vec::new();
        for _ in 0..3 {
            sent.extend(st.batch(&wake).frames);
        }
        let closed_at = sent
            .iter()
            .position(|m| matches!(m, WsMessage::Text(t) if t.contains("closed")))
            .expect("closed sent");
        assert!(
            !sent[closed_at..]
                .iter()
                .any(|m| matches!(m, WsMessage::Binary(_))),
            "data after closed: {sent:?}"
        );
        assert_eq!(queued.load(), 0, "its bytes given back");
    }

    fn fixture(dir: &std::path::Path) -> Shared {
        let runtime = crate::test_runtime();
        let wasm = wat::parse_str(include_str!("../../tests/support/activation.wat")).unwrap();
        let front = HttpComponent::new(runtime.clone(), &runtime.compile(&wasm).unwrap()).unwrap();
        let mut config = crate::ActorConfig::new(dir);
        config.websocket_ping_after = Duration::from_secs(120);
        let limits = config.channels;
        let actors = ActorService::new(runtime, config, vec![]).unwrap();
        let accept = Accept {
            paths: vec![],
            keep: vec![],
        };
        let handshake = Handshake::of(&HeaderMap::new(), accept, None, &actors, None);
        Shared {
            state: Mutex::default(),
            wake: Arc::new(Notify::new()),
            limits,
            allowance: super::super::Allowance::new(limits.bytes_per_socket, limits.max()),
            front,
            actors,
            handshake,
        }
    }

    fn replay(scenario: &str, frames: &[WsMessage]) {
        let args = frames.iter().map(|frame| match frame {
            WsMessage::Text(t) => t.to_string(),
            WsMessage::Binary(b) => serde_json::to_string(&b[..]).unwrap(),
            _ => panic!("unexpected {frame:?}"),
        });
        let result = std::process::Command::new("node")
            .arg("../../sim/channel-client.mjs")
            .arg(scenario)
            .args(args)
            .status()
            .unwrap();
        assert!(result.success());
    }

    fn eight_closes(st: &mut State, wake: &Notify) {
        for c in 1..=8 {
            st.control(
                ServerFrame::Closed {
                    c,
                    code: 1000,
                    r: String::new(),
                },
                wake,
            );
        }
    }

    #[tokio::test]
    async fn welcome_follows_its_own_open_even_after_eight_closes() {
        let dir = tempfile::tempdir().unwrap();
        let shared = Arc::new(fixture(dir.path()));
        let mut e = entry();
        e.phase = Phase::Pending;
        e.open_sent = false;
        let ctl = e.ctl.clone();
        shared.lock().channels.insert(9, e);
        eight_closes(&mut shared.lock(), &shared.wake);
        let consumed = leg::Consumed::new(shared.wake.clone());
        let (server, end) = leg::pair(1, 1, consumed.clone());
        server
            .data
            .send(leg::Item {
                msg: WsMessage::text("welcome"),
                charge: charge(7).0,
            })
            .await
            .unwrap();
        let mut task = Box::pin(carry(&shared, 9, &ctl, end));
        assert!(futures_util::poll!(&mut task).is_pending());
        consumed.add(1);
        let mut frames = Vec::new();
        for _ in 0..3 {
            frames.extend(shared.lock().batch(&shared.wake).frames);
        }
        assert_eq!(
            frames[8],
            WsMessage::text(ServerFrame::Open { c: 9 }.to_json())
        );
        assert_eq!(
            frames[9],
            WsMessage::text(ServerFrame::Credit { c: 9, n: 1, m: 1 }.to_json())
        );
        assert_eq!(
            frames[10],
            WsMessage::binary(frame::encode_data(9, Kind::Text, b"welcome"))
        );
        replay("welcome", &frames);

        // A second message and credit pending when the channel ends
        // must both disappear, even if the writer was asleep.
        let (bytes, queued) = charge(4);
        take(
            &shared,
            9,
            leg::Item {
                msg: WsMessage::text("late"),
                charge: bytes,
            },
        );
        consumed.add(4);
        let closed = ServerFrame::Closed {
            c: 9,
            code: 1000,
            r: String::new(),
        };
        let mut st = shared.lock();
        st.terminal(9, closed.clone(), &shared.wake);
        assert_eq!(
            st.batch(&shared.wake).frames,
            [WsMessage::text(closed.to_json())]
        );
        assert!(st.batch(&shared.wake).frames.is_empty());
        assert_eq!(queued.load(), 0);
    }

    #[tokio::test]
    async fn move_close_survives_an_in_credit_message() {
        let dir = tempfile::tempdir().unwrap();
        let shared = Arc::new(fixture(dir.path()));
        let (mut server, end) = leg::pair(1, 1, leg::Consumed::new(shared.wake.clone()));
        let mut e = entry();
        let ctl = e.ctl.clone();
        e.to_leg = Some(end.to_leg.clone());
        shared.lock().channels.insert(1, e);
        shared
            .lock()
            .control(ServerFrame::Open { c: 1 }, &shared.wake);
        let mut frames = shared.lock().batch(&shared.wake).frames;
        server.closed(1012, "moved".into());
        drop(server);
        on_data(&shared, 1, Kind::Text, b"ok");
        carry(&shared, 1, &ctl, end).await;
        frames.extend(shared.lock().batch(&shared.wake).frames);
        assert_eq!(frames.len(), 2);
        assert_eq!(
            frames[1],
            WsMessage::text(
                ServerFrame::Closed {
                    c: 1,
                    code: 1012,
                    r: "moved".into()
                }
                .to_json()
            )
        );
        replay("move", &frames);
    }

    #[tokio::test(start_paused = true)]
    async fn full_control_turn_wakes_writer_for_credit() {
        let wake = Arc::new(Notify::new());
        let mut st = State::default();
        let consumed = leg::Consumed::new(wake.clone());
        st.channels.insert(
            9,
            Entry {
                in_bytes: 0,
                consumed: Some(consumed.clone()),
                ..entry()
            },
        );
        eight_closes(&mut st, &wake);
        consumed.add(65536);
        wake.notified().await;
        assert_eq!(st.batch(&wake).frames.len(), 8);
        tokio::time::timeout(Duration::from_millis(1), wake.notified())
            .await
            .unwrap();
        assert_eq!(
            st.batch(&wake).frames,
            [WsMessage::text(
                ServerFrame::Credit {
                    c: 9,
                    n: 65536,
                    m: 1
                }
                .to_json()
            )]
        );
        assert_eq!(st.channels[&9].in_bytes, 65536);
    }

    #[tokio::test(start_paused = true)]
    async fn going_grace_begins_after_flush() {
        use tokio_tungstenite::{WebSocketStream, tungstenite::protocol::Role};
        let dir = tempfile::tempdir().unwrap();
        let Shared {
            front,
            actors,
            mut handshake,
            ..
        } = fixture(dir.path());
        // The front has changed since the handshake.
        handshake.front_deploy = Some(Arc::default());
        let permit = actors.reserve_session().unwrap();
        // A one-byte pipe blocks even the hello until the client reads.
        let (a, b) = tokio::io::duplex(1);
        let ws = WebSocketStream::from_raw_socket(a, Role::Server, None).await;
        let mut client = WebSocketStream::from_raw_socket(b, Role::Client, None).await;
        let task = tokio::spawn(run(ws, front, actors, handshake, permit));
        tokio::time::sleep(Duration::from_millis(20_500)).await;
        assert!(
            client
                .next()
                .await
                .unwrap()
                .unwrap()
                .to_text()
                .unwrap()
                .contains("hello")
        );
        assert_eq!(
            client.next().await.unwrap().unwrap(),
            WsMessage::text(ServerFrame::Going { d: 30 }.to_json())
        );
        let start = Instant::now();
        let close = client.next().await.unwrap().unwrap();
        assert!(matches!(close, WsMessage::Close(Some(f)) if u16::from(f.code)==1012));
        assert!(
            start.elapsed() >= Duration::from_secs(30),
            "only {:?}",
            start.elapsed()
        );
        assert_eq!(start.elapsed(), Duration::from_secs(30));
        drop(client);
        task.await.unwrap();
    }
}
