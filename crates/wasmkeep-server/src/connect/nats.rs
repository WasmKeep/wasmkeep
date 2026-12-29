//! NATS (ADR 0032, section 4): `publish` and `request`, over a narrow
//! client of the node's own on a socket the connection policy opened and
//! checked.
//!
//! NATS is a text protocol: control lines ended by `\r\n`, a message's
//! bytes counted on its line. Written here rather than taken from a client
//! crate, as the other connectors are, so that:
//!
//! - no socket is opened but by the pool, through the policy: the servers
//!   a NATS server names in its `INFO` (`connect_urls`, a cluster's
//!   gossip) are never followed, and the binding's hosts are the URL's
//!   alone;
//! - a control line is at most [`MAX_LINE`] bytes, and a message's
//!   announced size is checked against the answer's byte cap before a
//!   byte of its body is read;
//! - `CONNECT` is written with a JSON encoder, so a quote in a password
//!   cannot add a field, and the server's answer to it is never logged or
//!   returned: a refusal is `auth` or `failed`, nothing more;
//! - a reply is taken only on the subject and subscription id the call
//!   made for it, once (`UNSUB <sid> 1` goes before the message), and
//!   anything else closes the connection. A reply with a status (the
//!   server's "no responders" is not counted against that `1`) is
//!   followed by an `UNSUB <sid>` of its own, so no subscription outlives
//!   its call on a pooled connection.
//!
//! `publish` writes the message and a `PING`, and returns at the server's
//! `PONG`: the server has the message, which says nothing of a JetStream
//! stream. With `jetstream` in its options it waits for the stream's
//! acknowledgement instead, on a reply subject of the call's own; the node
//! does not ask the server whether a subject belongs to a stream. A
//! `request` does the same and returns the first reply. Every call checks
//! its subject and headers before anything is sent: no wildcard, no
//! subject of the server's own (`$SYS.`, `$JS.`, `$JSC.`) and no `_INBOX.`
//! subject (the node's replies go there).
//!
//! Once a message may have left, nothing the server answers makes it
//! "not sent": a JetStream answer over the caps, unreadable, or with a
//! status is `unknown-outcome`, and so is a request's reply that carries
//! a status other than the server's own "no responders".

use std::io;
use std::sync::Arc;

use bytes::{Buf as _, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use wasmkeep_wit::wasmkeep::connect::nats::{Ack, Header, JetstreamError, Reply};

use super::Failure;
use super::policy::ConnectFailure;
use super::pool::{MAX_LIFTED, MAX_REQUEST};
use super::wire::{Io, ReadError};

/// The longest control line the server may send (an `INFO` with a
/// cluster's addresses is the longest one).
pub(super) const MAX_LINE: usize = 64 << 10;
/// The longest subject a call may name.
pub(super) const MAX_SUBJECT: usize = 1024;
/// Headers on one message, at most.
pub(super) const MAX_HEADERS: usize = 1024;
/// A server's largest message when its `INFO` gives none (NATS's own
/// default).
const DEFAULT_MAX_PAYLOAD: usize = 1 << 20;
/// Server `PING`s left unanswered between calls before the connection is
/// not reused.
const MAX_OWED_PONGS: usize = 4;
/// Subjects a guest may not publish to: the system account's, JetStream's
/// own (its API, under any domain, `$JS.<domain>.API.`: a stream is the
/// operator's to create; acknowledgements and flow control), JetStream's
/// cluster traffic, and the inboxes the node's own replies use.
const REFUSED_PREFIXES: &[&str] = &["$SYS.", "$JS.", "$JSC.", "_INBOX."];
/// The status a server answers a request with when nobody listens.
const NO_RESPONDERS: u16 = 503;

/// One message a guest sends.
pub(crate) struct Message {
    pub(crate) subject: String,
    pub(crate) headers: Vec<Header>,
    pub(crate) payload: Vec<u8>,
}

/// What a NATS call asks for.
pub(crate) enum Call {
    /// A message, and with `jetstream` the stream's acknowledgement.
    Publish { message: Message, jetstream: bool },
    /// A message on a reply subject of the call's own, and the first reply.
    Request(Message),
}

impl Call {
    fn message(&self) -> &Message {
        match self {
            Self::Publish { message, .. } | Self::Request(message) => message,
        }
    }
}

/// What a NATS call answered.
#[derive(Debug)]
pub(crate) enum Answer {
    /// `publish`: the stream's acknowledgement when it was asked for.
    Published(Option<Ack>),
    /// `request`: the first reply.
    Reply(Reply),
}

/// `publish`: the acknowledgement, if asked for.
pub(crate) fn published(answer: Answer) -> Option<Ack> {
    match answer {
        Answer::Published(ack) => ack,
        Answer::Reply(_) => None,
    }
}

/// `request`: its reply.
pub(crate) fn reply(answer: Answer) -> Reply {
    match answer {
        Answer::Reply(reply) => reply,
        Answer::Published(_) => Reply {
            headers: Vec::new(),
            payload: Vec::new(),
        },
    }
}

/// Refuses a call before anything is sent: a subject or a header that is
/// not allowed, too many headers, or more than [`MAX_REQUEST`] bytes.
pub(super) fn check(call: &Call) -> Result<(), Failure> {
    let message = call.message();
    if let Some(why) = refused_subject(&message.subject) {
        return Err(Failure::NotAllowed(why));
    }
    if message.headers.len() > MAX_HEADERS {
        return Err(Failure::TooLarge);
    }
    for header in &message.headers {
        if let Some(why) = refused_header(header) {
            return Err(Failure::NotAllowed(why));
        }
    }
    let bytes = message
        .subject
        .len()
        .saturating_add(header_block_len(&message.headers))
        .saturating_add(message.payload.len());
    if bytes > MAX_REQUEST || lifted_len(message) > MAX_LIFTED {
        return Err(Failure::TooLarge);
    }
    Ok(())
}

/// Why a subject is refused, or `None`: empty or longer than
/// [`MAX_SUBJECT`], an empty token, whitespace or a control character
/// (the subject goes on a control line), a wildcard (`*`, `>`: a message
/// is published to one subject), or one of [`REFUSED_PREFIXES`].
pub(super) fn refused_subject(subject: &str) -> Option<String> {
    if subject.is_empty() {
        return Some("a subject may not be empty".into());
    }
    if subject.len() > MAX_SUBJECT {
        return Some(format!("a subject is at most {MAX_SUBJECT} bytes"));
    }
    if subject.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Some("a subject may not hold whitespace or a control character".into());
    }
    if subject.contains(['*', '>']) {
        return Some("a subject may not hold a wildcard (`*`, `>`)".into());
    }
    if subject.split('.').any(str::is_empty) {
        return Some("a subject may not have an empty token".into());
    }
    if let Some(prefix) = REFUSED_PREFIXES.iter().find(|p| subject.starts_with(**p)) {
        return Some(format!("a subject starting with `{prefix}` is refused"));
    }
    None
}

/// Why a header is refused, or `None`: a name that is empty or holds a
/// character outside printable ASCII, a space or a `:`; a value with a
/// CR, an LF or another control character. Either would let a guest end
/// the header block early and write a line of its own.
pub(super) fn refused_header(header: &Header) -> Option<String> {
    if header.name.is_empty()
        || !header
            .name
            .bytes()
            .all(|b| b.is_ascii_graphic() && b != b':')
    {
        return Some(
            "a header name is printable ASCII, without a space or `:`, and not empty".into(),
        );
    }
    if header.value.chars().any(|c| c.is_control() && c != '\t') {
        return Some("a header value may not hold a line break or a control character".into());
    }
    None
}

/// The header block of `headers` (`NATS/1.0`, one `Name: value` line
/// each, an empty line), or nothing when there is none.
pub(super) fn header_block(headers: &[Header]) -> Vec<u8> {
    if headers.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(header_block_len(headers));
    out.extend_from_slice(b"NATS/1.0\r\n");
    for h in headers {
        out.extend_from_slice(h.name.as_bytes());
        out.extend_from_slice(b": ");
        out.extend_from_slice(h.value.as_bytes());
        out.extend_from_slice(b"\r\n");
    }
    out.extend_from_slice(b"\r\n");
    out
}

fn header_block_len(headers: &[Header]) -> usize {
    if headers.is_empty() {
        return 0;
    }
    headers.iter().fold(12, |n, h| {
        n.saturating_add(h.name.len())
            .saturating_add(h.value.len())
            .saturating_add(4)
    })
}

/// What the host's copy of `message` weighs, counted as the runtime's
/// host-call limit counts a lift.
fn lifted_len(message: &Message) -> usize {
    message.headers.iter().fold(
        message
            .subject
            .len()
            .saturating_add(message.payload.len())
            .saturating_add(
                message
                    .headers
                    .len()
                    .saturating_mul(std::mem::size_of::<Header>()),
            ),
        |n, h| n.saturating_add(h.name.len()).saturating_add(h.value.len()),
    )
}

/// What a server said of itself in `INFO`: only what this client reads.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Info {
    /// The largest message it takes, headers included.
    pub(super) max_payload: Option<u64>,
    /// It supports headers (NATS 2.2 and later).
    pub(super) headers: bool,
    pub(super) tls_required: bool,
    pub(super) tls_available: bool,
    /// Lame duck mode: the server is about to stop.
    pub(super) ldm: bool,
}

impl Info {
    fn parse(json: &[u8]) -> Option<Self> {
        let value: serde_json::Value = serde_json::from_slice(json).ok()?;
        let object = value.as_object()?;
        let flag = |key: &str| {
            object
                .get(key)
                .map_or(Some(false), serde_json::Value::as_bool)
        };
        Some(Self {
            max_payload: match object.get("max_payload") {
                Some(value) => Some(value.as_u64()?),
                None => None,
            },
            headers: flag("headers")?,
            tls_required: flag("tls_required")?,
            tls_available: flag("tls_available")?,
            ldm: flag("ldm")?,
        })
    }

    /// The largest message to send this server, headers included: what it
    /// says, within [`MAX_REQUEST`]; NATS's default when it says nothing.
    pub(super) fn max_message(&self) -> usize {
        self.max_payload
            .filter(|m| *m > 0)
            .map_or(DEFAULT_MAX_PAYLOAD, |m| {
                usize::try_from(m).unwrap_or(usize::MAX).min(MAX_REQUEST)
            })
    }
}

/// One frame of the server's.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Frame {
    Info(Info),
    /// `MSG` or `HMSG`: a message on a subscription.
    Msg {
        subject: String,
        sid: u64,
        /// The header block, for an `HMSG`.
        headers: Option<Vec<u8>>,
        payload: Vec<u8>,
    },
    Ping,
    Pong,
    Ok,
    /// `-ERR`, without its quotes.
    Err(String),
}

/// A decimal count of a control line: digits only.
fn number(s: &str) -> Result<u64, ReadError> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(ReadError::Protocol);
    }
    s.parse().map_err(|_| ReadError::Protocol)
}

/// Takes one whole frame off the front of `buf`, or `None` when more bytes
/// are needed (nothing is taken then). A control line longer than
/// [`MAX_LINE`] is a protocol error; a message whose announced size passes
/// `max_message` is `too-large` before its body is waited for.
pub(super) fn decode(buf: &mut BytesMut, max_message: u64) -> Result<Option<Frame>, ReadError> {
    let scan = &buf[..buf.len().min(MAX_LINE + 2)];
    let Some(end) = scan.windows(2).position(|w| w == b"\r\n") else {
        if buf.len() > MAX_LINE + 1 {
            return Err(ReadError::Protocol);
        }
        return Ok(None);
    };
    let line = std::str::from_utf8(&buf[..end]).map_err(|_| ReadError::Protocol)?;
    let (op, rest) = line
        .split_once([' ', '\t'])
        .map_or((line, ""), |(op, rest)| (op, rest.trim()));
    let frame = match op.to_ascii_uppercase().as_str() {
        "PING" => Frame::Ping,
        "PONG" => Frame::Pong,
        "+OK" => Frame::Ok,
        "-ERR" => Frame::Err(
            rest.strip_prefix('\'')
                .and_then(|r| r.strip_suffix('\''))
                .unwrap_or(rest)
                .to_owned(),
        ),
        "INFO" => Frame::Info(Info::parse(rest.as_bytes()).ok_or(ReadError::Protocol)?),
        op @ ("MSG" | "HMSG") => {
            let args: Vec<&str> = rest.split_ascii_whitespace().collect();
            let with_headers = op == "HMSG";
            // MSG <subject> <sid> [reply-to] <#bytes>
            // HMSG <subject> <sid> [reply-to] <#header bytes> <#total bytes>
            let counts = if with_headers { 2 } else { 1 };
            if args.len() != 2 + counts && args.len() != 3 + counts {
                return Err(ReadError::Protocol);
            }
            let total = number(args[args.len() - 1])?;
            let header_len = if with_headers {
                number(args[args.len() - 2])?
            } else {
                0
            };
            if header_len > total {
                return Err(ReadError::Protocol);
            }
            // Checked before a byte of the body is waited for.
            if total > max_message {
                return Err(ReadError::TooLarge);
            }
            let total = usize::try_from(total).map_err(|_| ReadError::TooLarge)?;
            let header_len = usize::try_from(header_len).map_err(|_| ReadError::TooLarge)?;
            let start = end + 2;
            if buf.len() < start + total + 2 {
                return Ok(None);
            }
            if &buf[start + total..start + total + 2] != b"\r\n" {
                return Err(ReadError::Protocol);
            }
            let subject = args[0].to_owned();
            let sid = number(args[1])?;
            let body = &buf[start..start + total];
            let headers = with_headers.then(|| body[..header_len].to_vec());
            let payload = body[header_len..].to_vec();
            buf.advance(start + total + 2);
            return Ok(Some(Frame::Msg {
                subject,
                sid,
                headers,
                payload,
            }));
        }
        _ => return Err(ReadError::Protocol),
    };
    buf.advance(end + 2);
    Ok(Some(frame))
}

/// A reply's header block, read: its status (`NATS/1.0 503`), and its
/// headers, at most `max_headers` of them.
pub(super) fn parse_headers(
    block: &[u8],
    max_headers: u64,
) -> Result<(Option<u16>, Vec<Header>), ReadError> {
    let text = String::from_utf8_lossy(block);
    let Some(body) = text.strip_suffix("\r\n\r\n") else {
        return Err(ReadError::Protocol);
    };
    let mut lines = body.split("\r\n");
    let first = lines.next().unwrap_or_default();
    let Some(after) = first.strip_prefix("NATS/1.0") else {
        return Err(ReadError::Protocol);
    };
    let status = match after.trim_start().split_ascii_whitespace().next() {
        None => None,
        Some(code) => Some(u16::try_from(number(code)?).map_err(|_| ReadError::Protocol)?),
    };
    let mut headers = Vec::new();
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            return Err(ReadError::Protocol);
        };
        if headers.len() as u64 >= max_headers {
            return Err(ReadError::TooLarge);
        }
        headers.push(Header {
            name: name.trim().to_owned(),
            value: value.trim().to_owned(),
        });
    }
    Ok((status, headers))
}

/// Reads frames from `io` into `buf` until one is whole.
async fn read_frame<R: AsyncRead + Unpin + ?Sized>(
    io: &mut R,
    buf: &mut BytesMut,
    max_message: u64,
) -> Result<Frame, ReadError> {
    loop {
        if let Some(frame) = decode(buf, max_message)? {
            return Ok(frame);
        }
        buf.reserve(16 << 10);
        let read = io.take(16 << 10).read_buf(buf).await?;
        if read == 0 {
            return Err(ReadError::Broken);
        }
    }
}

/// A fresh reply subject of the node's own: 128 random bits.
fn inbox() -> Option<String> {
    use std::fmt::Write as _;
    let mut bytes = [0u8; 16];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut bytes).ok()?;
    let mut out = String::from("_INBOX.");
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    Some(out)
}

/// What a session opens with: the URL's credentials, and whether it is
/// plain (`nats://`) or TLS verified against `tls`'s name (`tls://`).
pub(super) struct Startup<'a> {
    pub(super) user: &'a str,
    /// The password, or the token when there is no user.
    pub(super) password: &'a str,
    pub(super) tls: Option<&'a (
        Arc<rustls::ClientConfig>,
        rustls::pki_types::ServerName<'static>,
    )>,
}

/// One open session, past `CONNECT` and its `PONG`.
pub(super) struct Conn {
    io: Box<dyn Io>,
    buf: BytesMut,
    /// When it last went back to the pool.
    pub(super) idle_since: tokio::time::Instant,
    /// Its place in the node's connector sockets, held for its life.
    pub(super) socket: Option<tokio::sync::OwnedSemaphorePermit>,
    /// The largest message the server takes, headers included.
    max_message: usize,
    /// The last subscription id used.
    sid: u64,
    /// Server `PING`s that came while it was idle: answered with the next
    /// call's first write.
    owed_pongs: usize,
    /// It is not handed out again (a lame duck's, a live subscription).
    spoiled: bool,
    /// A status may leave the current subscription live until cleanup.
    unsubscribe: bool,
    /// A reply or refusal arrived before the trailing PONG.
    pending_pong: bool,
}

/// Whether a server's error is about authentication: the session's
/// credentials were refused.
fn is_auth_error(e: &str) -> bool {
    let e = e.to_ascii_lowercase();
    e.contains("authorization") || e.contains("authentication")
}

/// A permissions error, after which the server keeps the connection.
fn is_permission_error(e: &str) -> bool {
    e.to_ascii_lowercase().starts_with("permissions violation")
}

impl Conn {
    /// Reads the server's `INFO` on `tcp`, starts TLS when the URL asks
    /// for it (refused, as `tls`, when the server offers none), sends
    /// `CONNECT` and a `PING`, and waits for the `PONG`. The server's
    /// answers are never kept.
    pub(super) async fn start<S: Io + 'static>(
        mut tcp: S,
        s: &Startup<'_>,
    ) -> Result<Self, ConnectFailure> {
        let mut buf = BytesMut::with_capacity(4096);
        let info = match read_frame(&mut tcp, &mut buf, 0).await {
            Ok(Frame::Info(info)) => info,
            _ => return Err(ConnectFailure::Failed),
        };
        // Headers carry a request's status (no responders) and JetStream's
        // options: a server before NATS 2.2 is not served.
        if !info.headers {
            return Err(ConnectFailure::Failed);
        }
        // Nothing of the session is sent before TLS: the server waits for
        // the handshake after its `INFO`, and anything else it sent is not
        // NATS.
        if !buf.is_empty() {
            return Err(ConnectFailure::Failed);
        }
        let io: Box<dyn Io> = match s.tls {
            None if info.tls_required => return Err(ConnectFailure::Tls),
            None => Box::new(tcp),
            Some(_) if !info.tls_required && !info.tls_available => {
                return Err(ConnectFailure::Tls);
            }
            Some((config, name)) => {
                let stream = tokio_rustls::TlsConnector::from(Arc::clone(config))
                    .connect(name.clone(), tcp)
                    .await
                    .map_err(|_| ConnectFailure::Tls)?;
                Box::new(stream)
            }
        };
        let mut conn = Self {
            io,
            buf,
            idle_since: tokio::time::Instant::now(),
            socket: None,
            max_message: info.max_message(),
            sid: 0,
            owed_pongs: 0,
            spoiled: false,
            unsubscribe: false,
            pending_pong: false,
        };
        let mut connect = serde_json::json!({
            "verbose": false,
            "pedantic": false,
            "tls_required": s.tls.is_some(),
            "name": "wasmkeep",
            "lang": "rust",
            "version": env!("CARGO_PKG_VERSION"),
            "protocol": 1,
            "echo": false,
            "headers": true,
            "no_responders": true,
        });
        if !s.user.is_empty() {
            connect["user"] = s.user.into();
            connect["pass"] = s.password.into();
        } else if !s.password.is_empty() {
            connect["auth_token"] = s.password.into();
        }
        let mut out = b"CONNECT ".to_vec();
        out.extend_from_slice(connect.to_string().as_bytes());
        out.extend_from_slice(b"\r\nPING\r\n");
        conn.send(&out).await.map_err(|_| ConnectFailure::Failed)?;
        loop {
            match conn.next(0).await {
                Ok(Frame::Pong) => break,
                Ok(Frame::Ping) => conn
                    .send(b"PONG\r\n")
                    .await
                    .map_err(|_| ConnectFailure::Failed)?,
                Ok(Frame::Ok | Frame::Info(_)) => {}
                Ok(Frame::Err(e)) if is_auth_error(&e) => return Err(ConnectFailure::Auth),
                _ => return Err(ConnectFailure::Failed),
            }
        }
        // A server sends an `INFO` of its own right after the `PONG` (the
        // session's, `connect_info`): what came whole is read now, a part
        // waits for the first call.
        loop {
            match decode(&mut conn.buf, 0) {
                Ok(None) => break,
                Ok(Some(Frame::Info(info))) => conn.spoiled |= info.ldm,
                Ok(Some(Frame::Ping)) => conn.owed_pongs += 1,
                Ok(Some(Frame::Ok)) => {}
                _ => return Err(ConnectFailure::Failed),
            }
        }
        Ok(conn)
    }

    async fn send(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.io.write_all(bytes).await?;
        self.io.flush().await
    }

    async fn next(&mut self, max_message: u64) -> Result<Frame, ReadError> {
        read_frame(&mut self.io, &mut self.buf, max_message).await
    }

    /// Whether the connection can be handed out again. A server sends
    /// frames on its own between calls: a `PING` (answered with the next
    /// call's first write) and an `INFO` (a lame duck's is not reused).
    /// Anything else, a closed socket, or a frame cut in half, and it is
    /// not.
    pub(super) fn is_clean(&mut self) -> bool {
        if self.spoiled {
            return false;
        }
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        let mut chunk = [0u8; 4096];
        loop {
            if self.buf.len() > MAX_LINE {
                return false;
            }
            let mut read = tokio::io::ReadBuf::new(&mut chunk);
            match std::pin::Pin::new(&mut self.io).poll_read(&mut cx, &mut read) {
                std::task::Poll::Pending => break,
                std::task::Poll::Ready(Ok(())) if read.filled().is_empty() => return false,
                std::task::Poll::Ready(Ok(())) => self.buf.extend_from_slice(read.filled()),
                std::task::Poll::Ready(Err(_)) => return false,
            }
        }
        loop {
            match decode(&mut self.buf, 0) {
                Ok(Some(Frame::Ping)) => self.owed_pongs += 1,
                Ok(Some(Frame::Info(info))) if !info.ldm => {}
                Ok(Some(Frame::Ok)) => {}
                Ok(None) => return self.buf.is_empty() && self.owed_pongs <= MAX_OWED_PONGS,
                _ => return false,
            }
        }
    }

    /// Runs `call`: the message, a `PING`, and for a request or a
    /// JetStream publish a subscription of the call's own, made before
    /// the message and ended by the server after one reply, or by the
    /// call itself after a reply with a status. Returns the
    /// answer and whether the connection may be reused; `sent` once a
    /// byte may have left. A reply's headers count against the answer's
    /// rows, its bytes against its bytes (`caps`).
    pub(super) async fn run(
        &mut self,
        call: &Call,
        caps: (u64, u64),
        end: tokio::time::Instant,
        sent: &mut bool,
    ) -> Result<(Result<Answer, Failure>, bool), ReadError> {
        let (message, jetstream, wants_reply) = match call {
            Call::Publish { message, jetstream } => (message, *jetstream, *jetstream),
            Call::Request(message) => (message, false, true),
        };
        let block = header_block(&message.headers);
        // The server's own limit, from its `INFO`: nothing is sent.
        if block.len().saturating_add(message.payload.len()) > self.max_message {
            return Ok((Err(Failure::TooLarge), true));
        }
        let reply_to = if wants_reply {
            let Some(inbox) = inbox() else {
                return Ok((
                    Err(Failure::Unavailable(
                        "no reply subject could be made".into(),
                    )),
                    true,
                ));
            };
            Some(inbox)
        } else {
            None
        };
        let mut out = Vec::with_capacity(block.len() + message.payload.len() + 256);
        for _ in 0..self.owed_pongs {
            out.extend_from_slice(b"PONG\r\n");
        }
        self.owed_pongs = 0;
        let sid = self.sid + 1;
        if let Some(inbox) = &reply_to {
            self.sid = sid;
            out.extend_from_slice(format!("SUB {inbox} {sid}\r\nUNSUB {sid} 1\r\n").as_bytes());
        }
        let reply_part = reply_to
            .as_deref()
            .map_or(String::new(), |r| format!(" {r}"));
        if block.is_empty() {
            out.extend_from_slice(
                format!(
                    "PUB {}{reply_part} {}\r\n",
                    message.subject,
                    message.payload.len()
                )
                .as_bytes(),
            );
        } else {
            out.extend_from_slice(
                format!(
                    "HPUB {}{reply_part} {} {}\r\n",
                    message.subject,
                    block.len(),
                    block.len() + message.payload.len()
                )
                .as_bytes(),
            );
            out.extend_from_slice(&block);
        }
        out.extend_from_slice(&message.payload);
        out.extend_from_slice(b"\r\nPING\r\n");
        super::wire::before_send(end)?;
        *sent = true;
        self.send(&out).await?;
        match self
            .answer(&message.subject, sid, reply_to, jetstream, caps)
            .await
        {
            // The stream may have kept the message: its answer passing a
            // cap says nothing of that.
            Err(ReadError::TooLarge) if jetstream => Ok((
                Err(Failure::Unknown(
                    "the stream's answer passed the binding's caps: the message may have been \
                     kept"
                        .into(),
                )),
                false,
            )),
            other => other,
        }
    }

    /// Once the inbox answered, PONG is needed only for reuse. A core
    /// publish without an inbox still needs PONG to establish success.
    pub(super) async fn cleanup(&mut self) -> bool {
        if std::mem::take(&mut self.pending_pong) {
            loop {
                match self.next(0).await {
                    Ok(Frame::Pong) => break,
                    Ok(Frame::Ok) => {}
                    Ok(Frame::Info(info)) if !info.ldm => {}
                    Ok(Frame::Ping) => {
                        if self.send(b"PONG\r\n").await.is_err() {
                            return false;
                        }
                    }
                    _ => return false,
                }
            }
        }
        !std::mem::take(&mut self.unsubscribe)
            || self
                .send(format!("UNSUB {}\r\n", self.sid).as_bytes())
                .await
                .is_ok()
    }

    /// Reads what the server answers a call to `subject` sent with the
    /// subscription id `sid` and the reply subject `reply_to`.
    async fn answer(
        &mut self,
        subject: &str,
        sid: u64,
        reply_to: Option<String>,
        jetstream: bool,
        caps: (u64, u64),
    ) -> Result<(Result<Answer, Failure>, bool), ReadError> {
        // A reply or refusal settles the call even if PONG follows it.
        // A message on another subscription is a protocol error.
        let max_message = caps.1;
        let (mut pong, mut refused, mut got) = (false, None::<String>, None);
        while got.is_none() && refused.is_none() && (!pong || reply_to.is_some()) {
            match self.next(max_message).await? {
                Frame::Pong if !pong => pong = true,
                Frame::Pong => return Err(ReadError::Protocol),
                Frame::Ping => self.send(b"PONG\r\n").await?,
                Frame::Ok => {}
                Frame::Info(info) => self.spoiled |= info.ldm,
                Frame::Err(e) if is_permission_error(&e) => {
                    refused = Some(e);
                }
                // Any other error closes the connection on the server's side.
                Frame::Err(_) => {
                    return Ok((
                        Err(Failure::Unknown(
                            "the server answered an error and closed the connection".into(),
                        )),
                        false,
                    ));
                }
                Frame::Msg {
                    subject,
                    sid: on,
                    headers,
                    payload,
                } if on == sid && reply_to.as_deref() == Some(subject.as_str()) => {
                    got = Some((headers, payload));
                }
                Frame::Msg { .. } => return Err(ReadError::Protocol),
            }
        }
        self.pending_pong = !pong;
        let reusable = !self.spoiled;
        if let Some(e) = refused {
            if e.to_ascii_lowercase().contains("subscription") {
                // The message went; its answer cannot come.
                return Ok((
                    Err(Failure::Unknown(
                        "the server refused the reply's subscription: the message was \
                         published and its answer is lost"
                            .into(),
                    )),
                    false,
                ));
            }
            // A subscription of the call's may still be live. The guest
            // gets a fixed text naming the subject it sent, never the
            // server's, which may hold anything, the session's credentials
            // included.
            return Ok((
                Err(Failure::Server(format!(
                    "publishing to \"{subject}\" is refused by the server's permissions"
                ))),
                reusable && reply_to.is_none(),
            ));
        }
        let Some((headers, payload)) = got else {
            return Ok((Ok(Answer::Published(None)), reusable));
        };
        let (status, headers, block) = match headers {
            Some(block) => {
                let (status, headers) = parse_headers(&block, caps.0)?;
                (status, headers, block)
            }
            None => (None, Vec::new(), Default::default()),
        };
        // A status ends the call, and the subscription may outlive it: the
        // server writes its own "no responders" straight to the client,
        // and it does not count against `UNSUB <sid> 1`. Ended here by
        // name, before the connection goes back to the pool, whatever the
        // status (the server ignores an id it no longer has). The answer
        // is known whatever comes of this write; a connection it fails on
        // is not reused.
        self.unsubscribe = status.is_some();
        // Charged as kept: a byte that is not UTF-8 becomes three.
        let kept = headers.iter().fold(payload.len() as u64, |n, h| {
            n.saturating_add((h.name.len() + h.value.len()) as u64)
        });
        if kept > caps.1 {
            return Err(ReadError::TooLarge);
        }
        if servers_no_responders(status, &block, &headers, &payload) {
            return Ok((Err(Failure::NoResponders), reusable));
        }
        if jetstream {
            if let Some(code) = status {
                return Ok((
                    Err(Failure::Unknown(format!(
                        "the stream answered with status {code}: the message may have been kept"
                    ))),
                    reusable,
                ));
            }
            return Ok((ack(&payload), reusable));
        }
        // A status other than the server's "no responders": the request
        // reached someone, who may have acted on it.
        if let Some(code) = status {
            return Ok((
                Err(Failure::Unknown(format!(
                    "the reply carried status {code}: the request may have been acted on"
                ))),
                reusable,
            ));
        }
        Ok((Ok(Answer::Reply(Reply { headers, payload })), reusable))
    }
}

/// Whether a reply matches the no-responders status as `nats-server`
/// writes it: `NATS/1.0 503` with no description, no body, and no header
/// but `Nats-Subject` (older servers send none). Its value is not compared
/// with the request's subject: an account's subject mapping rewrites it
/// first. A service can send exactly this status after acting on the
/// request. Only a description, another header or a body distinguishes it.
pub(super) fn servers_no_responders(
    status: Option<u16>,
    block: &[u8],
    headers: &[Header],
    payload: &[u8],
) -> bool {
    let first = block
        .split(|b| *b == b'\n')
        .next()
        .unwrap_or_default()
        .trim_ascii();
    status == Some(NO_RESPONDERS)
        && payload.is_empty()
        && first == b"NATS/1.0 503"
        && headers.len() <= 1
        && headers
            .iter()
            .all(|h| h.name.eq_ignore_ascii_case("Nats-Subject"))
}

/// The text a stream's refusal of a publish carries to the guest, by its
/// JetStream `err_code`: `nats-server`'s own description for the codes a
/// publish can meet (without the values a template fills in), else a fixed
/// text. Never the server's text, which may hold anything.
fn jetstream_text(err_code: u16) -> &'static str {
    match err_code {
        10023 => "insufficient resources",
        10047 => "insufficient storage resources available",
        10054 => "message size exceeds maximum allowed",
        10059 => "stream not found",
        10060 => "expected stream does not match",
        10063 => "expected stream sequence does not match",
        10070 => "wrong last msg ID",
        10071 | 10164 => "wrong last sequence",
        10097 => "header size exceeds maximum allowed of 64k",
        10109 => "invalid operation on sealed stream",
        10118 | 10194 => "stream is offline",
        10158 => "duplicate message id is in process",
        10163 => "expected last sequence per subject temporarily unavailable",
        10165 => "invalid per-message TTL",
        10166 => "per-message TTL is disabled",
        10167 => "too many requests",
        10168 => "message counters is disabled",
        10169 => "message counter increment is missing",
        10170 => "message counter has payload",
        10171 => "message counter increment is invalid",
        10172 => "message counter is broken",
        10180 => "min last sequence",
        10188 => "message schedules is disabled",
        10189 => "message schedules pattern is invalid",
        10190 => "message schedules target is invalid",
        10191 => "message schedules invalid per-message TTL",
        10192 => "message schedules invalid rollup",
        10193 => "missing sequence for expected last sequence per subject",
        10227 => "message stream source header is not allowed",
        _ => "the stream refused the message",
    }
}

/// A JetStream stream's answer to a publish: its acknowledgement, or its
/// refusal. One that does not read as either: the message may have been
/// kept.
pub(super) fn ack(payload: &[u8]) -> Result<Answer, Failure> {
    let unknown = || {
        Failure::Unknown(
            "the stream's answer did not read as an acknowledgement: the message may have been \
             kept"
                .into(),
        )
    };
    let value: serde_json::Value = serde_json::from_slice(payload).map_err(|_| unknown())?;
    let duplicate = value
        .get("duplicate")
        .map_or(Some(false), serde_json::Value::as_bool)
        .ok_or_else(unknown)?;
    if let Some(error) = value.get("error") {
        // A refusal only when it reads as one whole, and gives no sequence
        // (a server sends `"seq":0` beside a refusal): anything less may
        // hide a message the stream kept.
        let code = |key: &str| {
            error
                .get(key)
                .and_then(serde_json::Value::as_u64)
                .and_then(|c| u16::try_from(c).ok())
        };
        let (Some(code), Some(err_code), Some(_)) = (
            code("code"),
            code("err_code"),
            error.get("description").and_then(serde_json::Value::as_str),
        ) else {
            return Err(unknown());
        };
        let sequence = value.get("seq").map(serde_json::Value::as_u64);
        if duplicate || !matches!(sequence, None | Some(Some(0))) || code < 400 {
            return Err(unknown());
        }
        // The description is the node's, from the code (#618): the
        // server's own may hold anything, the session's credentials
        // included.
        return Err(Failure::Jetstream(JetstreamError {
            code,
            err_code,
            description: jetstream_text(err_code).to_owned(),
        }));
    }
    let stream = value
        .get("stream")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(unknown)?;
    let sequence = value
        .get("seq")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(unknown)?;
    Ok(Answer::Published(Some(Ack {
        stream: stream.to_owned(),
        sequence,
        duplicate,
    })))
}

#[cfg(test)]
mod tests;
