//! One request at a time on a connection that the policy opened, and what is known of its
//! outcome.
//!
//! hyper's connection is used without its pool, which would send a request again by itself on
//! a new connection when a kept one turns out to be closed. The bytes that leave are counted
//! instead: with none gone, nothing was asked, and the caller may try again.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};

use bytes::{Bytes, BytesMut};
use http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use http_body_util::{BodyExt as _, Full};
use hyper::client::conn::http1;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::Instant;

use super::super::Failure;
use super::super::policy::{ConnectFailure, ConnectPolicy, Gated};
use super::answer::{self, Page};
use super::key::Key;
use super::sign::{self, Moment};
use super::target::Target;
use super::{Error, Info, MAX_BODY, MAX_ERROR, MAX_KEYS, MAX_LIST, Reservation};

/// Counts what was written to a socket.
struct Counted<S> {
    inner: S,
    written: Arc<AtomicU64>,
}

impl<S: AsyncRead + Unpin> AsyncRead for Counted<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Counted<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        // Before it is tried: one that fails half way may have sent a part.
        self.written.fetch_add(1, Ordering::SeqCst);
        let wrote = Pin::new(&mut self.inner).poll_write(cx, buf);
        if wrote.is_pending() {
            self.written.fetch_sub(1, Ordering::SeqCst);
        }
        wrote
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// Whether a request changes something. One that does not may always be sent again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Effect {
    Reads,
    Writes,
}

impl Effect {
    /// It went out, and what became of it is not known.
    fn unknown(self, why: &str) -> Error {
        Error::Connect(match self {
            Self::Reads => Failure::Unavailable(why.to_owned()),
            Self::Writes => Failure::Unknown(why.to_owned()),
        })
    }
}

/// When a `put` writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Condition<'a> {
    Any,
    /// Only where nothing is.
    Absent,
    /// Only over the object with this etag.
    Etag(&'a str),
}

/// A request before it is signed.
struct Ask<'a> {
    method: Method,
    path: String,
    query: String,
    headers: Vec<(&'static str, String)>,
    body: Bytes,
    effect: Effect,
    /// How much of an answer that is a success is read.
    most: usize,
    /// A whole GET or a list reserves bytes as the length becomes known.
    grow: Option<&'a mut Reservation>,
    marker: bool,
    call: Call<'a>,
}

struct Answer {
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
    error: answer::Refusal,
    /// Whether all of it was read, and the server keeps the connection.
    kept: bool,
}

/// A connection to a binding's bucket. One request at a time; not used again once
/// [`Self::reusable`] says no.
pub(crate) struct Connection {
    pub(crate) idle_since: Instant,
    pub(crate) socket: Option<tokio::sync::OwnedSemaphorePermit>,
    target: Arc<Target>,
    sender: http1::SendRequest<Full<Bytes>>,
    written: Arc<AtomicU64>,
    /// An answer was left half read, or a request half sent.
    broken: bool,
    /// Runs the connection, and ends with this.
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Connection {
    /// Opens one, to an address that `policy` allows. Nothing that names the binding or its
    /// bucket is in the error.
    pub(crate) async fn open(
        target: Arc<Target>,
        policy: &ConnectPolicy,
        deadline: Instant,
    ) -> Result<Self, ConnectFailure> {
        let (host, port, plain) = (target.host.as_str(), target.port, target.plain);
        let (socket, checked) = policy.connect(host, port, plain, deadline).await?;
        let (socket, _armed) = Gated::new(socket, &checked);
        if plain {
            return Self::on(target, socket, deadline).await;
        }
        let name = rustls::pki_types::ServerName::try_from(host.to_owned())
            .map_err(|_| ConnectFailure::Tls)?;
        let config = policy.tls_config().map_err(|_| ConnectFailure::Tls)?;
        let shake = tokio_rustls::TlsConnector::from(config).connect(name, socket);
        let socket = tokio::time::timeout_at(deadline, shake)
            .await
            .map_err(|_| ConnectFailure::Failed)?
            .map_err(|_| ConnectFailure::Tls)?;
        Self::on(target, socket, deadline).await
    }

    pub(super) async fn on<S>(
        target: Arc<Target>,
        socket: S,
        deadline: Instant,
    ) -> Result<Self, ConnectFailure>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let written = Arc::new(AtomicU64::new(0));
        let io = hyper_util::rt::TokioIo::new(Counted {
            inner: socket,
            written: Arc::clone(&written),
        });
        let (sender, connection) = tokio::time::timeout_at(deadline, http1::handshake(io))
            .await
            .map_err(|_| ConnectFailure::Failed)?
            .map_err(|_| ConnectFailure::Failed)?;
        let task = tokio::spawn(async move {
            // Its error is the request's, which has it too.
            let _ = connection.await;
        });
        Ok(Self {
            target,
            sender,
            idle_since: Instant::now(),
            socket: None,
            written,
            broken: false,
            task,
        })
    }

    /// Whether another request may go out on it.
    pub(crate) fn reusable(&self) -> bool {
        !self.broken && !self.sender.is_closed()
    }

    /// Sends a request, once, and reads its answer.
    async fn send(&mut self, ask: Ask<'_>) -> Result<Answer, Error> {
        let effect = ask.effect;
        // A future is tried once even when its time is over.
        if Instant::now() >= ask.call.deadline {
            return Err(Error::unavailable("the request was not sent"));
        }
        let before = self.written.load(Ordering::SeqCst);
        let deadline = ask.call.deadline;
        self.broken = true;
        let mut submitted = false;
        let mut refusal = None;
        let done =
            tokio::time::timeout_at(deadline, self.exchange(ask, &mut submitted, &mut refusal))
                .await;
        let gone = self.written.load(Ordering::SeqCst) != before;
        if !matches!(done, Ok(Ok(_)))
            && let Some(error) = refusal
        {
            return Err(error);
        }
        match done {
            Ok(Ok(answer)) => {
                self.broken = !answer.kept;
                Ok(answer)
            }
            Ok(Err(Broke::Limit)) => Err(Error::Connect(Failure::TooLarge)),
            Ok(Err(Broke::Busy)) => Err(Error::Busy),
            Ok(Err(Broke::Refused(why))) => Err(Error::refused(why)),
            // After a timeout the driver can still write a queued request.
            // A counter sampled before it stops cannot rule that out.
            Err(_) if submitted => Err(effect.unknown("the deadline passed before the answer")),
            _ if !gone => Err(Error::unavailable("the request was not sent")),
            Ok(Err(Broke::Cut)) => Err(effect.unknown("the connection broke before the answer")),
            Err(_) => Err(effect.unknown("the deadline passed before the answer")),
        }
    }

    async fn exchange(
        &mut self,
        ask: Ask<'_>,
        submitted: &mut bool,
        refusal: &mut Option<Error>,
    ) -> Result<Answer, Broke> {
        let (payload, now) = (sign::sha256(&ask.body), Moment::at(ask.call.now));
        let mut headers = ask.headers;
        headers.push(("host", self.target.authority()));
        headers.push(("x-amz-content-sha256", payload.clone()));
        headers.push(("x-amz-date", now.text().to_owned()));
        headers.sort();
        let authorization = sign::authorization(
            &self.target,
            &now,
            &sign::Request {
                method: ask.method.as_str(),
                path: &ask.path,
                query: &ask.query,
                headers: &headers,
                payload: &payload,
            },
        );
        let refused = |_| Broke::Refused("a header of the request cannot be sent");
        // A path that begins with two slashes is one here, not a host.
        let path = if ask.query.is_empty() {
            ask.path
        } else {
            format!("{}?{}", ask.path, ask.query)
        };
        let path = http::uri::PathAndQuery::try_from(path)
            .map_err(|_| Broke::Refused("the key cannot be sent"))?;
        let put = ask.method == Method::PUT;
        let mut request = http::Request::new(Full::new(ask.body));
        *request.method_mut() = ask.method;
        *request.uri_mut() = http::Uri::from(path);
        for (name, value) in &headers {
            let value = HeaderValue::from_str(value).map_err(refused)?;
            request.headers_mut().insert(*name, value);
        }
        let mut authorization = HeaderValue::try_from(authorization)
            .map_err(|_| Broke::Refused("a header of the request cannot be sent"))?;
        authorization.set_sensitive(true);
        request
            .headers_mut()
            .insert(header::AUTHORIZATION, authorization);

        self.sender.ready().await.map_err(|_| Broke::Cut)?;
        if Instant::now() >= ask.call.deadline {
            return Err(Broke::Cut);
        }
        *submitted = true;
        let answer = self
            .sender
            .send_request(request)
            .await
            .map_err(|_| Broke::Cut)?;
        let (head, mut body) = answer.into_parts();
        // An error's text is cut, an object is refused; the length that is claimed for
        // either is only a claim.
        let success = head.status.is_success();
        let most = if success { ask.most } else { MAX_ERROR };
        // What a write is answered beside its success is not needed: it is written.
        let wanted = success && ask.effect == Effect::Reads;
        let claimed = hyper::body::Body::size_hint(&body).lower();
        // A marker check needs only the first bytes, even when a
        // provider ignores Range and returns the entire object.
        let marker = ask.marker && head.status == StatusCode::OK;
        if wanted && !marker && claimed > u64::try_from(most).unwrap_or(u64::MAX) {
            return Err(Broke::Limit);
        }
        let mut growing = ask.grow.filter(|_| wanted);
        if let Some(held) = &mut growing {
            let size = usize::try_from(claimed).map_err(|_| Broke::Limit)?;
            held.grow(size).map_err(|_| Broke::Busy)?;
        }
        let closes = text(&head.headers, &header::CONNECTION)
            .is_some_and(|said| said.to_ascii_lowercase().contains("close"));
        let mut kept = head.version == http::Version::HTTP_11 && !closes;
        // Keep a definitive refusal even if reading its diagnostic text
        // fails. Other statuses can require the error code to classify.
        if put && head.status == StatusCode::PRECONDITION_FAILED {
            *refusal = Some(Error::Conflict);
        } else if head.status == StatusCode::TOO_MANY_REQUESTS {
            *refusal = Some(Error::unavailable("the bucket asks for fewer requests"));
        }
        // A successful write's body is only useful for session reuse.
        if ask.effect == Effect::Writes && success && !hyper::body::Body::is_end_stream(&body) {
            return Ok(Answer {
                error: answer::Refusal::default(),
                status: head.status,
                headers: head.headers,
                body: Bytes::new(),
                kept: false,
            });
        }
        let mut read = BytesMut::new();
        while let Some(frame) = body.frame().await {
            let Ok(data) = frame.map_err(|_| Broke::Cut)?.into_data() else {
                continue;
            };
            if marker && read.len() + data.len() >= most {
                read.extend_from_slice(&data[..most - read.len()]);
                kept = false;
                break;
            }
            if read.len() + data.len() > most {
                if wanted {
                    return Err(Broke::Limit);
                }
                // The rest is not waited for.
                kept = false;
                break;
            }
            // Chunked answers have no length. Charge each frame before copying it.
            if let Some(held) = &mut growing {
                held.grow(read.len() + data.len())
                    .map_err(|_| Broke::Busy)?;
            }
            read.extend_from_slice(&data);
        }
        let mut error = answer::Refusal::default();
        if !success {
            error = answer::error(&read);
            // Use this connection's credentials even if the pool has rotated.
            error.message.retain(|c| !c.is_control());
            for part in [self.target.secret.reveal(), self.target.key_id.as_str()] {
                error.message = error.message.replace(part, "[redacted]");
            }
            error.message = error.message.chars().take(500).collect();
            if let Some(log) = ask.call.log {
                log.server
                    .log_s3(log.app, log.binding, head.status.as_u16(), &error.message);
            }
        }
        Ok(Answer {
            error,
            status: head.status,
            headers: head.headers,
            body: read.freeze(),
            kept,
        })
    }

    fn key(&self, key: &str) -> Result<Key, Error> {
        Key::under(&self.target.prefix, key).map_err(Error::refused)
    }

    fn ask<'a>(&self, method: Method, key: &Key, call: Call<'a>) -> Ask<'a> {
        let reads = method == Method::GET || method == Method::HEAD;
        Ask {
            path: self.target.object_path(key),
            query: String::new(),
            headers: Vec::new(),
            body: Bytes::new(),
            effect: if reads { Effect::Reads } else { Effect::Writes },
            most: MAX_ERROR,
            grow: None,
            marker: false,
            call,
            method,
        }
    }

    /// Only this fixed check may look outside the binding prefix.
    pub(super) async fn marker(&mut self, key: &str, call: Call<'_>) -> Result<Bytes, Error> {
        let key = Key::under("", key).map_err(Error::refused)?;
        let mut ask = self.ask(Method::GET, &key, call);
        ask.most = 64;
        ask.marker = true;
        ask.headers.push(("range", "bytes=0-63".to_owned()));
        let answer = self.send(ask).await?;
        let answer = self.success(answer, Effect::Reads)?;
        match answer.status {
            StatusCode::OK => Ok(answer.body),
            StatusCode::PARTIAL_CONTENT
                if content_range(&answer.headers).is_some_and(|(start, size)| {
                    start == Some(0) && u64::try_from(answer.body.len()).ok() == Some(size.min(64))
                }) =>
            {
                Ok(answer.body)
            }
            _ => Err(odd("the marker range is incomplete")),
        }
    }

    /// What the bucket keeps of an object; `None` if there is none.
    pub(super) async fn head(&mut self, key: &str, call: Call<'_>) -> Result<Option<Info>, Error> {
        let key = self.key(key)?;
        let answer = self.send(self.ask(Method::HEAD, &key, call)).await?;
        if answer.status == StatusCode::NOT_FOUND {
            // It has no body, so this may be the bucket too.
            return Ok(None);
        }
        let answer = self.success(answer, Effect::Reads)?;
        let size = length(&answer.headers).ok_or_else(|| odd("it has no length"))?;
        Ok(Some(info(&answer.headers, size)))
    }

    /// An object, or the part of it that begins at `range.0` and has `range.1` bytes at most.
    /// `None` if there is none. A part that begins behind the end is empty.
    pub(super) async fn get_bounded(
        &mut self,
        key: &str,
        range: Option<(u64, u64)>,
        call: Call<'_>,
        max_bytes: u64,
        held: &mut Reservation,
    ) -> Result<Option<(Info, Bytes)>, Error> {
        let key = self.key(key)?;
        let mut ask = self.ask(Method::GET, &key, call);
        ask.most = MAX_BODY.min(usize::try_from(max_bytes).unwrap_or(MAX_BODY));
        if let Some((from, len)) = range {
            let last = len
                .checked_sub(1)
                .and_then(|more| from.checked_add(more))
                .ok_or_else(|| Error::refused("a range has 1 byte at least"))?;
            let len = usize::try_from(len)
                .ok()
                .filter(|&n| n <= MAX_BODY)
                .ok_or(Error::Connect(Failure::TooLarge))?;
            // Even a provider that ignores Range must fit this reservation.
            ask.most = ask.most.min(len);
            held.grow(ask.most)?;
            ask.headers.push(("range", format!("bytes={from}-{last}")));
        } else {
            ask.grow = Some(held);
        }
        let answer = self.send(ask).await?;
        match (answer.status, range) {
            (StatusCode::NOT_FOUND, _) => {
                if no_such_key(&answer) {
                    return Ok(None);
                }
                Err(self.refusal(answer, Effect::Reads))
            }
            (StatusCode::RANGE_NOT_SATISFIABLE, Some((from, _))) => {
                let header = content_range(&answer.headers).map(|(_, size)| size);
                let Some(size) = header.or(answer.error.size) else {
                    return Err(self.refusal(answer, Effect::Reads));
                };
                if from < size || answer.error.size.is_some_and(|n| n != size) {
                    return Err(odd("the range refusal contradicts the object size"));
                }
                // The headers describe the error document, not the object.
                Ok(Some((info(&HeaderMap::new(), size), Bytes::new())))
            }
            (StatusCode::PARTIAL_CONTENT, Some((from, len))) => {
                let said = content_range(&answer.headers);
                let (Some(first), size) = said.ok_or_else(|| odd("it has no range"))? else {
                    return Err(odd("it has no range"));
                };
                // It says which part this is: another one would be taken for the one asked.
                let got = u64::try_from(answer.body.len()).unwrap_or(u64::MAX);
                let end = from.checked_add(got).filter(|end| *end <= size);
                if first != from || got > len || end.is_none() || (got < len && end != Some(size)) {
                    return Err(odd("it is another range than was asked for"));
                }
                Ok(Some((info(&answer.headers, size), answer.body)))
            }
            // A server that does not know ranges sends all of it.
            (StatusCode::OK, Some((from, len))) => {
                let size = u64::try_from(answer.body.len()).unwrap_or(u64::MAX);
                let clip = |at: u64| usize::try_from(at.min(size)).unwrap_or(usize::MAX);
                let part = answer
                    .body
                    .slice(clip(from)..clip(from.saturating_add(len)));
                Ok(Some((info(&answer.headers, size), part)))
            }
            (StatusCode::OK, None) => {
                let size = u64::try_from(answer.body.len()).unwrap_or(u64::MAX);
                Ok(Some((info(&answer.headers, size), answer.body)))
            }
            (status, _) if status.is_success() => Err(odd(
                "it is neither the object nor the part that was asked for",
            )),
            _ => Err(self.refusal(answer, Effect::Reads)),
        }
    }

    /// Writes an object, and answers its etag if the bucket gave one.
    ///
    /// A server that does not know the condition and does not say so writes all the same: this
    /// cannot be seen from its answer.
    pub(super) async fn put(
        &mut self,
        key: &str,
        body: Bytes,
        content_type: &str,
        condition: Condition<'_>,
        call: Call<'_>,
    ) -> Result<Option<String>, Error> {
        let key = self.key(key)?;
        if body.len() > MAX_BODY {
            return Err(Error::Connect(Failure::TooLarge));
        }
        let mut ask = self.ask(Method::PUT, &key, call);
        ask.body = body;
        ask.headers.push(("content-type", content_type.to_owned()));
        match condition {
            Condition::Any => {}
            Condition::Absent => ask.headers.push(("if-none-match", "*".to_owned())),
            Condition::Etag(etag) => ask.headers.push(("if-match", etag.to_owned())),
        }
        let answer = self.send(ask).await?;
        let asked = condition != Condition::Any;
        match answer.status {
            StatusCode::PRECONDITION_FAILED => return Err(Error::Conflict),
            // The object with that etag is gone.
            StatusCode::NOT_FOUND
                if matches!(condition, Condition::Etag(_)) && answer.error.code == "NoSuchKey" =>
            {
                return Err(Error::Conflict);
            }
            // AWS, when another write of this key ran at the same time: nothing was written.
            StatusCode::CONFLICT
                if asked
                    && ["ConditionalRequestConflict", "OperationAborted"]
                        .contains(&answer.error.code.as_str()) =>
            {
                return Err(Error::unavailable(
                    "another write of this key was under way",
                ));
            }
            _ => {}
        }
        let answer = self.success(answer, Effect::Writes)?;
        Ok(text(&answer.headers, &header::ETAG))
    }

    /// Deletes an object. One that is not there is deleted.
    pub(super) async fn delete(&mut self, key: &str, call: Call<'_>) -> Result<(), Error> {
        let key = self.key(key)?;
        let answer = self.send(self.ask(Method::DELETE, &key, call)).await?;
        if answer.status == StatusCode::NOT_FOUND && no_such_key(&answer) {
            return Ok(());
        }
        self.success(answer, Effect::Writes).map(drop)
    }

    /// The objects whose keys begin with `prefix`, in the order of their bytes, from the first
    /// one after `after`. `limit` of 1 to 1,000.
    pub(super) async fn list(
        &mut self,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
        call: Call<'_>,
        held: &mut Reservation,
    ) -> Result<Page, Error> {
        if !(1..=MAX_KEYS).contains(&limit) {
            return Err(Error::refused("a page has 1 to 1,000 keys"));
        }
        let under = self.target.prefix.clone();
        let (whole, after) = (
            format!("{under}{prefix}"),
            after.map(|after| format!("{under}{after}")),
        );
        let limit = limit.to_string();
        let mut pairs = vec![
            ("list-type", "2"),
            // Without it a key with a control character is no XML.
            ("encoding-type", "url"),
            ("max-keys", limit.as_str()),
            ("prefix", whole.as_str()),
        ];
        if let Some(after) = &after {
            pairs.push(("start-after", after));
        }
        let ask = Ask {
            method: Method::GET,
            path: self.target.bucket_path(),
            query: sign::query(&pairs),
            headers: Vec::new(),
            body: Bytes::new(),
            effect: Effect::Reads,
            most: MAX_LIST,
            grow: Some(held),
            marker: false,
            call,
        };
        let answer = self.send(ask).await?;
        let answer = self.success(answer, Effect::Reads)?;
        let limit = limit.parse().unwrap_or(1);
        let page = answer::page(&answer.body, &under, prefix, limit).map_err(odd)?;
        // A server that does not take `start-after` would be asked for the same page for ever.
        let from = after.as_deref().and_then(|a| a.get(under.len()..));
        if let (Some(from), Some(first)) = (from, page.entries.first())
            && first.key.as_str() <= from
        {
            return Err(odd("it does not begin after the key that was given"));
        }
        Ok(page)
    }

    /// An answer that is a success, or what the bucket refused.
    fn success(&self, answer: Answer, effect: Effect) -> Result<Answer, Error> {
        if answer.status.is_success() {
            return Ok(answer);
        }
        Err(self.refusal(answer, effect))
    }

    fn refusal(&self, answer: Answer, effect: Effect) -> Error {
        let status = answer.status;
        let answer::Refusal {
            code,
            message: text,
            ..
        } = answer.error;
        // The bucket's own word goes to the guest only as one.
        let is_word =
            (1..=64).contains(&code.len()) && code.bytes().all(|b| b.is_ascii_alphanumeric());
        let code = if is_word
            && !code.contains(self.target.secret.reveal())
            && !code.contains(&self.target.key_id)
        {
            code
        } else {
            String::new()
        };
        // Too much at once: not taken, so not done.
        if status == StatusCode::TOO_MANY_REQUESTS
            || (status == StatusCode::SERVICE_UNAVAILABLE && code == "SlowDown")
        {
            return Error::unavailable("the bucket asks for fewer requests");
        }
        // Not known whether it was done: 501 is a refusal.
        if status == StatusCode::REQUEST_TIMEOUT
            || (status.is_server_error() && status != StatusCode::NOT_IMPLEMENTED)
        {
            return effect.unknown(&format!("the bucket answered {}", status.as_u16()));
        }
        let code = match (code.is_empty(), status.is_redirection()) {
            // Never followed: the signature is for this host.
            (_, true) => "WrongRegionOrEndpoint".to_owned(),
            (true, _) => format!("Status{}", status.as_u16()),
            _ => code,
        };
        Error::Bucket {
            status: status.as_u16(),
            code,
            text,
        }
    }
}

/// What a call brings beside its words.
#[derive(Clone, Copy)]
pub(super) struct Call<'a> {
    pub(super) log: Option<super::Log<'a>>,
    pub(super) deadline: Instant,
    /// Seconds since 1970: a signature is good for some minutes around it.
    pub(super) now: u64,
}

/// Why an exchange has no answer.
enum Broke {
    Cut,
    Busy,
    Limit,
    Refused(&'static str),
}

/// Of a 404: no object, and not that there is no bucket. Without a document it is taken for
/// the first.
fn no_such_key(answer: &Answer) -> bool {
    ["", "NoSuchKey"].contains(&answer.error.code.as_str())
}

/// An answer that is a success and cannot be one. Only of requests that change nothing.
fn odd(why: &str) -> Error {
    Error::Bucket {
        status: 200,
        code: "UnexpectedAnswer".to_owned(),
        text: format!("the bucket's answer is not understood: {why}"),
    }
}

fn text(headers: &HeaderMap, name: &header::HeaderName) -> Option<String> {
    headers.get(name)?.to_str().ok().map(str::to_owned)
}

fn length(headers: &HeaderMap) -> Option<u64> {
    text(headers, &header::CONTENT_LENGTH)?.parse().ok()
}

/// The first byte's place and the object's size: `bytes 5-9/20`, and of a range that is not
/// there `bytes */20`.
fn content_range(headers: &HeaderMap) -> Option<(Option<u64>, u64)> {
    let said = text(headers, &header::CONTENT_RANGE)?;
    let (range, size) = said.strip_prefix("bytes ")?.split_once('/')?;
    let first = range
        .split_once('-')
        .and_then(|(first, _)| first.parse().ok());
    Some((first, size.parse().ok()?))
}

fn info(headers: &HeaderMap, size: u64) -> Info {
    Info {
        size,
        content_type: text(headers, &header::CONTENT_TYPE),
        etag: text(headers, &header::ETAG),
        modified_ms: text(headers, &header::LAST_MODIFIED).and_then(|t| answer::http_date(&t)),
    }
}
