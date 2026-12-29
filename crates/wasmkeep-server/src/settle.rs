//! Which of a command's bucket writes may still land.
//!
//! A mutating request that got an answer (a success, or a definite refusal
//! such as a failed precondition) was applied or refused; it cannot land
//! later. One that ended without an answer (a timeout, a transport error, a
//! 5xx, 408 or 429 status, a 200 with an error in its body, or a future dropped in flight)
//! may still land.
//! [`Settle`] records when the latest such request ended, so a command such
//! as `backup restore` holds its exclusive lock only as long as a request of
//! its own may still land
//! ([`wasmkeep_cluster::restore_fence::release_at_ms`]).
//!
//! Two layers feed one [`Settle`]: [`tracked`], around an [`ObjectStore`],
//! sees every call and a call dropped unfinished; [`observe`], around the
//! HTTP client of an S3 store, sees every attempt, including the ones the
//! store's own retries hide behind a call that succeeds.

use std::fmt;
use std::ops::Range;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt as _;
use futures_util::stream::BoxStream;
use object_store::client::{
    HttpClient, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpResponseBody, HttpService,
};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result, UploadPart,
};

/// The mutating requests of one command, on a monotonic clock that starts
/// with it.
#[derive(Debug)]
pub struct Settle {
    origin: tokio::time::Instant,
    /// The dates of the bucket's answers, against this machine's steady clock.
    dates: Mutex<wasmkeep_cluster::clock_check::Measured>,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// Requests sent and not yet ended.
    pending: usize,
    /// When the latest request without an answer ended.
    unsettled_ms: Option<u64>,
    /// Answers that asked to slow down (503, 429), of reads too.
    throttled: u64,
    /// Attempts that ran out of time, of reads too.
    timed_out: u64,
}

impl Settle {
    /// A new record, its clock at zero.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            origin: tokio::time::Instant::now(),
            dates: Mutex::default(),
            state: Mutex::new(State::default()),
        })
    }

    /// Milliseconds since [`Self::new`].
    #[must_use]
    pub fn now_ms(&self) -> u64 {
        u64::try_from(self.origin.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// When the latest request without an answer ended, or now if one is
    /// still in flight; `None` if every request sent was answered.
    #[must_use]
    pub fn unsettled_ms(&self) -> Option<u64> {
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if state.pending > 0 {
            return Some(self.now_ms());
        }
        state.unsettled_ms
    }

    /// Whether every request that ended in the last `within` was answered. Those still in
    /// flight are left out: whoever asks has waited for its own.
    #[must_use]
    pub fn answered_within(&self, within: std::time::Duration) -> bool {
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let within = u64::try_from(within.as_millis()).unwrap_or(u64::MAX);
        state
            .unsettled_ms
            .is_none_or(|at| self.now_ms() > at.saturating_add(within))
    }

    /// How many answers so far asked to slow down: a 503 or a 429 to any
    /// HTTP attempt [`observe`] saw, a read's and the ones the store's own
    /// retries hide included.
    #[must_use]
    pub fn throttled(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .throttled
    }

    /// How many HTTP attempts so far ran out of time before their answer, as
    /// [`Self::throttled`] counts: too much was sent at once for the network.
    #[must_use]
    pub fn timed_out(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .timed_out
    }

    /// How far this machine's clock is ahead of the bucket's (behind: negative), by the
    /// dates of the last answers; `None` until there were enough.
    #[must_use]
    pub fn clock_offset_ms(&self, now: wasmkeep_cluster::lease::Now) -> Option<i64> {
        let dates = self.dates.lock().unwrap_or_else(|p| p.into_inner());
        dates.offset_ms(now)
    }

    /// Sends `request` through `client`, and notes what its answer says besides.
    async fn send(
        &self,
        client: &HttpClient,
        request: HttpRequest,
    ) -> std::result::Result<HttpResponse, HttpError> {
        let sent_ms = wasmkeep_cluster::lease::steady_ms();
        let result = client.execute(request).await;
        let date = result.as_ref().ok().and_then(|r| {
            // One with an age was dated before, for somebody else.
            if r.headers().contains_key(http::header::AGE) {
                return None;
            }
            let date = r.headers().get(http::header::DATE)?.to_str().ok()?;
            let since = httpdate::parse_http_date(date)
                .ok()?
                .duration_since(std::time::UNIX_EPOCH);
            u64::try_from(since.ok()?.as_millis()).ok()
        });
        if let Some(date_ms) = date {
            let got_ms = wasmkeep_cluster::lease::steady_ms();
            let mut dates = self.dates.lock().unwrap_or_else(|p| p.into_inner());
            dates.answered(sent_ms, got_ms, date_ms, 1_000);
        }
        self.saw(&result);
        result
    }

    /// Enough answers of a bucket whose clock is `ahead_ms` ahead of the clock that this
    /// machine really has.
    #[cfg(test)]
    pub(crate) fn dated(&self, ahead_ms: i64) {
        let now = wasmkeep_cluster::lease::steady_ms();
        let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
        let wall = u64::try_from(since.unwrap_or_default().as_millis()).unwrap_or(0);
        let date = wall.saturating_add_signed(ahead_ms);
        let mut dates = self.dates.lock().unwrap_or_else(|p| p.into_inner());
        for _ in 0..15 {
            dates.answered(now, now, date, 0);
        }
    }

    /// Enough answers that each took `took_ms`, to requests of just now, which the bucket
    /// dated `ahead_ms` ahead of the clock that this machine really has when it was asked.
    #[cfg(test)]
    pub(crate) fn dated_slowly(&self, took_ms: u64, ahead_ms: i64) {
        let now = crate::cluster::now();
        let date = now.wall_ms.saturating_add_signed(ahead_ms);
        let mut dates = self.dates.lock().unwrap_or_else(|p| p.into_inner());
        for _ in 0..15 {
            dates.answered(now.steady_ms, now.steady_ms + took_ms, date, 1_000);
        }
    }

    /// One request ends now without an answer.
    #[cfg(test)]
    pub(crate) fn lose_one(self: &Arc<Self>) {
        drop(self.begin());
    }

    fn saw(&self, result: &std::result::Result<HttpResponse, HttpError>) {
        use http::StatusCode;
        if matches!(result, Err(e) if e.kind() == HttpErrorKind::Timeout) {
            self.state
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .timed_out += 1;
        }
        if matches!(result, Ok(r) if [StatusCode::SERVICE_UNAVAILABLE, StatusCode::TOO_MANY_REQUESTS].contains(&r.status()))
        {
            self.state
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .throttled += 1;
        }
    }

    fn begin(self: &Arc<Self>) -> Attempt {
        self.state.lock().unwrap_or_else(|p| p.into_inner()).pending += 1;
        Attempt {
            settle: Arc::clone(self),
            ended: false,
        }
    }
}

/// One mutating request in flight. Ending it without [`Attempt::answered`]
/// (dropped) counts it as unanswered.
struct Attempt {
    settle: Arc<Settle>,
    ended: bool,
}

impl Attempt {
    fn answered(mut self, answered: bool) {
        self.end(answered);
    }

    fn end(&mut self, answered: bool) {
        if self.ended {
            return;
        }
        self.ended = true;
        let now = self.settle.now_ms();
        let mut state = self.settle.state.lock().unwrap_or_else(|p| p.into_inner());
        state.pending -= 1;
        if !answered {
            state.unsettled_ms = Some(state.unsettled_ms.map_or(now, |t| t.max(now)));
        }
    }
}

impl Drop for Attempt {
    fn drop(&mut self) {
        self.end(false);
    }
}

/// Whether a store's result is a definite answer: applied, or refused.
fn answered<T>(result: &Result<T>) -> bool {
    matches!(
        result,
        Ok(_)
            | Err(object_store::Error::NotFound { .. }
                | object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. }
                | object_store::Error::NotModified { .. }
                | object_store::Error::NotImplemented { .. })
    )
}

/// The deletes of `locations`, which `delete` sends; `ended` is told once whether each that
/// was sent had a definite answer, as `answered` says: when the stream has ended, or when
/// it is dropped. Whoever deletes one key drops it at a refusal, which is an answer. With
/// more keys to come, or sent and not heard of, it is not known how those end.
pub(crate) fn heard_out(
    locations: BoxStream<'static, Result<Path>>,
    delete: impl FnOnce(BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>>,
    answered: fn(&Result<Path>) -> bool,
    ended: impl FnOnce(bool) + Send + 'static,
) -> BoxStream<'static, Result<Path>> {
    struct Heard<F: FnOnce(bool)> {
        /// Every item that was taken, and one more until the last was.
        sent: Arc<std::sync::atomic::AtomicUsize>,
        heard: usize,
        all_answered: bool,
        ended: Option<F>,
    }
    impl<F: FnOnce(bool)> Drop for Heard<F> {
        fn drop(&mut self) {
            let sent = self.sent.load(std::sync::atomic::Ordering::Acquire);
            if let Some(ended) = self.ended.take() {
                ended(self.all_answered && self.heard >= sent);
            }
        }
    }
    let sent = Arc::new(std::sync::atomic::AtomicUsize::new(1));
    let heard = Heard {
        sent: Arc::clone(&sent),
        heard: 0,
        all_answered: true,
        ended: Some(ended),
    };
    let last = Arc::clone(&sent);
    // One that is an error comes back as an item too.
    let keys = locations.inspect(move |_| {
        sent.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    });
    let taken = futures_util::stream::once(async move {
        last.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        None
    });
    let keys = keys.map(Some).chain(taken);
    let keys = keys.filter_map(std::future::ready);
    futures_util::stream::unfold(
        (delete(keys.boxed()), heard),
        move |(mut deletes, mut heard)| async move {
            let Some(item) = deletes.next().await else {
                // One answer may be for many keys.
                if let Some(ended) = heard.ended.take() {
                    ended(heard.all_answered);
                }
                return None;
            };
            heard.heard += 1;
            heard.all_answered &= answered(&item);
            Some((item, (deletes, heard)))
        },
    )
    .boxed()
}

/// `store`, with every mutating call recorded in `settle`.
pub fn tracked(store: Arc<dyn ObjectStore>, settle: Arc<Settle>) -> Arc<dyn ObjectStore> {
    Arc::new(Tracked {
        inner: store,
        settle,
    })
}

#[derive(Debug)]
struct Tracked {
    inner: Arc<dyn ObjectStore>,
    settle: Arc<Settle>,
}

impl fmt::Display for Tracked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.inner, f)
    }
}

impl Tracked {
    async fn mutation<T>(&self, call: impl Future<Output = Result<T>>) -> Result<T> {
        let attempt = self.settle.begin();
        let result = call.await;
        attempt.answered(answered(&result));
        result
    }
}

#[async_trait]
#[deny(clippy::missing_trait_methods)]
impl ObjectStore for Tracked {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.mutation(self.inner.put_opts(location, payload, opts))
            .await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        // Starting an upload creates no object; completing it does.
        let inner = self.inner.put_multipart_opts(location, opts).await?;
        Ok(Box::new(TrackedUpload {
            inner,
            settle: Arc::clone(&self.settle),
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        // One attempt for the whole stream.
        let attempt = self.settle.begin();
        let delete = |keys| self.inner.delete_stream(keys);
        heard_out(locations, delete, answered, |known| attempt.answered(known))
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.mutation(self.inner.copy_opts(from, to, options)).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.mutation(self.inner.rename_opts(from, to, options))
            .await
    }
}

#[derive(Debug)]
struct TrackedUpload {
    inner: Box<dyn MultipartUpload>,
    settle: Arc<Settle>,
}

#[async_trait]
impl MultipartUpload for TrackedUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        // A part is not an object until the upload completes.
        self.inner.put_part(data)
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let attempt = self.settle.begin();
        let result = self.inner.complete().await;
        attempt.answered(answered(&result));
        result
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}

tokio::task_local! {
    /// Set within [`harmless_if_late`].
    static HARMLESS: ();
}

/// `request`, a DELETE that does no harm however late it lands: a stop does not wait for
/// it, and is complete without its answer ([`Settle`], and the count of a node's writes).
///
/// Only for keys that nobody writes again and nobody reads any more, whoever owns the
/// actor by then: a line of its own in the table of ADR 0054 says why for each kind. The
/// mark belongs to the task that sends the request. Were it lost on the way, the request
/// would count, as any other does.
pub(crate) async fn harmless_if_late<T>(request: impl Future<Output = T>) -> T {
    HARMLESS.scope((), request).await
}

/// Whether the caller runs within [`harmless_if_late`].
pub(crate) fn is_harmless_if_late() -> bool {
    HARMLESS.try_with(|()| ()).is_ok()
}

/// What a request asks the bucket to find, or refuse it: for the two that the store's
/// client sends without a condition, a DELETE and the completion of an upload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Only {
    /// This version of the object, by its `ETag` (`If-Match`).
    IfMatch(String),
    /// No object (`If-None-Match: *`).
    IfNew,
}

/// One such request: its condition, and until when it is sent.
pub(crate) struct Asked {
    only: Option<Only>,
    may_send: Box<dyn Fn() -> bool + Send + Sync>,
    held_back: std::sync::atomic::AtomicBool,
    told: tokio::sync::Notify,
    /// Raised at each attempt without a definite answer.
    pub(crate) doubt: Doubt,
    /// The status of the last answer; 0: none.
    status: std::sync::atomic::AtomicU16,
}

tokio::task_local! {
    /// Set within [`Asked::send`].
    static ASKED: Arc<Asked>;
}

impl Asked {
    /// Under `only`, each attempt sent only while `may_send` says so: the store's client
    /// repeats a request by itself, when whoever wanted it may be gone.
    pub(crate) fn new(
        only: Option<Only>,
        may_send: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            only,
            may_send: Box::new(may_send),
            held_back: std::sync::atomic::AtomicBool::new(false),
            told: tokio::sync::Notify::new(),
            doubt: Doubt::default(),
            status: std::sync::atomic::AtomicU16::new(0),
        })
    }

    /// Whether the last attempt had an answer that says nothing about the request: the
    /// store was busy or ill. (501 is one that does.)
    pub(crate) fn unsaid(&self) -> bool {
        let status = self.status.load(std::sync::atomic::Ordering::Acquire);
        self.doubt.raised() && status != http::StatusCode::NOT_IMPLEMENTED.as_u16()
    }

    /// `request`, a DELETE or the completion of an upload; `None` once an attempt was
    /// held back.
    pub(crate) async fn send<T>(self: &Arc<Self>, request: impl Future<Output = T>) -> Option<T> {
        if !(self.may_send)() {
            return None;
        }
        let answer = tokio::select! {
            biased;
            () = self.told.notified() => None,
            answer = ASKED.scope(Arc::clone(self), request) => Some(answer),
        };
        let held_back = self.held_back.load(std::sync::atomic::Ordering::Acquire);
        answer.filter(|_| !held_back)
    }

    /// Puts the condition on `request`, or says why it is not sent. The header is not
    /// signed: Signature Version 4 asks for the host and `x-amz-*` only.
    fn admit(&self, request: &mut HttpRequest) -> std::result::Result<(), HttpError> {
        let refuse = |why: &str| {
            HttpError::new(
                HttpErrorKind::Unknown,
                std::io::Error::other(why.to_owned()),
            )
        };
        if !(self.may_send)() {
            self.held_back
                .store(true, std::sync::atomic::Ordering::Release);
            self.told.notify_one();
            return Err(refuse("not sent again: nobody waits for it any more"));
        }
        let (name, value) = match &self.only {
            None => return Ok(()),
            Some(Only::IfMatch(etag)) => (http::header::IF_MATCH, etag.as_str()),
            Some(Only::IfNew) => (http::header::IF_NONE_MATCH, "*"),
        };
        let value = http::HeaderValue::from_str(value)
            .map_err(|_| refuse("the object's ETag is no header value"))?;
        request.headers_mut().insert(name, value);
        Ok(())
    }
}

/// The condition of the request being sent, for a store that is no S3 client: one in
/// memory reads it here, as [`observe`] does.
#[must_use]
pub fn condition() -> Option<Only> {
    ASKED.try_with(|asked| asked.only.clone()).ok().flatten()
}

/// Whether `request` is one that [`Asked`] is for, and not, say, that of a credential.
fn is_asked(request: &HttpRequest) -> bool {
    let query = request.uri().query().unwrap_or_default();
    let upload = query.split('&').any(|part| part.starts_with("uploadId="));
    match *request.method() {
        http::Method::DELETE => !upload,
        http::Method::POST => upload || query == "delete",
        _ => false,
    }
}

/// Whether an earlier attempt of one write may have landed, although the call has an
/// answer: put in a request's extensions (`PutOptions::extensions`), and raised by the
/// client [`observe`] wraps at each attempt without a definite answer. The store sends
/// such a request again by itself, and a refusal of the repeat may be of what the first
/// one wrote.
#[derive(Debug, Clone, Default)]
pub struct Doubt(Arc<std::sync::atomic::AtomicBool>);

impl Doubt {
    pub(crate) fn raise(&self) {
        self.0.store(true, std::sync::atomic::Ordering::Release);
    }

    /// Whether one was raised.
    #[must_use]
    pub fn raised(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::Acquire)
    }
}

/// `client`, with every mutating HTTP attempt (any method but GET, HEAD and
/// OPTIONS) recorded in `settle`: answered once a response with a status
/// other than 5xx, 408 or 429 arrived. Every attempt, a read's too, counts in
/// [`Settle::throttled`] when the answer asks to slow down.
#[must_use]
pub fn observe(client: HttpClient, settle: Arc<Settle>) -> HttpClient {
    HttpClient::new(Observed {
        inner: client,
        settle,
    })
}

#[derive(Debug)]
struct Observed {
    inner: HttpClient,
    settle: Arc<Settle>,
}

#[async_trait]
impl HttpService for Observed {
    async fn call(&self, mut req: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
        use http::{Method, StatusCode};
        if matches!(*req.method(), Method::GET | Method::HEAD | Method::OPTIONS) {
            return self.settle.send(&self.inner, req).await;
        }
        // Never a write, whoever says so.
        let deletes = *req.method() == Method::DELETE
            || (*req.method() == Method::POST && req.uri().query() == Some("delete"));
        if deletes && is_harmless_if_late() {
            return self.settle.send(&self.inner, req).await;
        }
        // The completion of an upload, a copy and a DeleteObjects are answered with 200
        // before the bucket knows how they end: the body says so, and the store sends them
        // again by itself.
        let body_says = *req.method() == Method::POST
            || (*req.method() == Method::PUT && req.headers().contains_key("x-amz-copy-source"));
        let asked = ASKED.try_with(Arc::clone).ok().filter(|_| is_asked(&req));
        if let Some(asked) = &asked {
            asked.admit(&mut req)?;
        }
        let attempt = self.settle.begin();
        let doubt = req.extensions().get::<Doubt>().cloned();
        let doubt = doubt.or_else(|| asked.as_ref().map(|asked| asked.doubt.clone()));
        let result = self.settle.send(&self.inner, req).await;
        if let Some(asked) = &asked {
            let status = result.as_ref().map_or(0, |r| r.status().as_u16());
            asked
                .status
                .store(status, std::sync::atomic::Ordering::Release);
        }
        if body_says && result.as_ref().is_ok_and(|r| r.status().is_success()) {
            return result.map(|r| {
                r.map(|body| {
                    HttpResponseBody::new(Listened {
                        body,
                        attempt: Some(attempt),
                        doubt,
                        tail: Vec::new(),
                    })
                })
            });
        }
        let answered = matches!(&result, Ok(response) if {
            let status = response.status();
            !(status.is_server_error()
                || status == StatusCode::REQUEST_TIMEOUT
                || status == StatusCode::TOO_MANY_REQUESTS)
        });
        attempt.answered(answered);
        if let Some(doubt) = doubt.filter(|_| !answered) {
            doubt.raise();
        }
        result
    }
}

/// What in the body of a 200 names an error, of the request or of one of its keys: any at
/// all, whatever its code, and so whatever the store sends again. (One too many costs a
/// wait.)
const ERRORS: [&[u8]; 3] = [b"<Error", b"InternalError", b"SlowDown"];

/// The body of a 200, as the store reads it: its attempt was answered once it was read to
/// the end and named no error. Nothing is kept but the last bytes, for a word cut in two.
struct Listened {
    body: HttpResponseBody,
    /// Taken at the end, or at the first error; dropped before, it had no answer.
    attempt: Option<Attempt>,
    /// Raised when it had no answer.
    doubt: Option<Doubt>,
    tail: Vec<u8>,
}

impl Listened {
    /// It ends without an answer.
    fn unanswered(&mut self) {
        self.attempt = None;
        if let Some(doubt) = self.doubt.take() {
            doubt.raise();
        }
    }

    fn hears(&mut self, data: &[u8]) {
        let longest = ERRORS.iter().map(|word| word.len()).max().unwrap_or(0);
        self.tail.extend_from_slice(data);
        let says = |word: &&[u8]| self.tail.windows(word.len()).any(|w| w == *word);
        if ERRORS.iter().any(says) {
            self.unanswered();
        }
        let read = self.tail.len().saturating_sub(longest - 1);
        self.tail.drain(..read);
    }
}

/// Dropped before its end, it had no answer.
impl Drop for Listened {
    fn drop(&mut self) {
        self.unanswered();
    }
}

impl http_body::Body for Listened {
    type Data = Bytes;
    type Error = HttpError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<http_body::Frame<Bytes>, HttpError>>> {
        let me = self.get_mut();
        let read = std::task::ready!(Pin::new(&mut me.body).poll_frame(cx));
        match &read {
            Some(Ok(frame)) => {
                if let Some(data) = frame.data_ref() {
                    me.hears(data);
                }
            }
            Some(Err(_)) => me.unanswered(),
            None => {}
        }
        // Its reader may ask no more once it knows that this was all.
        if (read.is_none() || me.body.is_end_stream())
            && let Some(attempt) = me.attempt.take()
        {
            attempt.answered(true);
            me.doubt = None;
        }
        Poll::Ready(read)
    }

    fn is_end_stream(&self) -> bool {
        // Asked for its end until its attempt knows it.
        self.attempt.is_none() && self.body.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
mod tests {
    /// One in flight says nothing; one that ended without an answer does, for a while.
    #[tokio::test(start_paused = true)]
    async fn an_unanswered_request_is_remembered_for_as_long_as_asked() {
        use std::time::Duration;
        let settle = super::Settle::new();
        let within = Duration::from_secs(40);
        let (one, two) = (settle.begin(), settle.begin());
        assert!(settle.answered_within(within));
        one.answered(true);
        assert!(settle.answered_within(within));
        drop(two);
        assert!(!settle.answered_within(within));
        tokio::time::sleep(within).await;
        assert!(!settle.answered_within(within));
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(settle.answered_within(within));
    }

    use object_store::memory::InMemory;
    use object_store::{ObjectStoreExt as _, PutMode};

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn answered_requests_settle_and_unanswered_ones_do_not() {
        let settle = Settle::new();
        let store = tracked(Arc::new(InMemory::new()), Arc::clone(&settle));
        let key = Path::from("a/b");
        store.put(&key, PutPayload::from("x")).await.unwrap();
        let create = PutOptions {
            mode: PutMode::Create,
            ..PutOptions::default()
        };
        // A refusal is an answer.
        assert!(
            store
                .put_opts(&key, PutPayload::from("y"), create)
                .await
                .is_err()
        );
        store.delete(&key).await.unwrap();
        store.get(&Path::from("missing")).await.unwrap_err();
        assert_eq!(settle.unsettled_ms(), None);

        // A put dropped in flight may still land.
        tokio::time::advance(std::time::Duration::from_secs(3)).await;
        drop(settle.begin());
        assert_eq!(settle.unsettled_ms(), Some(3_000));
        // One in flight counts as unsettled now.
        let pending = settle.begin();
        tokio::time::advance(std::time::Duration::from_secs(2)).await;
        assert_eq!(settle.unsettled_ms(), Some(5_000));
        pending.answered(true);
        assert_eq!(settle.unsettled_ms(), Some(3_000));
    }

    /// Answers each request with the next status.
    #[derive(Debug)]
    struct Statuses(Mutex<Vec<u16>>);

    #[async_trait]
    impl HttpService for Statuses {
        async fn call(&self, _: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
            let status = self.0.lock().unwrap().remove(0);
            Ok(http::Response::builder()
                .status(status)
                .body(object_store::client::HttpResponseBody::from(Vec::new()))
                .unwrap())
        }
    }

    /// The bucket's own client over `Statuses`, as a node's is over the network.
    #[derive(Debug)]
    struct Answering(Mutex<Vec<u16>>);
    impl object_store::client::HttpConnector for Answering {
        fn connect(&self, _: &object_store::ClientOptions) -> Result<HttpClient> {
            let statuses = std::mem::take(&mut *self.0.lock().unwrap());
            let client = HttpClient::new(Statuses(Mutex::new(statuses)));
            Ok(observe(client, Settle::new()))
        }
    }

    /// A write that the client sent twice, and whose second try is refused, may have
    /// landed with the first: whoever sent it can tell that from a refusal at once.
    #[tokio::test]
    async fn a_refusal_after_an_error_is_in_doubt() {
        for (statuses, doubted) in [(vec![412], false), (vec![503, 412], true)] {
            let store = object_store::aws::AmazonS3Builder::new()
                .with_bucket_name("bucket")
                .with_access_key_id("test")
                .with_secret_access_key("test")
                .with_http_connector(Answering(Mutex::new(statuses)))
                .build()
                .unwrap();
            let doubt = Doubt::default();
            let mut options = PutOptions::from(PutMode::Create);
            options.extensions.insert(doubt.clone());
            let sent = store.put_opts(&Path::from("f"), "x".into(), options).await;
            assert!(
                matches!(sent, Err(object_store::Error::AlreadyExists { .. })),
                "{sent:?}"
            );
            assert_eq!(doubt.raised(), doubted);
        }
    }

    /// Every answer says what time the bucket has, a refusal too; not one without a date, nor
    /// one that a cache kept.
    #[tokio::test]
    async fn the_buckets_dates_measure_this_machines_clock() {
        #[derive(Debug)]
        struct Dated(std::sync::atomic::AtomicUsize);
        #[async_trait]
        impl HttpService for Dated {
            async fn call(&self, _: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
                let n = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let mut answer = http::Response::builder().status(412);
                let ahead = std::time::Duration::from_secs(if n % 3 == 1 { 3_600 } else { 20 });
                if n % 3 != 2 {
                    let date = httpdate::fmt_http_date(std::time::SystemTime::now() + ahead);
                    answer = answer.header("date", date);
                }
                if n % 3 == 1 {
                    answer = answer.header("age", "7");
                }
                let body = object_store::client::HttpResponseBody::from(Vec::new());
                Ok(answer.body(body).unwrap())
            }
        }
        let settle = Settle::new();
        let service = Dated(std::sync::atomic::AtomicUsize::new(0));
        let client = observe(HttpClient::new(service), Arc::clone(&settle));
        for n in 0..43 {
            assert_eq!(settle.clock_offset_ms(crate::cluster::now()), None, "{n}");
            let method = ["GET", "PUT", "DELETE"][n % 3];
            let request = http::Request::builder()
                .method(method)
                .uri("http://bucket/key");
            let body = object_store::client::HttpRequestBody::from(Vec::new());
            client.execute(request.body(body).unwrap()).await.unwrap();
        }
        let offset = settle.clock_offset_ms(crate::cluster::now()).unwrap();
        assert!((offset + 20_000).abs() < 1_500, "{offset}");
    }

    #[tokio::test]
    async fn an_http_attempt_with_a_server_error_is_unsettled_even_if_retried() {
        let request = |method: &str| {
            http::Request::builder()
                .method(method)
                .uri("http://bucket/key")
                .body(object_store::client::HttpRequestBody::from(Vec::new()))
                .unwrap()
        };
        let settle = Settle::new();
        let client = observe(
            HttpClient::new(Statuses(Mutex::new(vec![200, 404, 412, 503, 200]))),
            Arc::clone(&settle),
        );
        // A read never counts; answered writes, refusals included, settle.
        for method in ["GET", "PUT", "DELETE"] {
            client.execute(request(method)).await.unwrap();
        }
        assert_eq!((settle.unsettled_ms(), settle.throttled()), (None, 0));
        // A 503 then a retry that succeeds, as the S3 client does on its own.
        client.execute(request("PUT")).await.unwrap();
        client.execute(request("PUT")).await.unwrap();
        assert!(settle.unsettled_ms().is_some());
        assert_eq!(settle.throttled(), 1);
        // A read that is told to slow down counts there, and settles.
        let fresh = Settle::new();
        let client = observe(
            HttpClient::new(Statuses(Mutex::new(vec![503, 429, 500]))),
            Arc::clone(&fresh),
        );
        for _ in 0..3 {
            client.execute(request("GET")).await.unwrap();
        }
        assert_eq!((fresh.unsettled_ms(), fresh.throttled()), (None, 2));
        for method in ["POST", "PUT", "DELETE"] {
            let fresh = Settle::new();
            let client = observe(
                HttpClient::new(Statuses(Mutex::new(vec![match method {
                    "POST" => 500,
                    "PUT" => 408,
                    _ => 429,
                }]))),
                Arc::clone(&fresh),
            );
            client.execute(request(method)).await.unwrap();
            assert!(fresh.unsettled_ms().is_some(), "{method}");
        }
    }

    /// A body that comes in pieces, and may break off after them.
    #[derive(Debug)]
    struct Pieces(std::collections::VecDeque<&'static str>, Option<HttpError>);

    impl http_body::Body for Pieces {
        type Data = Bytes;
        type Error = HttpError;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<std::result::Result<http_body::Frame<Bytes>, HttpError>>> {
            Poll::Ready(match self.0.pop_front() {
                Some(piece) => Some(Ok(http_body::Frame::data(piece.into()))),
                None => self.1.take().map(Err),
            })
        }
    }

    /// Answers every request with 200 and a body in these pieces, which breaks off after
    /// them or not.
    #[derive(Debug)]
    struct Says(&'static [&'static str], bool);

    #[async_trait]
    impl HttpService for Says {
        async fn call(&self, _: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
            let broken = self.1.then(|| {
                let lost = std::io::Error::other("connection lost");
                HttpError::new(HttpErrorKind::Interrupted, lost)
            });
            let pieces = Pieces(self.0.iter().copied().collect(), broken);
            Ok(HttpResponse::new(HttpResponseBody::new(pieces)))
        }
    }

    /// S3 answers a complete, a copy or a DeleteObjects with 200 before it knows how that
    /// ends, and says so in the body: the client sends such a request again by itself.
    #[tokio::test]
    async fn an_error_in_the_body_of_a_200_is_no_answer() {
        let sent = async |method: &str, copy: bool, says: &'static [&'static str], breaks| {
            let mut request = http::Request::builder()
                .method(method)
                .uri("http://bucket/key?uploadId=1");
            if copy {
                request = request.header("x-amz-copy-source", "bucket/other");
            }
            let doubt = Doubt::default();
            let request = request
                .extension(doubt.clone())
                .body(object_store::client::HttpRequestBody::from(Vec::new()))
                .unwrap();
            let settle = Settle::new();
            let client = observe(HttpClient::new(Says(says, breaks)), Arc::clone(&settle));
            let body = client.execute(request).await.unwrap().into_body();
            // The store reads the same body, or finds the same break in it.
            match body.bytes().await {
                Ok(read) => assert_eq!((read, breaks), (says.concat().into(), false)),
                Err(e) => assert_eq!((e.kind(), breaks), (HttpErrorKind::Interrupted, true)),
            }
            let settled = settle.unsettled_ms().is_none();
            assert_eq!(doubt.raised(), !settled);
            settled
        };
        let errors: [&[&str]; 4] = [
            &["<?xml version=\"1.0\"?>\n<Error><Code>AccessDenied</Code></Error>"],
            &[
                "<DeleteResult><Deleted/><Err",
                "or><Code>X</Code></Error></DeleteResult>",
            ],
            &["Slow", "", "D", "own"],
            &[
                "a long answer before it ",
                "InternalError",
                " and one after it",
            ],
        ];
        for (method, copy) in [("POST", false), ("PUT", true)] {
            assert!(sent(method, copy, &["<Done/>"], false).await);
            assert!(sent(method, copy, &["<Err", "and/>", "Internal Error"], false).await);
            assert!(sent(method, copy, &[], false).await);
            assert!(!sent(method, copy, &["<Done/>"], true).await);
            for says in errors {
                assert!(!sent(method, copy, says, false).await, "{method}: {says:?}");
            }
        }
        // The answer to a plain PUT is its headers, whatever follows.
        assert!(sent("PUT", false, &[], true).await);
    }

    /// Never answers.
    #[derive(Debug)]
    struct Silent;
    #[async_trait]
    impl HttpService for Silent {
        async fn call(&self, _: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
            std::future::pending().await
        }
    }
    #[derive(Debug)]
    struct NeverAnswers(Arc<Settle>);
    impl object_store::client::HttpConnector for NeverAnswers {
        fn connect(&self, _: &object_store::ClientOptions) -> Result<HttpClient> {
            Ok(observe(HttpClient::new(Silent), Arc::clone(&self.0)))
        }
    }

    /// A DELETE that may land late, said to be harmless, leaves no trace, sent by the
    /// bucket's own client one by one or many at once. Only a DELETE, and only there.
    #[tokio::test(start_paused = true)]
    async fn only_a_delete_said_to_be_harmless_is_not_remembered() {
        let within = std::time::Duration::from_secs(40);
        for bulk in [true, false] {
            let settle = Settle::new();
            let config = object_store::aws::AmazonS3ConfigKey::DisableBulkDelete;
            let store = object_store::aws::AmazonS3Builder::new()
                .with_bucket_name("bucket")
                .with_access_key_id("test")
                .with_secret_access_key("test")
                .with_config(config, (!bulk).to_string())
                .with_http_connector(NeverAnswers(Arc::clone(&settle)))
                .build()
                .unwrap();
            let keys = || futures_util::stream::iter(["a", "b"].map(|k| Ok(Path::from(k)))).boxed();
            let short = std::time::Duration::from_secs(1);
            let given_up = async |request: BoxStream<'static, ()>, harmless: bool| {
                let mut request = request;
                let sent = tokio::time::timeout(short, request.next());
                let ended = if harmless {
                    harmless_if_late(sent).await
                } else {
                    sent.await
                };
                assert!(ended.is_err());
            };
            let deletes = || store.delete_stream(keys()).map(drop).boxed();
            given_up(deletes(), true).await;
            assert!(settle.answered_within(within), "bulk: {bulk}");
            let put = {
                let store = store.clone();
                let put = async move { drop(store.put(&Path::from("a"), "x".into()).await) };
                futures_util::stream::once(put).boxed()
            };
            given_up(put, true).await;
            assert!(!settle.answered_within(within), "a PUT, bulk: {bulk}");
            tokio::time::sleep(within * 2).await;
            assert!(settle.answered_within(within));
            given_up(deletes(), false).await;
            assert!(!settle.answered_within(within), "bulk: {bulk}");
        }
    }

    /// An answer whose body nobody read to its end is none.
    #[tokio::test]
    async fn a_200_that_is_dropped_unread_is_no_answer() {
        let settle = Settle::new();
        let client = observe(
            HttpClient::new(Says(&["<Done/>"], false)),
            Arc::clone(&settle),
        );
        let doubt = Doubt::default();
        let request = http::Request::post("http://bucket/key?uploadId=1")
            .extension(doubt.clone())
            .body(object_store::client::HttpRequestBody::from(Vec::new()))
            .unwrap();
        let answer = client.execute(request).await.unwrap();
        assert!(settle.answered_within(std::time::Duration::from_secs(40)));
        assert!(!doubt.raised());
        drop(answer);
        assert!(!settle.answered_within(std::time::Duration::from_secs(40)));
        assert!(doubt.raised());
    }

    #[tokio::test]
    async fn a_deletion_stream_dropped_before_its_end_is_unsettled() {
        let settle = Settle::new();
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for k in ["a", "b"] {
            inner
                .put(&Path::from(k), PutPayload::from("x"))
                .await
                .unwrap();
        }
        let store = tracked(inner, Arc::clone(&settle));
        let keys = futures_util::stream::iter([Ok(Path::from("a")), Ok(Path::from("b"))]).boxed();
        let all: Vec<_> = store.delete_stream(keys).collect().await;
        assert_eq!(all.len(), 2);
        assert_eq!(settle.unsettled_ms(), None);
        let keys = futures_util::stream::iter([Ok(Path::from("a")), Ok(Path::from("b"))]).boxed();
        let mut stream = store.delete_stream(keys);
        stream.next().await.unwrap().unwrap();
        drop(stream);
        assert!(settle.unsettled_ms().is_some());
    }
}
