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
use std::sync::{Arc, Mutex};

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
        // One attempt for the whole stream: answered only if it ends with
        // every deletion answered; unanswered if dropped before its end.
        let attempt = self.settle.begin();
        futures_util::stream::unfold(
            (self.inner.delete_stream(locations), Some(attempt)),
            |(mut inner, mut attempt)| async move {
                let Some(item) = inner.next().await else {
                    if let Some(a) = attempt.take() {
                        a.answered(true);
                    }
                    return None;
                };
                if !answered(&item)
                    && let Some(a) = attempt.take()
                {
                    a.answered(false);
                }
                Some((item, (inner, attempt)))
            },
        )
        .boxed()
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
    async fn call(&self, req: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
        use http::{Method, StatusCode};
        if matches!(*req.method(), Method::GET | Method::HEAD | Method::OPTIONS) {
            let result = self.inner.execute(req).await;
            self.settle.saw(&result);
            return result;
        }
        // The completion of an upload, a copy and a DeleteObjects are answered with 200
        // before the bucket knows how they end: the body says so, and the store sends them
        // again by itself.
        let body_says = *req.method() == Method::POST
            || (*req.method() == Method::PUT && req.headers().contains_key("x-amz-copy-source"));
        let attempt = self.settle.begin();
        let result = self.inner.execute(req).await;
        self.settle.saw(&result);
        if body_says && result.as_ref().is_ok_and(|r| r.status().is_success()) {
            let (head, body) = result?.into_parts();
            let body = match body.bytes().await {
                Ok(body) => {
                    attempt.answered(!says_error(&body));
                    body.into()
                }
                Err(e) => {
                    attempt.answered(false);
                    HttpResponseBody::new(BrokenOff(Some(e)))
                }
            };
            return Ok(HttpResponse::from_parts(head, body));
        }
        attempt.answered(matches!(&result, Ok(response) if {
            let status = response.status();
            !(status.is_server_error()
                || status == StatusCode::REQUEST_TIMEOUT
                || status == StatusCode::TOO_MANY_REQUESTS)
        }));
        result
    }
}

/// Whether the body of a 200 names an error, of the request or of one of its keys: any at
/// all, whatever its code, and so whatever the store sends again. (One too many costs a
/// wait.)
fn says_error(body: &[u8]) -> bool {
    let body = String::from_utf8_lossy(body);
    ["<Error", "InternalError", "SlowDown"]
        .iter()
        .any(|word| body.contains(word))
}

/// The rest of a body whose reading ended in this error, for the store to find it too.
#[derive(Debug)]
struct BrokenOff(Option<HttpError>);

impl http_body::Body for BrokenOff {
    type Data = Bytes;
    type Error = HttpError;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<std::result::Result<http_body::Frame<Bytes>, HttpError>>> {
        std::task::Poll::Ready(self.0.take().map(Err))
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

    /// Answers every request with 200 and this body; `None` is one that breaks off.
    #[derive(Debug)]
    struct Says(Option<&'static str>);

    #[async_trait]
    impl HttpService for Says {
        async fn call(&self, _: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
            Ok(HttpResponse::new(match self.0 {
                Some(body) => body.to_owned().into(),
                None => HttpResponseBody::new(BrokenOff(Some(HttpError::new(
                    HttpErrorKind::Interrupted,
                    std::io::Error::other("connection lost"),
                )))),
            }))
        }
    }

    /// S3 answers a complete, a copy or a DeleteObjects with 200 before it knows how that
    /// ends, and says so in the body: the client sends such a request again by itself.
    #[tokio::test]
    async fn an_error_in_the_body_of_a_200_is_no_answer() {
        let sent = async |method: &str, copy: bool, says: Option<&'static str>| {
            let mut request = http::Request::builder()
                .method(method)
                .uri("http://bucket/key?uploadId=1");
            if copy {
                request = request.header("x-amz-copy-source", "bucket/other");
            }
            let request = request
                .body(object_store::client::HttpRequestBody::from(Vec::new()))
                .unwrap();
            let settle = Settle::new();
            let client = observe(HttpClient::new(Says(says)), Arc::clone(&settle));
            let body = client.execute(request).await.unwrap().into_body();
            // The store reads the same body, or finds the same break in it.
            match (body.bytes().await, says) {
                (Ok(read), Some(said)) => assert_eq!(read, said.as_bytes()),
                (Err(e), None) => assert_eq!(e.kind(), HttpErrorKind::Interrupted),
                (other, _) => panic!("{other:?}"),
            }
            settle.unsettled_ms().is_none()
        };
        let slow = "<?xml version=\"1.0\"?>\n<Error><Code>SlowDown</Code></Error>";
        let one_key = "<DeleteResult><Error><Code>InternalError</Code></Error></DeleteResult>";
        let done = "<CompleteMultipartUploadResult/>";
        assert!(sent("POST", false, Some(done)).await);
        assert!(sent("PUT", true, Some("<CopyObjectResult/>")).await);
        for says in [Some(slow), Some(one_key), None] {
            assert!(!sent("POST", false, says).await, "{says:?}");
            assert!(!sent("PUT", true, says).await, "a copy: {says:?}");
        }
        // The answer to a plain PUT is its headers, whatever follows.
        assert!(sent("PUT", false, None).await);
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
