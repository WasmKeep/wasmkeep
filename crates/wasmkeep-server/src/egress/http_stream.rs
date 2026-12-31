//! One reader per open answer. The store owns both halves of the connection.
//! No task can outlive close, a cancelled read or the store.
use super::*;
use bytes::Buf;
use http::{Request, Uri, header};
use wasmkeep_wit::wasmkeep::actor::http_stream::{Failure, Head, Kind, Sent, ServerEvent};
use wasmtime_wasi_http::DEFAULT_FORBIDDEN_HEADERS;

const TOTAL: u32 = 16 * 1024 * 1024;
const BLOCK: usize = 64 * 1024;
const WINDOW: Duration = Duration::from_millis(200);

pub(super) type Readers = HashMap<u64, Reader>;

#[derive(Default)]
struct Decoder {
    first_line_done: bool,
    after_cr: bool,
    size: usize,
    line: Vec<u8>,
    data: String,
    event: String,
    id: String,
    retry: Option<u32>,
}

impl Decoder {
    // Keep bytes through the line ending. Even the BOM can span frames.
    fn push(&mut self, byte: u8) -> Result<Option<ServerEvent>, Kind> {
        if std::mem::take(&mut self.after_cr) && byte == b'\n' {
            return Ok(None);
        }
        self.size += 1;
        if self.size > BLOCK {
            return Err(Kind::TooLarge);
        }
        if !matches!(byte, b'\r' | b'\n') {
            self.line.push(byte);
            return Ok(None);
        }
        self.after_cr = byte == b'\r';
        let line = std::mem::take(&mut self.line);
        let line = if std::mem::replace(&mut self.first_line_done, true) {
            &line[..]
        } else {
            line.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&line)
        };
        if line.is_empty() {
            self.size = 0;
            let event = std::mem::take(&mut self.event);
            if self.data.pop().is_none() {
                return Ok(None);
            }
            return Ok(Some(ServerEvent {
                event: if event.is_empty() {
                    "message".into()
                } else {
                    event
                },
                data: std::mem::take(&mut self.data),
                id: self.id.clone(),
                retry: self.retry,
            }));
        }
        let line = String::from_utf8_lossy(line);
        let (name, value) = line.split_once(':').unwrap_or((&line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        match name {
            "data" => {
                self.data.push_str(value);
                self.data.push('\n');
            }
            "event" => value.clone_into(&mut self.event),
            "id" if !value.contains('\0') => value.clone_into(&mut self.id),
            "retry" if value.bytes().all(|c| c.is_ascii_digit()) => {
                self.retry = value.parse().ok().or(self.retry);
            }
            _ => {}
        }
        Ok(None)
    }
}

fn failure(kind: Kind, sent: Sent, bytes_read: u32) -> Failure {
    Failure {
        kind,
        sent,
        bytes_read,
    }
}

fn head_error(error: Error) -> Failure {
    use Error::*;
    let (kind, sent) = match error {
        // The stream ABI has no text field.
        InternalError(Some(why)) if why == TRIAL_DENIED => {
            tracing::debug!("{why}");
            (Kind::NotAllowed, Sent::No)
        }
        DestinationIpProhibited | HttpRequestDenied => (Kind::NotAllowed, Sent::No),
        DnsError { .. }
        | Connect(_)
        | Tls(_)
        | ConnectionLimitReached
        | DestinationUnavailable
        | ConnectionRefused => (Kind::Unavailable, Sent::No),
        ConnectionTimeout | DnsTimeout => (Kind::Timeout, Sent::No),
        ConnectionReadTimeout | HttpResponseTimeout => (Kind::Timeout, Sent::Maybe),
        HttpResponseHeaderSectionSize(_) => (Kind::TooLarge, Sent::Maybe),
        HttpRequestUriInvalid => (Kind::InvalidRequest, Sent::No),
        _ => (Kind::UnknownOutcome, Sent::Maybe),
    };
    failure(kind, sent, 0)
}

fn request(
    method: &str,
    url: &str,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
) -> Result<Request<WasiBody>, Failure> {
    let invalid = || failure(Kind::InvalidRequest, Sent::No, 0);
    let uri: Uri = url.parse().map_err(|_| invalid())?;
    let authority = uri.authority().ok_or_else(invalid)?;
    if !matches!(uri.scheme_str(), Some("http" | "https"))
        || authority.as_str().contains('@')
        || authority.host().is_empty()
        || (authority.as_str() != authority.host() && authority.port_u16().is_none())
    {
        return Err(invalid());
    }
    let mut size = url.len() + method.len();
    if body.len() > TOTAL as usize || size > BLOCK {
        return Err(failure(Kind::TooLarge, Sent::No, 0));
    }
    let mut req = Request::builder()
        .method(method)
        .uri(&uri)
        .header(header::HOST, authority.as_str());
    for (name, value) in headers {
        size += name.len() + value.len() + 32;
        if size > BLOCK {
            return Err(failure(Kind::TooLarge, Sent::No, 0));
        }
        let name: header::HeaderName = name.parse().map_err(|_| invalid())?;
        if DEFAULT_FORBIDDEN_HEADERS.contains(&name) || name == header::CONTENT_LENGTH {
            return Err(invalid());
        }
        req = req.header(name, value);
    }
    req.body(
        http_body_util::Full::new(Bytes::from(body))
            .map_err(Error::from)
            .boxed_unsync(),
    )
    .map_err(|_| invalid())
}

type Driver = Pin<Box<dyn Future<Output = Result<(), Error>> + Send>>;
pub(super) struct Reader {
    _permit: OpenRequest,
    body: WasiBody,
    driver: Option<Driver>,
    pending: Bytes,
    total: u32,
    limit: u32,
    decoder: Option<Decoder>,
    raw: bool,
    /// Why it ended, told once what came before it was handed over.
    failed: Option<Kind>,
}

impl std::fmt::Debug for Reader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reader")
            .field("total", &self.total)
            .finish_non_exhaustive()
    }
}

#[derive(Default)]
struct Batch {
    bytes: Vec<u8>,
    events: Vec<ServerEvent>,
}

impl Reader {
    async fn next_frame(&mut self) -> Result<Option<Bytes>, Kind> {
        loop {
            // Poll the driver too. Hyper reports a broken body on the body channel.
            let frame = tokio::select! {
                biased;
                frame = self.body.frame() => frame,
                _ = async { if let Some(io) = &mut self.driver { io.await.ok(); } }, if self.driver.is_some() => {
                    self.driver = None;
                    continue;
                }
            };
            match frame {
                Some(Ok(frame)) => {
                    if let Ok(bytes) = frame.into_data() {
                        return Ok(Some(bytes));
                    }
                }
                Some(Err(Error::ConnectionReadTimeout | Error::HttpResponseTimeout)) => {
                    return Err(Kind::Timeout);
                }
                Some(Err(_)) => return Err(Kind::UnknownOutcome),
                None => return Ok(None),
            }
        }
    }

    /// What was collected before `why` goes to the guest first.
    fn after(&mut self, why: Kind, output: usize, batch: Batch) -> Result<Option<Batch>, Kind> {
        if output == 0 {
            return Err(why);
        }
        self.failed = Some(why);
        Ok(Some(batch))
    }

    async fn collect(&mut self, events: bool) -> Result<Option<Batch>, Kind> {
        if events {
            if self.raw {
                return Err(Kind::InvalidRequest);
            }
            self.decoder.get_or_insert_default();
        } else {
            if self.decoder.is_some() {
                return Err(Kind::InvalidRequest);
            }
            self.raw = true;
        }
        if let Some(why) = self.failed.take() {
            return Err(why);
        }
        let until = tokio::time::Instant::now() + WINDOW;
        let mut batch = Batch::default();
        let mut output = 0;
        let mut left = BLOCK;
        while left > 0 && tokio::time::Instant::now() < until {
            if self.pending.is_empty() {
                match tokio::time::timeout_at(until, self.next_frame()).await {
                    Err(_) => break,
                    Ok(Err(e)) => return self.after(e, output, batch),
                    Ok(Ok(None)) if output == 0 => return Ok(None),
                    Ok(Ok(None)) => break,
                    Ok(Ok(Some(bytes))) => self.pending = bytes,
                }
                if self.pending.is_empty() {
                    continue;
                }
            }
            if self.total == self.limit {
                return self.after(Kind::TooLarge, output, batch);
            }
            let n = left
                .min(self.pending.len())
                .min((self.limit - self.total) as usize);
            if let Some(decoder) = &mut self.decoder {
                for _ in 0..n {
                    self.total += 1;
                    let decoded = match decoder.push(self.pending.get_u8()) {
                        Ok(decoded) => decoded,
                        Err(e) => return self.after(e, output, batch),
                    };
                    if let Some(event) = decoded {
                        // A long inherited id can make a short input very large.
                        output += event.id.len() + event.data.len() + event.event.len() + 32;
                        batch.events.push(event);
                        if output >= BLOCK || batch.events.len() == 256 {
                            return Ok(Some(batch));
                        }
                    }
                }
            } else {
                self.total += n as u32;
                output += n;
                batch.bytes.extend_from_slice(&self.pending.split_to(n));
            }
            left -= n;
        }
        Ok(Some(batch))
    }
}

impl EgressHooks {
    fn readers(&self) -> MutexGuard<'_, Readers> {
        self.readers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) async fn stream_open(
        &self,
        method: String,
        url: String,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
        timeout_ms: u32,
        limit: u32,
    ) -> Result<Head, Failure> {
        let req = request(&method, &url, headers, body)?;
        if crate::replica::stopped(self.replica_stop.as_ref()) {
            return Err(head_error(Error::DestinationUnavailable));
        }
        let permit = self
            .reserve()
            .map_err(|_| head_error(Error::ConnectionLimitReached))?;
        let timeout = Some(Duration::from_millis(if timeout_ms == 0 {
            10000
        } else {
            timeout_ms.into()
        }));
        let opts = RequestOptions {
            connect_timeout: timeout,
            first_byte_timeout: timeout,
            between_bytes_timeout: timeout,
        };
        let (response, io) = send(&self.policy, &self.lookups, req, Some(opts), self.sent_in())
            .await
            .map_err(head_error)?;
        let head = Head {
            status: response.status().as_u16(),
            headers: response
                .headers()
                .iter()
                .filter(|(k, _)| !DEFAULT_FORBIDDEN_HEADERS.contains(k))
                .map(|(k, v)| {
                    (
                        k.to_string(),
                        String::from_utf8_lossy(v.as_bytes()).into_owned(),
                    )
                })
                .collect(),
            handle: permit.id,
        };
        self.readers().insert(
            head.handle,
            Reader {
                _permit: permit,
                body: response.into_body().boxed_unsync(),
                driver: Some(Box::pin(io)),
                pending: Bytes::new(),
                total: 0,
                limit: if limit == 0 { TOTAL } else { limit.min(TOTAL) },
                decoder: None,
                raw: false,
                failed: None,
            },
        );
        Ok(head)
    }

    async fn collect(&self, handle: u64, events: bool) -> Result<Option<Batch>, Failure> {
        // Remove before waiting. Cancellation drops the reader and releases its permits.
        let mut reader = self
            .readers()
            .remove(&handle)
            .ok_or_else(|| failure(Kind::InvalidRequest, Sent::Maybe, 0))?;
        let batch = reader
            .collect(events)
            .await
            .map_err(|k| failure(k, Sent::Maybe, reader.total))?;
        if batch.is_some() {
            self.readers().insert(handle, reader);
        }
        Ok(batch)
    }

    pub(crate) async fn stream_read(&self, handle: u64) -> Result<Option<Vec<u8>>, Failure> {
        Ok(self.collect(handle, false).await?.map(|b| b.bytes))
    }
    pub(crate) async fn stream_events(
        &self,
        handle: u64,
    ) -> Result<Option<Vec<ServerEvent>>, Failure> {
        Ok(self.collect(handle, true).await?.map(|b| b.events))
    }
    pub(crate) fn stream_close(&self, handle: u64) {
        self.readers().remove(&handle);
    }
}

macro_rules! impl_http_stream_host {
    ($host:ty) => {
        const _: () = {
            use wasmkeep_wit::wasmkeep::actor::http_stream as wit;
            impl wit::Host for $host {
                async fn open(
                    &mut self,
                    method: String,
                    url: String,
                    headers: Vec<(String, String)>,
                    body: Vec<u8>,
                    timeout_ms: u32,
                    limit: u32,
                ) -> wasmtime::Result<Result<wit::Head, wit::Failure>> {
                    self.leaving(wasmkeep_wit::ways_out::HTTP_STREAM, "open")
                        .await?;
                    Ok(self
                        .egress
                        .stream_open(method, url, headers, body, timeout_ms, limit)
                        .await)
                }
                async fn read(
                    &mut self,
                    handle: u64,
                ) -> wasmtime::Result<Result<Option<Vec<u8>>, wit::Failure>> {
                    self.leaving(wasmkeep_wit::ways_out::HTTP_STREAM, "read")
                        .await?;
                    Ok(self.egress.stream_read(handle).await)
                }
                async fn events(
                    &mut self,
                    handle: u64,
                ) -> wasmtime::Result<Result<Option<Vec<wit::ServerEvent>>, wit::Failure>> {
                    self.leaving(wasmkeep_wit::ways_out::HTTP_STREAM, "events")
                        .await?;
                    Ok(self.egress.stream_events(handle).await)
                }
                async fn close(&mut self, handle: u64) -> wasmtime::Result<()> {
                    self.leaving(wasmkeep_wit::ways_out::HTTP_STREAM, "close")
                        .await?;
                    self.egress.stream_close(handle);
                    Ok(())
                }
            }
        };
    };
}
pub(crate) use impl_http_stream_host;

#[cfg(test)]
#[path = "../../tests/support/stream_vectors.rs"]
mod vectors;

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

    #[tokio::test]
    async fn service_usage_counts_each_body_once() {
        for (app, size) in [("shop", 4), ("blog", 7)] {
            let usage = crate::metrics::usage::usage("acme", app);
            let hooks = EgressHooks::default().with_usage(&usage);
            let (socket, mut peer) = tokio::io::duplex(4096);
            let req = request("POST", "http://example.org/", vec![], vec![1; size]).unwrap();
            let serve = async {
                let mut buf = [0; 1024];
                let payload = vec![1; size];
                let mut n = 0;
                while !buf[..n].ends_with(&payload) {
                    let read = peer.read(&mut buf[n..]).await.unwrap();
                    assert_ne!(read, 0);
                    n += read;
                }
                peer.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nxyz")
                    .await
                    .unwrap();
            };
            let (_, result) = tokio::join!(
                serve,
                exchange(
                    Box::new(socket),
                    Arc::default(),
                    req,
                    hooks.sent_in(),
                    DEFAULT_TIMEOUT,
                    DEFAULT_TIMEOUT,
                    DEFAULT_TIMEOUT
                )
            );
            let (response, io) = result.unwrap();
            drop(peer);
            let (body, _) = tokio::join!(response.into_body().collect(), io);
            assert_eq!(body.unwrap().to_bytes(), "xyz");
            assert_eq!(usage.service.sent.load(Ordering::Relaxed), size as u64);
            assert_eq!(usage.service.received.load(Ordering::Relaxed), 3);
        }
    }

    async fn start(hooks: &EgressHooks, limit: u32, size: usize) -> (u64, DuplexStream) {
        let permit = hooks.reserve().unwrap();
        let id = permit.id;
        let (socket, mut peer) = tokio::io::duplex(128 * 1024);
        let req = request("GET", "http://example.org/", vec![], vec![]).unwrap();
        let serve = async {
            let mut buf = [0; 1024];
            let n = peer.read(&mut buf).await.unwrap();
            assert!(String::from_utf8_lossy(&buf[..n]).contains("host: example.org"));
            peer.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {size}\r\n\r\n").as_bytes())
                .await
                .unwrap();
        };
        let (_, result) = tokio::join!(
            serve,
            exchange(
                Box::new(socket),
                Arc::default(),
                req,
                hooks.sent_in(),
                DEFAULT_TIMEOUT,
                DEFAULT_TIMEOUT,
                Duration::from_millis(600)
            )
        );
        let (response, io) = result.unwrap();
        hooks.readers().insert(
            id,
            Reader {
                _permit: permit,
                body: response.into_body().boxed_unsync(),
                driver: Some(Box::pin(io)),
                pending: Bytes::new(),
                limit,
                total: 0,
                decoder: None,
                raw: false,
                failed: None,
            },
        );
        (id, peer)
    }

    #[tokio::test]
    async fn split_events_across_timed_batches() {
        let hooks = EgressHooks::default();
        let size = vectors::PIECES.iter().map(|s| s.len()).sum();
        let (id, mut peer) = start(&hooks, TOTAL, size).await;
        let mut got = String::new();
        for (i, bytes) in vectors::PIECES.iter().enumerate() {
            peer.write_all(bytes).await.unwrap();
            let batch = hooks.stream_events(id).await.unwrap().unwrap();
            if i < 3 {
                assert!(batch.is_empty());
            }
            for e in batch {
                got.push_str(&format!(
                    "{}|{}|{}|{};",
                    e.event,
                    e.data,
                    e.id,
                    e.retry.unwrap()
                ));
            }
        }
        assert_eq!(got, vectors::EXPECTED);
        assert!(hooks.stream_events(id).await.unwrap().is_none());
        assert_eq!(hooks.requests.available_permits(), PER_ACTOR_REQUESTS);
    }

    #[tokio::test]
    async fn early_close_and_event_end_drop_socket_and_pending_bytes() {
        let hooks = EgressHooks::default();
        for early in [true, false] {
            let (id, mut peer) = start(&hooks, TOTAL, 2 * BLOCK).await;
            peer.write_all(&vec![b'a'; BLOCK + 1]).await.unwrap();
            assert_eq!(hooks.stream_read(id).await.unwrap().unwrap().len(), BLOCK);
            if early {
                hooks.stream_close(id);
            } else {
                hooks.end_event();
            }
            assert_eq!(hooks.requests.available_permits(), PER_ACTOR_REQUESTS);
            assert!(hooks.stream_read(id).await.is_err());
            assert_eq!(peer.read(&mut [0; 1]).await.unwrap(), 0);
        }
    }

    #[tokio::test]
    async fn limited_exact_short_and_idle_bodies() {
        let hooks = EgressHooks::default();
        for (size, bytes, kind) in [
            (3, 3, None),
            (4, 4, Some(Kind::TooLarge)),
            (4, 2, Some(Kind::UnknownOutcome)),
        ] {
            let (id, mut peer) = start(&hooks, 3, size).await;
            peer.write_all(&vec![0; bytes]).await.unwrap();
            drop(peer);
            let read = hooks.stream_read(id).await;
            if let Some(kind) = kind {
                // What came before the failure is handed over first.
                assert_eq!(read.unwrap().unwrap().len(), bytes.min(3));
                let err = hooks.stream_read(id).await.unwrap_err();
                assert_eq!(err.kind, kind);
                assert_eq!(err.sent, Sent::Maybe);
                assert_eq!(err.bytes_read, bytes.min(3) as u32);
            } else {
                assert_eq!(read.unwrap().unwrap().len(), 3);
                assert!(hooks.stream_read(id).await.unwrap().is_none());
            }
        }
        let (id, mut peer) = start(&hooks, 10, 4).await;
        peer.write_all(b"a").await.unwrap();
        let started = tokio::time::Instant::now();
        assert_eq!(hooks.stream_read(id).await.unwrap().unwrap(), b"a");
        assert!(started.elapsed() >= WINDOW);
        assert!(hooks.stream_read(id).await.unwrap().unwrap().is_empty());
        let err = hooks.stream_read(id).await.unwrap_err();
        assert_eq!(
            (err.kind, err.sent, err.bytes_read),
            (Kind::Timeout, Sent::Maybe, 1)
        );
    }

    #[tokio::test]
    async fn event_limit_and_mixed_reads() {
        let hooks = EgressHooks::default();
        for extra in [0, 1] {
            let (id, mut peer) = start(&hooks, TOTAL, BLOCK + extra).await;
            let data = format!("data:{}\n\n", "x".repeat(BLOCK - 7 + extra));
            peer.write_all(data.as_bytes()).await.unwrap();
            let batch = hooks.stream_events(id).await.unwrap().unwrap();
            if extra == 0 {
                assert_eq!(batch.len(), 1);
                assert_eq!(
                    hooks.stream_read(id).await.unwrap_err().kind,
                    Kind::InvalidRequest
                );
            } else {
                assert!(batch.is_empty());
                assert_eq!(
                    hooks.stream_events(id).await.unwrap_err().kind,
                    Kind::TooLarge
                );
            }
        }
    }

    #[tokio::test]
    async fn trial_streams_never_reach_the_resolver() {
        let hooks = EgressHooks::new(Arc::new(EgressPolicy {
            trial: true,
            ..Default::default()
        }));
        // Any lookup would fail with a DNS error instead of the trial refusal.
        hooks.lookups.close();
        let failure = hooks
            .stream_open(
                "GET".into(),
                "https://trial.invalid/".into(),
                vec![],
                vec![],
                0,
                0,
            )
            .await
            .unwrap_err();
        assert_eq!((failure.kind, failure.sent), (Kind::NotAllowed, Sent::No));
    }

    #[tokio::test]
    async fn refused_opens_send_nothing_and_release_the_permit() {
        let hooks = EgressHooks::default();
        for (url, kind) in [
            ("http://127.0.0.1:25/", Kind::NotAllowed),
            ("ftp://example.org/", Kind::InvalidRequest),
            ("http://example.org:65536/", Kind::InvalidRequest),
        ] {
            let error = hooks
                .stream_open("GET".into(), url.into(), vec![], vec![], 0, 0)
                .await
                .unwrap_err();
            assert_eq!(
                (error.kind, error.sent, error.bytes_read),
                (kind, Sent::No, 0)
            );
            assert_eq!(hooks.requests.available_permits(), PER_ACTOR_REQUESTS);
        }
    }

    #[tokio::test]
    async fn a_full_group_keeps_the_rest_of_the_frame() {
        let hooks = EgressHooks::default();
        let input = "data:x\n\n".repeat(257);
        let (id, mut peer) = start(&hooks, TOTAL, input.len()).await;
        peer.write_all(input.as_bytes()).await.unwrap();
        assert_eq!(hooks.stream_events(id).await.unwrap().unwrap().len(), 256);
        assert_eq!(hooks.stream_events(id).await.unwrap().unwrap().len(), 1);
        assert!(hooks.stream_events(id).await.unwrap().is_none());
    }

    #[test]
    fn malformed_and_framing_headers_are_rejected_before_send() {
        for name in ["host", "transfer-encoding", "content-length", "bad name"] {
            let e = request(
                "GET",
                "https://example.org",
                vec![(name.into(), "x".into())],
                vec![],
            )
            .unwrap_err();
            assert_eq!((e.kind, e.sent), (Kind::InvalidRequest, Sent::No));
        }
    }
}
