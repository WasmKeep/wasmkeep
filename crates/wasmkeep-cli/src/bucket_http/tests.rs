//! A loopback bucket with a fixed delay per accepted connection.
#![allow(clippy::unwrap_used, clippy::panic)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use object_store::client::{HttpClient, HttpConnector, HttpRequestBody};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinSet;
use wasmkeep_server::metrics;

mod load;

struct Arrival {
    connection: usize,
    headers: hyper::HeaderMap,
    close: Arc<Notify>,
    answer: oneshot::Sender<hyper::Response<Full<Bytes>>>,
}

impl Arrival {
    fn reply(self, bytes: usize) {
        self.answer
            .send(hyper::Response::new(Full::new(Bytes::from(vec![0; bytes]))))
            .unwrap();
    }
}

struct Bucket {
    url: String,
    accepts: Arc<AtomicUsize>,
    closed: mpsc::UnboundedReceiver<usize>,
    fast_ms: u64,
    arrivals: mpsc::UnboundedReceiver<Arrival>,
    slow: fn(usize) -> bool,
}

impl Bucket {
    async fn new(slow: fn(usize) -> bool) -> Self {
        // Do not let Tokio skip to a request timeout while the OS delivers
        // bytes. Only advance time once the entire batch is at the server.
        tokio::spawn(async {
            loop {
                tokio::task::yield_now().await;
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/object", listener.local_addr().unwrap());
        let (tx, arrivals) = mpsc::unbounded_channel();
        let (done, closed) = mpsc::unbounded_channel();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepted = accepts.clone();
        tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let connection = accepted.fetch_add(1, Relaxed);
                let tx = tx.clone();
                let done = done.clone();
                tokio::spawn(async move {
                    let stop = Arc::new(Notify::new());
                    let close = stop.clone();
                    let service =
                        service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                            let tx = tx.clone();
                            let close = close.clone();
                            async move {
                                let (parts, body) = request.into_parts();
                                body.collect().await.unwrap();
                                let (answer, wait) = oneshot::channel();
                                tx.send(Arrival {
                                    connection,
                                    headers: parts.headers,
                                    close,
                                    answer,
                                })
                                .unwrap();
                                // Dropping the sender breaks the connection mid-request.
                                wait.await
                            }
                        });
                    tokio::select! {
                        _ = stop.notified() => {}
                        _ = http1::Builder::new().serve_connection(TokioIo::new(socket), service) => {}
                    }
                    let _ = done.send(connection);
                });
            }
        });
        Self {
            url,
            accepts,
            closed,
            fast_ms: 20,
            arrivals,
            slow,
        }
    }

    async fn batch(&mut self, client: &HttpClient, count: usize) -> usize {
        self.transfer(client, count, 1, 0).await
    }

    async fn transfer(
        &mut self,
        client: &HttpClient,
        count: usize,
        upload: usize,
        download: usize,
    ) -> usize {
        let mut requests = JoinSet::new();
        for _ in 0..count {
            let builder = if upload == 0 {
                hyper::Request::get(&self.url)
            } else {
                hyper::Request::put(&self.url)
            };
            let req = builder
                .body(HttpRequestBody::from(vec![0; upload]))
                .unwrap();
            let client = client.clone();
            requests.spawn(async move {
                let bytes = client
                    .execute(req)
                    .await
                    .unwrap()
                    .into_body()
                    .bytes()
                    .await
                    .unwrap();
                assert_eq!(bytes.len(), download);
            });
        }
        let mut fast = Vec::new();
        let mut slow = Vec::new();
        for _ in 0..count {
            let a = self.arrivals.recv().await.unwrap();
            if (self.slow)(a.connection) {
                slow.push(a);
            } else {
                fast.push(a);
            }
        }
        let n = slow.len();
        let remaining = if fast.is_empty() {
            300
        } else {
            300 - self.fast_ms
        };
        for (delay, group) in [(self.fast_ms, fast), (remaining, slow)] {
            if !group.is_empty() {
                tokio::time::advance(Duration::from_millis(delay)).await;
                let size = group.len();
                for a in group {
                    a.reply(download);
                }
                for _ in 0..size {
                    requests.join_next().await.unwrap().unwrap();
                }
            }
        }
        n
    }
}

fn client() -> HttpClient {
    super::Connector::kit(wasmkeep_server::settle::Settle::new())
        .connect(&object_store::ClientOptions::new().with_allow_http(true))
        .unwrap()
}

async fn serial_puts(client: &HttpClient) -> (Bucket, usize) {
    // One slow socket in every three, with a seeded position per triple.
    const SEED: usize = 17;
    let mut bucket = Bucket::new(|i| i % 3 == (SEED ^ (i / 3)) % 3).await;
    let mut warm = 0;
    for _ in 0..6 {
        warm += bucket.batch(client, 6).await;
    }
    let mut slow = 0;
    for _ in 0..60 {
        slow += bucket.batch(client, 1).await;
    }
    eprintln!("slow PUTs: {warm}/36 warming, {slow}/60 serial");
    (bucket, slow)
}

#[tokio::test(start_paused = true)]
async fn plain_client_reuses_the_last_slow_connection() {
    let (_, slow) = serial_puts(&load::plain()).await;
    assert_eq!(slow, 60);
}

#[tokio::test(start_paused = true)]
async fn small_puts_prefer_fast_connections() {
    let client = client();
    let (mut bucket, slow) = serial_puts(&client).await;
    assert_eq!(slow, 0);
    assert!((bucket.slow)(bucket.closed.recv().await.unwrap()));
    assert_eq!(closed(), 1);
    assert_eq!(bucket.accepts.load(Relaxed), 7);
    assert_eq!(metric("first_byte_seconds_count"), 96);
    assert_eq!(metric("connections"), 6);
    drop(client);
    assert_eq!(metric("connections"), 0);
}

// nextest runs each test in a fresh process.
fn metric(suffix: &str) -> usize {
    let prefix = format!("wasmkeep_bucket_{suffix} ");
    metrics::render(metrics::Gauges::default())
        .lines()
        .find_map(|l| l.strip_prefix(&prefix))
        .unwrap()
        .parse()
        .unwrap()
}

fn closed() -> usize {
    metric("slow_connections_closed_total")
}

fn send(
    client: &HttpClient,
    url: &str,
) -> tokio::task::JoinHandle<
    Result<object_store::client::HttpResponse, object_store::client::HttpError>,
> {
    let client = client.clone();
    let request = hyper::Request::get(url)
        .body(HttpRequestBody::empty())
        .unwrap();
    tokio::spawn(async move { client.execute(request).await })
}

#[tokio::test(start_paused = true)]
async fn plain_keeps_every_socket_when_all_are_alike() {
    for (ms, batches) in [(40, 1250), (300, 140)] {
        let mut bucket = Bucket::new(|_| false).await;
        bucket.fast_ms = ms;
        let client = load::plain();
        for _ in 0..batches {
            bucket.batch(&client, 8).await;
        }
        assert_eq!(bucket.accepts.load(Relaxed), 8);
        assert!(bucket.closed.try_recv().is_err());
    }
}

#[tokio::test(start_paused = true)]
async fn ten_thousand_alike_at_40_ms_keep_every_socket() {
    let mut bucket = Bucket::new(|_| false).await;
    bucket.fast_ms = 40;
    let client = client();
    for _ in 0..1250 {
        bucket.batch(&client, 8).await;
    }
    assert_eq!(metric("first_byte_seconds_count"), 10_000);
    assert_eq!(closed(), 0);
    assert_eq!(bucket.accepts.load(Relaxed), 8);
    assert_eq!(metric("connections"), 8);
}

#[tokio::test(start_paused = true)]
async fn a_slow_bucket_keeps_every_socket() {
    let mut bucket = Bucket::new(|_| true).await;
    let client = client();
    for _ in 0..140 {
        assert_eq!(bucket.batch(&client, 8).await, 8);
    }
    assert_eq!(closed(), 0);
    assert_eq!(bucket.accepts.load(Relaxed), 8);
}

#[tokio::test(start_paused = true)]
async fn two_turn_slow_only_one_goes_per_pause() {
    let mut bucket = Bucket::new(|_| false).await;
    let client = client();
    for _ in 0..6 {
        bucket.batch(&client, 4).await;
    }
    bucket.slow = |id| id < 2;
    for _ in 0..3 {
        assert_eq!(bucket.batch(&client, 4).await, 2);
    }
    assert_eq!(closed(), 0);
    bucket.batch(&client, 4).await;
    assert!(bucket.closed.recv().await.unwrap() < 2);
    assert_eq!(closed(), 1);
    for _ in 0..12 {
        assert_eq!(bucket.batch(&client, 4).await, 1);
    }
    assert_eq!(closed(), 1);
    tokio::time::advance(super::PAUSE - Duration::from_secs(3)).await;
    bucket.batch(&client, 4).await;
    assert!(bucket.closed.recv().await.unwrap() < 2);
    assert_eq!(closed(), 2);
    assert_eq!(bucket.batch(&client, 4).await, 0);
}

#[tokio::test(start_paused = true)]
async fn large_uploads_and_downloads_do_not_teach_the_pool() {
    let mut bucket = Bucket::new(|id| id % 3 == 0).await;
    let client = client();
    for _ in 0..3 {
        bucket.batch(&client, 3).await;
    }
    for (up, down) in [(super::SMALL + 1, 0), (0, super::SMALL + 1)] {
        for _ in 0..8 {
            assert_eq!(bucket.transfer(&client, 3, up, down).await, 1);
        }
    }
    bucket.batch(&client, 3).await;
    assert_eq!(closed(), 0);
    // Three measured sockets for reads. Three more for large uploads.
    assert_eq!(bucket.accepts.load(Relaxed), 6);
    assert_eq!(metric("connections"), 6);
    bucket.batch(&client, 3).await;
    assert_eq!(bucket.closed.recv().await.unwrap(), 0);
    assert_eq!(closed(), 1);
}

#[tokio::test(start_paused = true)]
async fn known_large_requests_bypass_an_idle_lane() {
    let mut bucket = Bucket::new(|_| false).await;
    let client = client();
    bucket.transfer(&client, 1, super::SMALL, 0).await;
    let url = bucket.url.clone();
    for (suffix, size) in [
        ("", super::SMALL + 1),
        ("?uploadId=test&partNumber=2", 1),
        ("/snapshot/0000000000000001-0000000000000001.ltx", 0),
        ("/snapshot/0000000000000001-0000000000000001.ltx", 1),
    ] {
        bucket.url = format!("{url}{suffix}");
        bucket.slow = |id| id == 1;
        assert_eq!(bucket.transfer(&client, 1, size, 0).await, 1);
    }
    bucket.url = url;
    for (range, connection) in [
        ("bytes=0-65535", 0),
        ("bytes=10-65546", 1),
        ("bytes=-65537", 1),
    ] {
        let request = hyper::Request::get(&bucket.url)
            .header("range", range)
            .body(HttpRequestBody::empty())
            .unwrap();
        let (result, ()) = tokio::join!(client.execute(request), async {
            let a = bucket.arrivals.recv().await.unwrap();
            assert_eq!(a.connection, connection);
            a.reply(0);
        });
        result.unwrap().into_body().bytes().await.unwrap();
    }
    assert_eq!(bucket.batch(&client, 1).await, 0);
    assert_eq!(bucket.accepts.load(Relaxed), 2);
    assert_eq!(metric("connections"), 2);
    tokio::time::advance(Duration::from_secs(91)).await;
    assert_eq!(metric("connections"), 0);
}

#[tokio::test]
async fn burst_overflows_then_reuses_a_freed_lane() {
    const BURST: usize = 200;
    let mut bucket = Bucket::new(|_| false).await;
    let client = client();
    let mut held = Vec::new();
    let mut jobs = Vec::new();
    for _ in 0..BURST {
        jobs.push(send(&client, &bucket.url));
        let next = tokio::time::timeout(Duration::from_secs(2), bucket.arrivals.recv())
            .await
            .unwrap()
            .unwrap();
        held.push(next);
    }
    assert_eq!(bucket.accepts.load(Relaxed), BURST);
    let first = held.remove(0);
    let free = first.connection;
    first.reply(0);
    jobs.remove(0)
        .await
        .unwrap()
        .unwrap()
        .into_body()
        .bytes()
        .await
        .unwrap();
    for _ in super::LANES..32 {
        let job = send(&client, &bucket.url);
        let next = bucket.arrivals.recv().await.unwrap();
        assert_eq!(next.connection, free);
        next.reply(0);
        job.await
            .unwrap()
            .unwrap()
            .into_body()
            .bytes()
            .await
            .unwrap();
    }
    for a in held {
        a.reply(0);
    }
    for job in jobs {
        job.await
            .unwrap()
            .unwrap()
            .into_body()
            .bytes()
            .await
            .unwrap();
    }
    assert_eq!(metric("connections"), BURST);
    assert_eq!(
        metric("first_byte_seconds_count"),
        BURST + 32 - super::LANES
    );
    assert_eq!(closed(), 0);
    drop(client);
    assert_eq!(metric("connections"), 0);
}

#[tokio::test(start_paused = true)]
async fn lost_answer_has_the_stock_error_and_no_replay() {
    let mut bucket = Bucket::new(|_| false).await;
    let stock = object_store::client::ReqwestConnector::default()
        .connect(&object_store::ClientOptions::new().with_allow_http(true))
        .unwrap();
    let mut errors = Vec::new();
    for client in [stock, client()] {
        bucket.batch(&client, 1).await;
        let mut job = send(&client, &bucket.url);
        drop(bucket.arrivals.recv().await.unwrap());
        let error = tokio::select! {
            result = &mut job => result.unwrap().unwrap_err(),
            _ = bucket.arrivals.recv() => panic!("resent the request"),
        };
        errors.push((error.kind(), error.to_string()));
        bucket.batch(&client, 1).await;
    }
    assert_eq!(errors[0], errors[1]);
    assert_eq!(closed(), 0);
}

#[tokio::test(start_paused = true)]
async fn stores_with_the_same_settings_share_a_socket() {
    use object_store::ObjectStore;
    let mut bucket = Bucket::new(|_| false).await;
    let builder = super::Connector::kit(wasmkeep_server::settle::Settle::new()).for_stores(
        object_store::aws::AmazonS3Builder::new()
            .with_bucket_name("test")
            .with_access_key_id("id")
            .with_secret_access_key("secret")
            .with_region("us-east-1")
            .with_endpoint(bucket.url.clone())
            .with_allow_http(true),
    );
    let regular = Arc::new(builder.clone().build().unwrap()) as Arc<dyn ObjectStore>;
    let once = crate::once_store_of(builder).unwrap();
    for store in [&regular, &once] {
        let store = store.clone();
        let job = tokio::spawn(async move {
            store
                .put_opts(&"key".into(), "payload".into(), Default::default())
                .await
        });
        let a = bucket.arrivals.recv().await.unwrap();
        assert_eq!(a.connection, 0);
        a.answer
            .send(
                hyper::Response::builder()
                    .header("etag", r#""test""#)
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .unwrap();
        job.await.unwrap().unwrap();
    }
    assert_eq!(metric("connections"), 1);
    drop(regular);
    assert_eq!(metric("connections"), 1);
    drop(once);
    assert_eq!(metric("connections"), 0);
}

#[tokio::test(start_paused = true)]
async fn once_sends_one_signed_conditional_write_even_on_503() {
    use object_store::{ObjectStore, PutMode};
    let mut bucket = Bucket::new(|_| false).await;
    let attempts = wasmkeep_server::settle::Settle::new();
    let store = crate::once_store_of(
        super::Connector::kit(attempts.clone()).for_stores(
            object_store::aws::AmazonS3Builder::new()
                .with_bucket_name("test")
                .with_access_key_id("id")
                .with_secret_access_key("secret")
                .with_region("us-east-1")
                .with_endpoint(bucket.url.clone())
                .with_allow_http(true),
        ),
    )
    .unwrap();
    let write = || {
        let store = store.clone();
        tokio::spawn(async move {
            store
                .put_opts(&"key".into(), "payload".into(), PutMode::Create.into())
                .await
        })
    };
    let job = write();
    let a = bucket.arrivals.recv().await.unwrap();
    assert_eq!(a.headers["if-none-match"], "*");
    assert!(a.headers.contains_key("authorization"));
    a.answer
        .send(
            hyper::Response::builder()
                .status(503)
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .unwrap();
    let error = job.await.unwrap().unwrap_err();
    assert!(error.to_string().contains("503"), "{error}");
    assert_eq!(attempts.throttled(), 1);
    assert_eq!(attempts.unsettled_ms(), Some(0));

    // A second, explicit call. The bucket read all of this PUT but the
    // response never arrived. A replay could now report a false conflict.
    tokio::time::advance(Duration::from_secs(1)).await;
    let job = write();
    let a = bucket.arrivals.recv().await.unwrap();
    assert_eq!(a.headers["if-none-match"], "*");
    drop(a);
    tokio::select! {
        result = job => { result.unwrap().unwrap_err(); }
        _ = bucket.arrivals.recv() => panic!("replayed a conditional write"),
    }
    assert_eq!(attempts.unsettled_ms(), Some(1000));
    tokio::time::advance(Duration::from_secs(60)).await;
    assert!(bucket.arrivals.try_recv().is_err());
    assert_eq!(metric("first_byte_seconds_count"), 1);
}

#[tokio::test(start_paused = true)]
async fn a_server_idle_close_starts_new_history() {
    let mut bucket = Bucket::new(|_| false).await;
    let client = client();
    for _ in 0..5 {
        bucket.batch(&client, 2).await;
    }
    let job = send(&client, &bucket.url);
    let a = bucket.arrivals.recv().await.unwrap();
    let old = a.connection;
    let close = a.close.clone();
    a.reply(0);
    job.await
        .unwrap()
        .unwrap()
        .into_body()
        .bytes()
        .await
        .unwrap();
    close.notify_one();
    assert_eq!(bucket.closed.recv().await.unwrap(), old);
    bucket.slow = |id| id >= 2;
    for _ in 0..4 {
        assert_eq!(bucket.batch(&client, 2).await, 1);
    }
    assert_eq!(closed(), 0);
    assert_eq!(bucket.accepts.load(Relaxed), 3);
    bucket.batch(&client, 2).await;
    assert_eq!(bucket.closed.recv().await.unwrap(), 2);
    assert_eq!(closed(), 1);
    tokio::time::advance(Duration::from_secs(91)).await;
    assert_eq!(metric("connections"), 0);
}

#[tokio::test(start_paused = true)]
async fn old_fast_answers_do_not_condemn_a_bucket_that_turned_slow() {
    let mut bucket = Bucket::new(|_| false).await;
    let client = client();
    for _ in 0..5 {
        bucket.batch(&client, 2).await;
    }
    // One connection is still reading the last fast answer. There has
    // been no fast answer since the slowdown.
    let reading = send(&client, &bucket.url);
    bucket.arrivals.recv().await.unwrap().reply(1);
    let body = reading.await.unwrap().unwrap().into_body();
    bucket.slow = |_| true;
    for _ in 0..8 {
        assert_eq!(bucket.batch(&client, 1).await, 1);
    }
    assert_eq!(body.bytes().await.unwrap().len(), 1);
    assert_eq!(closed(), 0);
    assert_eq!(bucket.accepts.load(Relaxed), 2);
}

#[tokio::test(start_paused = true)]
async fn body_owns_its_lane_and_overflow_has_the_stock_timeout() {
    use object_store::client::HttpErrorKind;
    let mut bucket = Bucket::new(|_| false).await;
    let client = super::Connector::kit(wasmkeep_server::settle::Settle::new())
        .connect(
            &object_store::ClientOptions::new()
                .with_allow_http(true)
                .with_timeout(Duration::from_secs(5)),
        )
        .unwrap();
    let mut bodies = Vec::new();
    for _ in 0..super::LANES {
        let job = send(&client, &bucket.url);
        bucket.arrivals.recv().await.unwrap().reply(1024);
        bodies.push(job.await.unwrap().unwrap().into_body());
    }
    let next = send(&client, &bucket.url);
    let arrival = bucket.arrivals.recv().await.unwrap();
    assert_eq!(bucket.accepts.load(Relaxed), super::LANES + 1);
    assert_eq!(arrival.connection, super::LANES);
    tokio::time::advance(Duration::from_secs(4)).await;
    assert_eq!(bodies.pop().unwrap().bytes().await.unwrap().len(), 1024);
    arrival.reply(1024);
    let response = next.await.unwrap().unwrap();
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(
        response.into_body().bytes().await.unwrap_err().kind(),
        HttpErrorKind::Timeout
    );
    drop(bodies);
    bucket.batch(&client, super::LANES).await;
    assert_eq!(closed(), 0);
}

#[tokio::test(start_paused = true)]
async fn off_keeps_the_stock_pool() {
    let mut bucket = Bucket::new(|id| id % 3 == 1).await;
    let client = super::Connector {
        prefer_fast: false,
        attempts: None,
    }
    .connect(&object_store::ClientOptions::new().with_allow_http(true))
    .unwrap();
    for _ in 0..6 {
        assert_eq!(bucket.batch(&client, 6).await, 2);
    }
    assert_eq!(bucket.batch(&client, 1).await, 1);
    assert_eq!(closed(), 0);
    assert_eq!(metric("first_byte_seconds_count"), 37);
}

#[tokio::test(start_paused = true)]
async fn a_configured_proxy_sees_each_lane() {
    let mut bucket = Bucket::new(|_| false).await;
    let options = object_store::ClientOptions::new()
        .with_allow_http(true)
        .with_proxy_url(bucket.url.trim_end_matches("/object"));
    let client = super::Connector::kit(wasmkeep_server::settle::Settle::new())
        .connect(&options)
        .unwrap();
    bucket.url = "http://127.0.0.1:1/object".to_owned();
    bucket.batch(&client, 3).await;
    assert_eq!(bucket.accepts.load(Relaxed), 3);
    assert_eq!(metric("connections"), 3);
}

#[tokio::test]
async fn http2_keeps_one_multiplexed_connection() {
    use hyper_util::rt::TokioExecutor;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/object", listener.local_addr().unwrap());
    let client = super::Connector::kit(wasmkeep_server::settle::Settle::new())
        .connect(
            &object_store::ClientOptions::new()
                .with_allow_http(true)
                .with_http2_only(),
        )
        .unwrap();
    let service = service_fn(
        |request: hyper::Request<hyper::body::Incoming>| async move {
            assert_eq!(request.version(), hyper::Version::HTTP_2);
            Ok::<_, std::convert::Infallible>(hyper::Response::new(Full::new(Bytes::new())))
        },
    );
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        hyper::server::conn::http2::Builder::new(TokioExecutor::new())
            .serve_connection(TokioIo::new(socket), service)
            .await
            .unwrap();
    });
    send(&client, &url).await.unwrap().unwrap();
    let jobs: Vec<_> = (0..16).map(|_| send(&client, &url)).collect();
    for job in jobs {
        job.await.unwrap().unwrap();
    }
    assert_eq!(metric("first_byte_seconds_count"), 17);
    drop(client);
    server.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn retirement_waits_for_the_last_body_byte() {
    let mut bucket = Bucket::new(|id| id == 0).await;
    let client = client();
    for _ in 0..4 {
        bucket.transfer(&client, 2, 0, 0).await;
    }
    let mut jobs = JoinSet::new();
    for _ in 0..2 {
        let job = send(&client, &bucket.url);
        jobs.spawn(async move { job.await.unwrap().unwrap().into_body() });
    }
    let a = bucket.arrivals.recv().await.unwrap();
    let b = bucket.arrivals.recv().await.unwrap();
    let (slow, fast) = if a.connection == 0 { (a, b) } else { (b, a) };
    tokio::time::advance(Duration::from_millis(20)).await;
    fast.reply(0);
    jobs.join_next()
        .await
        .unwrap()
        .unwrap()
        .bytes()
        .await
        .unwrap();
    tokio::time::advance(Duration::from_millis(280)).await;
    slow.reply(1024);
    let body = jobs.join_next().await.unwrap().unwrap();
    assert_eq!(bucket.batch(&client, 1).await, 0);
    assert_eq!(closed(), 0);
    assert_eq!(body.bytes().await.unwrap().len(), 1024);
    assert_eq!(bucket.closed.recv().await.unwrap(), 0);
    assert_eq!(closed(), 1);
}

// Admit reads first so the same lane can get the write every time.
// All three requests reach the server before any answer.
async fn mixed_batch(bucket: &mut Bucket, client: &HttpClient) {
    let mut pending = Vec::new();
    for ms in [20, 20, 150] {
        let request = if ms == 20 {
            hyper::Request::get(&bucket.url).body(HttpRequestBody::empty())
        } else {
            hyper::Request::put(&bucket.url).body(HttpRequestBody::from(vec![1]))
        }
        .unwrap();
        let client = client.clone();
        let job = tokio::spawn(async move { client.execute(request).await });
        let a = bucket.arrivals.recv().await.unwrap();
        let delay = if (bucket.slow)(a.connection) { 300 } else { ms };
        pending.push((delay, a, job));
    }
    pending.sort_by_key(|p| p.0);
    let mut elapsed = 0;
    for (delay, a, job) in pending {
        tokio::time::advance(Duration::from_millis(delay - elapsed)).await;
        elapsed = delay;
        a.reply(0);
        job.await
            .unwrap()
            .unwrap()
            .into_body()
            .bytes()
            .await
            .unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn mixed_costs_keep_equal_connections_for_three_minutes() {
    let mut bucket = Bucket::new(|_| false).await;
    let client = client();
    for _ in 0..1200 {
        mixed_batch(&mut bucket, &client).await;
    }
    assert_eq!(closed(), 0);
    assert_eq!(bucket.accepts.load(Relaxed), 3);
    assert!(bucket.closed.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn mixed_costs_still_find_a_slow_connection() {
    let mut bucket = Bucket::new(|id| id == 1).await;
    let client = client();
    for _ in 0..4 {
        mixed_batch(&mut bucket, &client).await;
        bucket.transfer(&client, 3, 0, 0).await;
    }
    assert_eq!(bucket.closed.recv().await.unwrap(), 1);
    assert_eq!(closed(), 1);
}

#[tokio::test(start_paused = true)]
async fn equal_lanes_reuse_the_last_returned_even_in_one_tick() {
    let mut bucket = Bucket::new(|_| false).await;
    let client = client();
    let first = send(&client, &bucket.url);
    let a = bucket.arrivals.recv().await.unwrap();
    let second = send(&client, &bucket.url);
    let b = bucket.arrivals.recv().await.unwrap();
    let last = b.connection;
    a.reply(0);
    first.await.unwrap().unwrap();
    b.reply(0);
    second.await.unwrap().unwrap();
    let next = send(&client, &bucket.url);
    let a = bucket.arrivals.recv().await.unwrap();
    assert_eq!(a.connection, last);
    a.reply(0);
    next.await.unwrap().unwrap();
}

#[test]
fn each_kind_uses_its_own_times_until_they_expire() {
    use super::{Kind, Lane, State};
    let now = tokio::time::Instant::now();
    let mut state = State {
        lanes: vec![Lane::default(), Lane::default()],
        returns: 0,
        retired: None,
    };
    let client = load::plain();
    for (lane, read, write) in [(0, 20, 200), (1, 50, 150)] {
        state.lanes[lane].client = Some(client.clone());
        let history = &mut state.lanes[lane].history;
        history[Kind::Read as usize].record(Duration::from_millis(read), now);
        history[Kind::Write as usize]
            .record(Duration::from_millis(write), now + Duration::from_secs(1));
    }
    assert_eq!(state.take(Kind::Read).unwrap().0, 0);
    state.lanes[0].client = Some(client.clone());
    assert_eq!(state.take(Kind::Write).unwrap().0, 1);
    state.lanes[1].client = Some(client);
    state.refresh(now + super::FRESH, Duration::from_secs(90));
    assert_eq!(state.take(Kind::Read).unwrap().0, 1);
}

// A slow lane ready to return, with a fast peer that just answered.
fn slow_checkout(options: object_store::ClientOptions) -> super::Checkout {
    use super::{Kind, Lane, Pool, State};
    let now = tokio::time::Instant::now();
    let mut lanes = vec![Lane::default(), Lane::default()];
    for _ in 0..super::WINDOW {
        lanes[0].history[Kind::Read as usize].record(super::FLOOR, now - Duration::from_secs(1));
        lanes[1].history[Kind::Read as usize].record(Duration::from_millis(20), now);
    }
    super::Checkout {
        pool: Arc::new(Pool {
            state: std::sync::Mutex::new(State {
                lanes,
                retired: None,
                returns: 0,
            }),
            idle: Duration::from_secs(90),
            options,
            overflow: Default::default(),
            overflow_idle: 1,
        }),
        lane: Some((0, load::plain())),
        overflow: None,
        complete: true,
    }
}

#[test]
fn no_runtime_keeps_the_lane() {
    let checkout = slow_checkout(Default::default());
    let pool = checkout.pool.clone();
    drop(checkout);
    assert!(pool.lock().retired.is_none());
    assert_eq!(pool.take(super::Kind::Read).unwrap().0, 0);
    assert_eq!(closed(), 0);
}

#[test]
fn failed_rebuild_returns_the_old_lane() {
    let options = object_store::ClientOptions::new().with_proxy_url("http://[");
    let checkout = slow_checkout(options);
    let pool = checkout.pool.clone();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(async { drop(checkout) });
    drop(runtime); // Join the blocking worker.
    assert!(pool.lock().retired.is_some());
    assert_eq!(pool.take(super::Kind::Read).unwrap().0, 0);
    assert_eq!(closed(), 0);
}

#[test]
fn retired_client_drops_outside_the_lock() {
    #[derive(Debug)]
    struct Check(Arc<super::Pool>, std::sync::mpsc::Sender<bool>);
    #[async_trait::async_trait]
    impl object_store::client::HttpService for Check {
        async fn call(
            &self,
            _: super::HttpRequest,
        ) -> Result<super::HttpResponse, super::HttpError> {
            unreachable!()
        }
    }
    impl Drop for Check {
        fn drop(&mut self) {
            let unlocked = self.0.state.try_lock().is_ok();
            self.1.send(unlocked).unwrap();
        }
    }
    let mut checkout = slow_checkout(Default::default());
    let pool = checkout.pool.clone();
    let (tx, rx) = std::sync::mpsc::channel();
    checkout.lane = Some((0, HttpClient::new(Check(pool.clone(), tx))));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(async { drop(checkout) });
    drop(runtime);
    assert!(rx.try_recv().unwrap());
    assert_eq!(closed(), 1);
    assert_eq!(pool.take(super::Kind::Read).unwrap().0, 0);
}

#[tokio::test(start_paused = true)]
async fn metadata_uses_a_plain_client_and_stores_share_their_lane() {
    use object_store::ObjectStore;
    let mut bucket = Bucket::new(|_| false).await;
    let builder = super::Connector::kit(wasmkeep_server::settle::Settle::new()).for_stores(
        object_store::aws::AmazonS3Builder::new()
            .with_bucket_name("test")
            .with_metadata_endpoint(&bucket.url)
            .with_endpoint(&bucket.url)
            .with_allow_http(true),
    );
    let regular = Arc::new(builder.clone().build().unwrap()) as Arc<dyn ObjectStore>;
    let once = crate::once_store_of(builder).unwrap();
    for (index, store) in [regular, once].into_iter().enumerate() {
        let job = tokio::spawn(async move {
            store
                .put_opts(&"key".into(), "payload".into(), Default::default())
                .await
        });
        for reply in [
            "token",
            "role",
            r#"{"AccessKeyId":"id","SecretAccessKey":"secret","Token":"session","Expiration":"2099-01-01T00:00:00Z"}"#,
        ] {
            let a = bucket.arrivals.recv().await.unwrap();
            assert_eq!(a.connection, 0);
            a.answer
                .send(hyper::Response::new(Full::new(Bytes::from_static(
                    reply.as_bytes(),
                ))))
                .unwrap();
        }
        let a = bucket.arrivals.recv().await.unwrap();
        assert_eq!(metric("connections"), index);
        assert_eq!(a.connection, 1);
        assert_eq!(a.headers["x-amz-security-token"], "session");
        a.answer
            .send(
                hyper::Response::builder()
                    .header("etag", r#""test""#)
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .unwrap();
        job.await.unwrap().unwrap();
    }
    assert_eq!(bucket.accepts.load(Relaxed), 2);
    assert_eq!(metric("first_byte_seconds_count"), 8);
}

#[tokio::test(start_paused = true)]
async fn metadata_cannot_enable_http_for_the_bucket() {
    let mut bucket = Bucket::new(|_| false).await;
    let builder = super::Connector::kit(wasmkeep_server::settle::Settle::new()).for_stores(
        object_store::aws::AmazonS3Builder::new()
            .with_bucket_name("test")
            .with_metadata_endpoint(&bucket.url)
            .with_allow_http(false),
    );
    let shared = builder.shared.clone();
    builder.build().unwrap();
    let provider = shared.credentials.lock().unwrap().clone().unwrap();
    let store = shared.bucket.lock().unwrap().clone().unwrap();
    let job = send(&provider, &bucket.url);
    bucket.arrivals.recv().await.unwrap().reply(0);
    job.await.unwrap().unwrap();
    tokio::select! {
        result = send(&store, &bucket.url) => { result.unwrap().unwrap_err(); }
        _ = bucket.arrivals.recv() => panic!("bucket used metadata HTTP settings"),
    }
    assert_eq!(bucket.accepts.load(Relaxed), 1);
}
