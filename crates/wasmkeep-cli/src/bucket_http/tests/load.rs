//! Wall clock comparisons with the same attempt observer on both clients.
use std::convert::Infallible;
use std::time::Instant;

use futures_util::{StreamExt, stream};
use http_body_util::StreamBody;
use hyper::body::Frame;
use object_store::client::ReqwestConnector;
use tokio::time::{sleep, timeout};

use super::*;

pub(super) fn plain() -> HttpClient {
    let client = ReqwestConnector::default()
        .connect(&object_store::ClientOptions::new().with_allow_http(true))
        .unwrap();
    wasmkeep_server::settle::observe(client, wasmkeep_server::settle::Settle::new())
}

struct Server {
    url: String,
    finish: Arc<Notify>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Server {
    async fn start(mixed: bool) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/object", listener.local_addr().unwrap());
        let finish = Arc::new(Notify::new());
        let gate = finish.clone();
        let task = tokio::spawn(async move {
            let mut id = 0;
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                socket.set_nodelay(true).unwrap();
                let ms = if mixed && id % 3 == 1 { 300 } else { 40 };
                id += 1;
                let gate = gate.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                        let gate = gate.clone();
                        async move {
                            let (parts, body) = req.into_parts();
                            body.collect().await.unwrap();
                            let body = if parts.uri.path().ends_with("/stream") {
                                // No length up front. Send 128 KiB and hold back the end.
                                let first = stream::once(async {
                                    Ok(Frame::data(Bytes::from(vec![1; 128 * 1024])))
                                });
                                let last = stream::once(async move {
                                    gate.notified().await;
                                    Ok(Frame::data(Bytes::from_static(b"!")))
                                });
                                BodyExt::boxed(StreamBody::new(first.chain(last)))
                            } else {
                                sleep(Duration::from_millis(ms)).await;
                                Full::new(Bytes::from_static(b"ok")).boxed()
                            };
                            Ok::<_, Infallible>(hyper::Response::new(body))
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(socket), service)
                        .await;
                });
            }
        });
        Self { url, finish, task }
    }
}

async fn request(client: &HttpClient, url: &str, upload: usize) -> Duration {
    let builder = if upload == 0 {
        hyper::Request::get(url)
    } else {
        hyper::Request::put(url)
    };
    let req = builder
        .body(HttpRequestBody::from(vec![1; upload]))
        .unwrap();
    let start = Instant::now();
    let bytes = client
        .execute(req)
        .await
        .unwrap()
        .into_body()
        .bytes()
        .await
        .unwrap();
    assert_eq!(bytes, "ok");
    start.elapsed()
}

async fn wave(client: &HttpClient, url: &str) -> Duration {
    let mut jobs = JoinSet::new();
    let start = Instant::now();
    for _ in 0..200 {
        let client = client.clone();
        let url = url.to_owned();
        jobs.spawn(async move { request(&client, &url, 1).await });
    }
    assert_eq!(jobs.join_all().await.len(), 200);
    start.elapsed()
}

async fn burst(client: HttpClient) -> (Duration, Duration) {
    let server = Server::start(false).await;
    let cold = wave(&client, &server.url).await;
    let warm = wave(&client, &server.url).await;
    (cold, warm)
}

// Keep the server and both clients on one scheduler for the timed bursts.
// The load tests below exercise multiple workers.
#[tokio::test]
async fn two_hundred_puts_at_40_ms() {
    let (cold, warm) = burst(plain()).await;
    let (after_cold, after_warm) = burst(client()).await;
    eprintln!("200 PUTs cold: plain {cold:?}, preferred {after_cold:?}");
    eprintln!("200 PUTs warm: plain {warm:?}, preferred {after_warm:?}");
    // A queue behind eight lanes takes 200 / 8 * 40 ms = 1 s, and one behind 32 a quarter of
    // it. Closer than this two runs on a busy machine cannot be compared.
    assert!(after_cold <= cold * 2 + Duration::from_millis(100));
    assert!(after_warm <= warm * 2 + Duration::from_millis(60));
    assert_eq!(super::closed(), 0);
}

async fn beside_downloads(client: HttpClient, measured: bool) -> Duration {
    let server = Server::start(false).await;
    let mut jobs = JoinSet::new();
    for _ in 0..50 {
        let job = send(&client, &format!("{}/stream", server.url));
        jobs.spawn(async move {
            let mut body = job.await.unwrap().unwrap().into_body();
            let mut n = 0;
            while n < 128 * 1024 {
                n += body
                    .frame()
                    .await
                    .unwrap()
                    .unwrap()
                    .into_data()
                    .unwrap()
                    .len();
            }
            body
        });
    }
    let bodies = timeout(Duration::from_secs(2), jobs.join_all())
        .await
        .unwrap();
    assert_eq!(bodies.len(), 50);
    let elapsed = timeout(Duration::from_secs(1), request(&client, &server.url, 1))
        .await
        .unwrap();
    if measured {
        assert_eq!(metric("connections"), 51);
        assert_eq!(metric("first_byte_seconds_count"), 51);
    }
    server.finish.notify_waiters();
    for body in bodies {
        assert_eq!(body.bytes().await.unwrap(), "!");
    }
    elapsed
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_beside_fifty_slow_downloads() {
    let before = beside_downloads(plain(), false).await;
    let after = beside_downloads(client(), true).await;
    eprintln!("PUT beside 50 downloads: plain {before:?}, preferred {after:?}");
    // Behind the downloads it would wait for them to end, which is after this.
    assert!(after <= before * 2 + Duration::from_millis(200));
}

#[derive(Debug)]
struct Sample {
    count: usize,
    median: Duration,
    slowest: Duration,
}

async fn mix(client: HttpClient, mixed: bool) -> Sample {
    let server = Server::start(mixed).await;
    let mut jobs = JoinSet::new();
    let ready = Arc::new(tokio::sync::Barrier::new(100));
    for id in 0..100 {
        let client = client.clone();
        let url = server.url.clone();
        let ready = ready.clone();
        jobs.spawn(async move {
            request(&client, &url, 1).await;
            ready.wait().await;
            let start = Instant::now();
            let mut samples = Vec::new();
            while start.elapsed() < Duration::from_secs(3) {
                let turn = id + samples.len();
                let upload = match turn % 10 {
                    0 => 128 * 1024,
                    1..=4 => 256,
                    _ => 0,
                };
                samples.push(request(&client, &url, upload).await);
                sleep(Duration::from_millis((turn * 17 % 50) as u64)).await;
            }
            samples
        });
    }
    let mut times: Vec<_> = jobs.join_all().await.into_iter().flatten().collect();
    times.sort_unstable();
    Sample {
        count: times.len(),
        median: times[times.len() / 2],
        slowest: *times.last().unwrap(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hundred_callers_on_equal_connections() {
    let before = mix(plain(), false).await;
    let after = mix(client(), false).await;
    eprintln!("equal: plain {before:?}, preferred {after:?}");
    assert_eq!(super::closed(), 0);
    // The figures are in ADR 0061. This only catches a queue, on a machine that is busy too.
    assert!(after.median <= before.median + Duration::from_millis(40));
    assert!(after.slowest <= before.slowest * 3 + Duration::from_millis(200));
    assert!(after.count * 100 >= before.count * 60);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hundred_callers_with_one_slow_connection_in_three() {
    let before = mix(plain(), true).await;
    let after = mix(client(), true).await;
    eprintln!("mixed: plain {before:?}, preferred {after:?}");
    assert!(before.slowest >= Duration::from_millis(300));
    assert!(after.slowest >= Duration::from_millis(300));
    assert!(after.median <= before.median + Duration::from_millis(40));
}
