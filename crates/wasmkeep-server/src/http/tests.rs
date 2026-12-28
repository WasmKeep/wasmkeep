use super::*;

#[tokio::test]
async fn metrics_shutdown_closes_scrapers_and_releases_the_app_table() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let table = Arc::new(apps::AppTable::new(&[], 16));
    let weak = Arc::downgrade(&table);
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(serve_metrics_of(
        listener,
        Metered::Table(table),
        Arc::from([]),
        async {
            let _ = stopped.await;
        },
    ));
    let mut scraper = tokio::net::TcpStream::connect(address).await.unwrap();
    scraper
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut byte = [0];
    tokio::time::timeout(Duration::from_secs(5), scraper.read_exact(&mut byte))
        .await
        .unwrap()
        .unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    assert!(weak.upgrade().is_none(), "a scraper retained the app table");
    tokio::time::timeout(Duration::from_secs(5), scraper.read_to_end(&mut Vec::new()))
        .await
        .unwrap()
        .unwrap();
    TcpListener::bind(address).await.unwrap();
}

/// The public port of a process serving several apps: an answer given
/// before any app admitted the connection closes it, so it never holds
/// a place outside every app's share; an admitted connection stays.
#[tokio::test]
async fn an_answer_before_admission_closes_the_connection() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    // The app stays starting: its answers are 503s, after admission.
    let table = Arc::new(apps::AppTable::new(
        &[("acme/shop".to_owned(), vec!["shop.test".to_owned()])],
        8,
    ));
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(serve_served(
        std::future::ready(Ok(listener)),
        None,
        Edge::default(),
        Served::Table(table),
        async {
            let _ = stopped.await;
        },
        ServeLimits::default(),
    ));
    let read_all = |mut stream: tokio::net::TcpStream| async move {
        let mut raw = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut raw))
            .await
            .expect("the connection was kept open")
            .unwrap();
        String::from_utf8(raw).unwrap()
    };
    for (head, status) in [
        ("GET /_wasmkeep/health HTTP/1.1\r\n\r\n", "200"),
        ("GET / HTTP/1.1\r\nHost: other.test\r\n\r\n", "421"),
        ("GET / HTTP/1.1\r\nHost: [::1]junk\r\n\r\n", "400"),
        ("GET / HTTP/1.1\r\n\r\n", "400"),
        ("GET / HTTP/1.0\r\n\r\n", "421"),
    ] {
        let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
        stream.write_all(head.as_bytes()).await.unwrap();
        let raw = read_all(stream).await;
        assert!(
            raw.get(8..13) == Some(&*format!(" {status} ")),
            "{head:?}: {raw}"
        );
        assert!(
            raw.to_ascii_lowercase()
                .contains("\r\nconnection: close\r\n"),
            "{head:?}: {raw}"
        );
    }
    // Admitted by its first request, a connection is the app's: the
    // health check and a refused host on it keep it open.
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    stream
        .write_all(
            b"GET / HTTP/1.1\r\nHost: shop.test\r\n\r\n\
              GET /_wasmkeep/health HTTP/1.1\r\n\r\n\
              GET / HTTP/1.1\r\nHost: other.test\r\n\r\n\
              GET /_wasmkeep/health HTTP/1.1\r\nConnection: close\r\n\r\n",
        )
        .await
        .unwrap();
    let raw = read_all(stream).await;
    let statuses: Vec<&str> = raw
        .match_indices("HTTP/1.1 ")
        .map(|(i, _)| &raw[i + 9..i + 12])
        .collect();
    assert_eq!(statuses, ["503", "200", "421", "200"], "{raw}");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

fn target(uri: &str) -> Option<Option<ActorTarget>> {
    ActorTarget::parse(&uri.parse().unwrap())
}

#[test]
fn actor_paths_are_split_and_decoded() {
    let t = target("/actor/counter/room%201/inc?by=2").unwrap().unwrap();
    assert_eq!(
        t,
        ActorTarget {
            class: "counter".into(),
            name: "room 1".into(),
            rest: "/inc?by=2".into()
        }
    );
    let t = target("/actor/counter/a").unwrap().unwrap();
    assert_eq!(t.rest, "/");
    assert!(target("/hello").is_none());
    assert!(matches!(target("/actor/counter"), Some(None)));
    assert!(matches!(target("/actor/counter/"), Some(None)));
    assert!(matches!(target("/actor/counter/bad%zz"), Some(None)));
    // A sign is not a digit.
    assert!(matches!(target("/actor/counter/bad%+4"), Some(None)));
    assert!(matches!(target("/actor/counter/bad%-4"), Some(None)));
    assert!(matches!(target("/actor/counter/%FF"), Some(None)));
}

/// A body of `frames` (a frame's size, or a failure), counting the
/// bytes read from it.
struct Frames {
    frames: std::collections::VecDeque<Result<usize, ()>>,
    read: Arc<std::sync::atomic::AtomicU64>,
}

impl hyper::body::Body for Frames {
    type Data = Bytes;
    type Error = wasmtime_wasi_http::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Bytes>, Self::Error>>> {
        std::task::Poll::Ready(self.frames.pop_front().map(|frame| match frame {
            Ok(len) => {
                self.read
                    .fetch_add(len as u64, std::sync::atomic::Ordering::SeqCst);
                Ok(hyper::body::Frame::data(Bytes::from(vec![0; len])))
            }
            Err(()) => Err(wasmtime_wasi_http::Error::ConnectionTerminated),
        }))
    }
}

/// A capped body of `frames`, and the bytes read from it so far.
fn capped(frames: &[Result<usize, ()>]) -> (CappedBody, Arc<std::sync::atomic::AtomicU64>) {
    let read = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let body = CappedBody::new(Frames {
        frames: frames.iter().copied().collect(),
        read: Arc::clone(&read),
    });
    (body, read)
}

/// The bytes read once nothing reads the body any more (it is dropped).
async fn read_in_the_end(read: Arc<std::sync::atomic::AtomicU64>) -> u64 {
    tokio::time::timeout(Duration::from_secs(5), async {
        while Arc::strong_count(&read) > 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    read.load(std::sync::atomic::Ordering::SeqCst)
}

#[tokio::test]
async fn a_dropped_body_is_read_to_its_end() {
    let (body, read) = capped(&[Ok(1024), Ok(1024), Ok(1024)]);
    drop(body);
    assert_eq!(read_in_the_end(read).await, 3 * 1024);

    // Also one its reader left half-way.
    let (mut body, read) = capped(&[Ok(1024), Ok(1024), Ok(1024)]);
    assert!(body.frame().await.unwrap().is_ok());
    drop(body);
    assert_eq!(read_in_the_end(read).await, 3 * 1024);
}

/// A request (`expect`: its `Expect` headers, in order), its body
/// capped, and the bytes read from that body so far.
fn capped_request<'a>(
    version: hyper::Version,
    expect: impl IntoIterator<Item = &'a str>,
) -> (CappedBody, Arc<std::sync::atomic::AtomicU64>) {
    let read = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut req = Request::new(Frames {
        frames: [Ok(1024), Ok(1024)].into(),
        read: Arc::clone(&read),
    });
    *req.version_mut() = version;
    for expect in expect {
        req.headers_mut()
            .append(hyper::header::EXPECT, expect.parse().unwrap());
    }
    (CappedBody::of(req).into_body(), read)
}

#[tokio::test]
async fn a_body_waiting_for_100_continue_is_not_asked_for_when_dropped() {
    let v11 = hyper::Version::HTTP_11;
    let (body, read) = capped_request(v11, Some("100-Continue"));
    drop(body);
    assert_eq!(read_in_the_end(read).await, 0);

    // Once the handler read from it, the sender was told to go on.
    let (mut body, read) = capped_request(v11, Some("100-continue"));
    assert!(body.frame().await.unwrap().is_ok());
    drop(body);
    assert_eq!(read_in_the_end(read).await, 2 * 1024);

    // Nobody waits without the header, or in HTTP/1.0.
    let (body, read) = capped_request(v11, None);
    drop(body);
    assert_eq!(read_in_the_end(read).await, 2 * 1024);
    let (body, read) = capped_request(hyper::Version::HTTP_10, Some("100-continue"));
    drop(body);
    assert_eq!(read_in_the_end(read).await, 2 * 1024);
}

/// hyper decides whether to hold a body back: with several `Expect`
/// headers its last one counts, compared whole.
#[tokio::test]
async fn the_last_expect_header_says_whether_the_sender_waits() {
    let v11 = hyper::Version::HTTP_11;
    for (expect, waits) in [
        (&["100-continue", "other"][..], false),
        (&["other", "100-continue"], true),
        (&["100-continue", "100-CONTINUE"], true),
        (&["100-continue, other"], false),
        (&["other"], false),
    ] {
        let (body, read) = capped_request(v11, expect.iter().copied());
        drop(body);
        let unread = if waits { 0 } else { 2 * 1024 };
        assert_eq!(read_in_the_end(read).await, unread, "{expect:?}");
    }
}

/// A body whose sender sent a part and then nothing more.
struct Stalled {
    first: Option<usize>,
    read: Arc<std::sync::atomic::AtomicU64>,
}

impl hyper::body::Body for Stalled {
    type Data = Bytes;
    type Error = wasmtime_wasi_http::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Bytes>, Self::Error>>> {
        match self.first.take() {
            Some(len) => {
                self.read
                    .fetch_add(len as u64, std::sync::atomic::Ordering::SeqCst);
                let data = Bytes::from(vec![0; len]);
                std::task::Poll::Ready(Some(Ok(hyper::body::Frame::data(data))))
            }
            // Nothing wakes the reader: only its time limit ends this.
            None => std::task::Poll::Pending,
        }
    }
}

#[tokio::test]
async fn a_dropped_body_that_stalls_is_let_go_after_the_time_limit() {
    // The limit a server runs with is one this test cannot wait for.
    assert_eq!(UNREAD_BODY_TIMEOUT, Duration::from_secs(30));
    let limit = Duration::from_millis(300);
    let read = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut body = CappedBody::new(Stalled {
        first: Some(1024),
        read: Arc::clone(&read),
    });
    assert_eq!(body.unread_timeout, UNREAD_BODY_TIMEOUT);
    body.unread_timeout = limit;
    let dropped = std::time::Instant::now();
    drop(body);
    // The body is held (and with it the connection) until the limit,
    // and no longer.
    assert_eq!(read_in_the_end(read).await, 1024);
    assert!(dropped.elapsed() >= limit, "{:?}", dropped.elapsed());
}

#[tokio::test]
async fn a_dropped_body_is_not_read_past_the_cap() {
    let frame = 1 << 20;
    let frames = vec![Ok(frame); 20];
    let (body, read) = capped(&frames);
    drop(body);
    // The frame that crosses the cap is the last one read.
    assert_eq!(read_in_the_end(read).await, MAX_BODY_BYTES + frame as u64);

    // What the reader took counts against the same cap.
    let (mut body, read) = capped(&frames);
    for _ in 0..10 {
        assert!(body.frame().await.unwrap().is_ok());
    }
    drop(body);
    assert_eq!(read_in_the_end(read).await, MAX_BODY_BYTES + frame as u64);
}

#[tokio::test]
async fn a_body_that_failed_or_went_over_the_cap_is_not_read_on() {
    let (mut body, read) = capped(&[Ok(1024), Err(()), Ok(1024)]);
    assert!(body.frame().await.unwrap().is_ok());
    assert!(body.frame().await.unwrap().is_err());
    drop(body);
    assert_eq!(read_in_the_end(read).await, 1024);

    // Failing while what is left is discarded stops that too.
    let (body, read) = capped(&[Ok(1024), Err(()), Ok(1024)]);
    drop(body);
    assert_eq!(read_in_the_end(read).await, 1024);

    let frame = 1 << 20;
    let (mut body, read) = capped(&vec![Ok(frame); 20]);
    while let Some(Ok(_)) = body.frame().await {}
    drop(body);
    assert_eq!(read_in_the_end(read).await, MAX_BODY_BYTES + frame as u64);
}

#[tokio::test]
async fn live_usage_follows_the_host_on_one_node() {
    use crate::guests;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let root = tempfile::tempdir().unwrap();
    let runtime = crate::test_runtime();
    let actor = guests::build_guest("tests/guests/test-actor", "test_actor");
    let front = guests::build_guest("tests/guests/test-front", "test_front");
    let component = guests::compile(&runtime, &actor);
    let front = HttpComponent::new(runtime.clone(), &guests::compile(&runtime, &front)).unwrap();
    let names = ["shop", "blog"];
    let table = Arc::new(apps::AppTable::new(
        &names.map(|app| (format!("acme/{app}"), vec![format!("{app}.test")])),
        16,
    ));
    for (slot, name) in table.slots.iter().zip(names) {
        let mut config = crate::ActorConfig::new(root.path().join(name));
        config.tenant = "acme".into();
        config.app = name.into();
        let actors = ActorService::new(
            runtime.clone(),
            config,
            vec![("t".into(), component.clone(), actor.clone())],
        )
        .unwrap();
        slot.set(apps::SlotState::Running(App {
            actors: Some(actors),
            front: Some(front.clone()),
        }));
    }
    for (host, path, payload) in [("shop", "/actor/t/x/body-len", "hello"), ("blog", "/", "")] {
        let (mut client, server) = tokio::io::duplex(4096);
        let (_keep, stop) = tokio::sync::watch::channel(false);
        let task = tokio::spawn(serve_connection(
            server,
            Served::Table(Arc::clone(&table)),
            Arrival::Plain,
            Duration::from_secs(5),
            stop,
            "127.0.0.1:1".parse().unwrap(),
        ));
        let req = format!(
            "POST {path} HTTP/1.1\r\nHost: {host}.test\r\nContent-Length: {}\r\nx-wasmkeep-forwarded: 1\r\nx-wasmkeep-app: acme/shop\r\nConnection: close\r\n\r\n{payload}",
            payload.len()
        );
        client.write_all(req.as_bytes()).await.unwrap();
        let mut raw = String::new();
        client.read_to_string(&mut raw).await.unwrap();
        task.await.unwrap();
        assert!(raw.starts_with("HTTP/1.1 200 "), "{raw}");
    }
    let page = Metered::Table(table).page();
    for app in names {
        let value = |metric: &str, extra: &str| {
            let prefix =
                format!("wasmkeep_app_{metric}_total{{tenant=\"acme\",app=\"{app}\"{extra}}} ");
            page.lines()
                .find_map(|l| l.strip_prefix(&prefix))
                .unwrap()
                .parse::<f64>()
                .unwrap()
        };
        let actor = app == "shop";
        assert_eq!(value("requests", ""), 1.);
        assert_eq!(
            value("bytes", ",peer=\"client\",direction=\"received\""),
            if actor { 5. } else { 0. }
        );
        assert_eq!(value("guest_seconds", ",kind=\"actor\"") > 0., actor);
        assert_eq!(value("guest_seconds", ",kind=\"front\"") > 0., !actor);
        assert_eq!(value("sql_seconds", "") > 0., actor);
        assert_eq!(value("resident_actor_seconds", "") > 0., actor);
    }
}
