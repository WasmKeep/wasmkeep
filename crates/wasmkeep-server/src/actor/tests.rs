use super::*;

/// A hop carries its chain as one header per caller, within the receiving
/// port's reserve: a chain past [`MAX_CALL_CHAIN`] callers is refused.
#[tokio::test]
async fn a_call_past_the_chain_cap_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = crate::test_runtime();
    let service = ActorService::new(runtime, ActorConfig::new(dir.path()), vec![]).unwrap();
    let address = |i: usize| ActorAddress::new("default", "a", format!("n{i}")).unwrap();
    let request = || CallRequest {
        method: "GET".into(),
        path: "/".into(),
        headers: Vec::new(),
        body: Vec::new(),
    };
    // The caller is the chain's last member: MAX_CALL_CHAIN callers in all.
    let chain: Chain = (0..MAX_CALL_CHAIN - 1).map(address).collect();
    let refused = Arc::clone(&service.inner)
        .call(
            &Caller::Actor(address(MAX_CALL_CHAIN), None, None),
            &chain,
            address(MAX_CALL_CHAIN + 1),
            request(),
            Duration::from_secs(1),
            &BodyBudget::one(),
        )
        .await;
    assert!(
        !matches!(refused, Err(CallError::Failed(ref m)) if m.contains("chain")),
        "{refused:?}"
    );
    let chain: Chain = (0..MAX_CALL_CHAIN).map(address).collect();
    let refused = Arc::clone(&service.inner)
        .call(
            &Caller::Actor(address(MAX_CALL_CHAIN), None, None),
            &chain,
            address(MAX_CALL_CHAIN + 1),
            request(),
            Duration::from_secs(1),
            &BodyBudget::one(),
        )
        .await;
    assert!(
        matches!(refused, Err(CallError::Failed(ref m)) if m.contains("chain")),
        "{refused:?}"
    );
}

#[test]
fn a_call_keeps_the_guests_headers_but_not_framing_or_upgrades() {
    let from = ActorAddress::new("default", "a", "x").unwrap();
    let to = ActorAddress::new("default", "b", "y").unwrap();
    let header = |n: &str, v: &str| (n.to_owned(), v.to_owned());
    let req = build_request(
        &Caller::Actor(from, None, None),
        &to,
        CallRequest {
            method: "POST".into(),
            path: "/pay".into(),
            headers: vec![
                header("content-type", "application/json"),
                header("Content-Length", "3"),
                header("transfer-encoding", "chunked"),
                header("upgrade", "websocket"),
                header("Connection", "upgrade"),
                header("x-wasmkeep-caller", "default/a/someone-else"),
            ],
            body: b"{\"amount\":10}".to_vec(),
        },
    )
    .unwrap();
    let h = req.headers();
    assert_eq!(h["content-type"], "application/json");
    for gone in [
        "content-length",
        "transfer-encoding",
        "upgrade",
        "connection",
    ] {
        assert!(!h.contains_key(gone), "{gone}");
    }
    // Who is calling is the host's to say.
    assert_eq!(h["x-wasmkeep-caller"], "default/a/x");
}

/// ADR 0023: every `x-wasmkeep-` header a guest sets is dropped, whatever
/// its name, before the host sets the actor and caller.
#[test]
fn a_call_drops_every_wasmkeep_header_the_guest_set() {
    let from = ActorAddress::new("default", "a", "x").unwrap();
    let to = ActorAddress::new("default", "b", "y").unwrap();
    let header = |n: &str, v: &str| (n.to_owned(), v.to_owned());
    let req = build_request(
        &Caller::Actor(from, Some("0123456789abcdef.7".into()), None),
        &to,
        CallRequest {
            method: "GET".into(),
            path: "/".into(),
            headers: vec![
                header("x-wasmkeep-forwarded", "1"),
                header("X-WasmKeep-Node", "elsewhere"),
                header("x-wasmkeep-chain", "default/c/z"),
                header("x-wasmkeep-internal", "v4 0 0 0 0"),
                header("x-wasmkeep-actor", "default/c/z"),
                header("x-wasmkeep-later", "anything"),
                header("X-WasmKeep-Caller-Incarnation", "0123456789abcdef.8"),
                header("x-wasmkeep-incarnation", "0123456789abcdef.9"),
                header("x-wasmkeep-kv-other", "x"),
                header("x-wasmkeep-queue-other", "x"),
                header("x-other", "kept"),
                // The SDKs' key-value and queue protocol between actors.
                header("x-wasmkeep-kv-expect", "3"),
                header("X-WasmKeep-KV-TTL-MS", "1000"),
                header("x-wasmkeep-kv-durable", "1"),
                header("x-wasmkeep-queue-delay-ms", "50"),
                // The sharded map's hint request (ADR 0049, since 0.16).
                header("X-WasmKeep-Shard-Hint", "1"),
                header("x-wasmkeep-shard-other", "x"),
            ],
            body: Vec::new(),
        },
    )
    .unwrap();
    let mut names: Vec<&str> = req
        .headers()
        .keys()
        .map(hyper::header::HeaderName::as_str)
        .filter(|n| n.starts_with("x-wasmkeep-"))
        .collect();
    names.sort_unstable();
    assert_eq!(
        names,
        [
            "x-wasmkeep-actor",
            "x-wasmkeep-caller",
            "x-wasmkeep-caller-incarnation",
            "x-wasmkeep-kv-durable",
            "x-wasmkeep-kv-expect",
            "x-wasmkeep-kv-ttl-ms",
            "x-wasmkeep-queue-delay-ms",
            "x-wasmkeep-shard-hint",
        ]
    );
    assert_eq!(req.headers()["x-wasmkeep-actor"], "default/b/y");
    assert_eq!(
        req.headers()["x-wasmkeep-caller-incarnation"],
        "0123456789abcdef.7"
    );
    assert_eq!(req.headers()["x-wasmkeep-shard-hint"], "1");
    assert_eq!(req.headers()["x-other"], "kept");
}

/// A call's headers are held to what a guest may build in one `fields`:
/// the callee gets them as its request's, outside that size check.
#[test]
fn a_call_with_too_many_or_too_large_headers_is_refused() {
    let from = ActorAddress::new("default", "a", "x").unwrap();
    let to = ActorAddress::new("default", "b", "y").unwrap();
    let call = |headers: Vec<(String, String)>| {
        build_request(
            &Caller::Actor(from.clone(), None, None),
            &to,
            CallRequest {
                method: "GET".into(),
                path: "/".into(),
                headers,
                body: Vec::new(),
            },
        )
    };
    let many = |n: usize| {
        (0..n)
            .map(|i| (format!("x-h{i}"), "v".to_owned()))
            .collect()
    };
    assert!(call(many(MAX_CALL_HEADERS)).is_ok());
    assert!(matches!(
        call(many(MAX_CALL_HEADERS + 1)),
        Err(CallError::TooLarge)
    ));
    let big = |bytes: usize| vec![("x-big".to_owned(), "v".repeat(bytes))];
    assert!(call(big(16 * 1024)).is_ok());
    assert!(matches!(
        call(big(crate::MAX_GUEST_FIELDS_BYTES)),
        Err(CallError::TooLarge)
    ));
}

#[tokio::test]
async fn socket_registration_restore_gate_is_not_capacity() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = crate::test_runtime();
    let service = ActorService::new(runtime, ActorConfig::new(dir.path()), vec![]).unwrap();
    let address = ActorAddress::new("default", "t", "late").unwrap();
    service
        .inner
        .restoring
        .lock()
        .unwrap()
        .insert(address.clone(), 1);
    let result = service
        .inner
        .accept_socket(
            address.clone(),
            "/".into(),
            crate::websocket::Opener::Front,
            None,
            None,
        )
        .await;
    let error = match result {
        Err(error) => error,
        Ok(_) => panic!("restore gate admitted a socket"),
    };
    assert!(matches!(error, crate::websocket::OpenError::RestorePending));
    let response = super::upgrade::open_error_response(error, false);
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers()[hyper::header::RETRY_AFTER], "1");
    use http_body_util::BodyExt as _;
    assert_eq!(
        response.into_body().collect().await.unwrap().to_bytes(),
        "actor restore pending\n"
    );
    assert_eq!(service.inner.sockets.reserved_by(&address), 0);
}

/// Review item 2 (ADR 0041, section 6): an event a stopping node never
/// ran (its mailboxes closed) is marked as not run, so a placed event's
/// receiver refuses it with the mark and its sender runs it.
#[tokio::test]
async fn an_event_a_stopping_node_never_ran_is_marked_not_run() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = crate::test_runtime();
    let service = ActorService::new(runtime, ActorConfig::new(dir.path()), vec![]).unwrap();
    service.inner.mailboxes.close();
    let address = ActorAddress::new("default", "t", "late").unwrap();
    let req = Request::get("/").body(http_body_util::BodyExt::map_err(
        http_body_util::Empty::<bytes::Bytes>::new(),
        |never: std::convert::Infallible| -> wasmtime_wasi_http::Error { match never {} },
    ));
    let response = match service
        .dispatch(address, req.unwrap(), Arc::from(Vec::new()), true)
        .await
    {
        Ok(response) => response,
        Err(_) => panic!("handed back"),
    };
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(response.extensions().get::<requests::NotRun>().is_some());
}

/// An event that panicked (`Gone`) may have partly run, a durable write
/// included: it is never taken as not run, so a placed event's sender does
/// not run it a second time. The node stopping, no slot, or a state that
/// could not be created: those never reached the actor.
#[test]
fn a_panicked_event_is_not_taken_as_not_run() {
    let address = ActorAddress::new("default", "t", "x").unwrap();
    assert!(!requests::never_ran(&MailboxError::Gone(address.clone())));
    assert!(requests::never_ran(&MailboxError::Closed(address.clone())));
    assert!(requests::never_ran(&MailboxError::Capacity(
        address.clone()
    )));
    assert!(requests::never_ran(&MailboxError::Init {
        address,
        source: "no state".into(),
    }));
}

fn empty_node(dir: &std::path::Path) -> ActorService {
    let mut config = ActorConfig::new(dir);
    config.cluster = Some(ClusterConfig::over_one_client(
        "a",
        "http://a",
        Arc::new(object_store::memory::InMemory::new()),
    ));
    ActorService::new(crate::test_runtime(), config, vec![]).unwrap()
}

#[tokio::test(start_paused = true)]
async fn expiry_timer_sweeps_cooldowns_even_without_expiring_classes() {
    let dir = tempfile::tempdir().unwrap();
    let service = empty_node(dir.path());
    let cluster = service.inner.cluster.as_ref().unwrap();
    cluster.pending.refused("old");
    assert!(cluster.pending.was_refused("old"));
    tokio::task::yield_now().await;
    tokio::time::advance(
        crate::cluster::COOLDOWN_KEPT + cluster.expiry_every + Duration::from_secs(3),
    )
    .await;
    tokio::task::yield_now().await;
    assert!(!cluster.pending.was_refused("old"));
}

#[tokio::test]
async fn marked_bad_signature_warns_once_even_when_routing_stops_early() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // A fresh node per case so the per-cause log limit never masks a warning.
    for (path, length, upgrade, status) in [
        ("/actor/c/x/", crate::http::MAX_BODY_BYTES + 1, "", 413),
        ("/actor/c", 0, "", 400),
        ("/actor/c/x/", 0, "", 503),
        ("/actor/c/x/", 0, "Upgrade: websocket\r\n", 503),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let service = empty_node(dir.path());
        service.inner.cluster.as_ref().unwrap().load_secret().await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(crate::http::serve(
            listener,
            service,
            std::future::pending(),
        ));
        let log = tempfile::NamedTempFile::new().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .with_writer(log.reopen().unwrap())
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
        let request = format!(
            "POST {path} HTTP/1.1\r\nHost: a\r\nConnection: close\r\nContent-Length: {length}\r\n{upgrade}x-wasmkeep-internal: bad\r\nx-wasmkeep-take: 1\r\n\r\n"
        );
        client.write_all(request.as_bytes()).await.unwrap();
        let mut response = String::new();
        client.read_to_string(&mut response).await.unwrap();
        server.abort();
        assert!(
            response.starts_with(&format!("HTTP/1.1 {status} ")),
            "{response}"
        );
        let logged = std::fs::read_to_string(log.path()).unwrap();
        assert!(logged.contains("marker under a bad"), "{status}: {logged}");
        assert_eq!(logged.lines().count(), 1, "{logged}");
    }
}

/// Go through the real component and linker without opening a listener.
#[tokio::test(flavor = "multi_thread")]
async fn the_shop_checks_webhooks_before_saving_them() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = crate::test_runtime();
    let wasm = admission_tests::guests::build_guest("../../examples/shop", "shop");
    let component = runtime.compile(&wasm).unwrap();
    let mut config = ActorConfig::new(dir.path());
    config
        .env
        .extend("shop", [("HOOK_SECRET".into(), "test-only".into())].into());
    let service =
        ActorService::new(runtime, config, vec![("shop".into(), component, wasm)]).unwrap();
    let caller = Caller::Actor(
        ActorAddress::new("default", "shop", "sender").unwrap(),
        None,
        None,
    );
    let target = ActorAddress::new("default", "shop", "inbox").unwrap();
    let send = async |method: &str, path: &str, headers, body: &[u8]| {
        let request = CallRequest {
            method: method.into(),
            path: path.into(),
            headers,
            body: body.to_vec(),
        };
        Arc::clone(&service.inner)
            .call(
                &caller,
                &Chain::default(),
                target.clone(),
                request,
                Duration::from_secs(10),
                &BodyBudget::one(),
            )
            .await
            .unwrap()
    };
    let body = b"{ \"id\": \"e1\", \"type\": \"paid\" }\n";
    let tag = "sha256=cbd79e16609fd0616bf75d61ae448a4debdbf1278ee6900e03c7ba7d94c05edf";
    let header = ("x-signature".to_owned(), tag.to_owned());
    for (headers, data) in [
        (vec![], body.as_slice()),
        (vec![header.clone(), header.clone()], body),
        (vec![header.clone()], body.trim_ascii_end()),
    ] {
        let r = send("POST", "/webhook", headers, data).await;
        assert_eq!(r.status, 401);
        assert!(r.body.is_empty());
    }
    assert_eq!(send("GET", "/count", vec![], b"").await.body, b"0");
    for _ in 0..2 {
        assert_eq!(
            send("POST", "/webhook", vec![header.clone()], body)
                .await
                .status,
            200
        );
    }
    assert_eq!(send("GET", "/count", vec![], b"").await.body, b"1");
}

#[test]
fn job_timeout_matches_the_default_actor_call_deadline() {
    let wall = ActorConfig::new(".").wall_per_event;
    assert_eq!(
        wall - call_margin(wall),
        Duration::from_secs(u64::from(crate::apps::jobs::MAX_TIMEOUT_SECONDS))
    );
}
