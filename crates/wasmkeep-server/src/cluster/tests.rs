#![allow(clippy::unwrap_used)] // test code

use super::hello::HELLO_ANSWER;
use super::*;

/// The default lease, for the heartbeat rounds the tests feed by hand
/// ([`super::process::Transport::note_heartbeats`]).
fn lease() -> LeaseConfig {
    LeaseConfig::default_safe()
}

#[test]
fn the_pool_drops_a_peer_connection_before_the_peer_closes_it() {
    assert!(PEER_POOL_IDLE < crate::http::ServeLimits::default().header_read_timeout);
}

/// A pooled connection idle past the limit is not reused: the second
/// request opens a new one.
#[tokio::test]
async fn an_idle_peer_connection_is_not_reused() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&accepted);
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 1024];
                loop {
                    let Ok(n) = socket.read(&mut chunk).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    while let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        buf.drain(..end + 4);
                        let ok = b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
                        if socket.write_all(ok).await.is_err() {
                            return;
                        }
                    }
                }
            });
        }
    });
    let client = peer_client_builder(Duration::from_millis(100))
        .build::<_, http_body_util::Empty<bytes::Bytes>>(
            hyper_util::client::legacy::connect::HttpConnector::new(),
        );
    let get = || {
        client.request(
            Request::get(format!("http://{addr}/"))
                .body(http_body_util::Empty::new())
                .unwrap(),
        )
    };
    get().await.unwrap().into_body().collect().await.unwrap();
    get().await.unwrap().into_body().collect().await.unwrap();
    assert_eq!(
        accepted.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "kept alive"
    );
    tokio::time::sleep(Duration::from_millis(400)).await;
    get().await.unwrap().into_body().collect().await.unwrap();
    assert_eq!(
        accepted.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "idle one dropped"
    );
}

/// Only nodes of the version before the implicit app are refused: two
/// apps of one tenant share a prefix safely (ADR 0022).
#[test]
fn only_nodes_of_the_version_before_are_refused() {
    let n = |id: &str, app: &str| NodeInfo {
        id: id.into(),
        address: "http://x".into(),
        version: "0".into(),
        written_at_ms: 0,
        app: app.into(),
        cluster_address: None,
        tls_pins: Vec::new(),
        drain: None,
        reads_secrets: false,
        instance: None,
        lease: None,
        load: None,
        can_place: false,
        can_witness: false,
        can_wasi3: false,
        can_gate: false,
        can_run_jobs: false,
        can_history_by_record: false,
        can_load_moves: false,
        can_sealed_state: false,
        sealed_state: None,
        pool_claims: Default::default(),
        witness_store: None,
        witness_says: Default::default(),
        https_ends: None,
        can_trace: false,
        clock_ms: None,
        process: None,
    };
    let nodes = [
        n("me", "acme/shop"),
        n("b", "acme/shop"),  // same app
        n("c", "other/shop"), // another tenant
        n("d", "acme/admin"), // same tenant, another app: its own root
        n("e", "acme/"),      // command-line classes of an older version
        n("f", ""),           // predates the app line: the start guard's
    ];
    assert_eq!(older_nodes("me", &nodes), vec!["e (acme/)".to_owned()]);
    assert!(older_nodes("e", &nodes[4..5]).is_empty());
    let advice = older_nodes_advice(&["e (default/)".to_owned()]);
    assert!(advice.contains("stop every node"), "{advice}");
    assert!(advice.contains("e (default/)"), "{advice}");
}

#[test]
fn hmac_matches_rfc_4231() {
    let hex = |b: [u8; 32]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
    // Test case 1.
    assert_eq!(
        hex(hmac_sha256(&[0x0b; 20], b"Hi There")),
        "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
    );
    // Test case 2.
    assert_eq!(
        hex(hmac_sha256(b"Jefe", b"what do ya want for nothing?")),
        "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
    );
    // Test case 6: a key longer than the block.
    assert_eq!(
        hex(hmac_sha256(
            &[0xaa; 131],
            b"Test Using Larger Than Block-Size Key - Hash Key First"
        )),
        "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"
    );
}

/// Header values are signed as their bytes: two values that differ only
/// in bytes that are not UTF-8 never share a signature (a lossy decoding
/// would read both as U+FFFD).
#[test]
fn signatures_sign_header_bytes_not_their_lossy_text() {
    let secret = "ab".repeat(32);
    let method = hyper::Method::POST;
    let path = "/actor/u/x/durable";
    let ts = 1_000_000;
    let body = body_sha256(b"");
    let nonce = "0f1e";
    let with = |value: &[u8]| {
        let mut headers = hyper::HeaderMap::new();
        headers.insert(
            CALLER,
            hyper::header::HeaderValue::from_bytes(value).unwrap(),
        );
        headers
    };
    let (ff, fe) = (with(b"default/v/\xff"), with(b"default/v/\xfe"));
    let mac = signature(&secret, ts, nonce, "b", &method, path, &body, &ff);
    assert_ne!(
        mac,
        signature(&secret, ts, nonce, "b", &method, path, &body, &fe)
    );
    let given = format!("v4 {ts} {nonce} {body} {mac}");
    assert!(verify(&secret, &given, ts, "b", &method, path, &ff).is_some());
    assert!(verify(&secret, &given, ts, "b", &method, path, &fe).is_none());
    // Valid UTF-8 signs as it always did: the line is its text.
    let plain = with(b"default/v/a");
    let msg = format!(
        "wasmkeep-call v4\n{ts}\n{nonce}\nb\n{method}\n{path}\n{body}\n{CALLER}:default/v/a\n"
    );
    let want: String = hmac_sha256(secret.as_bytes(), msg.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_eq!(
        signature(&secret, ts, nonce, "b", &method, path, &body, &plain),
        want
    );
}

#[test]
fn signatures_cover_every_field_and_expire() {
    let secret = "ab".repeat(32);
    let mut headers = hyper::HeaderMap::new();
    headers.insert(CALLER, "default/v/a".parse().unwrap());
    headers.append(CHAIN, "default/v/root".parse().unwrap());
    let method = hyper::Method::POST;
    let path = "/actor/u/x/durable";
    let ts = 1_000_000;
    let body = body_sha256(b"{\"amount\":10}");
    let nonce = "0f1e";
    let mac = signature(&secret, ts, nonce, "b", &method, path, &body, &headers);
    let given = format!("v4 {ts} {nonce} {body} {mac}");
    let ok = |secret: &str, now, me, m: &hyper::Method, p, h: &hyper::HeaderMap| {
        verify(secret, &given, now, me, m, p, h).is_some()
    };
    let signed = verify(&secret, &given, ts, "b", &method, path, &headers).unwrap();
    assert_eq!(signed.body, body, "the signed body hash is handed back");
    assert_eq!(signed.ts, ts);
    // Another body hash, or another nonce, under the same mac: refused.
    let other_body = format!(
        "v4 {ts} {nonce} {} {mac}",
        body_sha256(b"{\"amount\":9999}")
    );
    assert!(verify(&secret, &other_body, ts, "b", &method, path, &headers).is_none());
    let other_nonce = format!("v4 {ts} 0f1f {body} {mac}");
    assert!(verify(&secret, &other_nonce, ts, "b", &method, path, &headers).is_none());
    assert!(ok(&secret, ts + 5_000, "b", &method, path, &headers));

    // Another secret, target node, method, path, caller or chain:
    // refused.
    assert!(!ok(&"cd".repeat(32), ts, "b", &method, path, &headers));
    assert!(!ok(&secret, ts, "c", &method, path, &headers));
    assert!(!ok(&secret, ts, "b", &hyper::Method::GET, path, &headers));
    assert!(!ok(
        &secret,
        ts,
        "b",
        &method,
        "/actor/u/y/durable",
        &headers
    ));
    let mut other = headers.clone();
    other.insert(CALLER, "default/v/b".parse().unwrap());
    assert!(!ok(&secret, ts, "b", &method, path, &other));
    let mut longer = headers.clone();
    longer.append(CHAIN, "default/v/more".parse().unwrap());
    assert!(!ok(&secret, ts, "b", &method, path, &longer));
    // Too old, or from too far in the future.
    assert!(!ok(
        &secret,
        ts + SIGNATURE_WINDOW_MS + 1,
        "b",
        &method,
        path,
        &headers
    ));
    assert!(!ok(
        &secret,
        ts - SIGNATURE_WINDOW_MS - 1,
        "b",
        &method,
        path,
        &headers
    ));
    // The raw secret, garbage, or the old formats are not signatures.
    let v1 = format!("v1 {ts} {mac}");
    let v2 = format!("v2 {ts} {mac}");
    let v3 = format!("v3 {ts} {body} {mac}");
    let short = format!("v4 {ts} {nonce} abc {mac}");
    let no_nonce = format!("v4 {ts}  {body} {mac}");
    let upper_nonce = format!("v4 {ts} 0F1E {body} {mac}");
    for bad in [
        secret.as_str(),
        "",
        "v4",
        "v4 x y z w",
        v1.as_str(),
        v2.as_str(),
        v3.as_str(),
        short.as_str(),
        no_nonce.as_str(),
        upper_nonce.as_str(),
    ] {
        assert!(
            verify(&secret, bad, ts, "b", &method, path, &headers).is_none(),
            "{bad:?}"
        );
    }
}

#[test]
fn a_replay_whose_body_arrives_after_the_window_is_refused() {
    // The window is checked when the headers arrive; the body may take
    // a while. By then the original's record may have expired: the
    // replay must not take its place.
    let seen = SeenSignatures::default();
    let t = 1_000_000;
    assert!(seen.first_use([1; 32], t, || t));
    // Later traffic expires the original's record.
    assert!(seen.first_use([2; 32], t + 61_000, || t + 61_000));
    // The replay, signed at t, checked in time, body done at t + 61 s.
    assert!(!seen.first_use([1; 32], t, || t + 61_000));
    // Even at the very edge (expired 1 ms ago).
    let edge = SeenSignatures::default();
    assert!(edge.first_use([1; 32], t, || t));
    assert!(!edge.first_use([1; 32], t, || t + SIGNATURE_WINDOW_MS + 1));
}

#[test]
fn a_clock_stepping_back_does_not_revive_a_used_signature() {
    let seen = SeenSignatures::default();
    let t = 1_000_000;
    assert!(seen.first_use([1; 32], t, || t));
    // 70 s later the original's record is dropped...
    assert!(seen.first_use([2; 32], t + 70_000, || t + 70_000));
    // ...then the clock steps back 30 s: t is inside the window again
    // for verify, but the record is gone, so it must be refused.
    assert!(!seen.first_use([1; 32], t, || t + 40_000));
    // A fresh signature in the stepped-back time still passes.
    assert!(seen.first_use([3; 32], t + 40_000, || t + 40_000));
}

#[test]
fn a_steady_stream_of_calls_is_never_refused() {
    // 5,000 calls a second for three minutes (the old record refused
    // everything past about 1,667 a second): entries expire as fast as
    // they arrive, so the record never fills up.
    let seen = SeenSignatures::default();
    let mut n: u32 = 0;
    for ms in 0..180_000u64 {
        for _ in 0..5 {
            let mut mac = [0u8; 32];
            mac[..4].copy_from_slice(&n.to_le_bytes());
            n += 1;
            assert!(seen.first_use(mac, ms, || ms), "refused at {ms} ms");
        }
    }
    assert!(seen.len() <= 5 * (SIGNATURE_WINDOW_MS as usize + 1));
}

#[test]
fn identical_calls_in_one_millisecond_get_distinct_signatures() {
    // Same secret, time, target, method, path, body, caller and chain:
    // only the nonce differs, and the signatures with it.
    let secret = "ab".repeat(32);
    let mut headers = hyper::HeaderMap::new();
    headers.insert(CALLER, "default/v/a".parse().unwrap());
    let body = body_sha256(b"same");
    let sign = |nonce: &str| {
        signature(
            &secret,
            7,
            nonce,
            "b",
            &hyper::Method::POST,
            "/actor/u/x/",
            &body,
            &headers,
        )
    };
    assert_ne!(sign("01"), sign("02"));
}

/// A full record refuses fresh signatures as full, not as replays, so
/// the log tells exhaustion from a replay.
#[test]
fn a_full_record_tells_full_from_used() {
    let seen = SeenSignatures::with_cap("control", 2);
    assert_eq!(seen.spend([1; 32], 1_000, || 1_000), Spent::Fresh);
    assert_eq!(seen.spend([2; 32], 1_000, || 1_000), Spent::Fresh);
    assert_eq!(seen.spend([3; 32], 1_000, || 1_000), Spent::Full);
    assert_eq!(seen.spend([1; 32], 1_000, || 1_000), Spent::Used);
}

/// The start floor follows this node's clock set back: a node that
/// started with its clock ahead does not refuse every signature until real
/// time catches up with its start, only those made before it started.
#[test]
fn a_clock_set_back_after_the_start_lowers_the_start_floor() {
    let start = 10_000_000;
    let seen = SeenSignatures::default().started_now(0);
    // By more than a busy machine takes from the start to here.
    assert!(seen.used([1; 32], start - 5_000, || start));
    // The clock is set back an hour (no signature was spent meanwhile:
    // ahead by more than the window, every one was refused unchecked).
    let now = start - 3_600_000;
    assert!(!seen.used([2; 32], now, || now));
    assert_eq!(seen.spend([2; 32], now, || now), Spent::Fresh);
    assert_eq!(seen.spend([3; 32], now - 5_000, || now), Spent::BeforeStart);
}

/// A process that stands still between its two clocks takes no call signed
/// before its start: the floor may only come out too high for it.
#[test]
fn a_pause_between_the_two_clocks_lowers_no_start_floor() {
    let start = 10_000_000;
    let began = std::time::Instant::now();
    let seen = SeenSignatures::default().started_now(0);
    let paused = || {
        let now = start + u64::try_from(began.elapsed().as_millis()).unwrap();
        std::thread::sleep(Duration::from_millis(80));
        now
    };
    assert!(seen.used([1; 32], start - 5, paused));
    assert_eq!(seen.spend([1; 32], start - 5, paused), Spent::BeforeStart);
}

/// A sender whose clock is ahead (by up to the allowed skew) may have
/// dated a call to this node's previous process later than this start:
/// the floor is the start plus that skew.
#[test]
fn the_start_floor_covers_a_sender_whose_clock_is_ahead() {
    let start = 10_000_000;
    let seen = SeenSignatures::default().started_now(1_000);
    assert_eq!(
        seen.spend([1; 32], start + 500, || start),
        Spent::BeforeStart
    );
    assert_eq!(seen.spend([2; 32], start + 1_000, || start), Spent::Fresh);
}

/// This node's clock stepping forward after its start moves the floor with
/// it: a call dated before the start as the clock now reads is refused.
#[test]
fn the_start_floor_follows_a_clock_stepping_forward() {
    let start = 10_000_000;
    let seen = SeenSignatures::default().started_now(0);
    let now = start + 10_000;
    assert_eq!(
        seen.spend([1; 32], start + 5_000, || now),
        Spent::BeforeStart
    );
    assert_eq!(seen.spend([2; 32], now, || now), Spent::Fresh);
}

/// The public record tells a cluster-port check that a signature may have
/// been spent there once its record may be forgotten, not only while it
/// is held.
#[test]
fn the_public_record_holds_what_it_may_have_forgotten() {
    let seen = SeenSignatures::public();
    let t = 1_000_000;
    assert_eq!(seen.spend([1; 32], t, || t), Spent::Fresh);
    assert!(seen.holds(&[1; 32], t));
    let later = t + 2 * SIGNATURE_WINDOW_MS;
    assert_eq!(seen.spend([2; 32], later, || later), Spent::Fresh);
    assert_eq!(seen.len(), 1, "the first record was forgotten");
    assert!(
        seen.holds(&[1; 32], t),
        "forgotten, so it may have been spent"
    );
    assert!(!seen.holds(&[9; 32], later));
}

/// A full public record drops new burns, counted apart from the cluster
/// port's records, and refuses nothing.
#[test]
fn a_full_public_record_drops_and_counts() {
    let seen = SeenSignatures::public();
    let dropped = || {
        crate::metrics::METRICS
            .signatures_public_dropped
            .load(std::sync::atomic::Ordering::Relaxed)
    };
    for i in 0..signing::MAX_SEEN_PUBLIC {
        let mut mac = [0u8; 32];
        mac[..8].copy_from_slice(&(i as u64).to_le_bytes());
        assert_eq!(seen.spend(mac, 1_000, || 1_000), Spent::Fresh);
    }
    let before = dropped();
    assert_eq!(seen.spend([0xff; 32], 1_000, || 1_000), Spent::Full);
    assert!(dropped() > before);
    assert!(!seen.holds(&[0xff; 32], 1_000));
}

#[test]
fn a_signature_is_accepted_once() {
    let seen = SeenSignatures::default();
    assert!(seen.first_use([1; 32], 1_000, || 1_000));
    assert!(!seen.first_use([1; 32], 1_000, || 1_500), "replayed");
    assert!(seen.first_use([2; 32], 1_500, || 1_500));
    // Remembered until its own timestamp leaves the window (when verify
    // would refuse it anyway), then forgotten.
    let end = 1_000 + SIGNATURE_WINDOW_MS;
    assert!(
        !seen.first_use([1; 32], 1_000, || end),
        "still in the window"
    );
    assert!(seen.first_use([3; 32], end + 1, || end + 1));
    assert_eq!(seen.len(), 2, "mac 1 expired, 2 and 3 kept");
}

#[test]
fn only_a_full_strength_secret_is_accepted() {
    assert!(valid_secret(&"0f".repeat(32)));
    for bad in ["", "abc", &"zz".repeat(32), &"ab".repeat(33)] {
        assert!(!valid_secret(bad), "{bad:?}");
    }
}

/// Node `id` on `store`, with 100 ms heartbeats.
fn fast_node(id: &str, store: &Arc<dyn ObjectStore>) -> Arc<Cluster> {
    let mut config = ClusterConfig::over_one_client(
        id,
        format!("http://{id}-{}", random_hex(4).unwrap()),
        Arc::clone(store),
    );
    config.heartbeat = Duration::from_millis(100);
    config.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    // The client's request budget scaled to these timings.
    config.after_removal_wait = Some(Duration::from_millis(2_500));
    Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap()
}

/// A live lease is not enough to take a command's one shared claim: the
/// app's tombstone check must have passed too. Hold that barrier explicitly,
/// without depending on how quickly the startup tasks happen to run.
#[tokio::test]
async fn an_unready_node_leaves_command_claims_for_ready_nodes() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let (a, b) = (fast_node("a", &store), fast_node("b", &store));
    let (first, second) = tokio::join!(a.identity(), b.identity());
    first.unwrap();
    second.unwrap();
    wait_lease_valid(&a).await;
    wait_lease_valid(&b).await;
    assert_eq!(a.not_ready(), None);
    assert_eq!(b.not_ready(), None);

    a.expect_app_check();
    let why = "this node has not yet checked whether its app was deleted";
    assert_eq!(a.not_ready(), Some(why));
    let root = StateRoot::new("", "t", "default");
    let key = crate::asks::key(&root, &wasmkeep_cluster::control::new_ordered_request_id());
    assert_eq!(a.claim_ask(&key).await, Err(why.to_owned()));
    let claimed = StorePath::from(crate::asks::claim_key(&key));
    assert!(matches!(
        store.head(&claimed).await,
        Err(object_store::Error::NotFound { .. })
    ));
    assert!(b.claim_ask(&key).await.unwrap());
    // A delayed check must not let the first node take the same call.
    a.app_checked();
    assert!(!a.claim_ask(&key).await.unwrap());
    a.expect_app_check();
    let body = store.get(&claimed).await.unwrap().bytes().await.unwrap();
    assert_eq!(&body[..], b"b\n");

    // A separate request can wait for this same node to become ready.
    let key = crate::asks::key(&root, &wasmkeep_cluster::control::new_ordered_request_id());
    assert_eq!(a.claim_ask(&key).await, Err(why.to_owned()));
    a.app_checked();
    assert_eq!(a.not_ready(), None);
    assert!(a.claim_ask(&key).await.unwrap());
    assert!(
        !b.claim_ask(&key).await.unwrap(),
        "one node alone claims it"
    );
}

/// A transient marker read must not consume a retry requested after a command
/// could not be answered. The next unchanged marker still relists that request.
#[tokio::test]
async fn a_failed_marker_read_preserves_the_command_retry() {
    let store = Arc::new(SlowNodeReads::default());
    // Its startup check stays pending, so only these explicit passes list asks.
    let node = quiet_node(&store);
    let root = StateRoot::new("", "t", "default");
    let key = crate::asks::key(&root, &control::new_ordered_request_id());
    let ask = crate::asks::Ask {
        run: "retry-after-marker-error".into(),
        deploy: 1,
        within_ms: 10_000,
        held: Vec::new(),
        call: None,
    };
    store
        .put(&StorePath::from(key.clone()), ask.encode().into())
        .await
        .unwrap();
    store
        .put(
            &StorePath::from(control::CHANGED),
            bytes::Bytes::from_static(b"unchanged").into(),
        )
        .await
        .unwrap();
    let mut watch = control::ControlWatch::new();
    let mut asked_with = None;
    let marker = node.poll_control(&mut watch, None).await;
    let unchanged = marker.clone();
    node.list_asks_if_changed(marker, &mut asked_with).await;
    assert_eq!(node.take_asks(), vec![key.clone()]);

    node.look_for_asks_again();
    *store.fail.lock().unwrap() = Some(control::CHANGED.into());
    let marker = node.poll_control(&mut watch, None).await;
    assert_eq!(marker, None, "the injected marker read failed");
    node.list_asks_if_changed(marker, &mut asked_with).await;
    assert!(node.take_asks().is_empty());

    *store.fail.lock().unwrap() = None;
    let marker = node.poll_control(&mut watch, None).await;
    assert_eq!(marker, unchanged, "no new command announcement");
    node.list_asks_if_changed(marker.clone(), &mut asked_with)
        .await;
    assert_eq!(
        node.take_asks(),
        vec![key],
        "the unanswered command is retried"
    );
    node.list_asks_if_changed(marker, &mut asked_with).await;
    assert!(
        node.take_asks().is_empty(),
        "a successful listing consumed the retry"
    );
}

/// A [`fast_node`] whose lease outlasts a stalled runtime, for every test that
/// holds an actor and is not about lease timing: across several uploads, a
/// restore's listings, or two writes of its record. With `fast_node`'s 1 s lease
/// the hold stops acting 800 ms after the last renewal (ttl less safety),
/// so a test thread that does not run its renewal task for about 700 ms
/// (a busy runner, or synchronous SQLite work on this current-thread
/// runtime) makes the next upload or listing `Late`, which is the product
/// refusing correctly, not what such a test checks. Here that takes about
/// 3.7 s; the price is the start check's wait of ttl plus grace (4.2 s).
fn stall_tolerant_node(id: &str, store: &Arc<dyn ObjectStore>) -> Arc<Cluster> {
    let mut config = ClusterConfig::over_one_client(
        id,
        format!("http://{id}-{}", random_hex(4).unwrap()),
        Arc::clone(store),
    );
    config.heartbeat = Duration::from_millis(100);
    config.lease = LeaseConfig::new(4_000, 200, 200, 100).unwrap();
    config.after_removal_wait = Some(Duration::from_millis(2_500));
    Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap()
}

/// Blocks this test's thread for 900 ms, as a loaded CI runner or a slow
/// synchronous SQLite call does on a current-thread runtime: no task of
/// the runtime runs meanwhile, the node lease's renewal included. That is
/// past the 800 ms a [`fast_node`] hold acts after its last renewal, and
/// well within a [`stall_tolerant_node`]'s. The replication tests that
/// call it do so where CI saw them answer `Late` or find the node lease
/// not valid, so they keep passing only on a node that tolerates the stall.
fn busy_runner_stall() {
    std::thread::sleep(Duration::from_millis(900));
}

/// Runs a test that says how soon something happens. One that fails after its runtime
/// stood still ([`busy_runner_stall`]) proves nothing, and is run again; the third time it
/// says so and judges nothing.
async fn undisturbed<T: Future<Output = ()>>(test: impl Fn() -> T) {
    use futures_util::FutureExt as _;
    use std::sync::atomic::{AtomicU64, Ordering};
    for _ in 0..3 {
        let longest = Arc::new(AtomicU64::new(0));
        let seen = Arc::clone(&longest);
        let watch = tokio::spawn(async move {
            loop {
                let before = std::time::Instant::now();
                tokio::time::sleep(Duration::from_millis(10)).await;
                let late = u64::try_from(before.elapsed().as_millis()).unwrap_or(u64::MAX);
                seen.fetch_max(late, Ordering::Relaxed);
            }
        });
        let ran = std::panic::AssertUnwindSafe(test()).catch_unwind().await;
        // It says how long the stop was only once it ran again.
        tokio::time::sleep(Duration::from_millis(20)).await;
        watch.abort();
        let Err(why) = ran else { return };
        let stood = longest.load(Ordering::Relaxed);
        if stood < 200 {
            std::panic::resume_unwind(why);
        }
        eprintln!("this machine stood still for {stood} ms meanwhile: once more");
    }
    eprintln!("this machine stood still each time: nothing is judged");
}

#[tokio::test]
async fn a_second_process_with_a_live_node_id_takes_no_lease() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let first = stall_tolerant_node("a", &store);
    first.identity().await.unwrap();
    let address = ActorAddress::new("t", "c", "x").unwrap();
    let hold = LeaseHold::acquire(&first, &address).await.unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await; // heartbeats land
    let second = stall_tolerant_node("a", &store);
    let why = second.identity().await.unwrap_err();
    assert!(
        why.starts_with("another process wrote this node's lease while it started: ")
            && why.contains("node a"),
        "{why}"
    );
    assert_eq!(
        second.not_ready(),
        Some("another process wrote this node's lease while it started")
    );
    // Its leases would read as the first's: it takes none.
    let other = ActorAddress::new("t", "c", "y").unwrap();
    assert!(matches!(
        LeaseHold::acquire(&second, &other).await,
        Err(OwnershipError::Refused(_))
    ));
    drop(hold);
}

/// The last write of a killed process lands during the start check of the
/// next one. That start cannot tell it from a process that runs: it ends,
/// saying both, that the next one waits again, and when somebody has to
/// act. The next start waits its whole time again, and passes.
#[tokio::test]
async fn a_late_write_of_a_killed_process_is_not_called_a_twin_for_sure() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let key = StorePath::from("nodes/a");
    let written = now_ms();
    let body = |at| node_lease_body("a", "live", "cafe", at);
    store.put(&key, body(written).into()).await.unwrap();
    let next = fast_node("a", &store);
    tokio::time::sleep(Duration::from_millis(200)).await;
    store.put(&key, body(written + 1).into()).await.unwrap();
    let landed = std::time::Instant::now();
    let why = next.identity().await.unwrap_err();
    assert!(
        why.starts_with("another process wrote this node's lease while it started: "),
        "{why}"
    );
    for said in [
        "another process runs with this node id, or the one before was killed",
        "the next one checks again for about 2 s",
        "If it ends the same way",
    ] {
        assert!(why.contains(said), "{said}: {why}");
    }
    assert_eq!(
        next.not_ready(),
        Some("another process wrote this node's lease while it started")
    );
    drop(next);
    let again = fast_node("a", &store);
    again.identity().await.unwrap();
    assert!(landed.elapsed() >= Duration::from_millis(1_200));
}

#[tokio::test]
async fn a_node_restarted_soon_after_it_stopped_keeps_its_id() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let first = fast_node("a", &store);
    first.identity().await.unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await;
    drop(first); // its heartbeat task stops with it
    let started = std::time::Instant::now();
    let again = stall_tolerant_node("a", &store);
    again.identity().await.unwrap();
    // Its predecessor's heartbeat was still live: it watched it for a
    // lease's ttl plus grace (4.2 s here) before taking anything.
    assert!(
        started.elapsed() >= Duration::from_millis(4_200),
        "{:?}",
        started.elapsed()
    );
    let address = ActorAddress::new("t", "c", "x").unwrap();
    LeaseHold::acquire(&again, &address).await.unwrap();
}

/// A heartbeat in `nodes/a` for node a, written `age` ago.
async fn old_heartbeat(store: &Arc<dyn ObjectStore>, age: Duration) {
    let at = now_ms() - u64::try_from(age.as_millis()).unwrap();
    let body = format!("wasmkeep-node 2\na\nhttp://old\n0.0.0\n{at}\nt/\n");
    store
        .put(&StorePath::from("nodes/a"), body.into_bytes().into())
        .await
        .unwrap();
}

#[tokio::test]
async fn a_fresh_fenced_node_lease_is_watched_like_a_live_heartbeat() {
    // ADR 0020: a fenced or released object proves its process lapsed only
    // once its kept written_at plus ttl and grace has passed. Fresh, the
    // start check must wait as for a live heartbeat, not go on at once.
    for state in ["fenced", "released"] {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let at = now_ms();
        let body = format!(
            "wasmkeep-node 3\n{state} beef\n{at}\na\nhttp://old\n0.0.0\nt/\n\n\nserving\n\ntake\n"
        );
        store
            .put(&StorePath::from("nodes/a"), body.into_bytes().into())
            .await
            .unwrap();
        let started = std::time::Instant::now();
        fast_node("a", &store).identity().await.unwrap();
        assert!(
            started.elapsed() >= Duration::from_millis(1_200),
            "{state}: {:?}",
            started.elapsed()
        );
    }
}

#[tokio::test]
async fn a_retired_heartbeat_under_our_id_is_watched_without_trusting_its_date() {
    for age in [Duration::from_millis(100), Duration::from_secs(10)] {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        old_heartbeat(&store, age).await;
        let started = std::time::Instant::now();
        fast_node("a", &store).identity().await.unwrap();
        assert!(started.elapsed() >= Duration::from_millis(1_200));
    }
}

#[tokio::test]
async fn a_heartbeat_this_version_cannot_read_is_watched_too() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let key = StorePath::from("nodes/a");
    let put = async |body: &[u8]| store.put(&key, body.to_vec().into()).await.unwrap();
    put(b"wasmkeep-node 9\nfrom a later version\n").await;
    let started = std::time::Instant::now();
    let node = fast_node("a", &store);
    tokio::time::sleep(Duration::from_millis(300)).await;
    // Not taken for "no heartbeat": still checking.
    assert_eq!(
        node.not_ready(),
        Some("checking that no other process runs with this node id")
    );
    put(b"wasmkeep-node 9\nrewritten\n").await;
    let why = node.identity().await.unwrap_err();
    assert!(why.contains("cannot read"), "{why}");
    assert!(started.elapsed() < Duration::from_millis(1_200));
}

/// ADR 0020: no object is no proof either. A process whose object was
/// deleted while it ran must be given time to show itself, so even a new
/// id waits ttl plus grace before its first write.
#[tokio::test]
async fn a_new_node_id_waits_ttl_plus_grace_too() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let started = std::time::Instant::now();
    let a = fast_node("a", &store);
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(
        store.head(&StorePath::from("nodes/a")).await.is_err(),
        "written before the wait ended"
    );
    a.identity().await.unwrap();
    assert!(
        started.elapsed() >= Duration::from_millis(1_200),
        "{:?}",
        started.elapsed()
    );
    // The object then appears, a format-3 live node lease of this process.
    let body = store
        .get(&StorePath::from("nodes/a"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let text = String::from_utf8_lossy(&body);
    assert!(text.starts_with("wasmkeep-node 3\nlive "), "{text}");
}

/// Whoever sees the lease of a replaced node end finds why: what is given up then is
/// counted as `lost_lease`, not as a lapse.
#[tokio::test]
async fn a_replaced_lease_says_so_before_it_ends() {
    for _ in 0..20 {
        let a = node("a");
        a.validity.set_until(Some(now_ms() + 60_000));
        let seen = Arc::clone(&a);
        let started = Arc::new(std::sync::Barrier::new(2));
        let looking = Arc::clone(&started);
        let look = std::thread::spawn(move || {
            looking.wait();
            while seen.node_lease_valid() {
                std::hint::spin_loop();
            }
            seen.identity_taken()
        });
        started.wait();
        a.node_lease_lost(wasmkeep_cluster::node_lease::LostCause::Fenced);
        assert!(look.join().unwrap(), "the lease ended without a reason");
    }
}

fn node(id: &str) -> Arc<Cluster> {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    Cluster::new(
        &ClusterConfig::over_one_client(id, format!("http://{id}"), store),
        &StateRoot::new("", "t", "default"),
    )
    .unwrap()
}

#[tokio::test]
async fn the_sweep_cursor_resumes_under_a_prefix_that_needs_escaping() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = ClusterConfig::over_one_client("a", "http://a", store);
    config.prefix = "team~1".into(); // `~` is escaped in stored keys
    let cluster = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    for (i, name) in ["a", "b", "c", "d", "e"].iter().enumerate() {
        let address = ActorAddress::new("t", "c", *name).unwrap();
        cluster
            .put_new_alarm_entry(&address, 1_000 + i as u64, 1)
            .await
            .unwrap();
    }
    let mut cursor = None;
    let mut names = Vec::new();
    for _ in 0..3 {
        let (due, next) = cluster
            .alarms_due_before(u64::MAX, cursor.as_ref(), 2)
            .await
            .unwrap();
        names.extend(due.into_iter().map(|(a, _, _)| a.name().to_owned()));
        cursor = next;
    }
    assert_eq!(
        names,
        ["a", "b", "c", "d", "e"],
        "each page continues the last"
    );
    assert!(cursor.is_none(), "the listing ended");
}

#[tokio::test]
async fn an_actors_entries_at_one_time_are_listed_and_deleted_exactly() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    config.prefix = "team~1".into();
    let cluster = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    let x = ActorAddress::new("t", "c", "x").unwrap();
    // "xy" is 7879 in hex: its keys start with x's (78), but not at a
    // segment boundary.
    let xy = ActorAddress::new("t", "c", "xy").unwrap();
    let first = cluster.put_new_alarm_entry(&x, 50, 3).await.unwrap();
    let second = cluster.put_new_alarm_entry(&x, 50, 3).await.unwrap();
    assert_ne!(first, second, "every write gets a fresh key");
    let later = cluster.put_new_alarm_entry(&x, 51, 3).await.unwrap();
    cluster.put_new_alarm_entry(&xy, 50, 3).await.unwrap();
    store
        .put(
            &cluster.alarm_key(&x, &Entry::legacy(50)),
            object_store::PutPayload::new(),
        )
        .await
        .unwrap();

    let mut listed = cluster.alarm_entries_at(&x, 50, 10).await.unwrap();
    listed.sort();
    let mut expected = vec![first.clone(), second.clone()];
    expected.sort();
    assert_eq!(listed, expected, "tagged entries of x at 50 only");

    let one = cluster.alarm_entries_at(&x, 50, 1).await.unwrap();
    assert_eq!(one.len(), 1, "no more than asked for");

    // The sweep sees all five, legacy included.
    let (due, _) = cluster
        .alarms_due_before(u64::MAX, None, 100)
        .await
        .unwrap();
    assert_eq!(due.len(), 5, "{due:?}");

    // Not without a lease: a restore may be writing the app's state.
    let epoch = cluster.lease_epoch();
    let refused = cluster.delete_alarm_entry(&x, &first, epoch).await;
    assert!(refused.is_err());
    // Nor under a lease that began since the entry was chosen.
    cluster
        .validity
        .publish(Some(until_wall(now_ms() + 60_000)));
    let chosen = cluster.lease_epoch();
    cluster.validity.set_until(Some(now_ms() - 1));
    assert!(
        cluster
            .validity
            .publish(Some(until_wall(now_ms() + 60_000))),
        "a lapse"
    );
    let refused = cluster.delete_alarm_entry(&x, &first, chosen).await;
    assert!(refused.is_err());
    let epoch = cluster.lease_epoch();
    cluster.delete_alarm_entry(&x, &first, epoch).await.unwrap();
    cluster
        .delete_alarm_entry(&x, &Entry::legacy(50), epoch)
        .await
        .unwrap();
    assert_eq!(
        cluster.alarm_entries_at(&x, 50, 10).await.unwrap(),
        [second]
    );
    assert_eq!(cluster.alarm_entries_at(&x, 51, 10).await.unwrap(), [later]);
    let (due, _) = cluster
        .alarms_due_before(u64::MAX, None, 100)
        .await
        .unwrap();
    assert_eq!(due.len(), 3, "{due:?}");
}

#[test]
fn an_alarm_hand_off_body_reads_back_and_junk_does_not() {
    let body = alarm_handoff_body("acme", 1_234);
    assert_eq!(
        parse_alarm_handoff(body.as_bytes()),
        Some(("acme".into(), 1_234))
    );
    for junk in [
        "",
        "wasmkeep-alarm 1\nacme\n",
        "wasmkeep-alarm 2\nacme\n1\n",
        "wasmkeep-alarm 1\nacme\nsoon\n",
        "wasmkeep-alarm 1\nacme\n1\nextra\n",
    ] {
        assert_eq!(parse_alarm_handoff(junk.as_bytes()), None, "{junk:?}");
    }
}

#[test]
fn a_take_body_reads_back_and_the_signature_covers_its_marker() {
    assert_eq!(
        parse_take(take_body("acme").as_bytes()),
        Some("acme".into())
    );
    for junk in [
        "",
        "wasmkeep-take 1\n",
        "wasmkeep-take 2\nacme\n",
        "wasmkeep-take 1\nacme\nx\n",
    ] {
        assert_eq!(parse_take(junk.as_bytes()), None, "{junk:?}");
    }
    let sign = |headers: &hyper::HeaderMap| {
        signature(
            "s",
            1,
            "n",
            "b",
            &hyper::Method::POST,
            "/actor/c/x/",
            "h",
            headers,
        )
    };
    let mut marked = hyper::HeaderMap::new();
    marked.insert(TAKE, hyper::header::HeaderValue::from_static("1"));
    assert_ne!(sign(&hyper::HeaderMap::new()), sign(&marked));
}

#[test]
fn the_signature_covers_the_alarm_hand_off_marker() {
    let sign = |headers: &hyper::HeaderMap| {
        signature(
            "s",
            1,
            "n",
            "b",
            &hyper::Method::POST,
            "/actor/c/x/",
            "h",
            headers,
        )
    };
    let plain = hyper::HeaderMap::new();
    let mut marked = hyper::HeaderMap::new();
    marked.insert(ALARM_HANDOFF, hyper::header::HeaderValue::from_static("1"));
    // Adding or stripping the marker breaks the signature.
    assert_ne!(sign(&plain), sign(&marked));
}

#[test]
fn rendezvous_is_stable_and_spreads_actors() {
    use wasmkeep_cluster::placement::best;
    let nodes = ["node-a", "node-b", "node-c", "node-d"];
    let mut per_node = std::collections::HashMap::new();
    for i in 0..4_000 {
        let key = format!("t/room/{i}");
        let pick = best(&key, nodes.into_iter()).unwrap();
        // The same answer whatever the order of the candidates.
        let mut reversed = nodes;
        reversed.reverse();
        assert_eq!(best(&key, reversed.into_iter()), Some(pick));
        *per_node.entry(pick).or_insert(0) += 1;
        // Taking another node away moves none of this one's actors.
        let other = nodes.iter().find(|n| **n != pick).unwrap();
        let fewer = nodes.iter().copied().filter(|n| n != other);
        assert_eq!(best(&key, fewer), Some(pick));
    }
    for n in nodes {
        let got = per_node[n];
        assert!((800..1_200).contains(&got), "{n}: {got} of 4000");
    }
    assert_eq!(best("k", std::iter::empty()), None);
}

#[tokio::test]
async fn only_serving_peers_of_the_same_app_that_are_not_draining_are_chosen() {
    let me = node("me"); // serves `t/default`
    let peer = |app: &str, drain: Option<DrainState>| Peer {
        plain: Some("http://x".into()),
        tls: None,
        app: app.into(),
        drain,
        instance: None,
        can_place: false,
        can_load_moves: false,
        can_run_jobs: false,
        believed_until_ms: u64::MAX,
        pool_claims: std::collections::BTreeMap::new(),
        traces: false,
        seen: None,
        version: String::new(),
        can_witness: false,
        sealed_state: None,
        renewed: false,
        witness_store: None,
        serving_since: None,
    };
    let serving = Some(DrainState::Serving);
    *me.peers.write().unwrap() = HashMap::from([
        ("me".to_owned(), peer("t/default", serving)),
        ("other-tenant".to_owned(), peer("u/default", serving)),
        ("too-old".to_owned(), peer("t/default", None)),
        (
            "draining".to_owned(),
            peer("t/default", Some(DrainState::Draining)),
        ),
        ("marked".to_owned(), peer("t/default", serving)),
        (
            "unreachable".to_owned(),
            Peer {
                plain: None,
                tls: Some("https://y:7443".into()),
                ..peer("t/default", serving)
            },
        ),
        ("good".to_owned(), peer("t/default", serving)),
    ]);
    // `marked` is asked to drain, though its heartbeat still says serving.
    me.control
        .write()
        .unwrap()
        .draining
        .insert("marked".to_owned());
    for i in 0..50 {
        let a = ActorAddress::new("t", "room", i.to_string()).unwrap();
        assert_eq!(me.chosen_peer(&a).as_deref(), Some("good"));
    }
    // A peer that failed to take an event is skipped for a while.
    let a = ActorAddress::new("t", "room", "x").unwrap();
    me.suspect("good");
    assert_eq!(me.chosen_peer(&a), None, "the only peer is suspect");
    me.suspects
        .lock()
        .unwrap()
        .insert("good".to_owned(), (0, None));
    assert_eq!(
        me.chosen_peer(&a).as_deref(),
        Some("good"),
        "suspicion expired"
    );
    me.peers.write().unwrap().remove("good");
    assert_eq!(me.chosen_peer(&a), None, "no eligible peer");
    assert!(!me.draining());
    me.control.write().unwrap().draining.insert("me".to_owned());
    assert!(me.draining());
}

/// The rewrite path itself (`rewrite_hold`), its outgoing witness calls
/// observed: a tenure that has landed nothing of its own generation asks a
/// store to open at its restored head (of an earlier generation). When that
/// node stops announcing `witness` while the rewrite waits for the backlog (it
/// was started again with `--no-witness`), no call reaches that store, the
/// attempt is forgotten, and nothing is named. A node that does not announce
/// the word is not chosen.
#[tokio::test]
async fn a_rewrite_sends_nothing_to_a_node_that_gave_the_witness_up() {
    use crate::replica::{Outcome, Rewrite, Why};
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    use wasmkeep_cluster::witness::{StoreId, codec::Message};
    let peer = |store: u8, witness: bool| Peer {
        sealed_state: None,
        renewed: false,
        plain: Some("http://x".into()),
        tls: Some("https://x:7443".into()),
        app: "t/default".into(),
        drain: Some(DrainState::Serving),
        instance: None,
        can_place: false,
        can_load_moves: false,
        can_run_jobs: false,
        believed_until_ms: u64::MAX,
        pool_claims: std::collections::BTreeMap::new(),
        traces: false,
        seen: None,
        version: "0.13.0".into(),
        can_witness: witness,
        witness_store: Some(StoreId([store; 16])),
        serving_since: None,
    };
    let address = ActorAddress::new("t", "room", "a").unwrap();
    // The calls sent to each node at a position of an earlier generation.
    let earlier = |sent: &[(String, Message)], to: &str| {
        sent.iter()
            .filter(|(node, m)| {
                node == to
                    && matches!(m, Message::Landed { generation, head, .. } if head.generation != *generation)
            })
            .count()
    };
    // `withdraw`: the node whose word goes while the rewrite waits for the
    // backlog. The peers here do not answer, so nothing is ever named.
    let run = async |peers: Vec<(&str, Peer)>, withdraw: Option<&'static str>| {
        let me = node("me");
        me.membership.set_witness_enabled(true);
        me.owners.set_witness_format(true);
        me.owners.set_recorded_head(true);
        *me.witness_gate.lock().unwrap() = Some((tokio::time::Instant::now(), true));
        *me.peers.write().unwrap() = peers
            .into_iter()
            .map(|(n, p)| (n.to_owned(), p))
            .collect::<HashMap<_, _>>();
        // Restored at the empty history: its head is of generation 0.
        let lease = LeaseView::always_valid(5);
        lease.set_recorded();
        let waits = Arc::clone(&me);
        let withdrawn = Arc::new(AtomicBool::new(false));
        let seen = Arc::clone(&withdrawn);
        let request = Rewrite {
            address: address.clone(),
            lease: lease.clone(),
            why: Why::Unnamed,
            settled: Arc::new(move |first| {
                if let Some(node) = withdraw {
                    waits
                        .peers
                        .write()
                        .unwrap()
                        .get_mut(node)
                        .unwrap()
                        .can_witness = false;
                    seen.store(true, SeqCst);
                }
                Box::pin(async move { first() })
            }),
        };
        let outcome = me.rewrite_hold(request).await;
        let sent = me.witness_sent.lock().unwrap().clone();
        assert_eq!(lease.peers().and_then(|p| p.rewrite), None, "forgotten");
        assert_eq!(outcome, Outcome::Not);
        (sent, withdrawn.load(SeqCst))
    };
    // Announced throughout: asked.
    let (sent, _) = run(vec![("w", peer(3, true))], None).await;
    assert_eq!((earlier(&sent, "w"), sent.len()), (1, 1), "{sent:?}");
    // Withdrawn during the wait: chosen, then not asked.
    let (sent, withdrawn) = run(vec![("w", peer(3, true))], Some("w")).await;
    assert!(withdrawn);
    assert!(sent.is_empty(), "{sent:?}");
    // Never announced: not chosen, nothing asked.
    let (sent, _) = run(vec![("w", peer(3, false))], None).await;
    assert!(sent.is_empty(), "{sent:?}");
    let (old, new) = (("old", peer(1, true)), ("new", peer(2, false)));
    let (sent, _) = run(vec![old, new], None).await;
    assert_eq!(earlier(&sent, "new"), 0, "{sent:?}");
    assert_eq!(earlier(&sent, "old"), 1, "{sent:?}");
}

#[tokio::test]
async fn only_nodes_that_deliver_this_apps_alarms_share_the_sweep() {
    let me = node("me"); // serves `t/`
    let peer = |app: &str, drain: Option<DrainState>| Peer {
        plain: Some("http://x".into()),
        tls: None,
        app: app.into(),
        drain,
        instance: None,
        can_place: false,
        can_load_moves: false,
        can_run_jobs: false,
        believed_until_ms: u64::MAX,
        pool_claims: std::collections::BTreeMap::new(),
        traces: false,
        seen: None,
        version: String::new(),
        can_witness: false,
        sealed_state: None,
        renewed: false,
        witness_store: None,
        serving_since: None,
    };
    let serving = Some(DrainState::Serving);
    *me.peers.write().unwrap() = HashMap::from([
        ("me".to_owned(), peer("t/default", serving)),
        ("same".to_owned(), peer("t/default", serving)),
        ("other-app".to_owned(), peer("t/admin", serving)),
        ("other-tenant".to_owned(), peer("u/default", serving)),
        // A node of an older version, which names no app (ADR 0022):
        // refused on every hop, so it is given no share.
        ("older".to_owned(), peer("", None)),
        (
            "draining".to_owned(),
            peer("t/default", Some(DrainState::Draining)),
        ),
        ("marked".to_owned(), peer("t/default", serving)),
    ]);
    me.control
        .write()
        .unwrap()
        .draining
        .insert("marked".to_owned());
    let shards = me.alarm_shards();
    assert_eq!(shards.nodes, ["me", "same"]);
    assert_eq!(shards.me, Some(0));

    // Draining itself: its share goes to the others.
    me.control.write().unwrap().draining.insert("me".to_owned());
    let shards = me.alarm_shards();
    assert_eq!(shards.nodes, ["same"]);
    assert_eq!(shards.me, None);
    let a = ActorAddress::new("t", "c", "x").unwrap();
    assert!(!shards.is_mine(&a));

    // No other node left: this one keeps everything.
    me.peers.write().unwrap().retain(|id, _| id == "me");
    let shards = me.alarm_shards();
    assert_eq!(shards.nodes, ["me"]);
    assert!(shards.is_mine(&a));
}

#[tokio::test]
async fn live_nodes_split_the_alarm_sweep_between_them() {
    let (a, b) = (node("a"), node("b"));
    for c in [&a, &b] {
        let peer = |a: &str| Peer {
            plain: Some(a.to_owned()),
            tls: None,
            app: "t/default".to_owned(),
            drain: None,
            instance: None,
            can_place: false,
            can_load_moves: false,
            can_run_jobs: false,
            believed_until_ms: u64::MAX,
            pool_claims: std::collections::BTreeMap::new(),
            traces: false,
            seen: None,
            version: String::new(),
            can_witness: false,
            sealed_state: None,
            renewed: false,
            witness_store: None,
            serving_since: None,
        };
        *c.peers.write().unwrap() = HashMap::from([
            ("a".to_owned(), peer("http://a")),
            ("b".to_owned(), peer("http://b")),
        ]);
    }
    let mut mine_a = 0;
    for i in 0..1_000 {
        let address = ActorAddress::new("t", "c", format!("actor-{i}")).unwrap();
        let (ma, mb) = (
            a.alarm_shard_is_mine(&address),
            b.alarm_shard_is_mine(&address),
        );
        assert!(ma != mb, "exactly one node takes {address}");
        assert_eq!(ma, a.alarm_shard_is_mine(&address), "stable");
        mine_a += usize::from(ma);
    }
    assert!((350..650).contains(&mine_a), "uneven split: {mine_a}/1000");

    // Alone (no fresh heartbeats seen), a node takes everything.
    let alone = node("c");
    let address = ActorAddress::new("t", "c", "x").unwrap();
    assert!(alone.alarm_shard_is_mine(&address));
}

#[tokio::test]
async fn a_tls_node_publishes_its_pin_and_is_ready_once_it_listed() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    config.heartbeat = Duration::from_millis(600);
    // Short, so the start check (ttl plus grace) fits the deadline below.
    config.lease = LeaseConfig::new(1_800, 200, 200, 100).unwrap();
    config.cluster_tls = Some(ClusterTlsConfig::new("https://a.test:7443"));
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    // Its lease waits for its witness store.
    let dir = tempfile::tempdir().unwrap();
    let witness = super::witness::Witness::open_at(dir.path(), "t/default", None).unwrap();
    let witness = Arc::new(witness);
    a.witness_started(&witness);
    let tls = Arc::clone(a.tls().unwrap());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while a.published_ms.load(std::sync::atomic::Ordering::Relaxed) == 0 {
        assert!(tokio::time::Instant::now() < deadline, "never published");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let listed = a.membership.live_nodes().await.unwrap();
    assert_eq!(
        listed[0].cluster_address.as_deref(),
        Some("https://a.test:7443")
    );
    assert_eq!(listed[0].tls_pins, vec![tls.pin()]);
    // Alone, so ready with its first listing (beside a live peer:
    // `only_every_live_peers_answer_since_the_publication_counts`).
    while let Some(why) = a.not_ready() {
        assert!(tokio::time::Instant::now() < deadline, "{why}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // A node with an identity reaches TLS peers over TLS and the others
    // in plaintext; one without reaches everyone in plaintext.
    let plain = node("p");
    for c in [&a, &plain] {
        *c.peers.write().unwrap() = HashMap::from([
            (
                "b".to_owned(),
                Peer {
                    plain: Some("http://b".into()),
                    tls: Some("https://b:7443".into()),
                    app: String::new(),
                    drain: None,
                    instance: None,
                    can_place: false,
                    can_load_moves: false,
                    can_run_jobs: false,
                    believed_until_ms: u64::MAX,
                    pool_claims: std::collections::BTreeMap::new(),
                    traces: false,
                    seen: None,
                    version: String::new(),
                    can_witness: false,
                    sealed_state: None,
                    renewed: false,
                    witness_store: None,
                    serving_since: None,
                },
            ),
            (
                "c".to_owned(),
                Peer {
                    plain: Some("http://c".into()),
                    tls: None,
                    app: String::new(),
                    drain: None,
                    instance: None,
                    can_place: false,
                    can_load_moves: false,
                    can_run_jobs: false,
                    believed_until_ms: u64::MAX,
                    pool_claims: std::collections::BTreeMap::new(),
                    traces: false,
                    seen: None,
                    version: String::new(),
                    can_witness: false,
                    sealed_state: None,
                    renewed: false,
                    witness_store: None,
                    serving_since: None,
                },
            ),
            (
                "d".to_owned(),
                Peer {
                    plain: None,
                    tls: Some("https://d:7443".into()),
                    app: String::new(),
                    drain: None,
                    instance: None,
                    can_place: false,
                    can_load_moves: false,
                    can_run_jobs: false,
                    believed_until_ms: u64::MAX,
                    pool_claims: std::collections::BTreeMap::new(),
                    traces: false,
                    seen: None,
                    version: String::new(),
                    can_witness: false,
                    sealed_state: None,
                    renewed: false,
                    witness_store: None,
                    serving_since: None,
                },
            ),
        ]);
    }
    assert_eq!(a.address_of("b").as_deref(), Some("https://b:7443"));
    assert_eq!(a.address_of("c").as_deref(), Some("http://c"));
    assert_eq!(a.address_of("d").as_deref(), Some("https://d:7443"));
    assert_eq!(plain.address_of("b").as_deref(), Some("http://b"));
    assert_eq!(plain.address_of("d"), None);
}

#[tokio::test]
async fn connection_pools_are_dropped_when_an_address_changes_hands() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    // No listing but the ones this test makes.
    config.heartbeat = Duration::from_secs(3_600);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
    config.cluster_tls = Some(ClusterTlsConfig::new("https://a.test:7443"));
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    let publish = |pin: u8| {
        let store = Arc::clone(&store);
        async move {
            let body = format!(
                "wasmkeep-node 3\nlive test\n{0}\nb\nhttp://b\n0\nt/\nhttps://b.test:7443\n{1}\n",
                now_ms(),
                format!("{pin:02x}").repeat(32)
            );
            store
                .put(&StorePath::from("nodes/b"), body.into_bytes().into())
                .await
                .unwrap();
        }
    };
    publish(1).await;
    a.refresh_view(true).await;
    let first = a.clients();
    publish(1).await;
    a.refresh_view(true).await;
    assert!(Arc::ptr_eq(&first, &a.clients()), "same pins: pools kept");
    publish(2).await;
    a.refresh_view(true).await;
    assert!(!Arc::ptr_eq(&first, &a.clients()), "new pin: pools dropped");
    // And a trusted address whose heartbeat expired is not sent to,
    // even on a pooled connection.
    assert_eq!(a.check_tls_target("https://b.test:7443"), Ok(()));
    assert!(a.check_tls_target("https://c.test:7443").is_err());
    assert_eq!(a.check_tls_target("http://c.test:80"), Ok(()));
}

#[tokio::test]
async fn after_a_heartbeat_outage_the_identity_counts_as_published_anew() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = ClusterConfig::over_one_client("a", "http://a", store);
    config.heartbeat = Duration::from_secs(3_600);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
    config.cluster_tls = Some(ClusterTlsConfig::new("https://a.test:7443"));
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    let published = || a.published_ms.load(std::sync::atomic::Ordering::Relaxed);
    a.heartbeat_reached_bucket(1_000_000);
    assert_eq!(published(), 1_000_000);
    // Heartbeats on time keep the first publication...
    let window = a.heartbeat_window_ms();
    a.heartbeat_reached_bucket(1_000_000 + window);
    assert_eq!(published(), 1_000_000);
    // ...one after a lapse longer than the window starts it again.
    let late = 1_000_000 + 3 * window;
    a.heartbeat_reached_bucket(late);
    assert_eq!(published(), late);
}

/// ADR 0011, amendment of 2026-12-24: which answers make a node ready early.
#[tokio::test]
async fn only_every_live_peers_answer_since_the_publication_counts() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    config.heartbeat = Duration::from_secs(3_600);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
    config.cluster_tls = Some(ClusterTlsConfig::new("https://a.test:7443"));
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    let publish = |id: &'static str, app: &'static str, process: &'static str| {
        let store = Arc::clone(&store);
        async move {
            let body = format!(
                "wasmkeep-node 3\nlive {process}\n{}\n{id}\nhttp://{id}\n0\n{app}\nhttps://{id}.test:7443\n{}\n",
                now_ms(),
                "01".repeat(32)
            );
            let key = StorePath::from(format!("nodes/{id}"));
            store.put(&key, body.into_bytes().into()).await.unwrap();
        }
    };
    let took = |id: &str, process: &str, publication: u64| {
        a.trusted_by(id, Some(process.to_owned()), publication);
    };
    publish("b", "t/default", "one").await;
    // Another app's node calls nobody here.
    publish("z", "u/default", "one").await;
    // Listed before this node's own heartbeat landed: a peer that started in
    // between may be missing.
    a.refresh_view(true).await;
    a.heartbeat_reached_bucket(1_000);
    took("b", "one", 1_000);
    assert!(!a.peers_know(), "by a listing from before");
    a.refresh_view(false).await;
    assert!(!a.peers_know(), "reads of the nodes known are no listing");
    a.refresh_view(true).await;
    assert!(a.peers_know());

    // Published anew after an outage: earlier answers and listings are void.
    let late = 1_000 + 3 * a.heartbeat_window_ms();
    a.heartbeat_reached_bucket(late);
    assert!(!a.peers_know());
    a.refresh_view(true).await;
    assert!(!a.peers_know(), "by an answer from before");
    // Nor another process under the peer's id.
    took("b", "one", late);
    publish("b", "t/default", "two").await;
    a.refresh_view(true).await;
    assert!(!a.peers_know(), "by the answer of an earlier process");
    took("b", "two", late);
    publish("c", "t/default", "one").await;
    a.refresh_view(true).await;
    assert!(!a.peers_know(), "without c's answer");
    took("c", "one", late);
    assert!(a.peers_know());
    // Once ready, one that joins later changes nothing.
    publish("d", "t/default", "one").await;
    a.refresh_view(true).await;
    assert!(a.peers_know());
}

/// A node `a` over TLS, its identity published and its secret loaded, whose view
/// holds a live `b` at `address` (with a cluster listener there if `tls`). Its
/// periods are an hour, so nothing ends by itself.
async fn beside_b(address: &str, tls: bool) -> (Arc<dyn ObjectStore>, Arc<Cluster>) {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let secret = "ab".repeat(32).into_bytes();
    let put = |key: &str, body: Vec<u8>| {
        let (store, key) = (Arc::clone(&store), StorePath::from(key));
        async move { store.put(&key, body.into()).await.unwrap() }
    };
    put(SECRET_KEY, secret).await;
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    config.heartbeat = Duration::from_secs(3_600);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
    config.cluster_tls = Some(ClusterTlsConfig::new("https://a.test:7443"));
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    a.load_secret().await;
    a.heartbeat_reached_bucket(now_ms());
    let listener = if tls {
        format!("https://{address}\n{}\n", "01".repeat(32))
    } else {
        "\n\n".to_owned()
    };
    let body = format!(
        "wasmkeep-node 3\nlive one\n{}\nb\nhttp://{address}\n0\nt/default\n{listener}",
        now_ms(),
    );
    put("nodes/b", body.into_bytes()).await;
    assert!(a.refresh_view(true).await);
    assert!(a.address_of("b").is_some());
    (store, a)
}

/// A peer that takes connections and says nothing holds a forward up for a second,
/// once, not for as long as one that refuses: the forward has its own limits for it.
/// What is remembered of it goes with its lease.
#[tokio::test]
async fn a_silent_peer_holds_a_forward_up_for_a_second_once() {
    // Never accepted from: the kernel takes the connection.
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = silent.local_addr().unwrap().to_string();
    let (store, a) = beside_b(&address, true).await;
    let base = a.address_of("b").unwrap();
    let began = std::time::Instant::now();
    let forwards = (0..5).map(|_| a.before_a_forward("b", &base));
    futures_util::future::join_all(forwards).await;
    let took = began.elapsed();
    assert!(took >= HELLO_ANSWER, "{took:?}");
    assert!(took < HELLO_ANSWER * 3, "held up for {took:?}");
    let began = std::time::Instant::now();
    a.before_a_forward("b", &base).await;
    assert!(began.elapsed() < HELLO_ANSWER / 2, "asked twice");
    assert!(a.asked_or_ask("b", &base), "a placement may take it again");

    assert_eq!(a.known.remembered(), 1);
    store.delete(&StorePath::from("nodes/b")).await.unwrap();
    assert!(a.refresh_view(true).await);
    assert_eq!(a.known.remembered(), 0);
}

/// A placement never waits: a peer that was not asked is asked, and passed over until
/// it answered or did not. One that refuses a later connection is asked again.
#[tokio::test]
async fn a_placement_passes_over_a_peer_that_is_still_asked() {
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = silent.local_addr().unwrap().to_string();
    let (_store, a) = beside_b(&address, true).await;
    let base = a.address_of("b").unwrap();
    assert!(!a.asked_or_ask("b", &base));
    let began = std::time::Instant::now();
    while !a.asked_or_ask("b", &base) {
        assert!(began.elapsed() < Duration::from_secs(10), "never asked");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (_store, a) = beside_b(&address, true).await;
    a.trusted_by("b", Some("one".to_owned()), a.publication());
    assert!(a.asked_or_ask("b", &base));
    a.distrusted_by("b");
    assert!(!a.asked_or_ask("b", &base));
}

/// Over TLS, a peer without a cluster listener gets one hello in the first round, at
/// once, so that it reads this node; its answer does not make the node ready.
#[tokio::test]
async fn a_peer_without_a_cluster_listener_gets_one_hello() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let plain = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = plain.local_addr().unwrap().to_string();
    let hellos = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&hellos);
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = plain.accept().await.unwrap();
            let mut head = [0; 4096];
            let n = socket.read(&mut head).await.unwrap();
            assert!(head[..n].starts_with(b"POST /_wasmkeep/hello "));
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let ok = b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
            socket.write_all(ok).await.unwrap();
        }
    });
    let (_store, a) = beside_b(&address, false).await;
    let round = Cluster::hello_until_known(Arc::downgrade(&a), Arc::default());
    let ended = tokio::time::timeout(Duration::from_millis(1_500), round).await;
    assert!(ended.is_err(), "the round goes on until the wait is over");
    assert_eq!(hellos.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(!a.peers_know());
}

#[tokio::test]
async fn refuse_mode_never_reaches_a_peer_in_plaintext() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    config.heartbeat = Duration::from_secs(3_600);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
    // Refusing plain HTTP needs a cluster listener.
    config.cluster_plaintext = ClusterPlaintext::Refuse;
    assert!(matches!(
        Cluster::new(&config, &StateRoot::new("", "t", "default")),
        Err(crate::Error::ClusterTls(_))
    ));
    config.cluster_tls = Some(ClusterTlsConfig::new("https://a.test:7443"));
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    *a.peers.write().unwrap() = HashMap::from([
        (
            "b".to_owned(),
            Peer {
                plain: Some("http://b".into()),
                tls: Some("https://b:7443".into()),
                app: String::new(),
                drain: None,
                instance: None,
                can_place: false,
                can_load_moves: false,
                can_run_jobs: false,
                believed_until_ms: u64::MAX,
                pool_claims: std::collections::BTreeMap::new(),
                traces: false,
                seen: None,
                version: String::new(),
                can_witness: false,
                sealed_state: None,
                renewed: false,
                witness_store: None,
                serving_since: None,
            },
        ),
        (
            "c".to_owned(),
            Peer {
                plain: Some("http://c".into()),
                tls: None,
                app: String::new(),
                drain: None,
                instance: None,
                can_place: false,
                can_load_moves: false,
                can_run_jobs: false,
                believed_until_ms: u64::MAX,
                pool_claims: std::collections::BTreeMap::new(),
                traces: false,
                seen: None,
                version: String::new(),
                can_witness: false,
                sealed_state: None,
                renewed: false,
                witness_store: None,
                serving_since: None,
            },
        ),
    ]);
    assert_eq!(a.address_of("b").as_deref(), Some("https://b:7443"));
    assert_eq!(a.address_of("c"), None, "a plain-only peer is not used");
    assert!(a.check_tls_target("http://c").is_err());
}

#[tokio::test]
async fn refuse_mode_honours_node_signatures_on_the_cluster_port_only() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let secret = "ab".repeat(32);
    store
        .put(
            &StorePath::from(SECRET_KEY),
            secret.clone().into_bytes().into(),
        )
        .await
        .unwrap();
    let mut config = ClusterConfig::over_one_client("a", "http://a", store);
    config.heartbeat = Duration::from_secs(3_600);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
    config.cluster_tls = Some(ClusterTlsConfig::new("https://a.test:7443"));
    let accept = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    config.cluster_plaintext = ClusterPlaintext::Refuse;
    let refuse = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    let path = "/actor/u/x/";
    let method = hyper::Method::POST;
    let ts = now_ms();
    let hash = body_sha256(b"");
    let mut headers = hyper::HeaderMap::new();
    let mac = signature(&secret, ts, "a1", "a", &method, path, &hash, &headers);
    headers.insert(
        INTERNAL,
        format!("v4 {ts} a1 {hash} {mac}").parse().unwrap(),
    );
    name_sender(&secret, &mut headers);
    for c in [&accept, &refuse] {
        c.load_secret().await;
        list_sender(c);
        assert!(c.is_internal(&method, path, &headers, true).is_some());
    }
    assert!(accept.is_internal(&method, path, &headers, false).is_some());
    assert!(refuse.is_internal(&method, path, &headers, false).is_none());
}

/// A call to node `a` signed with `secret` at `ts`, with nonce `n` and
/// the `marker` header if any.
fn signed_call(secret: &str, ts: u64, n: u64, marker: Option<&str>) -> hyper::HeaderMap {
    let mut headers = hyper::HeaderMap::new();
    if let Some(m) = marker {
        headers.insert(
            hyper::header::HeaderName::from_bytes(m.as_bytes()).unwrap(),
            hyper::header::HeaderValue::from_static("1"),
        );
    }
    let hash = body_sha256(b"");
    let nonce = format!("{n:x}");
    let mac = signature(
        secret,
        ts,
        &nonce,
        "a",
        &hyper::Method::POST,
        "/actor/u/x/",
        &hash,
        &headers,
    );
    headers.insert(
        INTERNAL,
        format!("v4 {ts} {nonce} {hash} {mac}").parse().unwrap(),
    );
    name_sender(secret, &mut headers);
    headers
}

/// Names node `b` the sender of the call signed in `headers`, as every
/// node names itself ([`Cluster::sign_hop`]): a signed hop without a
/// sender is refused.
fn name_sender(secret: &str, headers: &mut hyper::HeaderMap) {
    let mac = headers[INTERNAL]
        .to_str()
        .unwrap()
        .rsplit(' ')
        .next()
        .unwrap()
        .to_owned();
    headers.insert(
        SENDER,
        sender_value(secret, "internal", &mac, "b").parse().unwrap(),
    );
}

/// Lists `b`, the sender [`name_sender`] names, as a live node of `c`'s
/// app.
fn list_sender(c: &Cluster) {
    c.peers
        .write()
        .unwrap()
        .insert("b".to_owned(), sender_tests::peer("t/default"));
}

/// Node `a` in refuse mode, the cluster secret `secret` loaded.
async fn refuse_node(secret: &str) -> Arc<Cluster> {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    store
        .put(
            &StorePath::from(SECRET_KEY),
            secret.to_owned().into_bytes().into(),
        )
        .await
        .unwrap();
    let mut config = ClusterConfig::over_one_client("a", "http://a", store);
    config.heartbeat = Duration::from_secs(3_600);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
    config.cluster_tls = Some(ClusterTlsConfig::new("https://a.test:7443"));
    config.cluster_plaintext = ClusterPlaintext::Refuse;
    let c = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    c.load_secret().await;
    list_sender(&c);
    c
}

/// Signed calls on the public port (refuse mode) are spent in a record of
/// their own: however many arrive, they never fill the records the
/// cluster port's calls, takes and alarm hand-offs are checked against,
/// and once that record is full new ones are dropped, refusing nothing
/// on the cluster port. One spent there while it had room is still
/// refused on the cluster port.
#[tokio::test]
async fn public_port_signatures_never_fill_the_cluster_ports_records() {
    let secret = "ab".repeat(32);
    let c = refuse_node(&secret).await;
    let m = hyper::Method::POST;
    let path = "/actor/u/x/";
    // Past the allowed skew (1 s here) after the start.
    let ts = now_ms() + 1_500;
    let early = signed_call(&secret, ts, 0, Some(TAKE));
    assert!(c.is_internal(&m, path, &early, false).is_none());
    let copy = c.is_internal(&m, path, &early, true).unwrap();
    assert_eq!(
        c.admission_replayed(&copy, true),
        Some(SignatureRefused::Used)
    );
    assert_eq!(c.first_use(&copy, true), Err(SignatureRefused::Used));
    // More than any record but the calls' holds, two in three with a
    // marker.
    let n = u64::try_from(signing::MAX_SEEN_CONTROL.max(signing::MAX_SEEN_PUBLIC)).unwrap() * 2;
    for i in 1..=n {
        let marker = [Some(TAKE), Some(ALARM_HANDOFF), None][usize::try_from(i % 3).unwrap()];
        let h = signed_call(&secret, ts, i, marker);
        assert!(c.is_internal(&m, path, &h, false).is_none());
    }
    // The cluster port's take, alarm hand-off and call still pass.
    for (i, marker, control) in [
        (n + 1, Some(TAKE), true),
        (n + 2, Some(ALARM_HANDOFF), true),
        (n + 3, None, false),
    ] {
        let h = signed_call(&secret, ts, i, marker);
        let signed = c.is_internal(&m, path, &h, true).unwrap();
        assert_eq!(c.admission_replayed(&signed, control), None, "{marker:?}");
        assert_eq!(c.first_use(&signed, control), Ok(()), "{marker:?} refused");
    }
    assert_eq!(c.seen_control.len(), 2);
    assert_eq!(c.seen.len(), 1);
}

/// A signature made before the receiving runtime started is refused, even
/// within its window: the records of what was used died with the previous
/// process (or runtime) under this node id, so it may have been used
/// there. One made since passes.
#[tokio::test]
async fn a_signature_made_before_this_node_started_is_refused() {
    let secret = "ab".repeat(32);
    let before = now_ms() - 5_000;
    for c in [refuse_node(&secret).await, {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        store
            .put(
                &StorePath::from(SECRET_KEY),
                secret.clone().into_bytes().into(),
            )
            .await
            .unwrap();
        let mut config = ClusterConfig::over_one_client("a", "http://a", store);
        config.heartbeat = Duration::from_secs(3_600);
        config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
        let c = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
        c.load_secret().await;
        list_sender(&c);
        c
    }] {
        let m = hyper::Method::POST;
        let path = "/actor/u/x/";
        for (marker, control) in [(None, false), (Some(TAKE), true)] {
            let old = signed_call(&secret, before, 1, marker);
            let signed = c.is_internal(&m, path, &old, true).unwrap();
            assert_eq!(
                c.admission_replayed(&signed, control),
                Some(SignatureRefused::BeforeStart)
            );
            assert_eq!(
                c.first_use(&signed, control),
                Err(SignatureRefused::BeforeStart),
                "an older signature passed"
            );
            // Past the allowed skew (1 s here) after the start.
            let new = signed_call(&secret, now_ms() + 1_500, 2, marker);
            let signed = c.is_internal(&m, path, &new, true).unwrap();
            assert_eq!(c.admission_replayed(&signed, control), None);
            assert_eq!(c.first_use(&signed, control), Ok(()));
        }
    }
}

/// A replay is answered 403; a call signed before this node started, or
/// one past a full record, 503 with a retry (marked refused for a placed
/// event, so its sender runs it): never an answer a guest could take for
/// the callee's.
#[test]
fn only_a_replay_is_answered_forbidden() {
    let plain = hyper::HeaderMap::new();
    let mut placed = hyper::HeaderMap::new();
    placed.insert(PLACED, "1".parse().unwrap());
    let used = SignatureRefused::Used.answer(&plain);
    assert_eq!(used.status(), StatusCode::FORBIDDEN);
    for why in [SignatureRefused::BeforeStart, SignatureRefused::Full] {
        let r = why.answer(&plain);
        assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE, "{why:?}");
        assert!(r.headers().contains_key(hyper::header::RETRY_AFTER));
        assert!(!r.headers().contains_key(PLACED));
        let r = why.answer(&placed);
        assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(r.headers()[PLACED], PLACED_REFUSED);
        assert_eq!(why.status(), StatusCode::SERVICE_UNAVAILABLE);
    }
}

/// Call nonces are seeded by randomness never published: not the instance,
/// which every heartbeat carries, so nobody can sign a node's next call
/// ahead of it.
#[tokio::test]
async fn call_nonces_are_not_seeded_by_the_published_instance() {
    let secret = "ab".repeat(32);
    let a = refuse_node(&secret).await;
    let b = refuse_node(&secret).await;
    let instance = a.membership.instance().unwrap().to_owned();
    let nonce = a.nonce();
    assert!(
        !nonce.starts_with(&instance),
        "{nonce} starts with {instance}"
    );
    assert!(nonce.len() >= 32 && nonce.len() <= 64, "{nonce}");
    assert_ne!(nonce[..32], b.nonce()[..32]);
}

/// ADR 0011, amendment of 2026-11-14: a hello asks for a listing only as
/// a node's signed call to this node, with an empty body, once; anything
/// else is refused and asks for nothing.
#[tokio::test]
async fn only_a_nodes_signed_hello_asks_for_a_listing() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let secret = "ab".repeat(32);
    store
        .put(
            &StorePath::from(SECRET_KEY),
            secret.clone().into_bytes().into(),
        )
        .await
        .unwrap();
    let mut config = ClusterConfig::over_one_client("a", "http://a", store);
    config.heartbeat = Duration::from_secs(3_600);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    a.load_secret().await;
    let wanted = |c: &Cluster| {
        c.listing_wanted
            .swap(false, std::sync::atomic::Ordering::AcqRel)
    };
    wanted(&a);
    let post = hyper::Method::POST;
    // Each hello gets a fresh nonce, as a sending node makes it.
    let signed = |to: &str, body: &[u8], path: &str| {
        let nonce = a.nonce();
        let nonce = nonce.as_str();
        // Past the allowed skew (1 s here) after the start.
        let ts = now_ms() + 1_500;
        let hash = body_sha256(body);
        let mut headers = hyper::HeaderMap::new();
        let mac = signature(&secret, ts, nonce, to, &post, path, &hash, &headers);
        headers.insert(
            INTERNAL,
            format!("v4 {ts} {nonce} {hash} {mac}").parse().unwrap(),
        );
        name_sender(&secret, &mut headers);
        headers
    };
    // Unsigned.
    let none = hyper::HeaderMap::new();
    assert_eq!(
        a.hello_received(&post, &none, b"", true),
        StatusCode::FORBIDDEN
    );
    // Signed for another node, another path, or another body.
    for (headers, body) in [
        (signed("b", b"", HELLO_PATH), &b""[..]),
        (signed("a", b"", "/actor/u/x/"), &b""[..]),
        (signed("a", b"", HELLO_PATH), &b"x"[..]),
    ] {
        assert_eq!(
            a.hello_received(&post, &headers, body, true),
            StatusCode::FORBIDDEN
        );
    }
    // Another method than the one signed.
    let headers = signed("a", b"", HELLO_PATH);
    assert_eq!(
        a.hello_received(&hyper::Method::GET, &headers, b"", true),
        StatusCode::FORBIDDEN
    );
    assert!(!wanted(&a), "a refused hello asked for a listing");
    // A node's hello: a listing; the same again (a replay): refused.
    let headers = signed("a", b"", HELLO_PATH);
    assert_eq!(a.hello_received(&post, &headers, b"", true), StatusCode::OK);
    assert!(wanted(&a));
    assert_eq!(
        a.hello_received(&post, &headers, b"", true),
        StatusCode::FORBIDDEN
    );
    assert!(!wanted(&a));
    // In refuse mode, never on the public port.
    config.cluster_tls = Some(ClusterTlsConfig::new("https://a.test:7443"));
    config.cluster_plaintext = ClusterPlaintext::Refuse;
    let refuse = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    refuse.load_secret().await;
    wanted(&refuse);
    let headers = signed("a", b"", HELLO_PATH);
    assert_eq!(
        refuse.hello_received(&post, &headers, b"", false),
        StatusCode::FORBIDDEN
    );
    assert!(!wanted(&refuse));
}

/// A body that never sends a frame, with the length its head declares (if
/// any); counts how often it is polled.
struct NeverBody {
    declared: Option<u64>,
    polls: Arc<std::sync::atomic::AtomicUsize>,
}

impl hyper::body::Body for NeverBody {
    type Data = bytes::Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<bytes::Bytes>, std::io::Error>>> {
        self.polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        std::task::Poll::Pending
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.declared.map_or_else(
            hyper::body::SizeHint::default,
            hyper::body::SizeHint::with_exact,
        )
    }
}

/// A hello is judged by its head before its body: a declared body is
/// refused unread, signed or not; an unsigned one is refused unread; an
/// undeclared (chunked) body of a signed hello is read for a short while
/// only, and refused without spending the signature. An empty body is
/// taken at once.
#[tokio::test]
async fn a_hellos_body_is_refused_unread_or_read_briefly() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let secret = "ab".repeat(32);
    store
        .put(
            &StorePath::from(SECRET_KEY),
            secret.clone().into_bytes().into(),
        )
        .await
        .unwrap();
    let mut config = ClusterConfig::over_one_client("a", "http://a", store);
    config.heartbeat = Duration::from_secs(3_600);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    a.load_secret().await;
    let post = hyper::Method::POST;
    let signed = || {
        let nonce = a.nonce();
        let nonce = nonce.as_str();
        let ts = now_ms() + 1_500;
        let hash = body_sha256(b"");
        let mut headers = hyper::HeaderMap::new();
        let mac = signature(&secret, ts, nonce, "a", &post, HELLO_PATH, &hash, &headers);
        headers.insert(
            INTERNAL,
            format!("v4 {ts} {nonce} {hash} {mac}").parse().unwrap(),
        );
        name_sender(&secret, &mut headers);
        headers
    };
    fn request<B>(headers: hyper::HeaderMap, body: B) -> Request<B> {
        let mut req = Request::builder()
            .method(hyper::Method::POST)
            .uri(HELLO_PATH)
            .body(body)
            .unwrap();
        *req.headers_mut() = headers;
        req
    }
    let never = |declared| {
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let body = NeverBody {
            declared,
            polls: Arc::clone(&polls),
        };
        (body, polls)
    };
    let polled =
        |p: &Arc<std::sync::atomic::AtomicUsize>| p.load(std::sync::atomic::Ordering::SeqCst);
    let quick = Duration::from_millis(500);

    // Declared nonempty, signed or not: refused, never polled.
    for headers in [signed(), hyper::HeaderMap::new()] {
        let (body, polls) = never(Some(1));
        let status = tokio::time::timeout(quick, a.hello_request(request(headers, body), true))
            .await
            .expect("refused at once");
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(polled(&polls), 0);
    }
    // Undeclared and unsigned: refused, never polled.
    let (body, polls) = never(None);
    let status = tokio::time::timeout(
        quick,
        a.hello_request(request(hyper::HeaderMap::new(), body), true),
    )
    .await
    .expect("refused at once");
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(polled(&polls), 0);
    // Undeclared and signed: read for the deadline only, then refused,
    // with its signature unspent.
    let headers = signed();
    let (body, _) = never(None);
    let started = std::time::Instant::now();
    let status = tokio::time::timeout(
        Duration::from_secs(5),
        a.hello_request(request(headers.clone(), body), true),
    )
    .await
    .expect("the read has a deadline");
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(started.elapsed() < Duration::from_secs(3));
    // The same signature with an empty body: taken.
    let empty = http_body_util::Empty::<bytes::Bytes>::new();
    assert_eq!(
        a.hello_request(request(headers, empty), true).await,
        StatusCode::OK
    );
}

#[tokio::test]
async fn each_refusal_reason_has_its_own_log_slot() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = ClusterConfig::over_one_client("a", "http://a", store);
    config.heartbeat = Duration::from_secs(3_600);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    let t = 1_000_000;
    assert!(a.refusal_log_due("junk on the public port", t));
    assert!(!a.refusal_log_due("junk on the public port", t + 1));
    // Junk does not hide a real refusal...
    assert!(a.refusal_log_due("signature already used", t + 2));
    assert!(!a.refusal_log_due("signature already used", t + 3));
    // ...and each comes back after a minute.
    assert!(a.refusal_log_due("junk on the public port", t + 60_000));
}

#[test]
fn a_relayed_upgrade_carries_no_node_or_framing_headers() {
    let mut client = hyper::HeaderMap::new();
    for (name, value) in [
        ("host", "public.example"),
        (INTERNAL, "v4 1 a b c"),
        (CALLER, "default/t/x"),
        (CHAIN, "default/t/y"),
        (FORWARDED, "0"),
        ("x-wasmkeep-actor", "default/t/z"),
        // Markers only a node may set, and any other name in the reserved
        // range: a client must not choose any of them for the owner.
        (TAKE, "1"),
        (ALARM_HANDOFF, "1"),
        (HOLDER, "a"),
        ("X-WasmKeep-Something-New", "1"),
        ("content-length", "5"),
        ("transfer-encoding", "chunked"),
        ("connection", "keep-alive, upgrade, x-custom"),
        ("x-custom", "1"),
        ("upgrade", "websocket"),
        ("te", "trailers"),
        ("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="),
        ("sec-websocket-version", "13"),
        ("origin", "https://app.example"),
        ("cookie", "s=1"),
    ] {
        client.append(name, value.parse().unwrap());
    }
    let out = upgrade_headers(&client);
    for gone in [
        "host",
        INTERNAL,
        CALLER,
        CHAIN,
        FORWARDED,
        "x-wasmkeep-actor",
        TAKE,
        ALARM_HANDOFF,
        HOLDER,
        "x-wasmkeep-something-new",
        "content-length",
        "transfer-encoding",
        "te",
        "x-custom",
    ] {
        assert!(!out.contains_key(gone), "{gone} relayed");
    }
    assert!(
        !out.keys().any(|k| k.as_str().starts_with("x-wasmkeep-")),
        "a reserved header was relayed: {out:?}"
    );
    assert_eq!(out["connection"], "upgrade");
    assert_eq!(out["upgrade"], "websocket");
    for kept in [
        "sec-websocket-key",
        "sec-websocket-version",
        "origin",
        "cookie",
    ] {
        assert_eq!(out[kept], client[kept], "{kept}");
    }
}

#[test]
fn a_forwarded_request_keeps_its_framing_but_not_its_connection_headers() {
    let mut headers = hyper::HeaderMap::new();
    for (name, value) in [
        ("host", "public.example"),
        ("connection", "close, X-Trace-Hop"),
        (
            "connection",
            "content-length, transfer-encoding, bad header",
        ),
        ("x-trace-hop", "1"),
        ("keep-alive", "timeout=5"),
        ("proxy-connection", "keep-alive"),
        ("proxy-authorization", "Basic eDp5"),
        ("te", "trailers"),
        ("trailer", "x-sum"),
        ("upgrade", "h2c"),
        ("content-length", "5"),
        ("transfer-encoding", "chunked"),
        ("content-type", "text/plain"),
        ("authorization", "Bearer t"),
    ] {
        headers.append(name, value.parse().unwrap());
    }
    strip_hop_by_hop(&mut headers, Framing::Keep);
    let mut left: Vec<_> = headers.keys().map(|k| k.as_str()).collect();
    left.sort_unstable();
    assert_eq!(
        left,
        [
            "authorization",
            "content-length",
            "content-type",
            "host",
            "trailer",
            "transfer-encoding",
        ]
    );
    strip_hop_by_hop(&mut headers, Framing::Drop);
    for gone in FRAMING {
        assert!(!headers.contains_key(*gone), "{gone} kept");
    }
}

#[tokio::test]
async fn a_bad_cluster_address_is_refused_at_start() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = ClusterConfig::over_one_client("a", "http://a", store);
    config.cluster_tls = Some(ClusterTlsConfig::new("http://a.test:7443"));
    assert!(matches!(
        Cluster::new(&config, &StateRoot::new("", "t", "default")),
        Err(crate::Error::ClusterTls(_))
    ));
}

/// ADR 0020, section 1: the node lease is written conditionally, so a
/// writer that replaced it (a fence, a twin, a deletion, an older version)
/// makes the next write fail; the re-read does not show this process live,
/// and it stops, saying which one it found, in the same words in its exit
/// reason and its readiness.
#[tokio::test]
async fn a_replaced_node_lease_stops_the_node() {
    for (how, words) in [
        ("fenced", "this node was fenced"),
        ("deleted", "this node's lease object was deleted"),
        ("twin", "another process runs with this node id"),
        (
            "old",
            "this node's lease object holds something this version cannot read",
        ),
        (
            "forgotten",
            "this node's lease is being removed by cluster forget",
        ),
        (
            "released",
            "this node's lease was released by another process",
        ),
        (
            "unreadable",
            "this node's lease object holds something this version cannot read",
        ),
    ] {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let a = fast_node("a", &store);
        a.identity().await.unwrap();
        let key = StorePath::from("nodes/a");
        let wait_valid = std::time::Instant::now();
        while !a.node_lease_valid() {
            assert!(
                wait_valid.elapsed() < Duration::from_secs(2),
                "{how}: never valid"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(a.not_ready(), None, "{how}");
        match how {
            "fenced" => {
                let body = store.get(&key).await.unwrap().bytes().await.unwrap();
                let text = String::from_utf8(body.to_vec()).unwrap();
                let fenced = text.replacen("\nlive ", "\nfenced ", 1);
                assert_ne!(fenced, text);
                store.put(&key, fenced.into_bytes().into()).await.unwrap();
            }
            "twin" => {
                let body = live_lease_body("a", "other", now_ms());
                store.put(&key, body.into_bytes().into()).await.unwrap();
            }
            "released" => {
                let body = live_lease_body("a", "other", now_ms()).replacen(
                    "\nlive other\n",
                    "\nreleased other\n",
                    1,
                );
                store.put(&key, body.into_bytes().into()).await.unwrap();
            }
            "unreadable" => {
                store
                    .put(&key, b"not a node lease".to_vec().into())
                    .await
                    .unwrap();
            }
            // Not what `cluster forget` does to a live lease (it marks
            // only a released one): what the node does if it meets it.
            "forgotten" => {
                let mark = wasmkeep_cluster::node_lease::encode_forgotten(now_ms());
                store.put(&key, mark.into()).await.unwrap();
            }
            "old" => {
                let body = format!(
                    "wasmkeep-node 2\na\nhttp://old\n0.0.0\n{}\nt/\n\n\nserving\n",
                    now_ms()
                );
                store.put(&key, body.into_bytes().into()).await.unwrap();
            }
            _ => store.delete(&key).await.unwrap(),
        }
        let why = tokio::time::timeout(Duration::from_secs(2), a.identity_lost())
            .await
            .unwrap_or_else(|_| panic!("{how}: the node never noticed"));
        assert!(why.starts_with(words), "{how}: {why}");
        assert!(!a.node_lease_valid(), "{how}");
        assert_eq!(a.not_ready(), Some(words), "{how}");
        // It writes nothing more: the fence (or the absence) stays.
        tokio::time::sleep(Duration::from_millis(300)).await;
        match how {
            "fenced" => {
                let body = store.get(&key).await.unwrap().bytes().await.unwrap();
                assert!(String::from_utf8_lossy(&body).contains("\nfenced "));
            }
            "deleted" => assert!(store.head(&key).await.is_err(), "rewritten after deletion"),
            _ => {
                let body = store.get(&key).await.unwrap().bytes().await.unwrap();
                assert!(
                    !String::from_utf8_lossy(&body).contains("\nlive a"),
                    "{how}: rewritten"
                );
            }
        }
    }
}

/// The start check classifies a change it finds as a lease write's
/// re-read would: an object removed meanwhile is a deletion, one this
/// version cannot read is unreadable, not a twin.
#[tokio::test]
async fn the_start_check_names_what_changed_the_object() {
    for (how, words) in [
        ("deleted", "this node's lease object was deleted"),
        (
            "unreadable",
            "this node's lease object holds something this version cannot read",
        ),
    ] {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let key = StorePath::from("nodes/a");
        store
            .put(
                &key,
                live_lease_body("a", "other", now_ms()).into_bytes().into(),
            )
            .await
            .unwrap();
        let a = fast_node("a", &store);
        // During the check's wait (ttl plus grace, 1.2 s here).
        tokio::time::sleep(Duration::from_millis(300)).await;
        match how {
            "deleted" => store.delete(&key).await.unwrap(),
            _ => {
                store
                    .put(&key, b"not a node lease".to_vec().into())
                    .await
                    .unwrap();
            }
        }
        let why = a.identity().await.unwrap_err();
        assert!(why.starts_with(words), "{how}: {why}");
        assert_eq!(a.not_ready(), Some(words), "{how}");
    }
}

/// `cluster forget`'s two requests follow each other at once, so a node
/// whose start check is watching the released lease usually reads it,
/// then nothing, and never the mark (ADR 0043). A released lease that is
/// gone is no other writer: the check runs again in full over no object,
/// and the node creates its lease. The same for a fenced one, which the
/// live nodes remove too from 0.15 (ADR 0054, section 8). A live lease,
/// or a heartbeat from before node leases, that goes absent during the
/// check is still a deletion, and the start stops.
#[tokio::test]
async fn a_forget_that_ends_between_two_reads_of_the_start_check_lets_the_start_go_on() {
    // Its own earlier lease, of this version: an older one is a skipped
    // minor version, another refusal.
    let version = wasmkeep_cluster::VERSION;
    let lease = |state: &str| {
        format!(
            "wasmkeep-node 3\n{state} beef\n{}\na\nhttp://old\n{version}\nt/default\n\n\nserving\n\ntake\n",
            now_ms()
        )
    };
    let old = format!(
        "wasmkeep-node 2\na\nhttp://old\n0.0.0\n{}\nt/default\n\n\nserving\n",
        now_ms()
    );
    let key = StorePath::from("nodes/a");
    // Released or fenced: the start goes on.
    for ended in ["released", "fenced"] {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        store
            .put(&key, lease(ended).into_bytes().into())
            .await
            .unwrap();
        let a = fast_node("a", &store);
        tokio::time::sleep(Duration::from_millis(300)).await;
        // The mark was there for less than the time between two reads.
        store.delete(&key).await.unwrap();
        let deleted = std::time::Instant::now();
        a.identity().await.unwrap();
        // The whole check ran again (ttl plus grace, 1.2 s here).
        assert!(
            deleted.elapsed() >= Duration::from_millis(1_100),
            "started {:?} after the delete",
            deleted.elapsed()
        );
        let body = store.get(&key).await.unwrap().bytes().await.unwrap();
        let instance = a.membership.instance().unwrap().to_owned();
        assert!(
            String::from_utf8_lossy(&body)
                .starts_with(&format!("wasmkeep-node 3\nlive {instance}\n")),
            "{}",
            String::from_utf8_lossy(&body)
        );
    }
    // Anything else that goes absent: deleted, as before.
    for (what, body) in [("live", lease("live")), ("old format", old)] {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        if what == "old format" {
            // The unreadable object could belong to this app, so it
            // counts as registered: with no floor
            // record (read as 0.8) a node of 0.10 or later is refused by
            // the floor from below before its start check. The app as the
            // upgrade before this one left it, finalized at the previous
            // minor version, lets the start check judge the deletion.
            use wasmkeep_cluster::app_format::floor;
            let previous = wasmkeep_cluster::upgrade::this_minor()
                .unwrap()
                .previous()
                .unwrap();
            store
                .put(
                    &StorePath::from(floor::key("", "t", "default")),
                    floor::encode(previous).into(),
                )
                .await
                .unwrap();
        }
        store.put(&key, body.into_bytes().into()).await.unwrap();
        let a = fast_node("a", &store);
        tokio::time::sleep(Duration::from_millis(300)).await;
        store.delete(&key).await.unwrap();
        let why = a.identity().await.unwrap_err();
        assert!(
            why.starts_with("this node's lease object was deleted"),
            "{what}: {why}"
        );
        assert!(
            store.head(&key).await.is_err(),
            "{what}: nothing was written"
        );
    }
}

/// A peer's fence over the process the start check first read is not a
/// twin: that process stopped writing. The check goes on, and the first
/// write conditions on the fence's version.
#[tokio::test]
async fn a_fence_during_the_start_check_is_not_a_twin() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let key = StorePath::from("nodes/a");
    let live = |state: &str, at: u64| {
        format!(
            "wasmkeep-node 3\n{state} beef\n{at}\na\nhttp://old\n0.0.0\nt/\n\n\nserving\n\ntake\n"
        )
    };
    let at = now_ms();
    store
        .put(&key, live("live", at).into_bytes().into())
        .await
        .unwrap();
    let a = fast_node("a", &store);
    tokio::time::sleep(Duration::from_millis(300)).await;
    store
        .put(&key, live("fenced", at).into_bytes().into())
        .await
        .unwrap();
    a.identity().await.unwrap();
    let body = store.get(&key).await.unwrap().bytes().await.unwrap();
    let text = String::from_utf8_lossy(&body);
    assert!(text.starts_with("wasmkeep-node 3\nlive "), "{text}");
    // The second line is `live <instance>`: a new instance, not the fence's.
    // (A substring check failed when a random instance id contained "beef".)
    assert_ne!(text.lines().nth(1), Some("live beef"), "{text}");
    assert_ne!(text.lines().nth(1), Some("fenced beef"), "{text}");
}

/// A node that starts while `wasmkeep cluster forget` is half-way (ADR
/// 0043): its released lease is replaced with the command's mark, and the
/// delete, which takes no condition, has not landed. The node never
/// writes over the mark (its lease would be deleted with it). It waits
/// for the key to be absent, runs its whole start check again, and
/// creates its lease. The mark is met at the check's first read, or
/// written during the check over the released lease it was watching.
#[tokio::test]
async fn a_node_starting_while_its_lease_is_forgotten_waits_for_the_delete() {
    for during_the_check in [false, true] {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let key = StorePath::from("nodes/a");
        let mark = wasmkeep_cluster::node_lease::encode_forgotten(now_ms());
        let version = wasmkeep_cluster::VERSION;
        let released = format!(
            "wasmkeep-node 3\nreleased beef\n{}\na\nhttp://old\n{version}\nt/default\n\n\nserving\n\ntake\n",
            now_ms()
        );
        let first = if during_the_check {
            released.into_bytes()
        } else {
            mark.clone()
        };
        store.put(&key, first.into()).await.unwrap();
        let a = fast_node("a", &store);
        tokio::time::sleep(Duration::from_millis(300)).await;
        if during_the_check {
            // `forget`'s conditional write, over the lease as checked.
            store.put(&key, mark.clone().into()).await.unwrap();
        }
        // Past the check's own wait (ttl plus grace, 1.2 s here), when
        // an object to write over would have been written over, and
        // within the wait for the mark (four times that): the mark is
        // untouched and the node holds nothing.
        tokio::time::sleep(Duration::from_millis(1_200)).await;
        let body = store.get(&key).await.unwrap().bytes().await.unwrap();
        assert_eq!(body.as_ref(), mark.as_slice(), "{during_the_check}");
        assert_eq!(
            a.not_ready(),
            Some("checking that no other process runs with this node id"),
            "{during_the_check}"
        );
        assert!(!a.node_lease_valid(), "{during_the_check}");
        // The command's delete.
        store.delete(&key).await.unwrap();
        let deleted = std::time::Instant::now();
        a.identity().await.unwrap();
        // The whole check ran again, over no object, for the longer wait
        // of a start that met a removal (2.5 s here, the client's request
        // budget plus ttl and grace by default): a delete the network held
        // lands before the lease is created.
        assert!(
            deleted.elapsed() >= Duration::from_millis(2_400),
            "{during_the_check}: started {:?} after the delete",
            deleted.elapsed()
        );
        let body = store.get(&key).await.unwrap().bytes().await.unwrap();
        let text = String::from_utf8_lossy(&body);
        let instance = a.membership.instance().unwrap().to_owned();
        assert!(
            text.starts_with(&format!("wasmkeep-node 3\nlive {instance}\n")),
            "{during_the_check}: {text}"
        );
    }
}

/// A mark its command never deleted (it stopped between its two
/// requests): the node does not start, never writes over it, and says to
/// run the command again.
#[tokio::test]
async fn a_forgotten_mark_never_removed_stops_the_start() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let key = StorePath::from("nodes/a");
    let mark = wasmkeep_cluster::node_lease::encode_forgotten(now_ms());
    store.put(&key, mark.clone().into()).await.unwrap();
    let a = fast_node("a", &store);
    let why = tokio::time::timeout(Duration::from_secs(10), a.identity())
        .await
        .expect("the wait for the mark is bounded")
        .unwrap_err();
    let words = "this node's lease is being removed by cluster forget";
    assert!(why.starts_with(words), "{why}");
    assert!(why.contains("`wasmkeep cluster forget a` again"), "{why}");
    assert_eq!(a.not_ready(), Some(words));
    assert!(!a.node_lease_valid());
    let body = store.get(&key).await.unwrap().bytes().await.unwrap();
    assert_eq!(body.as_ref(), mark.as_slice());
}

#[test]
fn a_heartbeat_period_above_a_third_of_the_ttl_is_refused() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = ClusterConfig::over_one_client("a", "http://a", store);
    config.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    config.heartbeat = Duration::from_millis(334);
    let err = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap_err();
    assert!(err.to_string().contains("at most a third"), "{err}");
    config.heartbeat = Duration::from_millis(333);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async { Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap() });
}

/// ADR 0020, section 4: a clean stop ends with the node lease written
/// `released`, naming this process and keeping its last `written_at`.
#[tokio::test]
async fn a_clean_stop_releases_the_node_lease() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let key = StorePath::from("nodes/a");
    let a = fast_node("a", &store);
    a.identity().await.unwrap();
    let instance = a.membership.instance().unwrap().to_owned();
    assert!(a.stop_node_lease(Duration::from_secs(2)).await);
    assert!(!a.node_lease_valid());
    assert!(a.not_ready().is_some());
    let body = store.get(&key).await.unwrap().bytes().await.unwrap();
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.starts_with(&format!("wasmkeep-node 3\nreleased {instance}\n")),
        "{text}"
    );
    // The heartbeat's fields are kept.
    assert!(text.contains("\na\nhttp://a-"), "{text}");
    // Nothing is written after it.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let again = store.get(&key).await.unwrap().bytes().await.unwrap();
    assert_eq!(again, body);
}

/// A store whose next conditional write of `nodes/` hangs (until the
/// writer gives up) once `hang` is set.
#[derive(Debug)]
struct HangOneLeaseWrite {
    inner: Arc<dyn ObjectStore>,
    hang: std::sync::atomic::AtomicBool,
    /// Reads of ownership records (`owners/`) wait this long first (ms).
    slow_owner_reads_ms: std::sync::atomic::AtomicU64,
    /// The next this-many `released` writes of a node lease fail.
    fail_releases: std::sync::atomic::AtomicU32,
    /// The next this-many `released` writes land, and answer an error.
    lose_release_replies: std::sync::atomic::AtomicU32,
    /// Writes of ownership records (`owners/`) wait this long first (ms).
    slow_owner_writes_ms: std::sync::atomic::AtomicU64,
    /// Writes of ownership records started.
    owner_writes: std::sync::atomic::AtomicU64,
    /// While set, releases of ownership records (a record naming nobody)
    /// fail, not applied.
    refuse_owner_releases: std::sync::atomic::AtomicBool,
    /// The next this-many releases of ownership records land, and answer
    /// an error.
    lose_owner_release_replies: std::sync::atomic::AtomicU32,
    /// Reads of ownership records go through this many more times, then
    /// the next `owner_reads_failed` fail.
    owner_reads_passed: std::sync::atomic::AtomicU32,
    /// Reads of ownership records that fail, once `owner_reads_passed`
    /// ran out.
    owner_reads_failed: std::sync::atomic::AtomicU32,
}

impl std::fmt::Display for HangOneLeaseWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HangOneLeaseWrite({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for HangOneLeaseWrite {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if location.as_ref().starts_with("nodes/")
            && matches!(opts.mode, object_store::PutMode::Update(_))
            && self.hang.swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            std::future::pending::<()>().await;
        }
        let slow = self
            .slow_owner_writes_ms
            .load(std::sync::atomic::Ordering::SeqCst);
        if location.as_ref().starts_with("state/t/default/owners/") {
            self.owner_writes
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if slow > 0 {
                tokio::time::sleep(Duration::from_millis(slow)).await;
            }
        }
        let released = || {
            let body: bytes::Bytes = payload.clone().into();
            String::from_utf8_lossy(&body).contains("\nreleased ")
        };
        if location.as_ref().starts_with("state/t/default/owners/")
            && self
                .refuse_owner_releases
                .load(std::sync::atomic::Ordering::SeqCst)
            && {
                let body: bytes::Bytes = payload.clone().into();
                String::from_utf8_lossy(&body)
                    .lines()
                    .nth(1)
                    .is_some_and(|holder| holder.split(' ').next() == Some("-"))
            }
        {
            return Err(object_store::Error::Generic {
                store: "test",
                source: "ownership record release refused".into(),
            });
        }
        if location.as_ref().starts_with("state/t/default/owners/")
            && {
                let body: bytes::Bytes = payload.clone().into();
                String::from_utf8_lossy(&body)
                    .lines()
                    .nth(1)
                    .is_some_and(|holder| holder.split(' ').next() == Some("-"))
            }
            && self
                .lose_owner_release_replies
                .try_update(
                    std::sync::atomic::Ordering::SeqCst,
                    std::sync::atomic::Ordering::SeqCst,
                    |n| n.checked_sub(1),
                )
                .is_ok()
        {
            self.inner.put_opts(location, payload, opts).await?;
            return Err(object_store::Error::Generic {
                store: "test",
                source: "ownership record release reply lost".into(),
            });
        }
        if location.as_ref().starts_with("nodes/")
            && self.fail_releases.load(std::sync::atomic::Ordering::SeqCst) > 0
            && released()
        {
            self.fail_releases
                .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            return Err(object_store::Error::Generic {
                store: "test",
                source: "release refused".into(),
            });
        }
        if location.as_ref().starts_with("nodes/")
            && self
                .lose_release_replies
                .load(std::sync::atomic::Ordering::SeqCst)
                > 0
            && released()
        {
            self.lose_release_replies
                .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.put_opts(location, payload, opts).await?;
            return Err(object_store::Error::Generic {
                store: "test",
                source: "reply lost".into(),
            });
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &StorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let slow = self
            .slow_owner_reads_ms
            .load(std::sync::atomic::Ordering::SeqCst);
        if slow > 0 && location.as_ref().starts_with("state/t/default/owners/") {
            tokio::time::sleep(Duration::from_millis(slow)).await;
        }
        let seq = std::sync::atomic::Ordering::SeqCst;
        if location.as_ref().starts_with("state/t/default/owners/")
            && self
                .owner_reads_passed
                .try_update(seq, seq, |n| n.checked_sub(1))
                .is_err()
            && self
                .owner_reads_failed
                .try_update(seq, seq, |n| n.checked_sub(1))
                .is_ok()
        {
            return Err(object_store::Error::Generic {
                store: "test",
                source: "ownership record read failed".into(),
            });
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A store whose first write of a node lease lands at once and answers
/// only `reply_ms` later: a clean stop can arrive while that answer is due.
#[derive(Debug)]
struct SlowFirstLeaseReply {
    inner: Arc<dyn ObjectStore>,
    reply_ms: u64,
    /// Set once the first write of `nodes/` landed in `inner`.
    landed: std::sync::atomic::AtomicBool,
    /// Writes of `nodes/` started.
    writes: std::sync::atomic::AtomicU32,
    /// While set, writes of `nodes/` after the first fail, not applied.
    fail_after_first: std::sync::atomic::AtomicBool,
    /// Writes of `nodes/` after the first land, and answer this long later
    /// (ms); `released` writes after `slow_release_ms` instead.
    slow_later_ms: std::sync::atomic::AtomicU64,
    slow_release_ms: std::sync::atomic::AtomicU64,
    /// While set, the first write of `nodes/` fails, not applied.
    fail_first: std::sync::atomic::AtomicBool,
}

impl std::fmt::Display for SlowFirstLeaseReply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SlowFirstLeaseReply({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for SlowFirstLeaseReply {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if !location.as_ref().starts_with("nodes/") {
            return self.inner.put_opts(location, payload, opts).await;
        }
        let first = self
            .writes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            == 0;
        if first && self.fail_first.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(object_store::Error::Generic {
                store: "test",
                source: "bucket unavailable".into(),
            });
        }
        if !first
            && self
                .fail_after_first
                .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(object_store::Error::Generic {
                store: "test",
                source: "bucket unavailable".into(),
            });
        }
        let release =
            String::from_utf8_lossy(&bytes::Bytes::from(payload.clone())).contains("\nreleased ");
        let put = self.inner.put_opts(location, payload, opts).await;
        if first {
            self.landed.store(true, std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(self.reply_ms)).await;
        } else {
            let slow = if release {
                &self.slow_release_ms
            } else {
                &self.slow_later_ms
            };
            let slow = slow.load(std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(slow)).await;
        }
        put
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &StorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A clean stop asked while the first lease write has landed and its
/// answer is due (`reply_ms` under the attempt's timeout), or after that
/// answer timed out (the wait before the next try): the start is not cut
/// there, the write is seen through, and `released` is written within the
/// stop's limit, so a node stopped during its start leaves no live lease.
async fn stop_during_the_first_lease_write(reply_ms: u64, after_landing: Duration) {
    let gate = Arc::new(SlowFirstLeaseReply {
        inner: Arc::new(object_store::memory::InMemory::new()),
        reply_ms,
        landed: std::sync::atomic::AtomicBool::new(false),
        writes: std::sync::atomic::AtomicU32::new(0),
        fail_after_first: std::sync::atomic::AtomicBool::new(false),
        slow_later_ms: std::sync::atomic::AtomicU64::new(0),
        slow_release_ms: std::sync::atomic::AtomicU64::new(0),
        fail_first: std::sync::atomic::AtomicBool::new(false),
    });
    let store: Arc<dyn ObjectStore> = Arc::clone(&gate) as Arc<dyn ObjectStore>;
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    config.heartbeat = Duration::from_millis(100);
    config.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !gate.landed.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the first lease write never landed");
    tokio::time::sleep(after_landing).await;
    assert!(a.stop_node_lease(a.node_lease_stop_limit()).await);
    let body = store
        .get(&StorePath::from("nodes/a"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(
        String::from_utf8_lossy(&body).contains("\nreleased "),
        "left live after a stop during the start: {}",
        String::from_utf8_lossy(&body)
    );
}

#[tokio::test]
async fn a_stop_while_the_first_lease_write_answers_releases_it() {
    // The attempt's timeout is a quarter of ttl - safety: 200 ms.
    stop_during_the_first_lease_write(120, Duration::from_millis(20)).await;
}

#[tokio::test]
async fn a_stop_after_the_first_lease_write_timed_out_releases_it() {
    // Answered after the attempt timed out: the stop lands in the wait
    // before the next try.
    stop_during_the_first_lease_write(1_000, Duration::from_millis(260)).await;
}

/// A clean stop while the first lease write gets no answer and the bucket
/// keeps failing: exactly one more try, then no more `live` writes, even
/// once the bucket answers again.
#[tokio::test]
async fn a_stop_while_the_first_lease_write_gets_no_answer_makes_one_more_try() {
    let gate = Arc::new(SlowFirstLeaseReply {
        inner: Arc::new(object_store::memory::InMemory::new()),
        reply_ms: 1_000,
        landed: std::sync::atomic::AtomicBool::new(false),
        writes: std::sync::atomic::AtomicU32::new(0),
        fail_after_first: std::sync::atomic::AtomicBool::new(true),
        slow_later_ms: std::sync::atomic::AtomicU64::new(0),
        slow_release_ms: std::sync::atomic::AtomicU64::new(0),
        fail_first: std::sync::atomic::AtomicBool::new(false),
    });
    let store: Arc<dyn ObjectStore> = Arc::clone(&gate) as Arc<dyn ObjectStore>;
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    config.heartbeat = Duration::from_millis(100);
    config.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !gate.landed.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the first lease write never landed");
    // The first try times out (200 ms) and the retries fail at once.
    tokio::time::sleep(Duration::from_millis(400)).await;
    // The stop and the count with no await between (one thread): every
    // try started before the stop is counted, none after.
    a.lease_stop.send_replace(true);
    let tries = gate.writes.load(std::sync::atomic::Ordering::SeqCst);
    let limit = a.node_lease_stop_limit();
    let started = std::time::Instant::now();
    assert!(a.stop_node_lease(limit).await, "the lease task did not end");
    assert!(started.elapsed() < limit, "{:?}", started.elapsed());
    assert_eq!(
        gate.writes.load(std::sync::atomic::Ordering::SeqCst),
        tries + 1,
        "not exactly one more try after the stop"
    );
    // The bucket answers again: nothing more is written.
    gate.fail_after_first
        .store(false, std::sync::atomic::Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        gate.writes.load(std::sync::atomic::Ordering::SeqCst),
        tries + 1,
        "a lease write after the stop ended"
    );
}

/// A first try that failed at once (nothing landed), then a stop in the
/// wait: the one more try creates the lease, and it is released.
#[tokio::test]
async fn a_stop_after_a_failed_first_try_creates_and_releases_the_lease() {
    let gate = Arc::new(SlowFirstLeaseReply {
        inner: Arc::new(object_store::memory::InMemory::new()),
        reply_ms: 0,
        landed: std::sync::atomic::AtomicBool::new(false),
        writes: std::sync::atomic::AtomicU32::new(0),
        fail_after_first: std::sync::atomic::AtomicBool::new(false),
        slow_later_ms: std::sync::atomic::AtomicU64::new(0),
        slow_release_ms: std::sync::atomic::AtomicU64::new(0),
        fail_first: std::sync::atomic::AtomicBool::new(true),
    });
    let store: Arc<dyn ObjectStore> = Arc::clone(&gate) as Arc<dyn ObjectStore>;
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    // A long wait between tries, so the stop lands in it.
    config.heartbeat = Duration::from_millis(1_000);
    config.lease = LeaseConfig::new(10_000, 5_000, 2_000, 1_000).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        while gate.writes.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the first lease write was never tried");
    // The stop, in the wait after the failed try (the next is 1 s away).
    a.lease_stop.send_replace(true);
    assert_eq!(gate.writes.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(a.stop_node_lease(a.node_lease_stop_limit()).await);
    // The failed try, the one more (a create), the release.
    assert_eq!(gate.writes.load(std::sync::atomic::Ordering::SeqCst), 3);
    let body = store
        .get(&StorePath::from("nodes/a"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(
        String::from_utf8_lossy(&body).contains("\nreleased "),
        "{}",
        String::from_utf8_lossy(&body)
    );
}

/// A stop already asked when the first write would be sent: nothing is
/// sent (the guard at the top of the tries).
#[tokio::test]
async fn a_stop_before_the_first_try_sends_nothing() {
    let gate = Arc::new(SlowFirstLeaseReply {
        inner: Arc::new(object_store::memory::InMemory::new()),
        reply_ms: 0,
        landed: std::sync::atomic::AtomicBool::new(false),
        writes: std::sync::atomic::AtomicU32::new(0),
        fail_after_first: std::sync::atomic::AtomicBool::new(false),
        slow_later_ms: std::sync::atomic::AtomicU64::new(0),
        slow_release_ms: std::sync::atomic::AtomicU64::new(0),
        fail_first: std::sync::atomic::AtomicBool::new(false),
    });
    let store: Arc<dyn ObjectStore> = Arc::clone(&gate) as Arc<dyn ObjectStore>;
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    config.heartbeat = Duration::from_millis(100);
    config.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    // The node's own lease task stopped first: it writes nothing.
    assert!(a.stop_node_lease(a.node_lease_stop_limit()).await);
    let mut lease = wasmkeep_cluster::node_lease::NodeLease::new(
        a.control_keys.clone(),
        SystemClock,
        a.node_key(),
        a.membership.instance().unwrap_or_default().to_owned(),
        a.lease_config,
    );
    let mut stop = a.lease_stop.subscribe();
    assert!(*stop.borrow());
    assert!(matches!(
        a.first_write(&mut lease, None, &mut stop).await,
        Ok(false)
    ));
    assert_eq!(gate.writes.load(std::sync::atomic::Ordering::SeqCst), 0);
}

/// The stop's limit covers what a stop during the start may wait for: the
/// first write in flight, the one more try, then the release (one attempt
/// and 1 s more), at the default lease and at a short one.
#[test]
fn the_stop_limit_covers_two_first_tries_and_the_release() {
    for lease in [
        LeaseConfig::default_safe(),
        LeaseConfig::new(1_000, 200, 200, 100).unwrap(),
    ] {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let _entered = rt.enter();
        let mut config = ClusterConfig::over_one_client(
            "a",
            "http://a",
            Arc::new(object_store::memory::InMemory::new()),
        );
        config.heartbeat = Duration::from_millis(100);
        config.lease = lease;
        let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
        let tries = Duration::from_millis(a.renewals.attempt_ms) * 2;
        let release = a.lease_attempt + Duration::from_secs(1);
        assert!(
            a.node_lease_stop_limit() >= tries + release,
            "{:?} < {:?}",
            a.node_lease_stop_limit(),
            tries + release
        );
        assert!(a.node_lease_stop_limit() >= a.lease_attempt + release);
    }
}

/// A slow start a stop sees through, at the default lease: the first
/// write in flight when the stop is asked times out, the one more try and
/// the release answer late, inside their attempts. `released` lands before
/// the stop returns (and before `serve` exits).
#[tokio::test]
async fn a_stop_waits_for_two_slow_first_tries_and_a_slow_release() {
    let gate = Arc::new(SlowFirstLeaseReply {
        inner: Arc::new(object_store::memory::InMemory::new()),
        reply_ms: 60_000,
        landed: std::sync::atomic::AtomicBool::new(false),
        writes: std::sync::atomic::AtomicU32::new(0),
        fail_after_first: std::sync::atomic::AtomicBool::new(false),
        slow_later_ms: std::sync::atomic::AtomicU64::new(0),
        slow_release_ms: std::sync::atomic::AtomicU64::new(0),
        fail_first: std::sync::atomic::AtomicBool::new(false),
    });
    let store: Arc<dyn ObjectStore> = Arc::clone(&gate) as Arc<dyn ObjectStore>;
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    // The default lease (an 8 s window, so a release retry's second does
    // not hide the first tries' time), with a short period so the start
    // check is quick.
    config.heartbeat = Duration::from_millis(100);
    config.lease = LeaseConfig::default_safe();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    let attempt = a.renewals.attempt_ms;
    let lease_attempt = u64::try_from(a.lease_attempt.as_millis()).unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        while !gate.landed.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the first lease write never landed");
    // The one more try (it adopts the landed write) and the release each
    // answer 400 ms inside their attempts (the limit itself is checked by
    // `the_stop_limit_covers_two_first_tries_and_the_release`).
    gate.slow_later_ms
        .store(attempt - 400, std::sync::atomic::Ordering::SeqCst);
    gate.slow_release_ms
        .store(lease_attempt - 400, std::sync::atomic::Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        a.stop_node_lease(a.node_lease_stop_limit()).await,
        "the stop gave up before the release"
    );
    let body = store
        .get(&StorePath::from("nodes/a"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(
        String::from_utf8_lossy(&body).contains("\nreleased "),
        "{}",
        String::from_utf8_lossy(&body)
    );
}

/// A clean stop asked during the start check, before the first write:
/// nothing is written.
#[tokio::test]
async fn a_stop_during_the_start_check_writes_no_lease() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    config.heartbeat = Duration::from_millis(100);
    config.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    let started = std::time::Instant::now();
    assert!(a.stop_node_lease(a.node_lease_stop_limit()).await);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
    // Past the start check's own length (about 1.2 s here): the task has
    // ended, and wrote nothing.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let left = store.get(&StorePath::from("nodes/a")).await;
    assert!(left.is_err(), "a lease was written");
}

/// The lease is written every period from the previous *send*: one write
/// that hangs until its timeout must not push the next one past the
/// lease's validity (ADR 0020, section 1: three tries per lease). With a
/// 1 s ttl, 200 ms safety and a 333 ms period, a write sent at 333 ms
/// times out at 599 ms; the next must go at 666 ms, not 932 ms, after the
/// lease (valid until 800 ms) ran out.
#[tokio::test]
async fn one_hung_lease_write_does_not_make_the_node_not_ready() {
    let gate = Arc::new(HangOneLeaseWrite {
        inner: Arc::new(object_store::memory::InMemory::new()),
        hang: std::sync::atomic::AtomicBool::new(false),
        slow_owner_reads_ms: std::sync::atomic::AtomicU64::new(0),
        fail_releases: std::sync::atomic::AtomicU32::new(0),
        lose_release_replies: std::sync::atomic::AtomicU32::new(0),
        slow_owner_writes_ms: std::sync::atomic::AtomicU64::new(0),
        owner_writes: std::sync::atomic::AtomicU64::new(0),
        refuse_owner_releases: std::sync::atomic::AtomicBool::new(false),
        lose_owner_release_replies: std::sync::atomic::AtomicU32::new(0),
        owner_reads_passed: std::sync::atomic::AtomicU32::new(0),
        owner_reads_failed: std::sync::atomic::AtomicU32::new(0),
    });
    let store: Arc<dyn ObjectStore> = Arc::clone(&gate) as Arc<dyn ObjectStore>;
    let mut config = ClusterConfig::over_one_client("a", "http://a", store);
    config.heartbeat = Duration::from_millis(333);
    config.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    a.identity().await.unwrap();
    // Right after a write landed: the next one hangs.
    let mut valid = a.validity.subscribe();
    valid.changed().await.unwrap();
    gate.hang.store(true, std::sync::atomic::Ordering::SeqCst);
    let started = std::time::Instant::now();
    while started.elapsed() < Duration::from_millis(1_500) {
        assert!(
            a.node_lease_valid(),
            "lapsed {:?} after the write before the hung one",
            started.elapsed()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        !gate.hang.load(std::sync::atomic::Ordering::SeqCst),
        "never hung"
    );
}

/// A clean stop that arrives while a lease write hangs: that write runs to
/// its timeout (it is not aborted), then `released` is written, within
/// the stop's limit.
#[tokio::test]
async fn a_clean_stop_during_a_hung_lease_write_still_releases() {
    let gate = Arc::new(HangOneLeaseWrite {
        inner: Arc::new(object_store::memory::InMemory::new()),
        hang: std::sync::atomic::AtomicBool::new(false),
        slow_owner_reads_ms: std::sync::atomic::AtomicU64::new(0),
        fail_releases: std::sync::atomic::AtomicU32::new(0),
        lose_release_replies: std::sync::atomic::AtomicU32::new(0),
        slow_owner_writes_ms: std::sync::atomic::AtomicU64::new(0),
        owner_writes: std::sync::atomic::AtomicU64::new(0),
        refuse_owner_releases: std::sync::atomic::AtomicBool::new(false),
        lose_owner_release_replies: std::sync::atomic::AtomicU32::new(0),
        owner_reads_passed: std::sync::atomic::AtomicU32::new(0),
        owner_reads_failed: std::sync::atomic::AtomicU32::new(0),
    });
    let store: Arc<dyn ObjectStore> = Arc::clone(&gate) as Arc<dyn ObjectStore>;
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    config.heartbeat = Duration::from_millis(100);
    config.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    a.identity().await.unwrap();
    gate.hang.store(true, std::sync::atomic::Ordering::SeqCst);
    while gate.hang.load(std::sync::atomic::Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // The hung write is in flight now.
    let started = std::time::Instant::now();
    assert!(a.stop_node_lease(a.node_lease_stop_limit()).await);
    assert!(
        started.elapsed() >= Duration::from_millis(150),
        "{:?}",
        started.elapsed()
    );
    let body = store
        .get(&StorePath::from("nodes/a"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&body).contains("\nreleased "));
}

/// A clean stop whose `released` write fails tries it again, within the
/// stop's limit: a node lease left live would hold its actors' records
/// until a peer fences it, and a restart under this id would wait too.
#[tokio::test]
async fn a_clean_stop_retries_a_failed_released_write() {
    let gate = Arc::new(HangOneLeaseWrite {
        inner: Arc::new(object_store::memory::InMemory::new()),
        hang: std::sync::atomic::AtomicBool::new(false),
        slow_owner_reads_ms: std::sync::atomic::AtomicU64::new(0),
        fail_releases: std::sync::atomic::AtomicU32::new(2),
        lose_release_replies: std::sync::atomic::AtomicU32::new(0),
        slow_owner_writes_ms: std::sync::atomic::AtomicU64::new(0),
        owner_writes: std::sync::atomic::AtomicU64::new(0),
        refuse_owner_releases: std::sync::atomic::AtomicBool::new(false),
        lose_owner_release_replies: std::sync::atomic::AtomicU32::new(0),
        owner_reads_passed: std::sync::atomic::AtomicU32::new(0),
        owner_reads_failed: std::sync::atomic::AtomicU32::new(0),
    });
    let store: Arc<dyn ObjectStore> = Arc::clone(&gate) as Arc<dyn ObjectStore>;
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    config.heartbeat = Duration::from_millis(100);
    config.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    a.identity().await.unwrap();
    let limit = a.node_lease_stop_limit();
    let started = std::time::Instant::now();
    assert!(a.stop_node_lease(limit).await);
    assert!(started.elapsed() < limit, "{:?}", started.elapsed());
    assert_eq!(
        gate.fail_releases.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "both failures were met"
    );
    let body = store
        .get(&StorePath::from("nodes/a"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(
        String::from_utf8_lossy(&body).contains("\nreleased "),
        "{}",
        String::from_utf8_lossy(&body)
    );
}

/// A `released` write that landed with its reply lost: the retry's
/// condition fails, the re-read finds the object released (not live), and
/// the stop is done, released, without adopting anything.
#[tokio::test]
async fn a_released_write_that_landed_unanswered_is_not_retried_wrongly() {
    let gate = Arc::new(HangOneLeaseWrite {
        inner: Arc::new(object_store::memory::InMemory::new()),
        hang: std::sync::atomic::AtomicBool::new(false),
        slow_owner_reads_ms: std::sync::atomic::AtomicU64::new(0),
        fail_releases: std::sync::atomic::AtomicU32::new(0),
        lose_release_replies: std::sync::atomic::AtomicU32::new(1),
        slow_owner_writes_ms: std::sync::atomic::AtomicU64::new(0),
        owner_writes: std::sync::atomic::AtomicU64::new(0),
        refuse_owner_releases: std::sync::atomic::AtomicBool::new(false),
        lose_owner_release_replies: std::sync::atomic::AtomicU32::new(0),
        owner_reads_passed: std::sync::atomic::AtomicU32::new(0),
        owner_reads_failed: std::sync::atomic::AtomicU32::new(0),
    });
    let store: Arc<dyn ObjectStore> = Arc::clone(&gate) as Arc<dyn ObjectStore>;
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    config.heartbeat = Duration::from_millis(100);
    config.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    a.identity().await.unwrap();
    assert!(a.stop_node_lease(a.node_lease_stop_limit()).await);
    assert_eq!(
        gate.lose_release_replies
            .load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the reply was lost"
    );
    let body = store
        .get(&StorePath::from("nodes/a"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&body).contains("\nreleased "));
}

/// A format-3 live node lease for `id`, as its process last wrote it.
/// The moment `wall_ms` of the wall clock, by both clocks, none of them set meanwhile.
fn at_wall(wall_ms: u64) -> Now {
    let now = now();
    Now {
        wall_ms,
        steady_ms: (now.steady_ms + wall_ms) - now.wall_ms,
    }
}

/// [`at_wall`], as an end.
fn until_wall(wall_ms: u64) -> Until {
    at_wall(wall_ms).plus(0)
}

fn live_lease_body(id: &str, instance: &str, at: u64) -> String {
    format!(
        "wasmkeep-node 3\nlive {instance}\n{at}\n{id}\nhttp://{id}\n0.0.0\nt/\n\n\nserving\n\ntake\n"
    )
}

/// ADR 0020, section 2: a node whose lease object stays unchanged is
/// fenced by a peer, but only once its `written_at + ttl + grace` passed
/// on the peer's clock (1.2 s here), keeping its fields; the fenced
/// object is then not live.
#[tokio::test]
async fn a_node_that_stopped_renewing_is_fenced() {
    undisturbed(a_node_that_stopped_renewing_is_fenced_once).await;
}

async fn a_node_that_stopped_renewing_is_fenced_once() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = fast_node("a", &store);
    a.identity().await.unwrap();
    let key = StorePath::from("nodes/b");
    let at = now_ms();
    store
        .put(&key, live_lease_body("b", "beef", at).into_bytes().into())
        .await
        .unwrap();
    let fences = || {
        crate::metrics::METRICS
            .node_fences
            .load(std::sync::atomic::Ordering::Relaxed)
    };
    let before = fences();
    let started = std::time::Instant::now();
    let fenced = loop {
        let body = store.get(&key).await.unwrap().bytes().await.unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        if text.contains("\nfenced ") {
            break text;
        }
        assert!(started.elapsed() < Duration::from_secs(4), "never fenced");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let after = now_ms() - at;
    assert!(after > 1_200, "fenced {after} ms after its last write");
    // And soon after: a guard against gross delays. The exact rule (never
    // ready before ttl plus grace, so no refused first attempt) is
    // `the_watch_is_never_ready_before_the_object_is_stale` in the library.
    assert!(after < 2_000, "fenced {after} ms after its last write");
    assert_eq!(
        fenced,
        live_lease_body("b", "beef", at).replacen("\nlive ", "\nfenced ", 1)
    );
    assert!(fences() > before);
    // a itself is untouched and still ready.
    assert_eq!(a.not_ready(), None);
}

/// Nodes that keep renewing are never fenced, however long they run.
#[tokio::test]
async fn nodes_that_renew_are_never_fenced() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = fast_node("a", &store);
    let b = fast_node("b", &store);
    a.identity().await.unwrap();
    b.identity().await.unwrap();
    tokio::time::sleep(Duration::from_millis(3_000)).await;
    for (id, node) in [("a", &a), ("b", &b)] {
        let body = store
            .get(&StorePath::from(format!("nodes/{id}")))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert!(
            String::from_utf8_lossy(&body).contains("\nlive "),
            "{id} fenced"
        );
        assert_eq!(node.not_ready(), None, "{id}");
    }
}

/// `cluster_tls` trusts only live nodes' pins: a fenced node's pins are
/// dropped at the next listing, as a deleted heartbeat's are.
#[tokio::test]
async fn a_fenced_node_s_pins_are_not_trusted() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    config.heartbeat = Duration::from_millis(100);
    config.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    config.cluster_tls = Some(ClusterTlsConfig::new("https://a.test:7443"));
    config.withhold_witness = true;
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    a.identity().await.unwrap();
    let pin = "ab".repeat(32);
    let body = |state: &str| {
        format!(
            "wasmkeep-node 3\n{state} beef\n{}\nb\nhttp://b\n0.0.0\nt/\nhttps://b.test:7443\n{pin}\nserving\n\ntake\n",
            now_ms()
        )
    };
    let key = StorePath::from("nodes/b");
    store
        .put(&key, body("live").into_bytes().into())
        .await
        .unwrap();
    a.refresh_view(true).await;
    assert_eq!(a.check_tls_target("https://b.test:7443"), Ok(()));
    store
        .put(&key, body("fenced").into_bytes().into())
        .await
        .unwrap();
    a.refresh_view(true).await;
    assert!(a.check_tls_target("https://b.test:7443").is_err());
}

/// A fence goes out only while this node's lease has room for the whole
/// fence (its read and its write, one attempt timeout): one started just
/// before the lease runs out could be sent after it did (ADR 0020,
/// section 2: only while valid). The node here never gets past its start
/// check (a 3 h ttl), so the test sets its validity by hand.
#[tokio::test]
async fn no_fence_is_started_without_room_left_in_the_lease() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    config.heartbeat = Duration::from_secs(3_600);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    let attempt = u64::try_from(a.lease_attempt.as_millis()).unwrap();
    // b last wrote 4 h ago: stale by ttl plus grace.
    let at = now_ms() - 4 * 3_600_000;
    let key = StorePath::from("nodes/b");
    store
        .put(&key, live_lease_body("b", "beef", at).into_bytes().into())
        .await
        .unwrap();
    let all = a.membership.heartbeats().await.unwrap();
    // Watched long enough, by a node valid long enough.
    let prime = |valid_for: u64| {
        let now = now_ms();
        let mut w = a.fence_watch.lock().unwrap();
        let long_ago = now - 10 * attempt - 10_800_000;
        w.own_lease(Some(until_wall(now + 100 * attempt)), at_wall(long_ago));
        w.observe("b", "beef", at, at_wall(long_ago));
        drop(w);
        a.validity.set_until(Some(now + valid_for));
    };
    let state = async || {
        let body = store.get(&key).await.unwrap().bytes().await.unwrap();
        String::from_utf8(body.to_vec()).unwrap()
    };
    prime(attempt / 2);
    a.fence_stale_nodes(&all).await;
    assert!(
        state().await.contains("\nlive "),
        "fenced with too little room"
    );
    prime(attempt * 4);
    a.fence_stale_nodes(&all).await;
    assert!(state().await.contains("\nfenced "), "not fenced with room");
}

/// A fence whose write hangs (a slow bucket) does not hold up the
/// listing: the view, and with it the pins peers' handshakes are checked
/// against, is refreshed while the fence waits on its own task (review
/// finding B3: one listing iteration could outlast the heartbeat horizon,
/// and peers refused each other's handshakes meanwhile).
#[tokio::test]
async fn a_hung_fence_does_not_hold_up_the_listing() {
    let gate = Arc::new(HangOneLeaseWrite {
        inner: Arc::new(object_store::memory::InMemory::new()),
        hang: std::sync::atomic::AtomicBool::new(false),
        slow_owner_reads_ms: std::sync::atomic::AtomicU64::new(0),
        fail_releases: std::sync::atomic::AtomicU32::new(0),
        lose_release_replies: std::sync::atomic::AtomicU32::new(0),
        slow_owner_writes_ms: std::sync::atomic::AtomicU64::new(0),
        owner_writes: std::sync::atomic::AtomicU64::new(0),
        refuse_owner_releases: std::sync::atomic::AtomicBool::new(false),
        lose_owner_release_replies: std::sync::atomic::AtomicU32::new(0),
        owner_reads_passed: std::sync::atomic::AtomicU32::new(0),
        owner_reads_failed: std::sync::atomic::AtomicU32::new(0),
    });
    let store: Arc<dyn ObjectStore> = Arc::clone(&gate) as Arc<dyn ObjectStore>;
    // As in the room test: a 3 h ttl, so the node never passes its start
    // check (nothing runs in the background) and its validity is set here.
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    config.heartbeat = Duration::from_secs(3_600);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    let attempt = u64::try_from(a.lease_attempt.as_millis()).unwrap();
    let at = now_ms() - 4 * 3_600_000;
    store
        .put(
            &StorePath::from("nodes/b"),
            live_lease_body("b", "beef", at).into_bytes().into(),
        )
        .await
        .unwrap();
    let now = now_ms();
    {
        let mut w = a.fence_watch.lock().unwrap();
        let long_ago = now - 10 * attempt - 10_800_000;
        w.own_lease(Some(until_wall(now + 100 * attempt)), at_wall(long_ago));
        w.observe("b", "beef", at, at_wall(long_ago));
    }
    a.validity.set_until(Some(now + 4 * attempt));
    // b's fence write will hang.
    gate.hang.store(true, std::sync::atomic::Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(1), a.refresh_view(true))
        .await
        .expect("the listing waited for the fence");
    let started = std::time::Instant::now();
    while gate.hang.load(std::sync::atomic::Ordering::SeqCst) {
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "the fence never ran"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The lease epoch a fence is checked against is the one when the node
/// was found due: a lapse between the listing and the fence (the fence
/// task busy elsewhere) restarts the watch, even if this node's lease is
/// valid again by then (ADR 0020, section 2: counted from its first
/// write after any lapse).
#[tokio::test]
async fn a_lapse_after_a_node_was_found_due_cancels_its_fence() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    config.heartbeat = Duration::from_secs(3_600);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    let attempt = u64::try_from(a.lease_attempt.as_millis()).unwrap();
    let at = now_ms() - 4 * 3_600_000;
    let key = StorePath::from("nodes/b");
    store
        .put(&key, live_lease_body("b", "beef", at).into_bytes().into())
        .await
        .unwrap();
    let now = now_ms();
    {
        let mut w = a.fence_watch.lock().unwrap();
        let long_ago = now - 10 * attempt - 10_800_000;
        w.own_lease(Some(until_wall(now + 100 * attempt)), at_wall(long_ago));
        w.observe("b", "beef", at, at_wall(long_ago));
    }
    a.validity.set_until(Some(now + 4 * attempt));
    let all = a.membership.heartbeats().await.unwrap();
    let read: Vec<String> = all.iter().map(|n| n.id.clone()).collect();
    let due = a.fences_due(&all, &read);
    assert!(!due.is_empty(), "b found due");
    // A lapse, and the lease valid again, before the fence task gets to it.
    a.validity.bump_epoch();
    a.fence_due(due).await;
    let body = store.get(&key).await.unwrap().bytes().await.unwrap();
    assert!(
        String::from_utf8_lossy(&body).contains("\nlive "),
        "fenced after a lapse since it was found due"
    );
}

/// Waits until `node`'s lease is valid.
async fn wait_lease_valid(node: &Cluster) {
    let started = std::time::Instant::now();
    while !node.node_lease_valid() {
        assert!(started.elapsed() < Duration::from_secs(3), "never valid");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A renewal lands and its answer is lost: the next one takes it as this
/// node's own, counted as that and not as a second failure, and the lease
/// counts from the date of the write that landed, not from the retry. One
/// renewal refused over an unchanged object is counted, but is no failure
/// yet; a second in a row is.
#[tokio::test]
async fn a_renewal_without_its_answer_counts_from_its_own_date() {
    use std::sync::atomic::Ordering::SeqCst;
    use wasmkeep_cluster::node_lease::NodeLeaseObject;
    let metrics = &crate::metrics::METRICS;
    let found = |found| {
        metrics
            .node_lease_conflicts
            .get(&[("found", found)])
            .load(SeqCst)
    };
    let failures = || metrics.node_lease_failures.load(SeqCst);
    let slow = Arc::new(SlowNodeReads::default());
    // Renewed every 0.9 s: what the retry found stays there to be read.
    let mut config = ClusterConfig::over_one_client(
        "a",
        "http://a".to_owned(),
        Arc::clone(&slow) as Arc<dyn ObjectStore>,
    );
    config.heartbeat = Duration::from_secs(1);
    config.lease = LeaseConfig::new(4_000, 200, 200, 100).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let stored = async || {
        let got = slow.inner.get(&StorePath::from("nodes/a")).await.unwrap();
        NodeLeaseObject::decode(&got.bytes().await.unwrap())
            .unwrap()
            .written_at_ms
    };
    let valid_for = a.lease_config.ttl_ms() - a.lease_config.safety_ms();
    *slow.lose_put_reply.lock().unwrap() = Some("nodes/a".to_owned());
    until("the lost write is found", async || found("landed") == 1).await;
    // Read before the next renewal, which is due a spacing after the date.
    assert_eq!(a.validity.until(), Some(stored().await + valid_for));
    assert_eq!(failures(), 1, "the lost answer alone");

    let renewed = async || {
        let before = stored().await;
        until("renewed", async || stored().await > before).await;
    };
    renewed().await;
    *slow.refuse_put.lock().unwrap() = Some(("nodes/a".to_owned(), 1));
    until("refused once", async || found("unchanged") == 1).await;
    renewed().await;
    assert_eq!(failures(), 1, "one refusal");
    *slow.refuse_put.lock().unwrap() = Some(("nodes/a".to_owned(), 2));
    until("refused twice", async || found("unchanged") == 3).await;
    assert_eq!(failures(), 2, "two in a row");
    renewed().await;
    assert_eq!((found("landed"), found("older")), (1, 0));
    assert!(a.node_lease_valid());
}

/// `t/default` as an app that was finalized and not switched: its ownership records carry no
/// head (ADR 0068, section 7), whichever version runs these tests.
async fn without_heads(store: &Arc<dyn ObjectStore>) {
    use object_store::ObjectStoreExt as _;
    let floor = wasmkeep_cluster::upgrade::this_minor().unwrap();
    let floor = wasmkeep_cluster::app_format::floor::encode(floor);
    let key = "formats/t/default/floor".into();
    store.put(&key, floor.into()).await.unwrap();
}

/// ADR 0020, section 3: an acquire with no answer may have landed. The
/// resolver releases what it wrote when no hold of the actor lives here,
/// and leaves alone a later acquisition that landed at the very
/// generation the unresolved one tried (two owners otherwise).
#[tokio::test]
async fn the_resolver_releases_a_landed_acquire_but_never_a_live_hold() {
    use wasmkeep_cluster::node_lease::OwnerRecord;
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    without_heads(&store).await;
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let instance = a.membership.instance().unwrap().to_owned();
    let record = |holder: Option<&str>, generation| {
        OwnerRecord {
            holder: holder.map(|i| ("a".to_owned(), i.to_owned())),
            generation,
            recorded: None,
        }
        .encode()
    };
    let read = async |key: &str| {
        let body = store
            .get(&StorePath::from(key))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        OwnerRecord::decode(&body).unwrap()
    };

    // Landed, and nothing holds it here: released, generation kept.
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let key = a.owner_key(&x);
    store
        .put(&a.location(&key), record(Some(&instance), 5).into())
        .await
        .unwrap();
    a.pending.push(PendingEntry::Unresolved {
        key: key.to_string(),
        generation: 5,
        before: Some(OwnerRecord {
            holder: None,
            generation: 4,
            recorded: None,
        }),
        until_steady_ms: now().steady_ms + 30_000,
    });
    assert!(!a.nothing_pending());
    a.retry_pending().await;
    assert_eq!(
        read(&key).await,
        OwnerRecord {
            holder: None,
            generation: 5,
            recorded: None,
        }
    );
    assert!(a.nothing_pending());

    // Did not land (the record names nobody at 5), and a second acquisition
    // then landed at 6, the generation the first one tried: the resolver
    // must leave that hold alone.
    a.pending.push(PendingEntry::Unresolved {
        key: key.to_string(),
        generation: 6,
        before: Some(OwnerRecord {
            holder: None,
            generation: 5,
            recorded: None,
        }),
        until_steady_ms: now().steady_ms + 30_000,
    });
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    assert_eq!(hold.generation(), Some(6));
    a.retry_pending().await;
    assert_eq!(
        read(&key).await,
        OwnerRecord {
            holder: Some(("a".to_owned(), instance.clone())),
            generation: 6,
            recorded: None,
        }
    );
    assert!(hold.is_valid());
    assert!(a.nothing_pending());
}

/// A bucket that refuses writes stops a pass after a number of refusals in a
/// row. Unresolved acquires that end without a request, behind the releases
/// of later holds, say nothing of the bucket and do not start the count
/// again.
#[tokio::test]
async fn an_acquire_ended_unasked_does_not_reset_the_refusals() {
    let gate = quiet_gate();
    let store: Arc<dyn ObjectStore> = Arc::clone(&gate) as Arc<dyn ObjectStore>;
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let mut holds = Vec::new();
    for i in 0..160 {
        let x = ActorAddress::new("t", "c", format!("x{i}")).unwrap();
        let hold = LeaseHold::acquire(&a, &x).await.unwrap();
        holds.push(hold.take_for_removal().unwrap().0);
    }
    let seq = std::sync::atomic::Ordering::SeqCst;
    gate.refuse_owner_releases.store(true, seq);
    let before = gate.owner_writes.load(seq);
    for hold in holds {
        let (key, generation) = (hold.key.clone(), hold.generation);
        a.pending.push(PendingEntry::Release(hold));
        a.pending.push(PendingEntry::Unresolved {
            key,
            generation,
            before: None,
            until_steady_ms: now().steady_ms + 30_000,
        });
    }
    a.retry_pending().await;
    // The refusals that stop it, and what was in flight then.
    let sent = gate.owner_writes.load(seq) - before;
    assert!(sent <= 64, "{sent} writes to a bucket that refuses them");
}

/// ADR 0020, section 3: an unresolved acquire whose record has not changed
/// stays pending while its wait lasts (a drain is not drained), and a
/// write that lands after the resolver's first read is released; past its
/// wait, an unchanged record ends it. A clean stop does not wait for it.
#[tokio::test]
async fn the_resolver_waits_for_a_write_that_lands_late() {
    use wasmkeep_cluster::node_lease::OwnerRecord;
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let instance = a.membership.instance().unwrap().to_owned();
    let put = async |key: &str, record: OwnerRecord| {
        store
            .put(&StorePath::from(key), record.encode().into())
            .await
            .unwrap();
    };
    let read = async |key: &str| {
        let body = store
            .get(&StorePath::from(key))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        OwnerRecord::decode(&body).unwrap()
    };
    let nobody = |generation| OwnerRecord {
        holder: None,
        generation,
        recorded: None,
    };
    let key = a.owner_key(&ActorAddress::new("t", "c", "late").unwrap());
    put(&key, nobody(4)).await;
    a.pending.push(PendingEntry::Unresolved {
        key: key.to_string(),
        generation: 5,
        before: Some(nobody(4)),
        until_steady_ms: now().steady_ms + 30_000,
    });
    a.retry_pending().await;
    assert!(!a.nothing_pending(), "ended on an unchanged record");
    assert!(
        a.releases_done(Duration::from_millis(100)).await,
        "a clean stop does not wait for an unresolved acquire"
    );
    // The write lands now, after that read.
    put(
        &key,
        OwnerRecord {
            holder: Some(("a".to_owned(), instance.clone())),
            generation: 5,
            recorded: None,
        },
    )
    .await;
    a.retry_pending().await;
    assert_eq!(
        read(&key).await,
        nobody(5),
        "the late write was not released"
    );
    assert!(a.nothing_pending());

    // Unchanged past its wait: ended, the record left alone.
    a.pending.push(PendingEntry::Unresolved {
        key: key.to_string(),
        generation: 6,
        before: Some(nobody(5)),
        until_steady_ms: now().steady_ms,
    });
    a.retry_pending().await;
    assert!(a.nothing_pending());
    assert_eq!(read(&key).await, nobody(5));
}

/// ADR 0020, section 1: a lease that ran out ends every hold at once,
/// into the pending releases, and no hold is valid again even once the
/// lease is: the node acquires afresh, at a new generation.
#[tokio::test]
async fn a_lapsed_lease_ends_every_hold_for_good() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let first = hold.generation().unwrap();
    assert!(hold.is_valid());
    // A lapse as the lease task sees it: its validity ran out before the
    // next write landed.
    a.validity.set_until(Some(now_ms().saturating_sub(1)));
    wait_lease_valid(&a).await; // the next write renews it
    assert!(!hold.is_valid(), "a hold from before the lapse acts again");
    assert_eq!(hold.generation(), None, "not ended at the lapse");
    drop(hold);
    let again = LeaseHold::acquire(&a, &x).await.unwrap();
    assert!(again.generation().unwrap() > first);
    assert!(again.is_valid());
}

/// While the resolver works on an entry, the set is not empty: a drain must
/// not report `drained`, nor a clean stop go on, in the middle of it.
/// Whichever pass took the entry, the one asked for here or the node's own
/// loop: a pass that finds the set taken returns at once, and says nothing of
/// what the other one still works on.
#[tokio::test]
async fn the_pending_set_is_not_empty_while_an_entry_is_being_resolved() {
    for taken_by_the_loop in [false, true] {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let a = fast_node("a", &store);
        a.identity().await.unwrap();
        wait_lease_valid(&a).await;
        let x = ActorAddress::new("t", "c", "x").unwrap();
        let key = a.owner_key(&x);
        // The resolver waits for the actor's lock, held here.
        let lock = a.pending.lock_of(&key);
        let held = lock.lock().await;
        // Its wait is over: the next read that finds no record ends it.
        a.pending.push(PendingEntry::Unresolved {
            key: key.to_string(),
            generation: 1,
            before: None,
            until_steady_ms: now().steady_ms,
        });
        let within = Duration::from_secs(10);
        if taken_by_the_loop {
            let taken = async {
                while a.pending.has_entries() {
                    tokio::task::yield_now().await;
                }
            };
            tokio::time::timeout(within, taken).await.unwrap();
        }
        // Asked once: it has the entry now, or found it taken. Nothing else
        // runs on this thread between the push and this.
        let mut pass = std::pin::pin!(a.retry_pending());
        let returned = futures_util::poll!(pass.as_mut()).is_ready();
        assert_eq!(returned, taken_by_the_loop);
        assert!(!a.pending.has_entries(), "taken, by one or the other");
        assert!(!a.nothing_pending(), "empty while it is being resolved");
        drop(held);
        let resolved = async {
            if !returned {
                pass.await;
                // No record: the acquire never landed, the entry ends.
                assert!(a.nothing_pending());
            }
            while !a.nothing_pending() {
                tokio::task::yield_now().await;
            }
        };
        tokio::time::timeout(within, resolved).await.unwrap();
    }
}

/// A lapse on a node with many holds parks every one as a pending
/// release; over a bucket answering in 20 ms, 500 of them land within two
/// seconds (the set is retried with bounded concurrency, not one entry at
/// a time), so a drain or a shutdown is not held up for long.
#[tokio::test(flavor = "multi_thread")]
async fn many_parked_releases_land_quickly() {
    let gate = Arc::new(HangOneLeaseWrite {
        inner: Arc::new(object_store::memory::InMemory::new()),
        hang: std::sync::atomic::AtomicBool::new(false),
        slow_owner_reads_ms: std::sync::atomic::AtomicU64::new(0),
        fail_releases: std::sync::atomic::AtomicU32::new(0),
        lose_release_replies: std::sync::atomic::AtomicU32::new(0),
        slow_owner_writes_ms: std::sync::atomic::AtomicU64::new(0),
        owner_writes: std::sync::atomic::AtomicU64::new(0),
        refuse_owner_releases: std::sync::atomic::AtomicBool::new(false),
        lose_owner_release_replies: std::sync::atomic::AtomicU32::new(0),
        owner_reads_passed: std::sync::atomic::AtomicU32::new(0),
        owner_reads_failed: std::sync::atomic::AtomicU32::new(0),
    });
    let store: Arc<dyn ObjectStore> = Arc::clone(&gate) as Arc<dyn ObjectStore>;
    let a = fast_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let mut holds = Vec::new();
    for i in 0..500 {
        let x = ActorAddress::new("t", "c", format!("x{i}")).unwrap();
        holds.push(LeaseHold::acquire(&a, &x).await.unwrap());
    }
    gate.slow_owner_writes_ms
        .store(20, std::sync::atomic::Ordering::SeqCst);
    // Every hold ends into a pending release at once, as a lapse ends them.
    a.pending.end_all(true);
    drop(holds);
    let started = std::time::Instant::now();
    assert!(
        // Well under the ten seconds one at a time would take, with room
        // for a loaded machine.
        a.releases_done(Duration::from_secs(2)).await,
        "500 parked releases still pending after {:?}",
        started.elapsed()
    );
    for i in [0, 250, 499] {
        let key = a.owner_key(&ActorAddress::new("t", "c", format!("x{i}")).unwrap());
        let body = store
            .get(&a.location(&key))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let record = wasmkeep_cluster::node_lease::OwnerRecord::decode(&body).unwrap();
        assert_eq!(record.holder, None, "x{i} released");
    }
}

/// A release made in the foreground waits a lease attempt, at most a
/// second (2.67 s with the default timing, so the cap applies).
#[test]
fn a_foreground_release_waits_at_most_a_second() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let config = ClusterConfig::over_one_client("a", "http://a", store);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _guard = rt.enter();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    assert_eq!(a.release_attempt(), Duration::from_secs(1));
    let other: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let fast = fast_node("b", &other);
    assert!(fast.release_attempt() < Duration::from_secs(1));
}

/// ADR 0068, section 4: a hold that ran nothing puts its own stamp on the head it restored
/// only while its node's lease is the one it was acquired in. A release that waited, and is
/// sent once the node's lease is back in a later epoch, leaves the head and the stamp as they
/// were found. It ends all the same: the actor is free.
#[tokio::test]
async fn a_release_sent_after_a_lapse_leaves_the_stamp_it_found() {
    use wasmkeep_cluster::node_lease::OwnerRecord;
    use wasmkeep_cluster::recorded_head::{Completeness, Position, RecordedHead};
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    a.owners.set_recorded_head(true);
    let end = Position::Known {
        generation: 3,
        txid: 2,
        checksum: 7,
    };
    for (name, lapses, stamp) in [("kept", false, 6), ("lapsed", true, 5)] {
        let x = ActorAddress::new("t", "c", name).unwrap();
        let at = a.location(&a.owner_key(&x));
        let found = OwnerRecord {
            holder: None,
            generation: 5,
            recorded: Some(RecordedHead {
                head: end,
                set_at: 5,
                completeness: Completeness::Complete,
                ..RecordedHead::UNKNOWN
            }),
        };
        store.put(&at, found.encode().into()).await.unwrap();
        let hold = LeaseHold::acquire(&a, &x).await.unwrap();
        let (mut hold, epoch) = hold.take_for_removal().unwrap();
        hold.head.acknowledged = Some(end);
        hold.head.by_record.since = Some(epoch);
        a.pending.push(PendingEntry::Release(hold));
        if lapses {
            a.validity.bump_epoch();
        }
        assert!(a.node_lease_valid());
        a.retry_pending().await;
        assert!(a.nothing_pending(), "{name}: the release waits for good");
        let body = store.get(&at).await.unwrap().bytes().await.unwrap();
        let record = OwnerRecord::decode(&body).unwrap();
        assert_eq!((record.holder, record.generation), (None, 6), "{name}");
        let said = record.recorded.unwrap();
        assert_eq!((said.head, said.set_at), (end, stamp), "{name}");
    }
}

/// ADR 0046, rule 7, with ADR 0068, section 4: a hold resolved its tail, ran nothing, and
/// restored an end from before the tail that its record did not name. Sent once the node's
/// lease is back in a later epoch, its release says nothing of the history, so it keeps the
/// tail, and the gate for that is read again when what was last read of it is of no use any
/// more. The release ends. With its lease still there it lets go of the tail, and reads
/// nothing.
#[tokio::test]
async fn a_release_that_keeps_a_resolved_tail_reads_the_gate_for_it() {
    use wasmkeep_cluster::app_format::{self, floor};
    use wasmkeep_cluster::node_lease::OwnerRecord;
    use wasmkeep_cluster::recorded_head::{
        Completeness, NodeName, Position, RecordedHead, StoreId, Tail,
    };
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = stall_tolerant_node("a", &store);
    let floor = object_store::path::Path::from(floor::key_of(&a.root).as_str());
    let own = a.own_minor.clone().unwrap();
    store.put(&floor, floor::encode(own).into()).await.unwrap();
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    // From its next heartbeat on it says that it has a witness store.
    a.membership.set_witness_enabled(true);
    let format = object_store::path::Path::from(app_format::key_of(&a.root).as_str());
    let enabled = app_format::ENABLED_BODY.to_vec();
    store.put(&format, enabled.into()).await.unwrap();
    a.owners.set_recorded_head(true);
    let at = |txid| Position::Known {
        generation: 4,
        txid,
        checksum: txid,
    };
    let tail = Tail {
        node: NodeName::new("w").unwrap(),
        store: StoreId([7; 16]),
        generation: 5,
    };
    // How it is sent: by the pass, or as a hold is released.
    for (name, lapses, by_pass) in [
        ("kept", false, true),
        ("lapsed", true, true),
        ("lapsed-first", true, false),
    ] {
        let x = ActorAddress::new("t", "c", name).unwrap();
        let key = a.location(&a.owner_key(&x));
        let found = OwnerRecord {
            holder: None,
            generation: 5,
            recorded: Some(RecordedHead {
                head: at(10),
                set_at: 4,
                completeness: Completeness::LowerBound,
                tail: Some(tail),
                ..RecordedHead::UNKNOWN
            }),
        };
        store.put(&key, found.encode().into()).await.unwrap();
        let opened = async {
            while !a.witness_gate(true).await {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let opened = tokio::time::timeout(Duration::from_secs(20), opened).await;
        opened.expect("the gate does not open");
        let hold = LeaseHold::acquire(&a, &x).await.unwrap();
        let (mut hold, epoch) = hold.take_for_removal().unwrap();
        assert_eq!(hold.head.peers.tail, Some(tail), "{name}");
        hold.head.acknowledged = Some(at(14));
        hold.head.by_record.since = Some(epoch);
        hold.head.peers.tail_resolved = true;
        if lapses {
            a.validity.bump_epoch();
        }
        // As last read it says nothing any more.
        *a.witness_gate.lock().unwrap() = None;
        a.owners.set_witness_format(false);
        if by_pass {
            a.pending.push(PendingEntry::Release(hold));
            a.retry_pending().await;
        } else {
            a.releases().once_or_keep(hold).await;
        }
        assert!(a.nothing_pending(), "{name}: the release waits for good");
        assert_eq!(a.owners.witness_format(), lapses, "{name}: the gate's read");
        let body = store.get(&key).await.unwrap().bytes().await.unwrap();
        let record = OwnerRecord::decode(&body).unwrap();
        assert_eq!((record.holder, record.generation), (None, 6), "{name}");
        let said = record.recorded.unwrap();
        let expected = if lapses {
            (at(10), 4, Some(tail))
        } else {
            (at(14), 6, None)
        };
        assert_eq!((said.head, said.set_at, said.tail), expected, "{name}");
    }
}

/// A bucket refusing every write: one pass over many pending releases
/// stops starting new ones after a run of refusals, and puts the rest
/// back, instead of sending them all.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_over_a_refusing_bucket_stops_early() {
    let gate = Arc::new(HangOneLeaseWrite {
        inner: Arc::new(object_store::memory::InMemory::new()),
        hang: std::sync::atomic::AtomicBool::new(false),
        slow_owner_reads_ms: std::sync::atomic::AtomicU64::new(0),
        fail_releases: std::sync::atomic::AtomicU32::new(0),
        lose_release_replies: std::sync::atomic::AtomicU32::new(0),
        slow_owner_writes_ms: std::sync::atomic::AtomicU64::new(0),
        owner_writes: std::sync::atomic::AtomicU64::new(0),
        refuse_owner_releases: std::sync::atomic::AtomicBool::new(false),
        lose_owner_release_replies: std::sync::atomic::AtomicU32::new(0),
        owner_reads_passed: std::sync::atomic::AtomicU32::new(0),
        owner_reads_failed: std::sync::atomic::AtomicU32::new(0),
    });
    let store: Arc<dyn ObjectStore> = Arc::clone(&gate) as Arc<dyn ObjectStore>;
    let a = fast_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let mut holds = Vec::new();
    for i in 0..300 {
        let x = ActorAddress::new("t", "c", format!("x{i}")).unwrap();
        holds.push(LeaseHold::acquire(&a, &x).await.unwrap());
    }
    // Ownership-record writes now take longer than any attempt: refused.
    gate.slow_owner_writes_ms
        .store(5_000, std::sync::atomic::Ordering::SeqCst);
    a.pending.end_all(true);
    drop(holds);
    let writes = || gate.owner_writes.load(std::sync::atomic::Ordering::SeqCst);
    let tried = writes();
    a.retry_pending().await;
    let sent = writes() - tried;
    assert!(
        sent < 100,
        "{sent} writes sent to a refusing bucket in one pass"
    );
    assert!(!a.nothing_pending(), "the rest went back");
}

/// An actor's lock leaves the map when its last handle goes: after 200
/// acquisitions, and two handles of one actor dropped together, none is
/// left (no scan of the map on each acquisition either).
#[tokio::test(flavor = "multi_thread")]
async fn actor_locks_leave_the_map_with_their_last_handle() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = fast_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let mut holds = Vec::new();
    for i in 0..200 {
        let x = ActorAddress::new("t", "c", format!("x{i}")).unwrap();
        holds.push(LeaseHold::acquire(&a, &x).await.unwrap());
    }
    assert_eq!(a.pending.locks_in_use(), 0);
    let (one, two) = (a.pending.lock_of("k"), a.pending.lock_of("k"));
    assert_eq!(a.pending.locks_in_use(), 1);
    drop(one);
    assert_eq!(
        a.pending.locks_in_use(),
        1,
        "the other handle still uses it"
    );
    drop(two);
    assert_eq!(a.pending.locks_in_use(), 0);
    drop(holds);
}

/// The next event of an actor whose hold was just dropped (its write cut or
/// failed) is acquired at once: its acquisition waits for the release, which
/// is on its way to the bucket. Beside it, it read the record before the
/// release landed, conflicted with it, and was refused, the write of its own
/// not settled.
#[tokio::test]
async fn an_acquisition_waits_for_the_release_of_the_hold_just_dropped() {
    use std::sync::atomic::Ordering::SeqCst;
    let gate = Arc::new(HangOneLeaseWrite {
        inner: Arc::new(object_store::memory::InMemory::new()),
        hang: false.into(),
        slow_owner_reads_ms: 0.into(),
        fail_releases: 0.into(),
        lose_release_replies: 0.into(),
        slow_owner_writes_ms: 0.into(),
        owner_writes: 0.into(),
        refuse_owner_releases: false.into(),
        lose_owner_release_replies: 0.into(),
        owner_reads_passed: 0.into(),
        owner_reads_failed: 0.into(),
    });
    let store: Arc<dyn ObjectStore> = Arc::clone(&gate) as Arc<dyn ObjectStore>;
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let mut hold = LeaseHold::acquire(&a, &x).await.unwrap();
    for ms in [30, 90] {
        gate.slow_owner_writes_ms.store(ms, SeqCst);
        for n in 0..5 {
            gate.owner_writes.store(0, SeqCst);
            drop(hold);
            // The release sent, and the acquisition right behind it.
            while gate.owner_writes.load(SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            hold = LeaseHold::acquire(&a, &x)
                .await
                .unwrap_or_else(|e| panic!("{ms} ms, {n}: {e:?}"));
        }
    }
    // A release that fails is waited for, then left to the background.
    gate.slow_owner_writes_ms.store(0, SeqCst);
    gate.refuse_owner_releases.store(true, SeqCst);
    drop(hold);
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    gate.refuse_owner_releases.store(false, SeqCst);
    // One that the bucket keeps is waited for as long as a release is tried,
    // and frees nothing when it lands under the hold acquired since.
    gate.slow_owner_writes_ms.store(3_000, SeqCst);
    let generation = hold.generation().unwrap();
    gate.owner_writes.store(0, SeqCst);
    drop(hold);
    while gate.owner_writes.load(SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    gate.slow_owner_writes_ms.store(0, SeqCst);
    let asked = std::time::Instant::now();
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let waited = asked.elapsed();
    assert!(
        waited > Duration::from_millis(700) && waited < Duration::from_millis(2_500),
        "{waited:?}"
    );
    assert_eq!(hold.generation(), Some(generation + 1));
    tokio::time::sleep(Duration::from_millis(3_000)).await;
    assert!(
        hold.view().is_valid(),
        "the late release ended the new hold"
    );
    let b = stall_tolerant_node("b", &store);
    b.identity().await.unwrap();
    wait_lease_valid(&b).await;
    assert!(
        LeaseHold::acquire(&b, &x).await.is_err(),
        "the record is free"
    );
    drop(hold);
    while a.pending.locks_in_use() > 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// An acquisition takes the actor's lock from its read until its hold is
/// registered: one waits while the resolver (here, the test) holds it.
#[tokio::test]
async fn an_acquisition_waits_for_the_actor_s_lock() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let lock = a.pending.lock_of(&a.owner_key(&x));
    let held = lock.lock().await;
    let acquiring = tokio::spawn({
        let (a, x) = (Arc::clone(&a), x.clone());
        async move { LeaseHold::acquire(&a, &x).await.is_ok() }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !acquiring.is_finished(),
        "acquired without the actor's lock"
    );
    drop(held);
    assert!(acquiring.await.unwrap());
}

/// A hold of an earlier epoch is never valid, even with its record hold
/// still in place and the lease valid: what keeps a hold acquired while a
/// lapse was being handled (after `end_all` ran) from acting.
#[tokio::test]
async fn a_hold_from_before_a_lapse_is_never_valid_again() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    assert!(hold.is_valid());
    a.validity.bump_epoch();
    assert!(hold.generation().is_some(), "still held here");
    assert!(a.node_lease_valid());
    assert!(!hold.is_valid());
}

/// Node `z`'s heartbeat in the format from before node leases, written at
/// `at`.
async fn old_format_heartbeat(store: &Arc<dyn ObjectStore>, at: u64) {
    // An unreadable peer counts as registered for the floor check too.
    // Finalize the app so this test reaches the skew observation window.
    use wasmkeep_cluster::app_format::floor;
    let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
    let before = this.previous().unwrap().max(floor::OLDEST);
    store
        .put(
            &StorePath::from(floor::key("", "t", "default")),
            floor::encode(before).into(),
        )
        .await
        .unwrap();

    let body = format!("wasmkeep-node 2\nz\nhttp://z\n0.0.0\n{at}\nt/\n");
    store
        .put(&StorePath::from("nodes/z"), body.into_bytes().into())
        .await
        .unwrap();
}

/// Retired headers use the same skew check as every unreadable object:
/// a leftover is watched for ttl plus grace, independent of its date.
#[tokio::test]
async fn retired_heartbeats_are_watched_as_unreadable_objects() {
    for at in [1, now_ms(), now_ms() + 3_600_000] {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        old_format_heartbeat(&store, at).await;
        let started = std::time::Instant::now();
        fast_node("a", &store).identity().await.unwrap();
        assert!(started.elapsed() >= Duration::from_millis(1_100));
    }
}

#[tokio::test]
async fn a_retired_heartbeat_rewritten_during_start_is_refused_by_skew() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    old_format_heartbeat(&store, 1).await;
    let a = fast_node("a", &store);
    tokio::time::sleep(Duration::from_millis(300)).await;
    old_format_heartbeat(&store, 2).await;
    let why = a.identity().await.unwrap_err();
    assert!(
        why.contains("written while this node started") && why.contains("nodes/z"),
        "{why}"
    );
    assert!(store.head(&StorePath::from("nodes/a")).await.is_err());
}

/// ADR 0020, section 1: a fence over the process the start check first read
/// ends the wait once that object's kept `written_at` is ttl plus grace
/// (1.2 s) old, not a full wait after the first read; and a node lease
/// needs no age rule: watched unchanged for ttl plus grace is enough.
#[tokio::test]
async fn a_fence_over_the_first_read_process_shortens_the_start_check() {
    undisturbed(a_fence_over_the_first_read_process_shortens_the_start_check_once).await;
}

async fn a_fence_over_the_first_read_process_shortens_the_start_check_once() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let key = StorePath::from("nodes/a");
    let at = now_ms() - 1_000;
    let body = |state: &str| {
        format!(
            "wasmkeep-node 3\n{state} beef\n{at}\na\nhttp://old\n0.0.0\nt/\n\n\nserving\n\ntake\n"
        )
    };
    store
        .put(&key, body("live").into_bytes().into())
        .await
        .unwrap();
    let started = std::time::Instant::now();
    let a = fast_node("a", &store);
    tokio::time::sleep(Duration::from_millis(100)).await;
    store
        .put(&key, body("fenced").into_bytes().into())
        .await
        .unwrap();
    a.identity().await.unwrap();
    let took = started.elapsed();
    // At about 0.2 s (its written_at plus 1.2 s), well before 1.2 s.
    assert!(took < Duration::from_millis(800), "{took:?}");

    // Live, written just now and left unchanged: the start check's own
    // wait, ttl plus grace from its first read (1.2 s).
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let fresh = format!(
        "wasmkeep-node 3\nlive beef\n{}\na\nhttp://old\n0.0.0\nt/\n\n\nserving\n\ntake\n",
        now_ms()
    );
    store.put(&key, fresh.into_bytes().into()).await.unwrap();
    let started = std::time::Instant::now();
    fast_node("a", &store).identity().await.unwrap();
    let took = started.elapsed();
    assert!(
        (Duration::from_millis(1_200)..Duration::from_millis(1_550)).contains(&took),
        "{took:?}"
    );
}

/// The shortcut keeps its bound: a fence over the first-read process ends
/// the wait at the fence's kept `written_at` plus ttl and grace, not when
/// the fence is seen; and a first read already fenced or released waits
/// until then too (no sooner), with nothing more once that passed.
#[tokio::test]
async fn the_start_check_shortcut_keeps_its_bound() {
    undisturbed(the_start_check_shortcut_keeps_its_bound_once).await;
}

async fn the_start_check_shortcut_keeps_its_bound_once() {
    let key = StorePath::from("nodes/a");
    let body = |state: &str, at: u64| {
        format!(
            "wasmkeep-node 3\n{state} beef\n{at}\na\nhttp://old\n0.0.0\nt/\n\n\nserving\n\ntake\n"
        )
    };
    // Seen live, then fenced: last live write 600 ms before the start, so
    // the check goes on at about 600 ms, not at once, not at 1.2 s.
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let at = now_ms() - 600;
    store
        .put(&key, body("live", at).into_bytes().into())
        .await
        .unwrap();
    let started = std::time::Instant::now();
    let a = fast_node("a", &store);
    tokio::time::sleep(Duration::from_millis(100)).await;
    store
        .put(&key, body("fenced", at).into_bytes().into())
        .await
        .unwrap();
    a.identity().await.unwrap();
    let took = started.elapsed();
    assert!(
        (Duration::from_millis(550)..Duration::from_millis(1_100)).contains(&took),
        "{took:?}"
    );
    // Fenced or released at the first read, 900 ms before the start: at
    // about 300 ms.
    for state in ["fenced", "released"] {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        store
            .put(&key, body(state, now_ms() - 900).into_bytes().into())
            .await
            .unwrap();
        let started = std::time::Instant::now();
        fast_node("a", &store).identity().await.unwrap();
        let took = started.elapsed();
        assert!(
            (Duration::from_millis(250)..Duration::from_millis(800)).contains(&took),
            "{state}: {took:?}"
        );
    }
}

/// A live node lease dated ahead of this clock by more than the allowed
/// skew never goes stale here (it cannot be fenced, and its actors never
/// free): logged, at most once a minute. One within the skew is not.
#[tokio::test]
async fn a_node_lease_dated_ahead_is_logged() {
    let a = node("a");
    let logged = || {
        let mut l = a.refusal_logged.lock().unwrap();
        l.remove("node lease dated ahead").is_some()
    };
    let lease = |at: u64| NodeInfo {
        id: "z".into(),
        address: "http://z:8080".into(),
        version: String::new(),
        written_at_ms: at,
        app: String::new(),
        cluster_address: None,
        tls_pins: Vec::new(),
        drain: None,
        reads_secrets: false,
        instance: Some("iz".into()),
        lease: Some(wasmkeep_cluster::node_lease::NodeState::Live),
        load: None,
        can_place: false,
        can_witness: false,
        can_wasi3: false,
        can_gate: false,
        can_run_jobs: false,
        can_history_by_record: false,
        can_load_moves: false,
        can_sealed_state: false,
        sealed_state: None,
        pool_claims: Default::default(),
        witness_store: None,
        witness_says: Default::default(),
        https_ends: None,
        can_trace: false,
        clock_ms: None,
        process: None,
    };
    a.note_future_leases(&[lease(now_ms())]);
    assert!(!logged(), "a lease within the skew reported");
    a.note_future_leases(&[lease(now_ms() + 3_600_000)]);
    assert!(logged(), "a lease an hour ahead not reported");
    // Its own lease is never another node's.
    let mut own = lease(now_ms() + 3_600_000);
    own.id = "a".into();
    a.note_future_leases(&[own]);
    assert!(!logged(), "this node's own lease reported");
    // Fenced with its date still ahead: its actors stay held, so still
    // reported; one fenced in the past is not.
    let mut fenced = lease(now_ms() + 3_600_000);
    fenced.lease = Some(wasmkeep_cluster::node_lease::NodeState::Fenced);
    a.note_future_leases(&[fenced.clone()]);
    assert!(logged(), "a fenced lease dated ahead not reported");
    fenced.written_at_ms = now_ms() - 60_000;
    a.note_future_leases(&[fenced]);
    assert!(!logged(), "a fenced lease from the past reported");
}

/// An operator's fence created over a missing object while a new process
/// checks its id (`wasmkeep cluster fence` on a node whose heartbeat was
/// deleted) is not another process running: the check goes on.
#[tokio::test]
async fn an_operator_fence_over_no_object_is_not_a_twin() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = fast_node("a", &store);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let fence = format!("wasmkeep-node 3\nfenced -\n{}\n", now_ms());
    store
        .put(&StorePath::from("nodes/a"), fence.into_bytes().into())
        .await
        .unwrap();
    a.identity().await.unwrap();
}

/// ADR 0020, amendment on lease reads: a process starting over an
/// operator's created fence (no instance) writes its first `live` body no
/// earlier than the fence's `written_at` plus twice the skew (200 ms) on
/// its clock, whether the fence was there at the first read or appeared
/// over no object during the check, so its bodies are dated after the
/// fence as `older_than` orders them. Here the fence read first is dated
/// 1.5 s ahead (an operator's clock), past the check's own wait; and the
/// fence created during the check lands 1.1 s into its 1.2 s wait.
#[tokio::test]
async fn a_start_over_a_created_fence_dates_its_body_after_it() {
    let key = StorePath::from("nodes/a");
    let first_body = async |store: &Arc<dyn ObjectStore>| {
        let body = store.get(&key).await.unwrap().bytes().await.unwrap();
        wasmkeep_cluster::node_lease::NodeLeaseObject::decode(&body).unwrap()
    };
    // There at the first read.
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let fenced_at = now_ms() + 1_500;
    let fence = format!("wasmkeep-node 3\nfenced -\n{fenced_at}\n");
    store.put(&key, fence.into_bytes().into()).await.unwrap();
    fast_node("a", &store).identity().await.unwrap();
    let live = first_body(&store).await;
    assert_eq!(live.state, wasmkeep_cluster::node_lease::NodeState::Live);
    assert!(
        live.written_at_ms >= fenced_at + 200,
        "{} < {fenced_at} + 200",
        live.written_at_ms
    );
    // Created over no object 1.1 s into the check.
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = fast_node("a", &store);
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    let fenced_at = now_ms();
    let fence = format!("wasmkeep-node 3\nfenced -\n{fenced_at}\n");
    store.put(&key, fence.into_bytes().into()).await.unwrap();
    a.identity().await.unwrap();
    let live = first_body(&store).await;
    assert_eq!(live.state, wasmkeep_cluster::node_lease::NodeState::Live);
    assert!(
        live.written_at_ms >= fenced_at + 200,
        "{} < {fenced_at} + 200",
        live.written_at_ms
    );
}

/// Review finding B5: an acquisition asks, right before its write, whether
/// a hold of the epoch it read may act, not whether the lease is valid by
/// the clock. Here the epoch moves while its read of the record is in
/// flight (as a lapse and a renewal would): no record is written.
#[tokio::test]
async fn an_acquisition_whose_epoch_moved_writes_nothing() {
    let gate = Arc::new(HangOneLeaseWrite {
        inner: Arc::new(object_store::memory::InMemory::new()),
        hang: std::sync::atomic::AtomicBool::new(false),
        slow_owner_reads_ms: std::sync::atomic::AtomicU64::new(0),
        fail_releases: std::sync::atomic::AtomicU32::new(0),
        lose_release_replies: std::sync::atomic::AtomicU32::new(0),
        slow_owner_writes_ms: std::sync::atomic::AtomicU64::new(0),
        owner_writes: std::sync::atomic::AtomicU64::new(0),
        refuse_owner_releases: std::sync::atomic::AtomicBool::new(false),
        lose_owner_release_replies: std::sync::atomic::AtomicU32::new(0),
        owner_reads_passed: std::sync::atomic::AtomicU32::new(0),
        owner_reads_failed: std::sync::atomic::AtomicU32::new(0),
    });
    let store: Arc<dyn ObjectStore> = Arc::clone(&gate) as Arc<dyn ObjectStore>;
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    config.heartbeat = Duration::from_millis(100);
    config.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    gate.slow_owner_reads_ms
        .store(300, std::sync::atomic::Ordering::SeqCst);
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let acquiring = tokio::spawn({
        let (a, x) = (Arc::clone(&a), x.clone());
        async move { LeaseHold::acquire(&a, &x).await.is_ok() }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    a.validity.bump_epoch();
    assert!(!acquiring.await.unwrap(), "acquired across an epoch change");
    gate.slow_owner_reads_ms
        .store(0, std::sync::atomic::Ordering::SeqCst);
    let key = a.owner_key(&x);
    assert!(
        store.head(&a.location(&key)).await.is_err(),
        "a record was written for a hold dead from the start"
    );
}

#[test]
fn the_default_failover_wait_follows_the_lease_timing() {
    // ttl 10 s + grace 5 s, the fence watch (3.3 s + 2.7 s), one listing
    // (3 s) and a second of spread.
    assert_eq!(
        failover_wait_default(&LeaseConfig::default_safe(), DEFAULT_HEARTBEAT),
        Duration::from_millis(24_999)
    );
    let config = ClusterConfig::over_one_client(
        "a",
        "http://a",
        Arc::new(object_store::memory::InMemory::new()),
    );
    assert_eq!(config.failover_wait, None, "on by default, derived");
    assert_eq!(config.failover_wait_max, 2_500);
}

/// Node `id`'s lease as a listing shows it, written `age` ago.
fn listed(id: &str, state: wasmkeep_cluster::node_lease::NodeState, age: Duration) -> NodeInfo {
    NodeInfo {
        id: id.to_owned(),
        address: format!("http://{id}"),
        version: String::new(),
        written_at_ms: now_ms() - u64::try_from(age.as_millis()).unwrap(),
        app: "t/".to_owned(),
        cluster_address: None,
        tls_pins: Vec::new(),
        drain: None,
        reads_secrets: false,
        instance: Some("0011223344556677".to_owned()),
        lease: Some(state),
        load: None,
        can_place: false,
        can_witness: false,
        can_wasi3: false,
        can_gate: false,
        can_run_jobs: false,
        can_history_by_record: false,
        can_load_moves: false,
        can_sealed_state: false,
        sealed_state: None,
        pool_claims: Default::default(),
        witness_store: None,
        witness_says: Default::default(),
        https_ends: None,
        can_trace: false,
        clock_ms: None,
        process: None,
    }
}

/// How old node a's lease is in [`waiting_node`]'s listing: past the
/// horizon (61 s), its actors free 600 ms from now.
const STALE: Duration = Duration::from_millis(64_400);

/// Node b keeping at most `max` requests, having listed node a's lease
/// `live` and [`STALE`]. Its timing is long (ttl 60 s, grace 5 s), so its
/// own start check outlasts the test: it lists and fences nothing, and
/// the test alone says what it knows. Its lease is set valid by hand.
fn waiting_node(max: usize, wait: Duration) -> Arc<Cluster> {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = ClusterConfig::over_one_client("b", "http://b", store);
    config.heartbeat = Duration::from_secs(20);
    config.lease = LeaseConfig::new(60_000, 5_000, 2_000, 1_000).unwrap();
    config.failover_wait = Some(wait);
    config.failover_wait_max = max;
    let b = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    b.validity.set_until(Some(now_ms() + 60_000));
    let stale = listed("a", wasmkeep_cluster::node_lease::NodeState::Live, STALE);
    b.failover.observe(&[stale], now_ms());
    b
}

#[tokio::test]
async fn kept_requests_are_capped_and_a_dropped_one_frees_its_place() {
    use wasmkeep_cluster::failover::Verdict;
    let b = waiting_node(2, Duration::from_secs(30));
    assert!(matches!(b.failover.verdict("a"), Verdict::Stale { .. }));
    let actor = |name: &str| ActorAddress::new("t", "c", name).unwrap();
    let deadline = b.failover.deadline_ms().unwrap();
    let keep = |name: &str| b.keep("a", &actor(name), deadline, Kept::Request);
    let (x, y) = (keep("x").unwrap(), keep("y").unwrap());
    assert_eq!(b.failover.kept(), 2);
    assert!(keep("z").is_none(), "over the node's cap");
    // A client that leaves drops its request, and the place with it.
    drop(x);
    assert_eq!(b.failover.kept(), 1);
    let z = keep("z").unwrap();
    drop((y, z));
    assert_eq!(b.failover.kept(), 0);

    // Per actor too, whatever the node's cap leaves.
    let b = waiting_node(1_000, Duration::from_secs(30));
    let deadline = b.failover.deadline_ms().unwrap();
    let kept: Vec<_> = (0..64)
        .map(|_| b.keep("a", &actor("x"), deadline, Kept::WebSocket).unwrap())
        .collect();
    assert!(
        b.keep("a", &actor("x"), deadline, Kept::WebSocket)
            .is_none()
    );
    assert!(
        b.keep("a", &actor("y"), deadline, Kept::WebSocket)
            .is_some()
    );
    drop(kept);
    assert_eq!(b.failover.kept(), 0);
}

#[tokio::test]
async fn nothing_is_kept_with_the_wait_off_for_a_live_owner_or_past_the_deadline() {
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let off = waiting_node(10, Duration::ZERO);
    assert_eq!(off.failover.deadline_ms(), None);
    assert!(
        off.keep("a", &x, now_ms() + 30_000, Kept::Request)
            .is_none()
    );

    let b = waiting_node(10, Duration::from_secs(30));
    let deadline = b.failover.deadline_ms().unwrap();
    // A node that renews, one never listed, this node itself.
    let live = listed(
        "c",
        wasmkeep_cluster::node_lease::NodeState::Live,
        Duration::ZERO,
    );
    let stale = listed("a", wasmkeep_cluster::node_lease::NodeState::Live, STALE);
    // Twice: a later `written_at` than the listing before would show a
    // writing.
    b.failover.observe(&[stale.clone(), live.clone()], now_ms());
    b.failover.observe(&[stale, live], now_ms());
    for owner in ["c", "nobody", "b"] {
        assert!(
            b.keep(owner, &x, deadline, Kept::Request).is_none(),
            "{owner}"
        );
    }
    // a's actors are free 600 ms from now: a deadline before that cannot
    // be met by waiting.
    assert!(b.keep("a", &x, now_ms() + 300, Kept::Request).is_none());
    assert!(b.keep("a", &x, now_ms() + 900, Kept::Request).is_some());
    // Not while this node's own lease is not valid.
    b.validity.set_until(None);
    assert!(b.keep("a", &x, deadline, Kept::Request).is_none());
}

#[tokio::test]
async fn a_kept_request_gives_up_at_its_deadline_at_shutdown_and_when_the_lease_lapses() {
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let b = waiting_node(10, Duration::from_secs(30));
    // The deadline: nobody fences a, so nothing changes until then.
    let started = std::time::Instant::now();
    let mut kept = b.keep("a", &x, now_ms() + 900, Kept::Request).unwrap();
    assert_eq!(kept.wait().await, Waited::GiveUp);
    let took = started.elapsed();
    assert!(
        took >= Duration::from_millis(850) && took < Duration::from_secs(5),
        "{took:?}"
    );
    drop(kept);

    let deadline = b.failover.deadline_ms().unwrap();
    let mut kept = b.keep("a", &x, deadline, Kept::Request).unwrap();
    let wait = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(kept.wait(), async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            b.validity.set_until(None);
        })
        .0
    });
    assert_eq!(wait.await.unwrap(), Waited::GiveUp, "the lease ran out");
    drop(kept);

    let b = waiting_node(10, Duration::from_secs(30));
    let deadline = b.failover.deadline_ms().unwrap();
    let mut kept = b.keep("a", &x, deadline, Kept::Request).unwrap();
    let wait = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(kept.wait(), async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            b.failover.close();
        })
        .0
    });
    assert_eq!(wait.await.unwrap(), Waited::GiveUp, "the node stops");
    drop(kept);
    assert!(
        b.keep("a", &x, deadline, Kept::Request).is_none(),
        "stopping"
    );
}

/// A kept request's try begins with a read of the record, which a slow
/// bucket can hold past all that ends the wait: the try is then over at that
/// moment, and what the read finds is not used.
#[tokio::test]
async fn a_try_whose_read_outlasts_the_wait_is_given_up() {
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let limit = Duration::from_secs(5);
    let never = std::future::pending::<()>;

    // Its deadline.
    let b = waiting_node(10, Duration::from_secs(30));
    let mut kept = b.keep("a", &x, now_ms() + 900, Kept::Request).unwrap();
    assert_eq!(kept.route(async { 7 }).await, Some(7), "in time");
    let tried = tokio::time::timeout(limit, kept.route(never())).await;
    assert_eq!(tried.unwrap(), None);
    assert!(kept.over());
    assert_eq!(kept.route(async { 7 }).await, None, "an answer too late");
    drop(kept);

    // This node's lease.
    let deadline = b.failover.deadline_ms().unwrap();
    let mut kept = b.keep("a", &x, deadline, Kept::Request).unwrap();
    let lapse = async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        b.validity.set_until(None);
    };
    let tried = tokio::time::timeout(limit, async { tokio::join!(kept.route(never()), lapse).0 });
    assert_eq!(tried.await.unwrap(), None);
    drop(kept);

    // Its stop.
    let b = waiting_node(10, Duration::from_secs(30));
    let deadline = b.failover.deadline_ms().unwrap();
    let mut kept = b.keep("a", &x, deadline, Kept::WebSocket).unwrap();
    let stop = async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        b.failover.close();
    };
    let tried = tokio::time::timeout(limit, async { tokio::join!(kept.route(never()), stop).0 });
    assert_eq!(tried.await.unwrap(), None);
    drop(kept);

    // Ended by the very moment the read answers.
    let b = waiting_node(10, Duration::from_secs(30));
    let deadline = b.failover.deadline_ms().unwrap();
    let mut kept = b.keep("a", &x, deadline, Kept::Request).unwrap();
    let answers_too_late = async {
        b.failover.close();
        7
    };
    assert_eq!(kept.route(answers_too_late).await, None);
}

/// Whether a try's request may be sent to the node it was handed back for,
/// the same for a request and an upgrade: never once its wait is over,
/// whether that node owns the actor or is one this node hands it to.
#[tokio::test]
async fn a_kept_request_handed_back_after_its_wait_is_sent_nowhere() {
    let x = ActorAddress::new("t", "c", "x").unwrap();
    type End = fn(&Cluster);
    let ends: [(&str, End); 3] = [
        // A stop shows in what the mailbox answers before it closes waits.
        ("stopping", |b| b.begin_stop()),
        ("shutdown", |b| b.failover.close()),
        ("lease_lost", |b| b.validity.invalidate()),
    ];
    for kind in [Kept::Request, Kept::WebSocket] {
        // Another owner; a node it is handed to; the owner it waited for,
        // as the node it is handed to.
        for (node, elsewhere) in [("c", false), ("c", true), ("a", true)] {
            let case = format!("{kind:?} {node} {elsewhere}");
            for (why, end) in ends {
                let b = waiting_node(10, Duration::from_secs(30));
                let deadline = b.failover.deadline_ms().unwrap();
                let mut ticket = b.keep("a", &x, deadline, kind);
                assert!(ticket.is_some());
                end(&b);
                let next = handed_back(&mut ticket, node, elsewhere);
                assert_eq!(next, HandedBack::TooLate, "{case} {why}");
                assert!(ticket.is_none());
            }
            // Its deadline.
            let b = waiting_node(10, Duration::from_secs(30));
            let mut ticket = b.keep("a", &x, now_ms() + 900, kind);
            assert!(ticket.is_some());
            tokio::time::sleep(Duration::from_millis(950)).await;
            let next = handed_back(&mut ticket, node, elsewhere);
            assert_eq!(next, HandedBack::TooLate, "{case} expired");

            // In time.
            let deadline = b.failover.deadline_ms().unwrap();
            let mut ticket = b.keep("a", &x, deadline, kind);
            assert!(ticket.is_some());
            let next = handed_back(&mut ticket, node, elsewhere);
            assert_eq!(next, HandedBack::Send, "{case} in time");
            assert!(ticket.is_none());
        }
        // The owner it waits for: it waits on, with its place.
        let b = waiting_node(10, Duration::from_secs(30));
        let deadline = b.failover.deadline_ms().unwrap();
        let mut ticket = b.keep("a", &x, deadline, kind);
        assert_eq!(handed_back(&mut ticket, "a", false), HandedBack::Wait);
        assert!(ticket.is_some());
    }
    // Never kept: an owner may be waited for, a hand-over is sent.
    assert_eq!(handed_back(&mut None, "a", false), HandedBack::Wait);
    assert_eq!(handed_back(&mut None, "a", true), HandedBack::Send);
}

/// The owner is seen alive, but by the time the waiting request learns it
/// this node's lease has lapsed: it is not sent. The lapse falls between the
/// check that begins its look and what it finds, here while it waits for the
/// lock of what is known of the owners.
#[tokio::test(flavor = "multi_thread")]
async fn a_kept_request_is_not_sent_to_an_owner_found_alive_after_its_wait() {
    use wasmkeep_cluster::failover::Seen;
    use wasmkeep_cluster::node_lease::NodeState;
    let x = ActorAddress::new("t", "c", "x").unwrap();
    for lapses in [false, true] {
        let b = waiting_node(10, Duration::from_secs(30));
        let deadline = b.failover.deadline_ms().unwrap();
        let mut kept = b.keep("a", &x, deadline, Kept::Request).unwrap();
        let mut watch = b.failover.watch();
        let waited = std::thread::scope(|threads| {
            let waits = threads.spawn(|| {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                runtime.block_on(kept.wait())
            });
            std::thread::sleep(Duration::from_millis(300));
            if lapses {
                b.validity.bump_epoch();
            }
            let alive = listed("a", NodeState::Live, Duration::ZERO);
            watch.observe([Seen::from(&alive)], now_ms());
            drop(watch);
            waits.join().unwrap()
        });
        let expected = if lapses {
            Waited::GiveUp
        } else {
            Waited::Leave
        };
        assert_eq!(waited, expected, "lapses: {lapses}");
    }
}

/// A lease that runs out ends the wait with nobody telling it, and one that
/// ran out and was renewed before anybody looked ends it too.
#[tokio::test]
async fn a_lapse_ends_a_wait_whether_or_not_a_renewal_followed() {
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let limit = Duration::from_secs(5);

    let b = waiting_node(10, Duration::from_secs(30));
    let deadline = b.failover.deadline_ms().unwrap();
    b.validity.set_until(Some(now_ms() + 300));
    let mut kept = b.keep("a", &x, deadline, Kept::Request).unwrap();
    let tried = tokio::time::timeout(limit, kept.route(std::future::pending::<()>())).await;
    assert_eq!(tried.unwrap(), None, "no change was published");
    drop(kept);

    let b = waiting_node(10, Duration::from_secs(30));
    let mut kept = b.keep("a", &x, deadline, Kept::Request).unwrap();
    // Renewed in time: the same epoch.
    b.validity.publish(Some(until_wall(now_ms() + 60_000)));
    assert!(!kept.over());
    // Its lapse found by the write that renews it.
    b.validity.set_until(Some(now_ms() - 1));
    assert!(
        b.validity.publish(Some(until_wall(now_ms() + 60_000))),
        "a lapse"
    );
    assert!(b.validity.valid());
    assert!(kept.over());
    let waited = tokio::time::timeout(limit, kept.wait()).await;
    assert_eq!(waited.unwrap(), Waited::GiveUp);
}

#[tokio::test]
async fn a_fence_or_a_listing_wakes_a_kept_request_and_a_renewal_releases_it() {
    use wasmkeep_cluster::node_lease::NodeState;
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let b = waiting_node(10, Duration::from_secs(30));
    let deadline = b.failover.deadline_ms().unwrap();

    // This node's own fence: asked again, without waiting for a listing.
    let mut kept = b.keep("a", &x, deadline, Kept::Request).unwrap();
    let wait = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(kept.wait(), async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            b.failover.nudge("a");
        })
        .0
    });
    assert_eq!(wait.await.unwrap(), Waited::Try);
    // Still held there: it waits again, and a listing showing a writing
    // again releases it to the ordinary answer.
    kept.refused();
    let wait = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(kept.wait(), async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            b.failover
                .observe(&[listed("a", NodeState::Live, Duration::ZERO)], now_ms());
        })
        .0
    });
    assert_eq!(wait.await.unwrap(), Waited::Leave);
    drop(kept);
    assert_eq!(b.failover.kept(), 0);
}

/// The mark behind a suspected peer relies on the HTTP client saying
/// `is_connect` only before a request was handed to a connection: for a
/// connection it could not open (checked here), and for a pooled one it
/// could not hand out (rare, not checked). To check again when hyper-util
/// moves.
#[tokio::test]
async fn only_a_connection_that_could_not_be_opened_counts_as_a_failed_connect() {
    let client = peer_client_builder(Duration::from_secs(1))
        .build::<_, http_body_util::Empty<bytes::Bytes>>(
            hyper_util::client::legacy::connect::HttpConnector::new(),
        );
    let get = |addr: std::net::SocketAddr| {
        client.request(
            Request::get(format!("http://{addr}/"))
                .body(http_body_util::Empty::new())
                .unwrap(),
        )
    };
    // Nothing listens: refused.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let refusing = listener.local_addr().unwrap();
    drop(listener);
    let error = get(refusing).await.unwrap_err();
    assert!(error.is_connect(), "{error:?}");
    // Accepted, then closed without an answer: the request may have been
    // read.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closing = listener.local_addr().unwrap();
    tokio::spawn(async move {
        use tokio::io::AsyncReadExt;
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = socket.read(&mut buf).await;
        }
    });
    let error = get(closing).await.unwrap_err();
    assert!(!error.is_connect(), "{error:?}");
}

/// Signatures of take and alarm hand-off calls are remembered apart: a
/// flood of other node calls (or of signed upgrades) that fills the record
/// must not refuse the calls a drain and a move depend on.
#[tokio::test]
async fn a_full_signature_record_still_accepts_control_calls() {
    let cluster = node("a");
    // Past the allowed skew after the start ([`Seen::floor`]).
    let now = now_ms() + 30_000;
    let signed = |n: u32| {
        let mut mac = [0u8; 32];
        mac[..4].copy_from_slice(&n.to_le_bytes());
        Signed {
            mac,
            ts: now,
            body: String::new(),
            sender: None,
            arrived: (std::time::Instant::now(), now),
        }
    };
    for n in 0..u32::try_from(MAX_SEEN).unwrap() {
        assert_eq!(
            cluster.first_use(&signed(n), false),
            Ok(()),
            "refused call {n}"
        );
    }
    let next = u32::try_from(MAX_SEEN).unwrap();
    assert!(
        cluster.first_use(&signed(next), false) == Err(SignatureRefused::Full),
        "the record of calls is full"
    );
    assert!(
        cluster.first_use(&signed(next + 1), true).is_ok(),
        "a control call was refused"
    );
    // Still used once only, in its own record.
    assert_eq!(
        cluster.first_use(&signed(next + 1), true),
        Err(SignatureRefused::Used),
        "replayed"
    );
}

/// A lease write that finds the lease ran out runs the lapse hook (the
/// service closes its WebSockets there) before ending every hold.
#[tokio::test]
async fn a_lapse_runs_its_hook_before_ending_the_holds() {
    let cluster = node("a");
    let ran = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&ran);
    cluster.on_lease_lapse(Box::new(move || {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }));
    cluster.end_holds_after_lapse();
    assert_eq!(ran.load(std::sync::atomic::Ordering::SeqCst), 1);
}

/// The record of `key` in `store`, decoded.
async fn owner_record(
    store: &Arc<dyn ObjectStore>,
    key: &str,
) -> wasmkeep_cluster::node_lease::OwnerRecord {
    let body = store
        .get(&StorePath::from(key))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    wasmkeep_cluster::node_lease::OwnerRecord::decode(&body).unwrap()
}

/// Waits (5 s at most) until `cond` holds.
async fn until(what: &str, mut cond: impl AsyncFnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !cond().await {
        assert!(tokio::time::Instant::now() < deadline, "never: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// ADR 0024, section 1: a hold parked while it may still act keeps the
/// record naming this node, unwritten; a clean stop's
/// `release_all_parked("stop")` releases it, generation kept, and leaves
/// nothing parked or pending.
#[tokio::test]
async fn a_parked_record_is_kept_until_a_stop_releases_it() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let key = a.owner_key(&x);
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let generation = hold.generation().unwrap();
    hold.park(&x);
    assert!(a.is_parked(&x));
    assert!(
        !a.nothing_pending(),
        "a parked record reads as nothing pending"
    );
    assert!(owner_record(&store, &key).await.holder.is_some());
    a.release_all_parked("stop").await;
    assert!(!a.is_parked(&x));
    let record = owner_record(&store, &key).await;
    assert_eq!((record.holder, record.generation), (None, generation));
    assert!(a.nothing_pending());
}

/// A hold that ends counts as in flight before it leaves the live set: at no
/// moment is it in neither, with its release still due.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hold_that_ends_is_in_flight_before_it_leaves_the_live_set() {
    for dropped in [true, false] {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let a = fast_node("a", &store);
        a.identity().await.unwrap();
        wait_lease_valid(&a).await;
        let x = ActorAddress::new("t", "c", "x").unwrap();
        let hold = LeaseHold::acquire(&a, &x).await.unwrap();
        assert!(a.nothing_pending());
        let (ended, counted) = a.pending.with_live_set_locked(|in_flight| {
            let ended = tokio::task::spawn_blocking(move || {
                if dropped {
                    drop(hold);
                } else {
                    tokio::runtime::Handle::current().block_on(hold.release());
                }
            });
            // It cannot leave the live set, which is locked here.
            let from = std::time::Instant::now();
            while in_flight.load(std::sync::atomic::Ordering::SeqCst) == 0
                && from.elapsed() < Duration::from_secs(5)
            {
                std::thread::sleep(Duration::from_millis(1));
            }
            (ended, in_flight.load(std::sync::atomic::Ordering::SeqCst))
        });
        assert_eq!(counted, 1, "dropped: {dropped}");
        ended.await.unwrap();
        until("nothing pending", async || a.nothing_pending()).await;
    }
}

/// ADR 0024, section 1: a hold whose node lease lapsed since it was
/// acquired is not parked: it is released instead.
#[tokio::test]
async fn a_hold_that_may_not_act_is_released_not_parked() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let key = a.owner_key(&x);
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    a.validity.bump_epoch();
    hold.park(&x);
    assert!(!a.is_parked(&x), "parked a hold that may not act");
    until("the hold was released", async || {
        owner_record(&store, &key).await.holder.is_none()
    })
    .await;
    until("nothing pending", async || a.nothing_pending()).await;
}

/// ADR 0024, section 3: a lapse ends every parked record into the pending
/// releases, which land once the lease is valid again.
#[tokio::test]
async fn a_lapse_makes_parked_records_pending_releases() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let key = a.owner_key(&x);
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    hold.park(&x);
    assert!(a.is_parked(&x));
    a.validity.set_until(Some(now_ms().saturating_sub(1)));
    wait_lease_valid(&a).await; // the next write sees the lapse
    until("the lapse took the parked record", async || {
        !a.is_parked(&x)
    })
    .await;
    until("its release landed", async || {
        owner_record(&store, &key).await.holder.is_none()
    })
    .await;
    until("nothing pending", async || a.nothing_pending()).await;
}

/// ADR 0024, section 3: an unresolved wake of a parked room that landed
/// is released by the resolver (a parked hold counts as held only at its
/// own generation), and the parked hold behind it, which the record no
/// longer names, is forgotten (`forget_parked_behind`).
#[tokio::test]
async fn a_landed_unresolved_wake_supersedes_the_parked_hold() {
    use wasmkeep_cluster::node_lease::OwnerRecord;
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let instance = a.membership.instance().unwrap().to_owned();
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let key = a.owner_key(&x);
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let parked_at = hold.generation().unwrap();
    hold.park(&x);
    let parked_record = owner_record(&store, &key).await;
    // The wake's write, unanswered, landed.
    let woken = OwnerRecord {
        holder: Some(("a".to_owned(), instance)),
        generation: parked_at + 1,
        recorded: None,
    };
    store
        .put(&a.location(&key), woken.encode().into())
        .await
        .unwrap();
    a.pending.push(PendingEntry::Unresolved {
        key: key.to_string(),
        generation: parked_at + 1,
        before: Some(parked_record),
        until_steady_ms: now().steady_ms + 30_000,
    });
    a.retry_pending().await;
    assert_eq!(
        owner_record(&store, &key).await,
        OwnerRecord {
            holder: None,
            generation: parked_at + 1,
            recorded: None,
        }
    );
    assert!(!a.is_parked(&x), "the superseded parked hold was kept");
    assert!(a.nothing_pending());
}

/// A gate over a fresh in-memory bucket, every fault off.
fn quiet_gate() -> Arc<HangOneLeaseWrite> {
    Arc::new(HangOneLeaseWrite {
        inner: Arc::new(object_store::memory::InMemory::new()),
        hang: std::sync::atomic::AtomicBool::new(false),
        slow_owner_reads_ms: std::sync::atomic::AtomicU64::new(0),
        fail_releases: std::sync::atomic::AtomicU32::new(0),
        lose_release_replies: std::sync::atomic::AtomicU32::new(0),
        slow_owner_writes_ms: std::sync::atomic::AtomicU64::new(0),
        owner_writes: std::sync::atomic::AtomicU64::new(0),
        refuse_owner_releases: std::sync::atomic::AtomicBool::new(false),
        lose_owner_release_replies: std::sync::atomic::AtomicU32::new(0),
        owner_reads_passed: std::sync::atomic::AtomicU32::new(0),
        owner_reads_failed: std::sync::atomic::AtomicU32::new(0),
    })
}

/// A node with a hold on `x`, its lease task's next write hanging for its
/// attempt: nothing publishes a validity for a while, whatever the test
/// sets.
async fn held_with_lease_writes_hanging(
    gate: &Arc<HangOneLeaseWrite>,
) -> (Arc<Cluster>, ActorAddress, LeaseHold) {
    let store: Arc<dyn ObjectStore> = Arc::clone(gate) as Arc<dyn ObjectStore>;
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    gate.hang.store(true, std::sync::atomic::Ordering::SeqCst);
    (a, x, hold)
}

/// Whether `x`'s record names nobody, within a second.
async fn released_soon(a: &Cluster, store: &Arc<HangOneLeaseWrite>, x: &ActorAddress) -> bool {
    let key = a.location(&a.owner_key(x));
    let started = std::time::Instant::now();
    while started.elapsed() < Duration::from_secs(1) {
        let body = store.inner.get(&key).await.unwrap().bytes().await.unwrap();
        if wasmkeep_cluster::node_lease::OwnerRecord::decode(&body)
            .unwrap()
            .holder
            .is_none()
        {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    false
}

/// ADR 0020, section 1 (amended 2026-11-14): a hold dropped after the
/// lease task saw the lapse and before it ended the holds (the lapse hook
/// closing sockets runs in between) is released at once, while the lease
/// is not valid: counted, as one dropped before the lapse was seen is.
#[tokio::test]
async fn a_release_between_the_lapse_and_the_end_of_the_holds_is_counted() {
    let gate = quiet_gate();
    let (a, x, hold) = held_with_lease_writes_hanging(&gate).await;
    let before = a.invalid_releases.total();
    // The lease ran out, and the lease task published it: no validity,
    // a new epoch. `end_all` has not run yet.
    a.validity.set_until(Some(now_ms().saturating_sub(1)));
    assert!(a.validity.publish(None), "a lapse");
    assert_eq!(a.validity.until(), None);
    assert!(hold.generation().is_some(), "still in its cell");
    drop(hold);
    assert!(released_soon(&a, &gate, &x).await, "released at once");
    assert_eq!(a.invalid_releases.total(), before + 1);
}

/// ADR 0020, section 1: a hold registered after the lapse was seen and
/// every hold ended (its acquisition was asked before, its write landed
/// after) is invalid from the start; its actor drops it, and its release
/// is sent at once, while the lease is not valid: counted.
#[tokio::test]
async fn a_hold_registered_after_the_lapse_is_counted_when_released() {
    let gate = quiet_gate();
    let (a, _, first) = held_with_lease_writes_hanging(&gate).await;
    drop(first);
    let y = ActorAddress::new("t", "c", "y").unwrap();
    gate.slow_owner_writes_ms
        .store(60, std::sync::atomic::Ordering::SeqCst);
    let acquiring = tokio::spawn({
        let (a, y) = (Arc::clone(&a), y.clone());
        async move { LeaseHold::acquire(&a, &y).await }
    });
    // In its write (asked while the lease was valid): the lapse is seen,
    // and every hold ends.
    tokio::time::sleep(Duration::from_millis(30)).await;
    let before = a.invalid_releases.total();
    a.validity.set_until(Some(now_ms().saturating_sub(1)));
    assert!(a.validity.publish(None), "a lapse");
    a.pending.end_all(true);
    let late = acquiring.await.unwrap().unwrap();
    assert!(!late.is_valid(), "valid after the lapse");
    gate.slow_owner_writes_ms
        .store(0, std::sync::atomic::Ordering::SeqCst);
    drop(late);
    assert!(released_soon(&a, &gate, &y).await, "released at once");
    assert_eq!(a.invalid_releases.total(), before + 1);
}

/// One release while the lease is valid is not counted; one before the
/// lapse was seen is, once.
#[tokio::test]
async fn a_release_is_counted_only_while_the_lease_is_not_valid() {
    let gate = quiet_gate();
    let (a, x, hold) = held_with_lease_writes_hanging(&gate).await;
    let y = ActorAddress::new("t", "c", "y").unwrap();
    let other = LeaseHold::acquire(&a, &y).await.unwrap();
    let before = a.invalid_releases.total();
    assert_eq!(other.release().await, LeaseReturn::Released);
    assert_eq!(a.invalid_releases.total(), before, "counted while valid");
    // Run out, not seen yet.
    a.validity.set_until(Some(now_ms().saturating_sub(1)));
    assert_eq!(hold.release().await, LeaseReturn::Released);
    assert!(released_soon(&a, &gate, &x).await);
    assert_eq!(a.invalid_releases.total(), before + 1);
}

/// Once a release of `x` that was not to be written has ended: that it waits, and that the
/// record still names a.
async fn not_released(a: &Cluster, gate: &Arc<HangOneLeaseWrite>, x: &ActorAddress, how: &str) {
    let key = a.location(&a.owner_key(x));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let body = gate.inner.get(&key).await.unwrap().bytes().await.unwrap();
        let record = wasmkeep_cluster::node_lease::OwnerRecord::decode(&body).unwrap();
        assert!(record.holder.is_some(), "{how}: released after the loss");
        if a.pending.has_entries() {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "{how}: no release");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // A stop does not wait for it.
    let began = std::time::Instant::now();
    assert!(!a.releases_done(Duration::from_secs(60)).await);
    assert!(began.elapsed() < Duration::from_secs(30));
}

/// The verdict of a node whose lease object was deleted, for what is to happen between it
/// and the end of the holds.
fn lease_deleted() -> super::identity::Identity {
    super::identity::Stopped::Deleted.identity("gone")
}

/// A lost lease releases nothing (ADR 0020, section 1), also a hold out of its cell whose
/// release was not sent yet. (Here and below nothing else runs between two awaits.)
#[tokio::test]
async fn a_release_in_hand_is_not_sent_once_the_lease_was_replaced() {
    let gate = quiet_gate();
    let (a, x, hold) = held_with_lease_writes_hanging(&gate).await;
    drop(hold);
    a.node_lease_lost(wasmkeep_cluster::node_lease::LostCause::Deleted);
    not_released(&a, &gate, &x, "in hand").await;
}

/// Nor that of an event cut by the end of the validity, before the loss emptied its cell.
#[tokio::test]
async fn an_event_cut_by_the_loss_of_the_lease_releases_nothing() {
    let gate = quiet_gate();
    let (a, x, hold) = held_with_lease_writes_hanging(&gate).await;
    a.identity.send_replace(lease_deleted());
    a.validity.invalidate();
    drop(hold);
    a.pending.end_all(false);
    not_released(&a, &gate, &x, "cut").await;
}

/// Nor one of a stop that begins once the reason is there, the lease still valid.
#[tokio::test]
async fn a_stop_between_the_reason_and_the_end_of_the_holds_releases_nothing() {
    let gate = quiet_gate();
    let (a, x, hold) = held_with_lease_writes_hanging(&gate).await;
    a.identity.send_replace(lease_deleted());
    assert!(a.node_lease_valid());
    assert_eq!(hold.release().await, LeaseReturn::Pending);
    not_released(&a, &gate, &x, "a stop in between").await;
}

/// Nor the second try of a release that somebody waits for.
#[tokio::test]
async fn a_release_is_not_tried_again_once_the_lease_was_replaced() {
    let gate = quiet_gate();
    let (a, x, hold) = held_with_lease_writes_hanging(&gate).await;
    use std::sync::atomic::Ordering::SeqCst;
    gate.refuse_owner_releases.store(true, SeqCst);
    let sent = gate.owner_writes.load(SeqCst);
    let releasing = tokio::spawn(hold.release());
    while gate.owner_writes.load(SeqCst) == sent {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    a.node_lease_lost(wasmkeep_cluster::node_lease::LostCause::Deleted);
    gate.refuse_owner_releases.store(false, SeqCst);
    assert_eq!(releasing.await.unwrap(), LeaseReturn::Pending);
    not_released(&a, &gate, &x, "between two tries").await;
}

/// A hand-over or a move that asks once the loss ended its hold is not told that the actor
/// is free.
#[tokio::test]
async fn a_release_asked_after_the_loss_does_not_say_released() {
    let gate = quiet_gate();
    let (a, x, hold) = held_with_lease_writes_hanging(&gate).await;
    a.node_lease_lost(wasmkeep_cluster::node_lease::LostCause::Deleted);
    assert_eq!(hold.release().await, LeaseReturn::Pending);
    assert!(!released_soon(&a, &gate, &x).await);
}

/// The background's pass sends none either.
#[tokio::test]
async fn the_pending_releases_are_not_sent_once_the_lease_was_replaced() {
    let gate = quiet_gate();
    let (a, x, hold) = held_with_lease_writes_hanging(&gate).await;
    a.pending.end_all(true);
    drop(hold);
    a.identity.send_replace(lease_deleted());
    assert!(a.node_lease_valid());
    a.retry_pending().await;
    not_released(&a, &gate, &x, "pending").await;
}

/// The warning for releases while the lease is not valid is logged once
/// per lapse: for the first one since the lease was last valid, and the
/// count of all of them once it is valid again.
#[test]
fn releases_while_the_lease_is_not_valid_are_logged_once_per_lapse() {
    let r = InvalidReleases::default();
    assert!(r.count(), "the first is logged");
    assert!(!r.count());
    assert!(!r.count());
    assert_eq!(r.valid_again(), 3, "how many, once valid again");
    assert_eq!(r.valid_again(), 0, "logged once");
    assert!(r.count(), "the next lapse's first is logged");
    assert_eq!(r.total(), 4);
}

/// A lapse that drops many holds at once (its WebSockets close) counts
/// each release, and logs the first alone until the lease is valid again.
#[tokio::test]
async fn many_releases_in_one_lapse_are_each_counted_and_logged_once() {
    let gate = quiet_gate();
    let (a, _, first) = held_with_lease_writes_hanging(&gate).await;
    let mut holds = vec![first];
    for i in 0..4 {
        let y = ActorAddress::new("t", "c", format!("y{i}")).unwrap();
        holds.push(LeaseHold::acquire(&a, &y).await.unwrap());
    }
    let before = a.invalid_releases.total();
    // Run out, not seen yet.
    a.validity.set_until(Some(now_ms().saturating_sub(1)));
    drop(holds);
    let started = std::time::Instant::now();
    while a.invalid_releases.total() < before + 5 {
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "{} of 5 counted",
            a.invalid_releases.total() - before
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        !a.invalid_releases.count(),
        "a sixth would be logged again before the lease is valid"
    );
}

/// ADR 0035, section 2, on a real hold: the hold cell's acknowledged head
/// is verified by `Replica::restore`, advanced by a first snapshot, a
/// strict segment and a reset (with the database checksum after each),
/// never by a periodic snapshot, and frozen into the pending release a
/// lapse leaves and the parked hold a hibernation leaves. A restore from
/// that history into an empty directory verifies the same head and
/// checksum; a lapse before the verification makes the restore late.
#[tokio::test]
async fn a_real_hold_carries_its_acknowledged_head_into_every_ending() {
    use crate::replica::{Replica, ReplicaError, SnapshotKind};
    use wasmkeep_cluster::recorded_head::Position;
    use wasmkeep_storage::{Storage, StorageConfig};
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let key = a.owner_key(&x);
    let storage_in = |dir: &std::path::Path| {
        Storage::new(
            StorageConfig::new(dir),
            crate::state_dir(&StateRoot::new("", "t", "default")),
        )
    };
    let first_dir = tempfile::tempdir().unwrap();
    let storage = storage_in(first_dir.path());
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let mut replica = Replica::restore(
        &a,
        &x,
        hold.view(),
        hold.generation().unwrap(),
        storage.db_path("c", "x"),
        1 << 30,
    )
    .await
    .unwrap();
    let view = hold.view();
    assert_eq!(view.acknowledged_head(), Some(Position::Empty));
    let mut db = storage.open("c", "x").unwrap();
    db.exec("CREATE TABLE t(v)", &[]).unwrap();
    db.start_capture().unwrap();
    let all = db.snapshot().unwrap();
    assert!(
        replica
            .ship_snapshot(&all, SnapshotKind::First)
            .await
            .unwrap()
    );
    assert_eq!(view.acknowledged_head(), Some(replica.verified_head()));
    db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
    let changes = db.take_changes().unwrap().unwrap();
    replica.ship(&changes).await.unwrap();
    let segment = replica.verified_head();
    assert!(
        matches!(segment, Position::Known { txid: 2, .. }),
        "{segment:?}"
    );
    assert_eq!(view.acknowledged_head(), Some(segment));
    // A periodic snapshot at the head checks; it never advances.
    let at_head = db.snapshot().unwrap();
    replica
        .ship_snapshot(&at_head, SnapshotKind::Periodic)
        .await
        .unwrap();
    assert_eq!(view.acknowledged_head(), Some(segment));
    // A reset (after `delete-self`) is a new position.
    db.exec("INSERT INTO t VALUES (2)", &[]).unwrap();
    let _ = db.take_changes().unwrap();
    replica.ship_reset(db.snapshot().unwrap()).await.unwrap();
    let reset = replica.verified_head();
    assert_ne!(reset, segment);
    assert_eq!(view.acknowledged_head(), Some(reset));
    drop(db);

    // A lapse ends the hold into a pending release that carries it.
    a.pending.end_all(true);
    assert_eq!(a.pending.frozen_heads(&key), vec![Some(reset)]);
    assert_eq!(view.acknowledged_head(), None, "ended");
    drop((hold, replica));
    assert!(a.releases_done(Duration::from_secs(5)).await);

    // Restored from that history into an empty directory: the same head
    // and checksum, verified into the new hold's cell.
    let second_dir = tempfile::tempdir().unwrap();
    let storage = storage_in(second_dir.path());
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let restored = Replica::restore(
        &a,
        &x,
        hold.view(),
        hold.generation().unwrap(),
        storage.db_path("c", "x"),
        1 << 30,
    )
    .await
    .unwrap();
    assert_eq!(restored.verified_head(), reset);
    assert_eq!(hold.view().acknowledged_head(), Some(reset));
    // A hibernation with sockets open parks it, head and all.
    drop(restored);
    hold.park(&x);
    assert_eq!(a.pending.frozen_heads(&key), vec![Some(reset)]);
    a.release_all_parked("stop").await;

    // A lapse between the restore and its verification: late (answered
    // 503 by `ActorState::ensure_owner_with`).
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let view = hold.view();
    let generation = hold.generation().unwrap();
    a.validity.invalidate();
    let third_dir = tempfile::tempdir().unwrap();
    let late = Replica::restore(
        &a,
        &x,
        view,
        generation,
        storage_in(third_dir.path()).db_path("c", "x"),
        1 << 30,
    )
    .await;
    assert!(matches!(late, Err(ReplicaError::Late)), "{:?}", late.err());
}

/// ADR 0035, section 2, simulation case 2 on the real code: a same-process
/// re-acquire after the old hold was dropped (its release landed and wrote no
/// head, or queued, its task not run yet), while it is pending (a lapse ended
/// it), or the hold parked, inherits the head it froze.
#[tokio::test]
async fn a_re_acquire_inherits_the_head_its_predecessor_froze() {
    use crate::replica::{Replica, SnapshotKind};
    use wasmkeep_cluster::recorded_head::Completeness;
    use wasmkeep_storage::{Storage, StorageConfig};
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    without_heads(&store).await;
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let key = a.owner_key(&x);
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::new(
        StorageConfig::new(dir.path()),
        crate::state_dir(&StateRoot::new("", "t", "default")),
    );
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let generation = hold.generation().unwrap();
    let mut replica = Replica::restore(
        &a,
        &x,
        hold.view(),
        generation,
        storage.db_path("c", "x"),
        1 << 30,
    )
    .await
    .unwrap();
    let mut db = storage.open("c", "x").unwrap();
    db.exec("CREATE TABLE t(v)", &[]).unwrap();
    db.start_capture().unwrap();
    let all = db.snapshot().unwrap();
    busy_runner_stall();
    replica
        .ship_snapshot(&all, SnapshotKind::First)
        .await
        .unwrap();
    db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
    replica
        .ship(&db.take_changes().unwrap().unwrap())
        .await
        .unwrap();
    let h = replica.verified_head();
    drop((db, replica));

    let inherited = |hold: &LeaseHold| hold.view().inherited();
    // Dropped: the acquisition waits for its release, which writes no head in
    // this app (its records carry none), and carries what the node kept.
    assert!(!a.owners.recorded_head());
    drop(hold);
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let carried = inherited(&hold).expect("the released hold's head is carried");
    assert_eq!(carried.head, h);
    assert_eq!(
        carried.set_at, generation,
        "stamped with the hold that froze it"
    );
    assert_eq!(carried.completeness, Completeness::Complete);
    // Queued: dropped, its release task not run yet, and without the actor's
    // lock, which another had.
    let lock = a.pending.lock_of(&key);
    let taken = lock.lock().await;
    drop(hold);
    drop(taken);
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let again = inherited(&hold).expect("the queued release's head is carried");
    assert_eq!(again, carried);
    // Pending: a lapse ended it into a pending release; never verified,
    // the new hold re-freezes what it inherited, stamp unchanged.
    a.pending.end_all(true);
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let again = inherited(&hold).expect("the pending release's head is carried");
    assert_eq!(again, carried);
    // Parked, then woken.
    hold.park(&x);
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    assert_eq!(inherited(&hold), Some(carried));
    assert_eq!(a.pending.local_head(&key), None, "transferred to the hold");
    assert_eq!(hold.release().await, LeaseReturn::Released);
    // Released as an idle actor is: the entry ends with it.
    assert_eq!(a.pending.local_head(&key), None);
}

/// A store that answers one read of an ownership record, or of the lease of b, from an
/// earlier copy of the bucket.
#[derive(Debug)]
struct StaleOnce {
    inner: Arc<dyn ObjectStore>,
    earlier: Mutex<Option<Arc<dyn ObjectStore>>>,
}

impl std::fmt::Display for StaleOnce {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "StaleOnce({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for StaleOnce {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &StorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let key = location.as_ref();
        if key.starts_with("state/t/default/owners/") || key == "nodes/b" {
            let earlier = self.earlier.lock().unwrap().take();
            if let Some(earlier) = earlier {
                return earlier.get_opts(location, options).await;
            }
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// #800: an acquisition reads an ownership record as it was before the hold
/// that just ended here (one generation back, or none at all) while that
/// hold's release is pending. Its write conflicts. It gets no hold, not even
/// the ended one's own record, which one generation back is byte for byte
/// what it tried to write; the evidence stays, and the next acquisition
/// carries it. So too for a hold that ended unverified, which leaves no
/// evidence: its record taken for a landing would be released under a live
/// hold, and another node would own the actor beside it.
#[tokio::test]
async fn a_stale_read_of_the_record_costs_no_local_evidence() {
    use object_store::ObjectStoreExt as _;
    use wasmkeep_cluster::recorded_head::Position;
    for (back, verified) in [(true, true), (false, true), (true, false), (false, false)] {
        let gate = quiet_gate();
        let stale = Arc::new(StaleOnce {
            inner: Arc::clone(&gate) as Arc<dyn ObjectStore>,
            earlier: Mutex::new(None),
        });
        let store: Arc<dyn ObjectStore> = Arc::clone(&stale) as Arc<dyn ObjectStore>;
        let a = stall_tolerant_node("a", &store);
        a.identity().await.unwrap();
        wait_lease_valid(&a).await;
        let x = ActorAddress::new("t", "c", "x").unwrap();
        let key = a.owner_key(&x);
        drop(LeaseHold::acquire(&a, &x).await.unwrap());
        assert!(a.releases_done(Duration::from_secs(5)).await);
        let earlier: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        if back {
            let at = a.location(&key);
            let body = gate.inner.get(&at).await.unwrap().bytes().await.unwrap();
            earlier.put(&at, body.into()).await.unwrap();
        }
        // The hold that acknowledges, ended, its release refused.
        let hold = LeaseHold::acquire(&a, &x).await.unwrap();
        let generation = hold.generation().unwrap();
        let head = Position::Known {
            generation,
            txid: 3,
            checksum: 9,
        };
        if verified {
            hold.view().verify(Position::Empty).unwrap();
            hold.view().acknowledge(Some(head)).unwrap();
        }
        gate.refuse_owner_releases
            .store(true, std::sync::atomic::Ordering::SeqCst);
        drop(hold);
        *stale.earlier.lock().unwrap() = Some(earlier);
        assert!(
            matches!(
                LeaseHold::acquire(&a, &x).await,
                Err(OwnershipError::Unavailable(_))
            ),
            "one generation back: {back}, verified: {verified}"
        );
        assert!(stale.earlier.lock().unwrap().is_none(), "read stale");
        assert_eq!(a.pending.local_head(&key).is_some(), verified);
        let hold = LeaseHold::acquire(&a, &x).await.unwrap();
        assert_eq!(hold.generation(), Some(generation + 1));
        if !verified {
            assert_eq!(hold.view().inherited(), None);
            continue;
        }
        let carried = hold.view().inherited().expect("the evidence is carried");
        assert_eq!((carried.head, carried.set_at), (head, generation));
        assert_eq!(a.pending.local_head(&key), None, "transferred to the hold");
        // Ended at once, it leaves its own.
        a.pending.end_all(true);
        assert_eq!(a.pending.local_head(&key), Some(carried));
    }
}

/// #800: a hold that ended unverified leaves no evidence, and its record is
/// refused all the same: taken for a landing, it would be released under a
/// live hold, and node `b` would own the actor beside `a`. Here `b` gets the
/// actor once that release lands, and `a` holds nothing.
#[tokio::test]
async fn a_stale_read_after_an_unverified_hold_never_gives_two_owners() {
    use object_store::ObjectStoreExt as _;
    let gate = quiet_gate();
    let stale = Arc::new(StaleOnce {
        inner: Arc::clone(&gate) as Arc<dyn ObjectStore>,
        earlier: Mutex::new(None),
    });
    let store: Arc<dyn ObjectStore> = Arc::clone(&stale) as Arc<dyn ObjectStore>;
    let (a, b) = (
        stall_tolerant_node("a", &store),
        stall_tolerant_node("b", &store),
    );
    for node in [&a, &b] {
        node.identity().await.unwrap();
        wait_lease_valid(node).await;
    }
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let at = a.location(&a.owner_key(&x));
    drop(LeaseHold::acquire(&a, &x).await.unwrap());
    assert!(a.releases_done(Duration::from_secs(5)).await);
    let earlier: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let body = gate.inner.get(&at).await.unwrap().bytes().await.unwrap();
    earlier.put(&at, body.into()).await.unwrap();
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let generation = hold.generation().unwrap();
    let seq = std::sync::atomic::Ordering::SeqCst;
    gate.refuse_owner_releases.store(true, seq);
    drop(hold);
    *stale.earlier.lock().unwrap() = Some(earlier);
    let again = LeaseHold::acquire(&a, &x).await;
    gate.refuse_owner_releases.store(false, seq);
    assert!(a.releases_done(Duration::from_secs(10)).await);
    let other = LeaseHold::acquire(&b, &x).await.unwrap();
    assert_eq!(other.generation(), Some(generation + 1));
    assert!(other.is_valid());
    assert!(
        !again.is_ok_and(|hold| hold.is_valid()),
        "two owners: a at {generation}, b above it"
    );
    assert_eq!(a.owners.own_kept(), 0, "released: nothing kept");
}

/// What a node keeps of the generations it held (#800) goes with the hold,
/// also when no release is answered: a removal's mark replaced the record,
/// or the release was given up over a record it cannot read.
#[tokio::test]
async fn the_generations_a_node_keeps_go_with_its_holds() {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    for i in 0..5 {
        let x = ActorAddress::new("t", "c", format!("removed-{i}")).unwrap();
        let hold = LeaseHold::acquire(&a, &x).await.unwrap();
        assert_eq!(a.owners.own_kept(), 1, "held");
        let (hold, epoch) = hold.take_for_removal().unwrap();
        a.run_removal(&x, &hold, epoch, &[], None).await.unwrap();
        a.removal_ended(&hold);
        assert_eq!(a.owners.own_kept(), 0, "removed");
    }
    let x = ActorAddress::new("t", "c", "unreadable").unwrap();
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    store
        .put(&a.location(&a.owner_key(&x)), b"?".to_vec().into())
        .await
        .unwrap();
    drop(hold);
    let started = std::time::Instant::now();
    while a.owners.own_kept() > 0 {
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "kept for a release given up"
        );
        a.retry_pending().await;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(a.nothing_pending());
}

/// #800: nor is anything kept for a parked hold that is forgotten with no
/// release: its record read again and found another's, or met by a wake that
/// finds another holder.
#[tokio::test]
async fn a_parked_hold_forgotten_leaves_no_generation_kept() {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let (a, b) = (
        stall_tolerant_node("a", &store),
        stall_tolerant_node("b", &store),
    );
    for node in [&a, &b] {
        node.identity().await.unwrap();
        wait_lease_valid(node).await;
    }
    let instance = b.membership.instance().unwrap().to_owned();
    for wakes in [false, true] {
        let x = ActorAddress::new("t", "c", format!("x-{wakes}")).unwrap();
        let hold = LeaseHold::acquire(&a, &x).await.unwrap();
        let generation = hold.generation().unwrap();
        hold.park(&x);
        assert_eq!(a.owners.own_kept(), 1, "parked: its release is to come");
        let theirs = wasmkeep_cluster::node_lease::OwnerRecord {
            holder: Some(("b".into(), instance.clone())),
            generation: generation + 1,
            recorded: None,
        };
        store
            .put(&a.location(&a.owner_key(&x)), theirs.encode().into())
            .await
            .unwrap();
        if wakes {
            assert!(matches!(
                LeaseHold::acquire(&a, &x).await,
                Err(OwnershipError::NotOwner { .. })
            ));
        } else {
            a.drop_parked_if_stale(&x, generation).await;
        }
        assert!(!a.is_parked(&x));
        assert_eq!(a.owners.own_kept(), 0, "by a wake: {wakes}");
    }
}

/// The app's upgrade floor, read before the first lease write: above this
/// binary's minor version, the start stops with both versions named and
/// no lease written; unreadable, it refuses to start; at or below this
/// version, or absent, the node starts as before.
#[tokio::test]
async fn a_floor_above_this_version_stops_the_start() {
    use wasmkeep_cluster::app_format::floor::{self, Minor};
    let this: Minor = wasmkeep_cluster::upgrade::this_minor().unwrap();
    let key = StorePath::from(floor::key("", "t", "default"));
    let above = Minor {
        minor: this.minor + 1,
        ..this
    };
    let refused = async |body: Vec<u8>| {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        store.put(&key, body.into()).await.unwrap();
        let a = fast_node("a", &store);
        let why = a.identity().await.unwrap_err();
        assert!(
            matches!(
                store.head(&StorePath::from("nodes/a")).await,
                Err(object_store::Error::NotFound { .. })
            ),
            "no lease written"
        );
        why
    };
    let why = refused(floor::encode(above)).await;
    assert!(
        why.contains(&above.to_string()) && why.contains(&this.to_string()),
        "{why}"
    );
    let why = refused(b"wasmkeep-floor 1\nnine\n".to_vec()).await;
    assert!(
        why.contains("unreadable") && why.contains("formats/t/default/floor"),
        "{why}"
    );
    // Written while the node is in its start check (ttl plus grace, 1.2 s,
    // before its first write): the read after the first write stops it,
    // and its lease is left `released`.
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = fast_node("a", &store);
    tokio::time::sleep(Duration::from_millis(400)).await;
    store.put(&key, floor::encode(above).into()).await.unwrap();
    let why = a.identity().await.unwrap_err();
    assert!(why.contains(&above.to_string()), "{why}");
    let lease = store
        .get(&StorePath::from("nodes/a"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(
        wasmkeep_cluster::node_lease::NodeLeaseObject::decode(&lease).map(|o| o.state),
        Some(wasmkeep_cluster::node_lease::NodeState::Released)
    );
    for body in [Some(floor::encode(this)), None] {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        if let Some(body) = body {
            store.put(&key, body.into()).await.unwrap();
        }
        let a = fast_node("a", &store);
        a.identity().await.unwrap();
        wait_lease_valid(&a).await;
    }
}

/// The floor read after the first lease write refuses only on an answer.
/// With no answer (the floor's reads hang for 7 s, seven lease ttls), the
/// node stays checking, keeps its lease renewed, and reads again: it
/// starts once the bucket answers. After a first write whose answer was
/// lost and adopted, the read is still made, and a floor written during
/// the start check stops the node. A stop while the read waits releases
/// the lease.
#[tokio::test]
async fn the_floor_read_after_the_first_write_waits_for_an_answer() {
    use wasmkeep_cluster::app_format::floor::{self, Minor};
    use wasmkeep_cluster::node_lease::{NodeLeaseObject, NodeState};
    let this: Minor = wasmkeep_cluster::upgrade::this_minor().unwrap();
    let key = StorePath::from(floor::key("", "t", "default"));
    let above = Minor {
        minor: this.minor + 1,
        ..this
    };
    let lease_of = async |store: &SlowNodeReads| {
        let got = store.inner.get(&StorePath::from("nodes/a")).await.ok()?;
        NodeLeaseObject::decode(&got.bytes().await.unwrap())
    };
    // A 7 s blip of the floor's reads, from within the start check.
    let slow = Arc::new(SlowNodeReads::default());
    let a = fast_node("a", &(Arc::clone(&slow) as Arc<dyn ObjectStore>));
    tokio::time::sleep(Duration::from_millis(400)).await;
    *slow.hang.lock().unwrap() = Some(key.as_ref().to_owned());
    tokio::time::sleep(Duration::from_secs(3)).await;
    let first = lease_of(&slow).await.expect("the first write landed");
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(*a.identity.borrow(), Identity::Checking, "not refused");
    let later = lease_of(&slow).await.unwrap();
    assert_eq!(later.state, NodeState::Live);
    assert!(
        later.written_at_ms > first.written_at_ms,
        "renewed meanwhile"
    );
    *slow.hang.lock().unwrap() = None;
    tokio::time::timeout(Duration::from_secs(5), a.identity())
        .await
        .unwrap()
        .unwrap();
    // The first write's answer is lost (it is adopted), and a floor above
    // is written during the start check: still read, still refused.
    let slow = Arc::new(SlowNodeReads::default());
    *slow.lose_put_reply.lock().unwrap() = Some("nodes/a".to_owned());
    let a = fast_node("a", &(Arc::clone(&slow) as Arc<dyn ObjectStore>));
    tokio::time::sleep(Duration::from_millis(400)).await;
    slow.inner
        .put(&key, floor::encode(above).into())
        .await
        .unwrap();
    let why = a.identity().await.unwrap_err();
    assert!(why.contains(&above.to_string()), "{why}");
    assert!(
        slow.lose_put_reply.lock().unwrap().is_none(),
        "the reply was lost"
    );
    assert_eq!(
        lease_of(&slow).await.map(|o| o.state),
        Some(NodeState::Released)
    );
    // A stop while the read waits: the lease is released.
    let slow = Arc::new(SlowNodeReads::default());
    let a = fast_node("a", &(Arc::clone(&slow) as Arc<dyn ObjectStore>));
    tokio::time::sleep(Duration::from_millis(400)).await;
    *slow.hang.lock().unwrap() = Some(key.as_ref().to_owned());
    while lease_of(&slow).await.is_none() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(a.stop_node_lease(a.node_lease_stop_limit()).await);
    assert_eq!(
        lease_of(&slow).await.map(|o| o.state),
        Some(NodeState::Released)
    );
    assert_eq!(*a.identity.borrow(), Identity::Checking);
}

/// ADR 0035, section 5: the app's format setting. Unreadable, it fails
/// closed without writing a record; absent, records are version 1;
/// enabled, version 2 (an acquisition over nothing carries no evidence).
#[tokio::test]
async fn the_app_format_setting_decides_the_record_version() {
    use wasmkeep_cluster::app_format;
    use wasmkeep_cluster::recorded_head::RecordedHead;
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let record = a.location(&a.owner_key(&x));
    let setting = StorePath::from(app_format::key("", "t", "default"));
    store
        .put(&setting, b"wasmkeep-recorded-head 9\n".to_vec().into())
        .await
        .unwrap();
    a.validity.bump_epoch();
    let got = LeaseHold::acquire(&a, &x).await;
    assert!(
        matches!(&got, Err(OwnershipError::Broken(why)) if why.contains("setting")),
        "{:?}",
        got.as_ref().map(|_| ())
    );
    assert!(matches!(
        store.head(&record).await,
        Err(object_store::Error::NotFound { .. })
    ));
    // Absent: version 1.
    store.delete(&setting).await.unwrap();
    a.validity.bump_epoch();
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    assert_eq!(owner_record(&store, &a.owner_key(&x)).await.recorded, None);
    assert_eq!(hold.release().await, LeaseReturn::Released);
    // Enabled: the v1 record is converted, with no evidence.
    store
        .put(&setting, app_format::ENABLED_BODY.to_vec().into())
        .await
        .unwrap();
    a.validity.bump_epoch();
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    assert_eq!(
        owner_record(&store, &a.owner_key(&x)).await.recorded,
        Some(RecordedHead::UNKNOWN)
    );
    drop(hold);
}

/// A bucket that holds the answer of the next read of an app's format
/// setting, once armed, as it was when asked, until let go.
#[derive(Debug)]
struct SlowSetting {
    inner: Arc<dyn ObjectStore>,
    /// Or of another object: how its key ends.
    of: &'static str,
    /// How often it was read, and whether that fails.
    reads: std::sync::atomic::AtomicU32,
    fails: std::sync::atomic::AtomicBool,
    armed: std::sync::atomic::AtomicBool,
    asked: tokio::sync::Notify,
    let_go: tokio::sync::Notify,
}

impl SlowSetting {
    fn of(of: &'static str) -> Self {
        Self {
            inner: Arc::new(object_store::memory::InMemory::new()),
            of,
            reads: std::sync::atomic::AtomicU32::new(0),
            fails: std::sync::atomic::AtomicBool::new(false),
            armed: std::sync::atomic::AtomicBool::new(false),
            asked: tokio::sync::Notify::new(),
            let_go: tokio::sync::Notify::new(),
        }
    }
}

impl std::fmt::Display for SlowSetting {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SlowSetting")
    }
}

#[async_trait::async_trait]
impl ObjectStore for SlowSetting {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &StorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let answer = self.inner.get_opts(location, options).await;
        let setting = location.as_ref().ends_with(self.of);
        self.reads
            .fetch_add(u32::from(setting), std::sync::atomic::Ordering::SeqCst);
        if setting && self.fails.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(object_store::Error::Generic {
                store: "slow",
                source: "no answer".into(),
            });
        }
        if setting && self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
            self.asked.notify_one();
            self.let_go.notified().await;
        }
        answer
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A read of the format setting that answers after one asked later did:
/// its older answer replaces neither the newer one nor the format this node
/// writes. In the same lease epoch it gives the newer one; overtaken by a
/// lapse, none.
#[tokio::test]
async fn an_older_answer_does_not_replace_the_format_read_since() {
    use wasmkeep_cluster::app_format;
    for lapse in [false, true] {
        let slow = Arc::new(SlowSetting::of("/recorded-head"));
        let store: Arc<dyn ObjectStore> = slow.clone();
        let a = stall_tolerant_node("a", &store);
        a.identity().await.unwrap();
        wait_lease_valid(&a).await;
        slow.armed.store(true, std::sync::atomic::Ordering::SeqCst);
        let early = tokio::spawn({
            let a = Arc::clone(&a);
            async move { a.records_heads().await }
        });
        // Its answer, held: no setting.
        slow.asked.notified().await;
        store
            .put(
                &StorePath::from(app_format::key("", "t", "default")),
                app_format::ENABLED_BODY.to_vec().into(),
            )
            .await
            .unwrap();
        if lapse {
            a.validity.bump_epoch();
        }
        assert!(a.records_heads().await.unwrap());
        slow.let_go.notify_one();
        let early = early.await.unwrap();
        if lapse {
            assert!(
                matches!(&early, Err(OwnershipError::Unavailable(why)) if why.contains("lapsed")),
                "{early:?}"
            );
        } else {
            assert!(matches!(early, Ok(true)), "{early:?}");
        }
        assert!(a.owners.recorded_head(), "{lapse}: the older format");
        assert!(a.records_heads().await.unwrap(), "{lapse}");
    }
}

/// A node whose app's records carry no head reads the setting again once for each change of
/// `control/changed`, not at each look at that. One that does not know it, and has taken
/// nothing, leaves it to its first acquisition.
#[tokio::test]
async fn the_format_setting_is_read_once_a_change_of_the_marker() {
    use std::sync::atomic::Ordering::SeqCst;
    let counted = Arc::new(SlowSetting::of("/recorded-head"));
    let store: Arc<dyn ObjectStore> = counted.clone();
    let mut config = ClusterConfig::over_one_client("a", "http://a", store);
    let release = wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;
    config.version = Some(format!("{release}.0"));
    // No look of its own in this time.
    config.heartbeat = Duration::from_secs(3);
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    let marker = |n: u8| Some(vec![n]);
    let mut with = None;
    a.follow_format(Some(&marker(0)), &mut with).await;
    assert_eq!(counted.reads.load(SeqCst), 0);
    assert!(!a.records_heads().await.unwrap());
    let before = counted.reads.load(SeqCst);
    for (change, looks) in [(1, 3), (2, 2)] {
        for _ in 0..looks {
            a.follow_format(Some(&marker(change)), &mut with).await;
        }
        let read = counted.reads.load(SeqCst) - before;
        assert_eq!(read, u32::from(change));
    }
}

#[tokio::test(start_paused = true)]
async fn a_shared_control_marker_switches_each_apps_own_format() {
    use std::sync::atomic::Ordering::Relaxed;
    use wasmkeep_cluster::app_format::{self, floor};

    let store = Arc::new(SlowNodeReads::default());
    let process = NodeProcess::new();
    // Existing apps, finalized without heads. A new app enables them at birth.
    let ids = ["shop", "blog", "mail"];
    let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
    for id in ids {
        let key = StorePath::from(floor::key("", "t", id));
        store
            .inner
            .put(&key, floor::encode(this).into())
            .await
            .unwrap();
    }
    let [shop, blog, mail] = ids.map(|id| idle_app(&store, &process, id));
    let period = super::DEFAULT_HEARTBEAT;
    tokio::time::sleep(period).await;
    for app in [&shop, &blog, &mail] {
        assert!(!app.records_heads().await.unwrap());
    }

    // Two switches under one announcement. At least one must follow a
    // sibling's GET, even if its own listing of intents fails.
    for app in [&shop, &blog] {
        store
            .inner
            .put(
                &StorePath::from(app_format::key_of(&app.root)),
                app_format::ENABLED_BODY.to_vec().into(),
            )
            .await
            .unwrap();
    }
    control::announce(&shop.control_keys, "switched")
        .await
        .unwrap();
    *store.fail_list.lock().unwrap() = Some("state/t/blog/moves".into());
    *store.fail.lock().unwrap() = Some(control::CHANGED.into());
    store.marker_gets.store(0, Relaxed);
    tokio::time::sleep(period).await;
    assert!(store.marker_gets.load(Relaxed) > 0);
    assert!(!shop.has_switched() && !blog.has_switched());

    // No second announcement. The first successful poll must suffice.
    *store.fail.lock().unwrap() = None;
    store.marker_gets.store(0, Relaxed);
    tokio::time::sleep(period).await;
    assert_eq!(store.marker_gets.load(Relaxed), 1);
    assert!(shop.has_switched() && blog.has_switched());
    assert!(!mail.has_switched());
}

/// The setting is read while an actor's record is on its way without a head. The node does not
/// say meanwhile that it goes by the records alone: it is about to hold that actor.
#[tokio::test(start_paused = true)]
async fn an_acquisition_on_its_way_without_a_head_holds_back_the_word() {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use wasmkeep_cluster::app_format;
    let bucket: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    // An app from before the setting: a new one is born with it.
    let release = wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;
    let floor = StorePath::from(app_format::floor::key("", "t", "default"));
    let body = app_format::floor::encode(release);
    bucket.put(&floor, body.into()).await.unwrap();
    let slow = ThrottleConfig {
        wait_get_per_call: Duration::from_millis(10),
        wait_put_per_call: Duration::from_secs(1),
        ..Default::default()
    };
    let slow = Arc::new(ThrottledStore::new(Arc::clone(&bucket), slow));
    let mut config = ClusterConfig::over_one_client("a", "http://a", slow);
    config.version = Some(format!("{release}.0"));
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    a.identity().await.unwrap();
    while !a.node_lease_valid() {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let address = ActorAddress::new("t", "c", "x").unwrap();
    let takes = tokio::spawn({
        let (a, address) = (Arc::clone(&a), address.clone());
        async move { LeaseHold::acquire(&a, &address).await }
    });
    // The seed of its first generation is written before the record.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let setting = StorePath::from(app_format::key("", "t", "default"));
    let body = app_format::ENABLED_BODY.to_vec();
    bucket.put(&setting, body.into()).await.unwrap();
    let marker = Some(b"changed".to_vec());
    assert!(!a.has_switched() && !a.records_heads_alone());
    a.follow_format(Some(&marker), &mut None).await;
    assert!(a.has_switched() && !takes.is_finished());
    assert!(
        !a.records_heads_alone(),
        "said while the record is on its way"
    );
    let held = takes.await.unwrap().unwrap();
    assert!(a.is_without_head(&address) && !a.records_heads_alone());
    assert_eq!(held.release().await, LeaseReturn::Released);
    assert!(a.records_heads_alone());
}

/// What a record carries as its idle origin is read once for each version of it, by every
/// expiry pass after it: not again until it is another, and again after a read that failed.
#[tokio::test]
async fn a_carried_idle_origin_is_read_once_a_version() {
    use wasmkeep_cluster::app_format;
    use wasmkeep_cluster::recorded_head::RecordedHead;
    let counted = Arc::new(SlowSetting::of("/owners/c/x"));
    let store: Arc<dyn ObjectStore> = counted.clone();
    let setting = StorePath::from(app_format::key("", "t", "default"));
    let body = app_format::ENABLED_BODY.to_vec();
    store.put(&setting, body.into()).await.unwrap();
    let a = stall_tolerant_node("a", &store);
    assert!(a.records_heads().await.unwrap());
    let address = ActorAddress::new("t", "c", "x").unwrap();
    let key = a.location(&a.owner_key(&address));
    let write = async |since: u64| {
        let record = wasmkeep_cluster::node_lease::OwnerRecord {
            holder: None,
            generation: 3,
            recorded: Some(RecordedHead {
                idle_since_ms: Some(since),
                ..RecordedHead::UNKNOWN
            }),
        };
        let put = store.put(&key, record.encode().into()).await.unwrap();
        put.e_tag.unwrap()
    };
    let reads = || counted.reads.load(std::sync::atomic::Ordering::SeqCst);
    let first = write(1_234).await;
    assert_eq!(a.carried_idle_since(&address, &first).await, None);
    assert_eq!(reads(), 0, "nobody judged it here");
    a.note_judged(&address);
    for _ in 0..3 {
        assert_eq!(a.carried_idle_since(&address, &first).await, Some(1_234));
    }
    assert_eq!(reads(), 1);
    // Written since it was listed: true now, and not remembered for what was listed.
    let second = write(5_678).await;
    let third = write(9_012).await;
    assert_eq!(a.carried_idle_since(&address, &second).await, Some(9_012));
    assert_eq!(a.carried_idle_since(&address, &second).await, Some(9_012));
    assert_eq!(reads(), 3);
    counted
        .fails
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(a.carried_idle_since(&address, &third).await, None);
    counted
        .fails
        .store(false, std::sync::atomic::Ordering::SeqCst);
    for _ in 0..3 {
        assert_eq!(a.carried_idle_since(&address, &third).await, Some(9_012));
    }
    assert_eq!(reads(), 5);
}

/// A bucket whose listings leave out history keys written while `lag` is
/// on (a LIST that lags its PUTs), until `reveal`.
#[derive(Debug)]
struct LaggingList {
    inner: Arc<dyn ObjectStore>,
    fail_move_deletes: std::sync::atomic::AtomicBool,
    fail_move_gets: std::sync::atomic::AtomicBool,
    move_modified_ms: u64,
    move_list_gate: Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
    lag: std::sync::atomic::AtomicBool,
    hidden: Mutex<std::collections::BTreeSet<String>>,
    lists: std::sync::atomic::AtomicU64,
    /// Each history listing waits this long before it answers (ms).
    slow_lists_ms: std::sync::atomic::AtomicU64,
}

impl LaggingList {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(object_store::memory::InMemory::new()),
            fail_move_deletes: std::sync::atomic::AtomicBool::new(false),
            fail_move_gets: std::sync::atomic::AtomicBool::new(false),
            move_modified_ms: now_ms() / 1_000 * 1_000,
            move_list_gate: Mutex::default(),
            lag: std::sync::atomic::AtomicBool::new(false),
            hidden: Mutex::default(),
            lists: std::sync::atomic::AtomicU64::new(0),
            slow_lists_ms: std::sync::atomic::AtomicU64::new(0),
        })
    }

    fn reveal(&self) {
        self.hidden.lock().unwrap().clear();
    }
}

impl std::fmt::Display for LaggingList {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "LaggingList")
    }
}

#[async_trait::async_trait]
impl ObjectStore for LaggingList {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if self.lag.load(std::sync::atomic::Ordering::SeqCst)
            && location.as_ref().contains("/actors/")
        {
            self.hidden
                .lock()
                .unwrap()
                .insert(location.as_ref().to_owned());
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &StorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if location.as_ref().contains("/moves/")
            && self
                .fail_move_gets
                .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(object_store::Error::Generic {
                store: "test",
                source: "read refused".into(),
            });
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
        use futures_util::StreamExt as _;
        let refuse = self
            .fail_move_deletes
            .load(std::sync::atomic::Ordering::SeqCst);
        let locations = locations
            .map(move |location| {
                if refuse
                    && location
                        .as_ref()
                        .is_ok_and(|p| p.as_ref().contains("/moves/"))
                {
                    Err(object_store::Error::Generic {
                        store: "test",
                        source: "move delete refused".into(),
                    })
                } else {
                    location
                }
            })
            .boxed();
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        use futures_util::StreamExt as _;
        if prefix.is_some_and(|p| p.as_ref().ends_with("/moves")) {
            use futures_util::TryStreamExt as _;
            let gate = self.move_list_gate.lock().unwrap().take();
            let at = self.move_modified_ms;
            let listed = self.inner.list(prefix);
            return futures_util::stream::once(async move {
                let snapshot: Vec<_> = listed
                    .map_ok(|mut meta| {
                        meta.last_modified =
                            (std::time::UNIX_EPOCH + Duration::from_millis(at)).into();
                        meta
                    })
                    .collect()
                    .await;
                if let Some((started, resume)) = gate {
                    started.notify_one();
                    resume.notified().await;
                }
                futures_util::stream::iter(snapshot)
            })
            .flatten()
            .boxed();
        }
        let history = prefix.is_some_and(|p| p.as_ref().contains("/actors/"));
        if history {
            self.lists.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        let hidden = self.hidden.lock().unwrap().clone();
        let slow = if history {
            self.slow_lists_ms.load(std::sync::atomic::Ordering::SeqCst)
        } else {
            0
        };
        let listed = self.inner.list(prefix).filter(move |m| {
            let keep = m
                .as_ref()
                .map_or(true, |m| !hidden.contains(m.location.as_ref()));
            std::future::ready(keep)
        });
        futures_util::stream::once(async move {
            tokio::time::sleep(Duration::from_millis(slow)).await;
            listed
        })
        .flatten()
        .boxed()
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// ADR 0035, sections 1 and 3, the bug itself: with the recorded-head
/// format enabled, a release records its head in a version 2 record; a
/// node whose listing still hides that history refuses to activate (503,
/// after the bounded re-list) instead of restoring an older head, and
/// activates once the history is visible.
#[tokio::test]
async fn a_lagging_listing_cannot_hide_a_recorded_head() {
    use crate::replica::{Replica, ReplicaError, SnapshotKind};
    use wasmkeep_cluster::app_format;
    use wasmkeep_cluster::recorded_head::{Completeness, Position};
    use wasmkeep_storage::{Storage, StorageConfig};
    let lagging = LaggingList::new();
    let store: Arc<dyn ObjectStore> = Arc::clone(&lagging) as Arc<dyn ObjectStore>;
    store
        .put(
            &StorePath::from(app_format::key("", "t", "default")),
            app_format::ENABLED_BODY.to_vec().into(),
        )
        .await
        .unwrap();
    // The restore below re-lists for up to 15 s under one hold.
    let a = stall_tolerant_node("a", &store);
    let b = stall_tolerant_node("b", &store);
    for n in [&a, &b] {
        n.identity().await.unwrap();
        wait_lease_valid(n).await;
    }
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let key = a.owner_key(&x);
    let storage_in = |dir: &std::path::Path| {
        Storage::new(
            StorageConfig::new(dir),
            crate::state_dir(&StateRoot::new("", "t", "default")),
        )
    };
    let a_dir = tempfile::tempdir().unwrap();
    let storage = storage_in(a_dir.path());
    // a writes a first snapshot (visible), then a segment the listing
    // hides, and releases.
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let generation = hold.generation().unwrap();
    let mut replica = Replica::restore(
        &a,
        &x,
        hold.view(),
        generation,
        storage.db_path("c", "x"),
        1 << 30,
    )
    .await
    .unwrap();
    let mut db = storage.open("c", "x").unwrap();
    db.exec("CREATE TABLE t(v)", &[]).unwrap();
    db.start_capture().unwrap();
    let all = db.snapshot().unwrap();
    replica
        .ship_snapshot(&all, SnapshotKind::First)
        .await
        .unwrap();
    lagging.lag.store(true, std::sync::atomic::Ordering::SeqCst);
    db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
    replica
        .ship(&db.take_changes().unwrap().unwrap())
        .await
        .unwrap();
    let h = replica.verified_head();
    drop((db, replica));
    assert_eq!(hold.release().await, LeaseReturn::Released);
    let record = owner_record(&store, &key).await;
    let recorded = record.recorded.expect("a version 2 record");
    assert_eq!(recorded.head, h);
    assert_eq!(recorded.set_at, generation);
    assert_eq!(recorded.completeness, Completeness::Complete);

    // b's listing misses the segment: no activation from the older head.
    let b_dir = tempfile::tempdir().unwrap();
    let hold = LeaseHold::acquire(&b, &x).await.unwrap();
    let floor = hold.view().inherited().expect("the record's floor");
    assert_eq!(floor.head, h);
    let lists = lagging.lists.load(std::sync::atomic::Ordering::SeqCst);
    let started = std::time::Instant::now();
    let refused = Replica::restore(
        &b,
        &x,
        hold.view(),
        hold.generation().unwrap(),
        storage_in(b_dir.path()).db_path("c", "x"),
        1 << 30,
    )
    .await;
    assert!(
        matches!(refused, Err(ReplicaError::Visibility(_))),
        "{:?}",
        refused.err()
    );
    let listed = lagging.lists.load(std::sync::atomic::Ordering::SeqCst) - lists;
    assert!((2..=10).contains(&listed), "{listed} listings");
    assert!(started.elapsed() < Duration::from_secs(16));
    // Given up, the floor intact in the record.
    drop(hold);
    assert!(b.releases_done(Duration::from_secs(5)).await);
    let after = owner_record(&store, &key).await;
    assert_eq!(after.recorded.map(|r| r.head), Some(h));
    assert!(matches!(h, Position::Known { .. }));

    // Visible now: b activates at H.
    lagging.reveal();
    b.pending.clear_cooldown(&key);
    let hold = LeaseHold::acquire(&b, &x).await.unwrap();
    let restored = Replica::restore(
        &b,
        &x,
        hold.view(),
        hold.generation().unwrap(),
        storage_in(b_dir.path()).db_path("c", "x"),
        1 << 30,
    )
    .await
    .unwrap();
    assert_eq!(restored.verified_head(), h);
}

/// ADR 0035, section 6 (simulation case 13 on the real code): a
/// replacement (`actor restore` writes past content as a reset at the
/// live head's txid + 1, as does `delete-self`) is what the release
/// records, never the historical source position; a listing that hides
/// the replacement refuses activation rather than serve the older state.
#[tokio::test]
async fn a_replacement_is_the_recorded_head() {
    use crate::replica::{Replica, ReplicaError, SnapshotKind};
    use wasmkeep_cluster::app_format;
    use wasmkeep_cluster::recorded_head::Position;
    use wasmkeep_storage::{Storage, StorageConfig};
    let lagging = LaggingList::new();
    let store: Arc<dyn ObjectStore> = Arc::clone(&lagging) as Arc<dyn ObjectStore>;
    store
        .put(
            &StorePath::from(app_format::key("", "t", "default")),
            app_format::ENABLED_BODY.to_vec().into(),
        )
        .await
        .unwrap();
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let key = a.owner_key(&x);
    let storage_in = |dir: &std::path::Path| {
        Storage::new(
            StorageConfig::new(dir),
            crate::state_dir(&StateRoot::new("", "t", "default")),
        )
    };
    let dir = tempfile::tempdir().unwrap();
    let storage = storage_in(dir.path());
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let mut replica = Replica::restore(
        &a,
        &x,
        hold.view(),
        hold.generation().unwrap(),
        storage.db_path("c", "x"),
        1 << 30,
    )
    .await
    .unwrap();
    let mut db = storage.open("c", "x").unwrap();
    db.exec("CREATE TABLE t(v)", &[]).unwrap();
    db.start_capture().unwrap();
    replica
        .ship_snapshot(&db.snapshot().unwrap(), SnapshotKind::First)
        .await
        .unwrap();
    db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
    replica
        .ship(&db.take_changes().unwrap().unwrap())
        .await
        .unwrap();
    let source = replica.verified_head();
    db.exec("INSERT INTO t VALUES (2)", &[]).unwrap();
    replica
        .ship(&db.take_changes().unwrap().unwrap())
        .await
        .unwrap();
    // The replacement, hidden from listings: past content as a new write.
    lagging.lag.store(true, std::sync::atomic::Ordering::SeqCst);
    db.exec("DELETE FROM t WHERE v = 2", &[]).unwrap();
    let _ = db.take_changes().unwrap();
    replica.ship_reset(db.snapshot().unwrap()).await.unwrap();
    let replaced = replica.verified_head();
    assert!(
        matches!((source, replaced), (Position::Known { txid: s, .. }, Position::Known { txid: r, .. }) if r == s + 2),
        "{source:?} then {replaced:?}"
    );
    drop((db, replica));
    assert_eq!(hold.release().await, LeaseReturn::Released);
    assert_eq!(
        owner_record(&store, &key).await.recorded.map(|r| r.head),
        Some(replaced)
    );
    // A listing without the replacement shows the pre-replacement head:
    // refused, not activated.
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let other = tempfile::tempdir().unwrap();
    let refused = Replica::restore(
        &a,
        &x,
        hold.view(),
        hold.generation().unwrap(),
        storage_in(other.path()).db_path("c", "x"),
        1 << 30,
    )
    .await;
    assert!(
        matches!(refused, Err(ReplicaError::Visibility(_))),
        "{:?}",
        refused.err()
    );
}

/// ADR 0035, section 3, simulation case 5 on the real code: liveness after
/// collection on a strongly consistent bucket. A releases H (stamped g1);
/// B inherits it, verifies, writes, snapshots at P and collects every
/// object below P, H's included, then crashes (its record held, a lower
/// bound H stamped g1). A fresh node must activate from P: P's generation
/// is above the stamp, so it proves H though H's object is gone.
#[tokio::test]
async fn a_floor_collected_away_is_proven_by_a_later_generation() {
    use crate::replica::{Replica, SnapshotKind};
    use futures_util::StreamExt as _;
    use wasmkeep_cluster::app_format;
    use wasmkeep_cluster::node_lease::OwnerRecord;
    use wasmkeep_cluster::recorded_head::Completeness;
    use wasmkeep_storage::{Storage, StorageConfig};
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    store
        .put(
            &StorePath::from(app_format::key("", "t", "default")),
            app_format::ENABLED_BODY.to_vec().into(),
        )
        .await
        .unwrap();
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let key = a.owner_key(&x);
    let storage_in = |dir: &std::path::Path| {
        Storage::new(
            StorageConfig::new(dir),
            crate::state_dir(&StateRoot::new("", "t", "default")),
        )
    };
    let dir = tempfile::tempdir().unwrap();
    let storage = storage_in(dir.path());
    let mut db = storage.open("c", "x").unwrap();
    busy_runner_stall();
    // g1: H.
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let g1 = hold.generation().unwrap();
    let mut replica = Replica::restore(&a, &x, hold.view(), g1, storage.db_path("c", "x"), 1 << 30)
        .await
        .unwrap();
    db.exec("CREATE TABLE t(v)", &[]).unwrap();
    db.start_capture().unwrap();
    replica
        .ship_snapshot(&db.snapshot().unwrap(), SnapshotKind::First)
        .await
        .unwrap();
    db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
    replica
        .ship(&db.take_changes().unwrap().unwrap())
        .await
        .unwrap();
    drop((db, replica));
    assert_eq!(hold.release().await, LeaseReturn::Released);
    // g2: B writes on, snapshots at P, collects below it.
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let g2 = hold.generation().unwrap();
    let floor = hold.view().inherited().unwrap();
    assert_eq!(floor.set_at, g1);
    let mut replica = Replica::restore(&a, &x, hold.view(), g2, storage.db_path("c", "x"), 1 << 30)
        .await
        .unwrap();
    let mut db = storage.open("c", "x").unwrap();
    db.start_capture().unwrap();
    for v in 2..5 {
        db.exec(&format!("INSERT INTO t VALUES ({v})"), &[])
            .unwrap();
        replica
            .ship(&db.take_changes().unwrap().unwrap())
            .await
            .unwrap();
    }
    replica
        .ship_snapshot(&db.snapshot().unwrap(), SnapshotKind::Periodic)
        .await
        .unwrap();
    let p = replica.head();
    let history = StorePath::from(format!("{}/", a.history_key(&x)));
    let listed: Vec<_> = store.list(Some(&history)).collect().await;
    let snapshot_p = format!("{:016x}-{:016x}.ltx", p.txid, p.generation);
    for meta in listed.into_iter().map(Result::unwrap) {
        if !meta.location.as_ref().ends_with(&snapshot_p) {
            store.delete(&meta.location).await.unwrap();
        }
    }
    drop((db, replica));
    // B crashes: its record stays held, a lower bound H stamped g1, and its
    // node is gone (this test forgets the hold and frees the record as a
    // fence would).
    std::mem::forget(hold);
    let crashed = OwnerRecord {
        holder: Some(("gone".into(), "dead".into())),
        generation: g2,
        recorded: Some(wasmkeep_cluster::local_heads::Requirement::stored(
            Some(floor),
            true,
            None,
        )),
    };
    assert_eq!(
        crashed.recorded.unwrap().completeness,
        Completeness::LowerBound
    );
    store
        .put(&a.location(&key), crashed.encode().into())
        .await
        .unwrap();
    let fenced = wasmkeep_cluster::node_lease::NodeLeaseObject {
        state: wasmkeep_cluster::node_lease::NodeState::Fenced,
        instance: Some("dead".into()),
        written_at_ms: 0,
    };
    store
        .put(&StorePath::from("nodes/gone"), fenced.encode().into())
        .await
        .unwrap();
    // A fresh node, no local evidence: it activates from P.
    let c = stall_tolerant_node("c", &store);
    c.identity().await.unwrap();
    wait_lease_valid(&c).await;
    let hold = LeaseHold::acquire(&c, &x).await.unwrap();
    let carried = hold.view().inherited().unwrap();
    assert_eq!((carried.head, carried.set_at), (floor.head, floor.set_at));
    assert_eq!(carried.completeness, Completeness::LowerBound);
    let other = tempfile::tempdir().unwrap();
    let restored = Replica::restore(
        &c,
        &x,
        hold.view(),
        hold.generation().unwrap(),
        storage_in(other.path()).db_path("c", "x"),
        1 << 30,
    )
    .await
    .unwrap();
    assert_eq!(restored.head(), p);
}

/// Review question on ADR 0035: the app string a real heartbeat carries
/// must match what the capability checks compare (`tenant/app` from the
/// node's state root). A node of the implicit app writes it empty.
#[tokio::test]
async fn heartbeats_name_the_app_the_capability_checks_compare() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = fast_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    tokio::time::sleep(Duration::from_millis(250)).await;
    let nodes = wasmkeep_cluster::membership::all_heartbeats(&a.control_keys)
        .await
        .unwrap();
    let me = nodes.iter().find(|n| n.id == "a").expect("a's heartbeat");
    let served = format!("{}/{}", a.root.tenant(), a.root.app());
    assert!(
        wasmkeep_cluster::membership::serves(me, &served),
        "heartbeat app {:?} vs {served:?}",
        me.app
    );
}

/// ADR 0035 follow-up S3: an idle expiry whose cycle is refused (its
/// restore cannot prove the floor) rewrites the record twice, acquire and
/// release; the record must keep the idle origin the expiry judged, as
/// `idle-since`, or a refused actor never ages into expiry again.
#[tokio::test]
async fn a_refused_expiry_cycle_keeps_the_idle_origin() {
    use wasmkeep_cluster::app_format;
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    store
        .put(
            &StorePath::from(app_format::key("", "t", "default")),
            app_format::ENABLED_BODY.to_vec().into(),
        )
        .await
        .unwrap();
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let key = a.owner_key(&x);
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    assert_eq!(hold.release().await, LeaseReturn::Released);
    assert_eq!(
        owner_record(&store, &key)
            .await
            .recorded
            .and_then(|r| r.idle_since_ms),
        None,
        "an ordinary release starts a new idle period"
    );
    // The expiry takes the record as listed, idle since 1234 by its
    // listed last-modified time, and its cycle ends without activation.
    let etag = store.head(&a.location(&key)).await.unwrap().e_tag.unwrap();
    let hold = LeaseHold::acquire_with(&a, &x, Some((etag.as_str(), 1_234)))
        .await
        .unwrap();
    assert_eq!(
        owner_record(&store, &key)
            .await
            .recorded
            .and_then(|r| r.idle_since_ms),
        Some(1_234),
        "carried by the expiry's acquisition"
    );
    assert_eq!(hold.release().await, LeaseReturn::Released);
    assert_eq!(
        owner_record(&store, &key)
            .await
            .recorded
            .and_then(|r| r.idle_since_ms),
        Some(1_234),
        "kept by the release of a hold never activated"
    );
}

/// ADR 0035 follow-up S4: a local file whose sidecar names the recorded
/// head but whose checksum is another (a database changed outside
/// replication) is not proof of a conflict in the bucket: it is set aside
/// and the history downloaded, which proves the floor.
#[tokio::test]
async fn a_conflicting_local_file_is_set_aside_and_downloaded() {
    use crate::replica::{Replica, SnapshotKind};
    use wasmkeep_cluster::app_format;
    use wasmkeep_storage::{Storage, StorageConfig};
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    store
        .put(
            &StorePath::from(app_format::key("", "t", "default")),
            app_format::ENABLED_BODY.to_vec().into(),
        )
        .await
        .unwrap();
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::new(
        StorageConfig::new(dir.path()),
        crate::state_dir(&StateRoot::new("", "t", "default")),
    );
    let path = storage.db_path("c", "x");
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let mut replica = Replica::restore(
        &a,
        &x,
        hold.view(),
        hold.generation().unwrap(),
        path.clone(),
        1 << 30,
    )
    .await
    .unwrap();
    let mut db = storage.open("c", "x").unwrap();
    db.exec("CREATE TABLE t(v)", &[]).unwrap();
    db.start_capture().unwrap();
    replica
        .ship_snapshot(&db.snapshot().unwrap(), SnapshotKind::First)
        .await
        .unwrap();
    db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
    replica
        .ship(&db.take_changes().unwrap().unwrap())
        .await
        .unwrap();
    let h = replica.verified_head();
    let head = replica.head();
    drop((db, replica));
    assert_eq!(hold.release().await, LeaseReturn::Released);
    // Changed outside replication, its sidecar rewritten to match.
    let mut db = storage.open("c", "x").unwrap();
    db.exec("INSERT INTO t VALUES (99)", &[]).unwrap();
    drop(db);
    let page_size = 4096;
    let sum = wasmkeep_storage::wal::WalCapture::start(&path, page_size)
        .unwrap()
        .checksum();
    let mut sidecar = path.as_os_str().to_owned();
    sidecar.push(".replica");
    std::fs::write(
        std::path::PathBuf::from(sidecar),
        format!("{} {} {}\n", head.generation, head.txid, sum.value()),
    )
    .unwrap();
    assert_eq!(
        wasmkeep_storage::local_is_at(&path, head.generation, head.txid),
        Some(sum),
        "the local file claims the recorded head"
    );
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let restored = Replica::restore(
        &a,
        &x,
        hold.view(),
        hold.generation().unwrap(),
        path.clone(),
        1 << 30,
    )
    .await
    .expect("set aside and downloaded, not refused");
    assert_eq!(restored.verified_head(), h);
    assert_eq!(
        wasmkeep_storage::ActorFiles::new(&path)
            .copies()
            .unwrap()
            .len(),
        1,
        "a file changed outside replication is kept aside"
    );
}

/// A node that held an actor earlier keeps its file when the actor moves
/// on. When the actor comes back to it, the restore removes that file (an
/// exact copy of a position of the history it replays) instead of keeping
/// a stale copy beside it.
#[tokio::test]
async fn an_earlier_holders_file_on_the_history_is_removed_not_set_aside() {
    assert_eq!(copies_of_an_earlier_holder(Since::Written).await, 0);
}

/// The same once the actor slept elsewhere, with a snapshot at its head: the
/// file's position is below all that the restore replays, still listed, and
/// the snapshot links back to it.
#[tokio::test]
async fn an_earlier_holders_file_below_the_snapshot_is_removed() {
    assert_eq!(copies_of_an_earlier_holder(Since::Snapshot).await, 0);
}

/// A file at a position the bucket holds with another content (a bucket put
/// back to an earlier point, which wrote on under the same numbers) is
/// where writes may be left that the bucket does not have.
#[tokio::test]
async fn a_file_that_differs_from_the_bucket_at_its_position_is_set_aside() {
    assert_eq!(copies_of_an_earlier_holder(Since::OtherContent).await, 1);
}

/// So is a file at a position that is listed but that the history was not
/// built on: an upload that landed after its hold ended.
#[tokio::test]
async fn a_file_at_a_listed_position_off_the_chain_is_set_aside() {
    assert_eq!(copies_of_an_earlier_holder(Since::OffTheChain).await, 1);
}

/// One whose object was collected is set aside too: nothing says that the
/// bucket held it.
#[tokio::test]
async fn a_file_whose_position_was_collected_is_set_aside() {
    assert_eq!(copies_of_an_earlier_holder(Since::Collected).await, 1);
}

/// What happened to an actor after its earlier holder let it go.
#[derive(Clone, Copy, PartialEq)]
enum Since {
    /// Another node wrote to it.
    Written,
    /// And left a snapshot at its head, as in the cases below.
    Snapshot,
    OtherContent,
    OffTheChain,
    Collected,
}

/// How many copies the restore on the earlier holder sets aside.
async fn copies_of_an_earlier_holder(since: Since) -> usize {
    use crate::replica::{Replica, SnapshotKind};
    use wasmkeep_cluster::app_format;
    use wasmkeep_storage::files::sidecar;
    use wasmkeep_storage::{ActorFiles, Storage, StorageConfig};
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    store
        .put(
            &StorePath::from(app_format::key("", "t", "default")),
            app_format::ENABLED_BODY.to_vec().into(),
        )
        .await
        .unwrap();
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let storage_in = |dir: &std::path::Path| {
        Storage::new(
            StorageConfig::new(dir),
            crate::state_dir(&StateRoot::new("", "t", "default")),
        )
    };
    let restore = async |storage: &Storage| {
        let hold = LeaseHold::acquire(&a, &x).await.unwrap();
        let replica = Replica::restore(
            &a,
            &x,
            hold.view(),
            hold.generation().unwrap(),
            storage.db_path("c", "x"),
            1 << 30,
        )
        .await
        .unwrap();
        (hold, replica)
    };

    // The earlier holder writes a row and lets the actor go.
    let earlier_dir = tempfile::tempdir().unwrap();
    let earlier = storage_in(earlier_dir.path());
    let (hold, mut replica) = restore(&earlier).await;
    let mut db = earlier.open("c", "x").unwrap();
    db.exec("CREATE TABLE t(v)", &[]).unwrap();
    db.start_capture().unwrap();
    replica
        .ship_snapshot(&db.snapshot().unwrap(), SnapshotKind::First)
        .await
        .unwrap();
    db.exec("INSERT INTO t VALUES ('secret')", &[]).unwrap();
    replica
        .ship(&db.take_changes().unwrap().unwrap())
        .await
        .unwrap();
    drop((db, replica));
    assert_eq!(hold.release().await, LeaseReturn::Released);
    let files = ActorFiles::new(earlier.db_path("c", "x"));
    assert!(
        sidecar::read(&files).unwrap().in_bucket,
        "the bucket acknowledged the write"
    );

    // Another node (another data directory) takes it and writes on.
    let other_dir = tempfile::tempdir().unwrap();
    let other = storage_in(other_dir.path());
    let (hold, mut replica) = restore(&other).await;
    let mut db = other.open("c", "x").unwrap();
    db.start_capture().unwrap();
    db.exec("INSERT INTO t VALUES ('later')", &[]).unwrap();
    replica
        .ship(&db.take_changes().unwrap().unwrap())
        .await
        .unwrap();
    if since != Since::Written {
        replica
            .ship_snapshot(&db.snapshot().unwrap(), SnapshotKind::Periodic)
            .await
            .unwrap();
    }
    drop((db, replica));
    assert_eq!(hold.release().await, LeaseReturn::Released);
    let at = sidecar::read(&files).unwrap();
    assert_eq!((at.generation, at.txid), (1, 2));
    let key = |generation: u64| {
        let id = wasmkeep_cluster::replication::SegmentId {
            generation,
            txid: 2,
        };
        let segment =
            wasmkeep_cluster::replication::segment_key(&wasmkeep_cluster::replication::Segment {
                id,
                parent_generation: 1,
            });
        StorePath::from(format!("{}/{segment}", a.history_key(&x)))
    };
    match since {
        Since::Written | Since::Snapshot => {}
        Since::OtherContent => {
            let mut db = earlier.open("c", "x").unwrap();
            db.exec("UPDATE t SET v = 'other'", &[]).unwrap();
            drop(db);
            let sum = wasmkeep_storage::wal::WalCapture::start(files.db(), 4096)
                .unwrap()
                .checksum();
            let at = sidecar::Sidecar {
                checksum: sum.value(),
                ..at
            };
            sidecar::write(&files, at, true).unwrap();
            assert_eq!(wasmkeep_storage::claimed(&files), Some(at));
        }
        Since::OffTheChain => {
            let object = store.get(&key(1)).await.unwrap().bytes().await.unwrap();
            store.put(&key(2), object.into()).await.unwrap();
            let at = sidecar::Sidecar {
                generation: 2,
                ..at
            };
            sidecar::write(&files, at, true).unwrap();
        }
        Since::Collected => store.delete(&key(1)).await.unwrap(),
    }

    // Back on the earlier holder: the new file's sidecar is fsynced before
    // it is put in place.
    let syncs = wasmkeep_storage::faults::sidecar_syncs();
    let (hold, replica) = restore(&earlier).await;
    assert!(
        wasmkeep_storage::faults::sidecar_syncs() > syncs,
        "the installed file's sidecar was not fsynced"
    );
    assert!(
        sidecar::read(&files).unwrap().in_bucket,
        "installed from a chain replayed from the bucket"
    );
    drop(replica);
    let mut db = earlier.open("c", "x").unwrap();
    let rows = db.query("SELECT count(*) FROM t", &[]).unwrap();
    assert_eq!(
        rows.values,
        vec![vec![wasmkeep_storage::SqlValue::Integer(2)]]
    );
    drop(db);
    assert_eq!(hold.release().await, LeaseReturn::Released);
    files.copies().unwrap().len()
}

/// ADR 0035 follow-up S6: with a recorded floor to reach, a missing link
/// is first taken for a listing behind its writes and listed again; once
/// the discovery bound is spent with the link still missing, it is
/// reported as the corruption it then is (500), not a 503 for ever.
#[tokio::test]
async fn a_missing_link_past_the_bound_is_a_corruption() {
    use crate::replica::{Replica, ReplicaError, SnapshotKind};
    use futures_util::StreamExt as _;
    use wasmkeep_cluster::app_format;
    use wasmkeep_storage::{Storage, StorageConfig};
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    store
        .put(
            &StorePath::from(app_format::key("", "t", "default")),
            app_format::ENABLED_BODY.to_vec().into(),
        )
        .await
        .unwrap();
    // This checks missing-link discovery, not lease timing: synchronous
    // SQLite work or a busy runner must not expire the setup's snapshot hold.
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let storage_in = |dir: &std::path::Path| {
        Storage::new(
            StorageConfig::new(dir),
            crate::state_dir(&StateRoot::new("", "t", "default")),
        )
    };
    let dir = tempfile::tempdir().unwrap();
    let storage = storage_in(dir.path());
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let mut replica = Replica::restore(
        &a,
        &x,
        hold.view(),
        hold.generation().unwrap(),
        storage.db_path("c", "x"),
        1 << 30,
    )
    .await
    .unwrap();
    let mut db = storage.open("c", "x").unwrap();
    db.exec("CREATE TABLE t(v)", &[]).unwrap();
    db.start_capture().unwrap();
    let snapshot = db.snapshot().unwrap();
    busy_runner_stall();
    replica
        .ship_snapshot(&snapshot, SnapshotKind::First)
        .await
        .unwrap();
    for v in 1..4 {
        db.exec(&format!("INSERT INTO t VALUES ({v})"), &[])
            .unwrap();
        replica
            .ship(&db.take_changes().unwrap().unwrap())
            .await
            .unwrap();
    }
    drop((db, replica));
    assert_eq!(hold.release().await, LeaseReturn::Released);
    // A middle segment is gone for good.
    let history = StorePath::from(format!("{}/", a.history_key(&x)));
    let mut wal: Vec<StorePath> = store
        .list(Some(&history))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|m| m.unwrap().location)
        .filter(|l| l.as_ref().contains("/wal/"))
        .collect();
    wal.sort();
    store.delete(&wal[1]).await.unwrap();
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let other = tempfile::tempdir().unwrap();
    let got = Replica::restore(
        &a,
        &x,
        hold.view(),
        hold.generation().unwrap(),
        storage_in(other.path()).db_path("c", "x"),
        1 << 30,
    )
    .await;
    assert!(
        matches!(&got, Err(ReplicaError::Restore(why)) if why.contains("missing")),
        "{:?}",
        got.err()
    );
}

/// Review of S6: a missing link is a corruption only when every listing
/// the bound allowed showed it missing. Listings slow enough to spend the
/// deadline first prove nothing: refused as not yet visible (503), and
/// the next request, once the link is listed, activates.
#[tokio::test]
async fn a_missing_link_behind_slow_listings_stays_retryable() {
    use crate::replica::{Replica, ReplicaError, SnapshotKind};
    use wasmkeep_cluster::app_format;
    use wasmkeep_storage::{Storage, StorageConfig};
    let lagging = LaggingList::new();
    let store: Arc<dyn ObjectStore> = Arc::clone(&lagging) as Arc<dyn ObjectStore>;
    store
        .put(
            &StorePath::from(app_format::key("", "t", "default")),
            app_format::ENABLED_BODY.to_vec().into(),
        )
        .await
        .unwrap();
    // The lease is not what this tests: on fast_node's 1 s lease a stall
    // of a slow runner made the first snapshot Late (as in #534).
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let storage_in = |dir: &std::path::Path| {
        Storage::new(
            StorageConfig::new(dir),
            crate::state_dir(&StateRoot::new("", "t", "default")),
        )
    };
    let dir = tempfile::tempdir().unwrap();
    let storage = storage_in(dir.path());
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let mut replica = Replica::restore(
        &a,
        &x,
        hold.view(),
        hold.generation().unwrap(),
        storage.db_path("c", "x"),
        1 << 30,
    )
    .await
    .unwrap();
    let mut db = storage.open("c", "x").unwrap();
    db.exec("CREATE TABLE t(v)", &[]).unwrap();
    db.start_capture().unwrap();
    replica
        .ship_snapshot(&db.snapshot().unwrap(), SnapshotKind::First)
        .await
        .unwrap();
    db.exec("INSERT INTO t VALUES (1)", &[]).unwrap();
    replica
        .ship(&db.take_changes().unwrap().unwrap())
        .await
        .unwrap();
    // The middle link is not listed yet; the last one is.
    lagging.lag.store(true, std::sync::atomic::Ordering::SeqCst);
    db.exec("INSERT INTO t VALUES (2)", &[]).unwrap();
    replica
        .ship(&db.take_changes().unwrap().unwrap())
        .await
        .unwrap();
    lagging
        .lag
        .store(false, std::sync::atomic::Ordering::SeqCst);
    db.exec("INSERT INTO t VALUES (3)", &[]).unwrap();
    replica
        .ship(&db.take_changes().unwrap().unwrap())
        .await
        .unwrap();
    let h = replica.verified_head();
    drop((db, replica));
    assert_eq!(hold.release().await, LeaseReturn::Released);
    // Listings slow enough that the deadline ends the discovery first.
    lagging
        .slow_lists_ms
        .store(4_000, std::sync::atomic::Ordering::SeqCst);
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let other = tempfile::tempdir().unwrap();
    let path = storage_in(other.path()).db_path("c", "x");
    let got = Replica::restore(
        &a,
        &x,
        hold.view(),
        hold.generation().unwrap(),
        path.clone(),
        1 << 30,
    )
    .await;
    assert!(
        matches!(&got, Err(ReplicaError::Visibility(_))),
        "{:?}",
        got.err()
    );
    drop(hold);
    assert!(a.releases_done(Duration::from_secs(5)).await);
    // The link is listed now: the next request activates.
    lagging.reveal();
    lagging
        .slow_lists_ms
        .store(0, std::sync::atomic::Ordering::SeqCst);
    a.pending.clear_cooldown(&a.owner_key(&x));
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let restored = Replica::restore(
        &a,
        &x,
        hold.view(),
        hold.generation().unwrap(),
        path,
        1 << 30,
    )
    .await
    .unwrap();
    assert_eq!(restored.verified_head(), h);
}

/// ADR 0041, section 3: a peer's load is fresh for three periods from
/// when this node first saw that heartbeat, on its own monotonic clock; a
/// heartbeat read again keeps its age, a new one starts again.
#[tokio::test(start_paused = true)]
async fn a_peer_load_is_fresh_for_three_periods_from_its_first_sighting() {
    let period = Duration::from_secs(3);
    let info = |written_at_ms: u64, actors: u64| NodeInfo {
        load: Some(wasmkeep_cluster::membership::Load {
            actors,
            actor_room: Some(100 - actors),
            socket_room: Some(10),
            ..Default::default()
        }),
        can_place: true,
        written_at_ms,
        instance: Some("beef".into()),
        ..node_info("p")
    };
    let view = |n: &NodeInfo| HashMap::from([("p".to_owned(), Peer::of(n, 10_000).unwrap())]);
    let first = view(&info(1_000, 40));
    let peer = &first["p"];
    assert!(peer.can_place);
    let seen = peer.seen.as_ref().unwrap();
    assert_eq!((seen.load.actors, seen.load.actor_room), (40, Some(60)));
    assert!(seen.fresh(period).is_some());
    // The same heartbeat read again 8 s later: still the first sighting.
    tokio::time::advance(Duration::from_secs(8)).await;
    let mut again = view(&info(1_000, 40));
    carry_first_seen(&first, &mut again);
    assert!(again["p"].seen.as_ref().unwrap().fresh(period).is_some());
    // At three periods exactly it is stale: keep it.
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(again["p"].seen.as_ref().unwrap().fresh(period).is_none());
    // A new heartbeat (another `written_at`) is fresh again, even with
    // the same numbers, whatever its own clock says.
    let mut next = view(&info(500, 40));
    carry_first_seen(&again, &mut next);
    assert!(next["p"].seen.as_ref().unwrap().fresh(period).is_some());
    // A node of a version without rooms has a load but no room: the
    // decision treats it as no candidate (section 4).
    let old = NodeInfo {
        load: Some(wasmkeep_cluster::membership::Load::default()),
        can_place: false,
        ..node_info("p")
    };
    let peer = Peer::of(&old, 10_000).unwrap();
    assert!(!peer.can_place);
    assert_eq!(peer.seen.unwrap().load.actor_room, None);
}

/// ADR 0051: a heartbeat that lies in the bucket says nothing of whether its process lives.
/// The next one of that process does; one of another process under that id begins anew.
#[test]
fn a_peer_is_known_to_live_by_its_second_heartbeat() {
    let view = |instance: &str, written_at_ms| {
        let node = NodeInfo {
            instance: Some(instance.into()),
            written_at_ms,
            ..node_info("p")
        };
        HashMap::from([("p".to_owned(), Peer::of(&node, 10_000).unwrap())])
    };
    let mut before = view("one", 1_000);
    assert!(!before["p"].renewed);
    for (instance, written, renewed) in [
        ("one", 1_000, false),
        ("one", 2_000, true),
        ("one", 2_000, true),
        ("two", 3_000, false),
        ("two", 3_000, false),
        // Its clock went back: another heartbeat all the same.
        ("two", 500, true),
    ] {
        let mut now = view(instance, written);
        carry_first_seen(&before, &mut now);
        assert_eq!(now["p"].renewed, renewed, "{instance} at {written}");
        before = now;
    }
}

/// ADR 0051: a node says that it serves the app by a line. What it saw counts at once; that
/// it serves only once it was seen to live, and not while it says that it refuses.
#[tokio::test]
async fn a_peer_vouches_for_a_line_once_it_is_known_to_live() {
    use wasmkeep_cluster::sealed_state::{SealedState, Seen};
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = ClusterConfig::over_one_client("b", "http://b", store);
    config.version = Some("0.20.0".into());
    let b = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    let mut state = SealedState {
        keys: vec![0],
        seen: Some(Seen {
            files: None,
            number: 0,
            oldest: 0,
            used: "unused".into(),
        }),
        ..SealedState::default()
    };
    let said = |state: &SealedState, renewed| {
        let info = NodeInfo {
            sealed_state: Some(state.clone()),
            written_at_ms: now_ms(),
            ..node_info("a")
        };
        let mut peer = Peer::of(&info, 10_000).unwrap();
        peer.renewed = renewed;
        b.peers.write().unwrap().insert("a".into(), peer);
        let said = b.seen_by_peers();
        (said.seen.len(), said.serving.len())
    };
    assert_eq!(said(&state, false), (1, 0));
    assert_eq!(said(&state, true), (1, 1));
    state.unread = Some("denied".into());
    assert_eq!(said(&state, true), (1, 0));
    state.unread = None;
    state.refused = Some("half-way".into());
    assert_eq!(said(&state, true), (1, 0));
}

/// ADR 0040, section 14: a peer's settle time counts from when this node
/// first saw it `serving`, across refreshes of the same process; another
/// state, or a new process, starts it again.
#[tokio::test(start_paused = true)]
async fn a_peers_serving_time_counts_without_a_break_and_restarts_with_its_process() {
    let info = |drain: DrainState, instance: &str| NodeInfo {
        drain: Some(drain),
        instance: Some(instance.into()),
        version: "0.10.0".into(),
        ..node_info("p")
    };
    let view = |n: &NodeInfo| HashMap::from([("p".to_owned(), Peer::of(n, 10_000).unwrap())]);
    let since = |v: &HashMap<String, Peer>| v["p"].serving_since.map(|s| s.elapsed());
    let first = view(&info(DrainState::Serving, "one"));
    assert_eq!(first["p"].version, "0.10.0");
    tokio::time::advance(Duration::from_secs(5)).await;
    let mut again = view(&info(DrainState::Serving, "one"));
    carry_first_seen(&first, &mut again);
    assert_eq!(since(&again), Some(Duration::from_secs(5)));
    // A drain breaks it.
    let mut draining = view(&info(DrainState::Draining, "one"));
    carry_first_seen(&again, &mut draining);
    assert_eq!(since(&draining), None);
    let mut back = view(&info(DrainState::Serving, "one"));
    carry_first_seen(&draining, &mut back);
    assert_eq!(since(&back), Some(Duration::ZERO));
    // A new process between two refreshes starts it again.
    tokio::time::advance(Duration::from_secs(5)).await;
    let mut restarted = view(&info(DrainState::Serving, "two"));
    carry_first_seen(&back, &mut restarted);
    assert_eq!(since(&restarted), Some(Duration::ZERO));
}

pub(super) fn node_info(id: &str) -> NodeInfo {
    NodeInfo {
        id: id.into(),
        address: "http://x".into(),
        version: "0".into(),
        written_at_ms: 0,
        app: "t/default".into(),
        cluster_address: None,
        tls_pins: Vec::new(),
        drain: Some(DrainState::Serving),
        reads_secrets: false,
        instance: None,
        lease: None,
        load: None,
        can_place: false,
        can_witness: false,
        can_wasi3: false,
        can_gate: false,
        can_run_jobs: false,
        can_history_by_record: false,
        can_load_moves: false,
        can_sealed_state: false,
        sealed_state: None,
        pool_claims: Default::default(),
        witness_store: None,
        witness_says: Default::default(),
        https_ends: None,
        can_trace: false,
        clock_ms: None,
        process: None,
    }
}

/// A store whose reads of heartbeats (`nodes/`) are slow, hang or fail,
/// as the test sets it.
#[derive(Debug, Default)]
struct SlowNodeReads {
    inner: Arc<object_store::memory::InMemory>,
    // Backdate test leases and let deletes of nodes/b land one second apart.
    mark_deletes: Option<Arc<std::sync::atomic::AtomicU64>>,
    lists: Mutex<HashMap<String, u64>>,
    marker_gets: std::sync::atomic::AtomicU64,
    fail_list: Mutex<Option<String>>,
    delay_next_nodes: std::sync::atomic::AtomicU64,
    /// Every read of `nodes/` waits this long first (ms).
    delay_ms: std::sync::atomic::AtomicU64,
    /// Reads of this key never answer.
    hang: std::sync::Mutex<Option<String>>,
    /// Reads of these keys never answer either.
    hang_all: std::sync::Mutex<std::collections::HashSet<String>>,
    /// Reads of this key fail at once.
    fail: std::sync::Mutex<Option<String>>,
    /// Every other read and listing (`control/`, the app's intents) waits
    /// this long first (ms): a slow bucket that still answers.
    others_delay_ms: std::sync::atomic::AtomicU64,
    /// Reads of `nodes/` objects, counted.
    node_gets: std::sync::atomic::AtomicU64,
    /// Reads of each `nodes/` object, counted by key.
    gets_by_key: std::sync::Mutex<std::collections::HashMap<String, u64>>,
    /// Reads of peers' `nodes/` objects (not `nodes/a`) in flight now, and
    /// the most at once.
    node_gets_in_flight: std::sync::atomic::AtomicU64,
    node_gets_peak: std::sync::atomic::AtomicU64,
    /// Every listing of `nodes/` waits this long first (ms).
    list_nodes_delay_ms: std::sync::atomic::AtomicU64,
    /// The next write of this key lands, and its answer is lost (once).
    lose_put_reply: std::sync::Mutex<Option<String>>,
    /// The next writes of this key are refused, though their condition
    /// holds (so many times).
    refuse_put: std::sync::Mutex<Option<(String, u32)>>,
}

impl std::fmt::Display for SlowNodeReads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SlowNodeReads({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for SlowNodeReads {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if let Some((key, n)) = self.refuse_put.lock().unwrap().as_mut()
            && key == location.as_ref()
            && *n > 0
        {
            *n -= 1;
            return Err(object_store::Error::Precondition {
                path: key.clone(),
                source: "refused".into(),
            });
        }
        let put = self.inner.put_opts(location, payload, opts).await;
        let mut lose = self.lose_put_reply.lock().unwrap();
        if put.is_ok() && lose.as_deref() == Some(location.as_ref()) {
            *lose = None;
            return Err(object_store::Error::Generic {
                store: "test",
                source: "reply lost".into(),
            });
        }
        put
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &StorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let key = location.as_ref();
        if key == control::CHANGED {
            self.marker_gets
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        if key.starts_with("nodes/") {
            use std::sync::atomic::Ordering::SeqCst;
            self.node_gets.fetch_add(1, SeqCst);
            *self
                .gets_by_key
                .lock()
                .unwrap()
                .entry(key.to_owned())
                .or_default() += 1;
            // Peers' objects only: the node's own start check reads its own.
            let peer = key != "nodes/a";
            if peer {
                let now = self.node_gets_in_flight.fetch_add(1, SeqCst) + 1;
                self.node_gets_peak.fetch_max(now, SeqCst);
            }
            let delay = self.delay_ms.load(SeqCst);
            if delay > 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
            if peer {
                self.node_gets_in_flight.fetch_sub(1, SeqCst);
            }
        } else {
            let delay = self
                .others_delay_ms
                .load(std::sync::atomic::Ordering::SeqCst);
            if delay > 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
        }
        let hang = self.hang.lock().unwrap().as_deref() == Some(key)
            || self.hang_all.lock().unwrap().contains(key);
        if hang {
            std::future::pending::<()>().await;
        }
        let fail = self.fail.lock().unwrap().as_deref() == Some(key);
        if fail {
            return Err(object_store::Error::Generic {
                store: "test",
                source: "read refused".into(),
            });
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
        if let Some(count) = &self.mark_deletes {
            use futures_util::StreamExt as _;
            let count = count.clone();
            let delayed = locations.then(move |key| {
                let count = count.clone();
                async move {
                    if key.as_ref().is_ok_and(|path| path.as_ref() == "nodes/b") {
                        let seconds = 1 + count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        tokio::time::sleep(Duration::from_secs(seconds)).await;
                    }
                    key
                }
            });
            return self.inner.delete_stream(delayed.boxed());
        }
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        use futures_util::StreamExt as _;
        let delay = self
            .others_delay_ms
            .load(std::sync::atomic::Ordering::SeqCst);
        if let Some(p) = prefix {
            *self.lists.lock().unwrap().entry(p.to_string()).or_default() += 1;
            if self.fail_list.lock().unwrap().as_deref() == Some(p.as_ref()) {
                return futures_util::stream::once(async {
                    Err(object_store::Error::Generic {
                        store: "test",
                        source: "listing refused".into(),
                    })
                })
                .boxed();
            }
        }
        let listing = self.inner.list(prefix);
        let nodes = prefix.is_some_and(|p| p.as_ref() == "nodes");
        if nodes && self.mark_deletes.is_some() {
            use futures_util::TryStreamExt as _;
            return listing
                .map_ok(|mut meta| {
                    if matches!(meta.location.as_ref(), "nodes/b" | "nodes/old") {
                        meta.last_modified = std::time::UNIX_EPOCH.into();
                    }
                    meta
                })
                .boxed();
        }
        let delay = if nodes {
            self.list_nodes_delay_ms
                .load(std::sync::atomic::Ordering::SeqCst)
                .max(
                    self.delay_next_nodes
                        .swap(0, std::sync::atomic::Ordering::SeqCst),
                )
        } else {
            delay
        };
        if delay == 0 {
            return listing;
        }
        futures_util::stream::once(async move {
            tokio::time::sleep(Duration::from_millis(delay)).await;
            listing
        })
        .flatten()
        .boxed()
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Node `a` over TLS on `store`, 100 ms heartbeats and a 3 h ttl: it never
/// gets past its start check, so nothing reads the bucket but the
/// refreshes the test makes. Its horizon is 300 ms plus `skew_ms`; its
/// heartbeat reads time out after 1 s.
fn quiet_tls_node(store: &Arc<SlowNodeReads>, skew_ms: u64) -> Arc<Cluster> {
    let store: Arc<dyn ObjectStore> = Arc::clone(store) as Arc<dyn ObjectStore>;
    let mut config = ClusterConfig::over_one_client("a", "http://a", store);
    config.heartbeat = Duration::from_millis(100);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, skew_ms).unwrap();
    config.cluster_tls = Some(ClusterTlsConfig::new("https://a.test:7443"));
    Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap()
}

/// Publishes a format-2 heartbeat for `id` written at `at`, at
/// `https://<id>.test:7443` with the pin `pin` repeated.
async fn publish_tls(store: &SlowNodeReads, id: &str, at: u64, pin: u8) {
    let body = format!(
        "wasmkeep-node 3\nlive test\n{at}\n{id}\nhttp://{id}\n0\nt/\nhttps://{id}.test:7443\n{0}\n",
        format!("{pin:02x}").repeat(32)
    );
    store
        .inner
        .put(
            &StorePath::from(format!("nodes/{id}")),
            body.into_bytes().into(),
        )
        .await
        .unwrap();
}

/// Two apps of one process that reads no heartbeats now (a 3 h ttl, as in the room test);
/// `peers` wrote their leases last so long ago that these and the grace end a second from
/// now. When each was fenced, after that end.
async fn fenced_between_two_readings(
    store: &Arc<SlowNodeReads>,
    peers: &[String],
) -> Vec<Duration> {
    let lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
    let ends = now_ms() + 1_000;
    let written = ends - 10_805_000;
    for id in peers {
        let body = live_lease_body(id, "beef", written).into_bytes();
        let key = StorePath::from(format!("nodes/{id}"));
        store.inner.put(&key, body.into()).await.unwrap();
    }
    let process = super::process::NodeProcess::new();
    let runtime = |id: &str, app| {
        let store = Arc::clone(store) as Arc<dyn ObjectStore>;
        let mut config = ClusterConfig::over_one_client(id, format!("http://{id}"), store);
        config.app = format!("t/{app}");
        config.process = Some(Arc::clone(&process));
        config.heartbeat = Duration::from_secs(3_600);
        config.lease = lease;
        let app = Cluster::new(&config, &StateRoot::new("", "t", app)).unwrap();
        let far = Some(now_ms() + 10_000_000);
        app.validity.set_until(far);
        let mut watch = app.fence_watch.lock().unwrap();
        watch.own_lease(far.map(until_wall), at_wall(written));
        for id in peers {
            watch.observe(id, "beef", written, at_wall(written));
        }
        drop(watch);
        app
    };
    let _apps = [runtime("a", "one"), runtime("s", "two")];
    // What they read as they start is over: counted from just before the end on.
    let start = Duration::from_millis((ends - 100).saturating_sub(now_ms()));
    tokio::time::sleep(start).await;
    store.gets_by_key.lock().unwrap().clear();
    let peak = &store.node_gets_peak;
    peak.store(0, std::sync::atomic::Ordering::SeqCst);
    let mut fenced = vec![None; peers.len()];
    while fenced.iter().any(Option::is_none) {
        let after = Duration::from_millis(now_ms().saturating_sub(ends));
        assert!(after < Duration::from_secs(20), "{fenced:?}");
        for (id, fenced) in peers.iter().zip(&mut fenced) {
            let key = StorePath::from(format!("nodes/{id}"));
            let body = store.inner.get(&key).await.unwrap().bytes().await.unwrap();
            if fenced.is_none() && String::from_utf8_lossy(&body).contains("\nfenced ") {
                *fenced = Some(after);
            }
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // The other app's turn too.
    tokio::time::sleep(Duration::from_millis(500)).await;
    fenced.into_iter().flatten().collect()
}

/// A node that died is fenced when its lease and the grace are over, not at the next
/// reading of the heartbeats, with one read of its lease for all apps of this node.
#[tokio::test]
async fn a_dead_node_is_fenced_when_its_time_is_over() {
    let store = Arc::new(SlowNodeReads::default());
    let after = fenced_between_two_readings(&store, &["b".to_owned()]).await[0];
    eprintln!("fenced {after:?} after the end of its lease and the grace");
    assert!(after > Duration::ZERO, "too early");
    assert!(after < Duration::from_secs(3), "{after:?}");
    let gets = store.gets_by_key.lock().unwrap().get("nodes/b").copied();
    assert_eq!(gets, Some(1));
}

/// The read of a fence is answered with an older body: the end of an instance that ran
/// under the same id before. This says nothing of the one that died now, and it is fenced
/// by the next look, not forgotten.
#[tokio::test]
async fn a_death_met_by_an_old_end_is_fenced_by_the_next_look() {
    let bucket: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let stale = Arc::new(StaleOnce {
        inner: Arc::clone(&bucket),
        earlier: Mutex::new(None),
    });
    // Nothing of it runs but its fences: a 3 h ttl, as in the room test.
    let store = Arc::clone(&stale) as Arc<dyn ObjectStore>;
    let mut config = ClusterConfig::over_one_client("a", "http://a", store);
    config.heartbeat = Duration::from_secs(3_600);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let key = StorePath::from("nodes/b");
    let written = now_ms() - 4 * 3_600_000;
    let body = live_lease_body("b", "beef", written).into_bytes();
    bucket.put(&key, body.into()).await.unwrap();
    let earlier: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let ended = live_lease_body("b", "cafe", written - 60_000).replace("\nlive ", "\nfenced ");
    earlier.put(&key, ended.into_bytes().into()).await.unwrap();
    *stale.earlier.lock().unwrap() = Some(earlier);
    // Read again and again since its last write, and unchanged.
    let watched = || {
        let far = Some(now_ms() + 10_000_000);
        a.validity.set_until(far);
        let mut watch = a.fence_watch.lock().unwrap();
        watch.own_lease(far.map(until_wall), at_wall(written));
        watch.observe("b", "beef", written, at_wall(written));
    };
    let started = std::time::Instant::now();
    let soon = || assert!(started.elapsed() < Duration::from_secs(10), "never");
    watched();
    while stale.earlier.lock().unwrap().is_some() {
        soon();
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    loop {
        let body = bucket.get(&key).await.unwrap().bytes().await.unwrap();
        if String::from_utf8_lossy(&body).contains("\nfenced beef\n") {
            break;
        }
        soon();
        // The next reading of the heartbeats shows it unchanged.
        watched();
        a.fence_stale_nodes(&[dead_b(written)]).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A store in which another node's fence of b lands just before the first conditional
/// write of `nodes/b`, and whose reads of `nodes/b` can be made to fail.
#[derive(Debug)]
struct FenceOfB {
    inner: Arc<dyn ObjectStore>,
    another_first: std::sync::atomic::AtomicBool,
    no_answer: std::sync::atomic::AtomicBool,
}

impl FenceOfB {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(object_store::memory::InMemory::new()),
            another_first: false.into(),
            no_answer: false.into(),
        })
    }

    async fn body(&self) -> String {
        let key = StorePath::from("nodes/b");
        let body = self.inner.get(&key).await.unwrap().bytes().await.unwrap();
        String::from_utf8_lossy(&body).into_owned()
    }
}

impl std::fmt::Display for FenceOfB {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FenceOfB({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for FenceOfB {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        use std::sync::atomic::Ordering::SeqCst;
        if location.as_ref() == "nodes/b" && self.another_first.swap(false, SeqCst) {
            let ended = self.body().await.replace("\nlive ", "\nfenced ");
            self.inner.put(location, ended.into_bytes().into()).await?;
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &StorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let no_answer = self.no_answer.load(std::sync::atomic::Ordering::SeqCst);
        if location.as_ref() == "nodes/b" && no_answer {
            return Err(object_store::Error::Generic {
                store: "test",
                source: "no answer".into(),
            });
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// The lease of a dead b as a reading of the heartbeats shows it.
fn dead_b(written: u64) -> NodeInfo {
    let live = wasmkeep_cluster::node_lease::NodeState::Live;
    let mut dead = listed("b", live, Duration::ZERO);
    (dead.instance, dead.written_at_ms) = (Some("beef".to_owned()), written);
    dead
}

/// Node a over `store`, which reads no heartbeats by itself, with the lease of a dead b in
/// the bucket, written at the time returned.
async fn beside_a_dead_b(store: &Arc<FenceOfB>) -> (Arc<Cluster>, u64) {
    let bucket = Arc::clone(store) as Arc<dyn ObjectStore>;
    let mut config = ClusterConfig::over_one_client("a", "http://a", bucket);
    config.heartbeat = Duration::from_secs(3_600);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
    config.failover_wait = Some(Duration::from_secs(30));
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    let written = now_ms() - 4 * 3_600_000;
    let body = live_lease_body("b", "beef", written).into_bytes();
    let key = StorePath::from("nodes/b");
    store.inner.put(&key, body.into()).await.unwrap();
    (a, written)
}

/// Two survivors fence a dead node in the same moment, and this one's write comes second.
/// It reads the lease once more, finds the other's fence, and asks again for the actors of
/// the requests that it keeps: it does not wait for its next reading of the heartbeats.
#[tokio::test]
async fn the_survivor_whose_fence_comes_second_asks_for_its_kept_requests_at_once() {
    let store = FenceOfB::new();
    let (a, written) = beside_a_dead_b(&store).await;
    let far = Some(now_ms() + 10_000_000);
    a.validity.set_until(far);
    a.failover.observe(&[dead_b(written)], now_ms());
    let x = ActorAddress::new("t", "c", "x").unwrap();
    let deadline = a.failover.deadline_ms().unwrap();
    let mut kept = a.keep("b", &x, deadline, Kept::Request).unwrap();
    store
        .another_first
        .store(true, std::sync::atomic::Ordering::SeqCst);
    {
        let mut watch = a.fence_watch.lock().unwrap();
        watch.own_lease(far.map(until_wall), at_wall(written));
        watch.observe("b", "beef", written, at_wall(written));
    }
    let waited = tokio::time::timeout(Duration::from_secs(5), kept.wait()).await;
    let body = store.body().await;
    assert!(body.contains("\nfenced beef\n"), "{body}");
    assert_eq!(waited, Ok(Waited::Try), "it waits for its next reading");
}

/// A fence that gets no answer is tried again at the next reading of the heartbeats, not a
/// whole watch later.
#[tokio::test]
async fn a_fence_without_an_answer_is_tried_again_at_the_next_reading() {
    use std::sync::atomic::Ordering::SeqCst;
    let store = FenceOfB::new();
    let (a, written) = beside_a_dead_b(&store).await;
    let far = Some(now_ms() + 10_000_000);
    a.validity.set_until(far);
    {
        let mut watch = a.fence_watch.lock().unwrap();
        watch.own_lease(far.map(until_wall), at_wall(written));
        watch.observe("b", "beef", written, at_wall(written));
    }
    let all = [dead_b(written)];
    store.no_answer.store(true, SeqCst);
    // The look between two readings, and a reading: neither gets an answer.
    tokio::time::sleep(Duration::from_millis(300)).await;
    a.fence_stale_nodes(&all).await;
    assert!(store.body().await.contains("\nlive beef\n"));
    store.no_answer.store(false, SeqCst);
    let began = std::time::Instant::now();
    a.fence_stale_nodes(&all).await;
    let body = store.body().await;
    assert!(
        body.contains("\nfenced beef\n"),
        "not fenced at the next reading, {:?} after it: {body}",
        began.elapsed()
    );
}

/// The bucket answers no more, and somebody sets this node's clock back: it stops acting
/// when its time is over all the same, and its sockets' watcher and requests that wait for
/// that moment do not sleep through it.
#[tokio::test]
async fn a_clock_set_back_gives_a_node_no_more_time() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = ClusterConfig::over_one_client("a", "http://a", store);
    config.heartbeat = Duration::from_secs(3_600);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    a.validity.set_until(Some(now_ms() + 600));
    let epoch = a.validity.epoch();
    let started = std::time::Instant::now();
    SET_BACK_MS.store(3_600_000, std::sync::atomic::Ordering::SeqCst);
    assert!(a.validity.valid_in(epoch) && a.validity.left_ms() <= 600);
    let request = a.validity.while_valid(epoch, std::future::pending::<()>());
    let ended = tokio::time::timeout(Duration::from_secs(5), request).await;
    assert_eq!(ended, Ok(None), "it goes on");
    assert!(!a.validity.valid_in(epoch) && !a.validity.valid());
    let after = started.elapsed();
    assert!(after >= Duration::from_millis(550), "{after:?}");
}

/// A node says in its heartbeat how far its clock is from the bucket's, and compares that with
/// the others'. Nothing else changes: nine seconds behind it is as before, and says so.
#[tokio::test]
async fn a_node_says_how_far_its_clock_is_off_and_goes_on() {
    let settle = crate::settle::Settle::new();
    settle.dated(9_000);
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    config.attempts = Some(settle);
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let read = async || {
        let body = store.get(&StorePath::from("nodes/a")).await.unwrap();
        NodeInfo::decode(&body.bytes().await.unwrap()).unwrap()
    };
    let near = |ms: Option<i64>| ms.is_some_and(|ms| (ms + 9_000).abs() < 500);
    let said = read().await.clock_ms;
    assert!(near(said), "{said:?}");
    // Two others, right by the bucket, wrote just now.
    let written = |id: &str| {
        let at = now_ms() + 9_000;
        let body = live_lease_body(id, "beef", at).replace("take", "take clock=0");
        NodeInfo::decode(body.as_bytes()).unwrap()
    };
    let nodes = [written("b"), written("c"), read().await];
    assert!(near(a.clocks.compare(&nodes, "a")));
    assert_eq!(a.clocks.compare(&nodes[2..], "a"), None, "alone");
    let left = a.validity.left_ms();
    assert!(a.node_lease_valid() && left > 5_000, "{left}");
    let x = ActorAddress::new("t", "c", "x").unwrap();
    assert!(
        LeaseHold::acquire(&a, &x).await.is_ok(),
        "it takes no actor"
    );
}

/// This process fenced a dead node, `cluster forget` removed the lease, and then a write of
/// the dead process lands late, a second time: live, the same instance and date. It is
/// fenced again once such a write can be under way no longer, and not kept for good.
#[tokio::test]
async fn a_late_write_over_a_forgotten_fence_is_fenced_again() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    config.heartbeat = Duration::from_secs(3_600);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    let key = StorePath::from("nodes/b");
    let written = now_ms() - 4 * 3_600_000;
    let live = live_lease_body("b", "beef", written).into_bytes();
    let fenced = async |within: Duration| {
        let started = std::time::Instant::now();
        while started.elapsed() < within {
            let far = Some(now_ms() + 10_000_000);
            a.validity.set_until(far);
            {
                let mut watch = a.fence_watch.lock().unwrap();
                watch.own_lease(far.map(until_wall), at_wall(written));
                watch.observe("b", "beef", written, at_wall(written));
            }
            // A reading of the heartbeats, which shows it unchanged.
            a.fence_stale_nodes(&[dead_b(written)]).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            let body = store.get(&key).await.unwrap().bytes().await.unwrap();
            if String::from_utf8_lossy(&body).contains("\nfenced beef\n") {
                return true;
            }
        }
        false
    };
    store.put(&key, live.clone().into()).await.unwrap();
    assert!(fenced(Duration::from_secs(10)).await, "the first time");
    store.delete(&key).await.unwrap();
    store.put(&key, live.into()).await.unwrap();
    assert!(
        !fenced(Duration::from_secs(2)).await,
        "remembered for a while"
    );
    let wait = wasmkeep_cluster::node_lease::UNRESOLVED_WAIT_MS;
    a.transport.age_fences(Duration::from_millis(wait)).await;
    assert!(fenced(Duration::from_secs(5)).await, "never again");
}

/// A hundred leases that end in one moment (a rack, or a bucket that was away): one
/// read for each, over a second, and few at once.
#[tokio::test]
async fn a_hundred_deaths_at_once_cost_one_read_each_and_not_all_at_once() {
    let store = Arc::new(SlowNodeReads::default());
    store
        .delay_ms
        .store(20, std::sync::atomic::Ordering::SeqCst);
    let rack: Vec<String> = (0..100).map(|n| format!("rack-{n}")).collect();
    let mut after = fenced_between_two_readings(&store, &rack).await;
    let gets = store.gets_by_key.lock().unwrap().clone();
    let of_rack: Vec<u64> = rack
        .iter()
        .map(|id| gets.get(&format!("nodes/{id}")).copied().unwrap_or(0))
        .collect();
    assert_eq!(of_rack, vec![1; 100]);
    after.sort();
    assert!(after[0] > Duration::ZERO, "too early");
    let spread = after[99] - after[0];
    assert!(spread > Duration::from_millis(500), "{spread:?}");
    let peak = store
        .node_gets_peak
        .load(std::sync::atomic::Ordering::SeqCst);
    assert!(peak <= 16, "{peak} at once");
}

/// One peer's heartbeat read hangs: the round still ends within one read
/// attempt, the other peer's newer heartbeat is applied, the hung one is
/// kept as last read (trusted until its own horizon, no longer), and no
/// connection pool is dropped (the view did not change).
#[tokio::test]
async fn one_hung_heartbeat_read_neither_holds_up_the_view_nor_drops_the_pools() {
    let store = Arc::new(SlowNodeReads::default());
    let a = quiet_tls_node(&store, 3_000);
    let t0 = now_ms();
    publish_tls(&store, "b", t0, 1).await;
    publish_tls(&store, "c", t0, 2).await;
    assert!(a.refresh_view(true).await);
    let first = a.clients();
    *store.hang.lock().unwrap() = Some("nodes/c".to_owned());
    let later = now_ms() + 1;
    publish_tls(&store, "b", later, 1).await;
    let failures = || {
        crate::metrics::METRICS
            .heartbeat_read_failures
            .load(std::sync::atomic::Ordering::Relaxed)
    };
    let failed_before = failures();
    let started = std::time::Instant::now();
    let answered = tokio::time::timeout(Duration::from_millis(2_500), a.refresh_view(false))
        .await
        .expect("one hung read held up the whole view");
    assert!(!answered, "a round with a read unanswered is not a success");
    assert!(started.elapsed() < Duration::from_millis(2_000));
    assert_eq!(
        a.transport.heard_body("b").map(|n| n.written_at_ms),
        Some(later),
        "b's newer heartbeat applied"
    );
    assert_eq!(a.check_tls_target("https://b.test:7443"), Ok(()));
    assert_eq!(
        a.check_tls_target("https://c.test:7443"),
        Ok(()),
        "c kept as last read, within its horizon"
    );
    assert!(Arc::ptr_eq(&first, &a.clients()), "pools kept");
    assert!(failures() > failed_before);
}

/// The heartbeats are read at once, not one after the other: a listing,
/// and a round of reads, of the nodes when every read takes 300 ms each
/// end in about one read.
#[tokio::test]
async fn heartbeat_reads_go_out_at_once() {
    let store = Arc::new(SlowNodeReads::default());
    let a = quiet_tls_node(&store, 3_000);
    for (i, id) in ["b", "c", "d", "e", "f"].into_iter().enumerate() {
        publish_tls(&store, id, now_ms(), u8::try_from(i + 1).unwrap()).await;
    }
    store
        .delay_ms
        .store(300, std::sync::atomic::Ordering::SeqCst);
    let reads = || crate::metrics::METRICS.heartbeat_read_ms.count();
    let ages = || crate::metrics::METRICS.heartbeat_age_ms.count();
    let (reads_before, ages_before) = (reads(), ages());
    let started = std::time::Instant::now();
    assert!(a.refresh_view(true).await);
    let listing = started.elapsed();
    let started = std::time::Instant::now();
    assert!(a.refresh_view(false).await);
    let round = started.elapsed();
    assert!(
        listing < Duration::from_millis(1_000),
        "listing {listing:?}"
    );
    assert!(round < Duration::from_millis(1_000), "round {round:?}");
    assert_eq!(a.known_nodes.lock().unwrap().len(), 5);
    // Each read of the round timed (a's own object, absent, too), each
    // peer's heartbeat aged at both refreshes.
    assert!(reads() >= reads_before + 6);
    assert!(ages() >= ages_before + 10);
}

/// A heartbeat dated ahead of this clock (a peer whose clock is fast, past
/// the allowed skew) is trusted one horizon from when this node first read
/// it, not one horizon from its date: a peer that then dies is not trusted
/// for as long as its clock was ahead. Reading the same heartbeat again
/// does not move that.
#[tokio::test]
async fn a_heartbeat_dated_ahead_is_trusted_one_horizon_from_its_first_read() {
    let store = Arc::new(SlowNodeReads::default());
    // Horizon 400 ms.
    let a = quiet_tls_node(&store, 100);
    publish_tls(&store, "c", now_ms() + 3_600_000, 1).await;
    let first_read = std::time::Instant::now();
    assert!(a.refresh_view(true).await);
    assert_eq!(a.check_tls_target("https://c.test:7443"), Ok(()));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(a.refresh_view(false).await);
    tokio::time::sleep(Duration::from_millis(600).saturating_sub(first_read.elapsed())).await;
    let refused = a.check_tls_target("https://c.test:7443");
    assert!(
        refused.as_ref().is_err_and(|e| e.contains("expired")),
        "{refused:?}"
    );
    assert!(!a.reaches("c"));
}

/// A read that fails keeps the peer as last read, and so trusted until
/// that heartbeat's own horizon, never past it, without dropping pools.
#[tokio::test]
async fn a_failed_read_carries_a_heartbeat_only_to_its_own_horizon() {
    let store = Arc::new(SlowNodeReads::default());
    // Horizon 400 ms.
    let a = quiet_tls_node(&store, 100);
    let at = now_ms();
    publish_tls(&store, "b", at, 1).await;
    assert!(a.refresh_view(true).await);
    let first = a.clients();
    *store.fail.lock().unwrap() = Some("nodes/b".to_owned());
    assert!(!a.refresh_view(false).await);
    if now_ms() < at + 300 {
        assert_eq!(a.check_tls_target("https://b.test:7443"), Ok(()));
    }
    assert!(Arc::ptr_eq(&first, &a.clients()), "pools kept");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!a.refresh_view(false).await);
    assert!(a.check_tls_target("https://b.test:7443").is_err());
}

/// The heartbeats as last read are the process's (ADR 0038: its apps share
/// the trust table), and a node's entry is replaced only by a read issued
/// later: a body read earlier that lands late, by this app or another,
/// never undoes a fence read since, and a listing issued before a read
/// does not drop the node it read (ADR 0020, amendment of 2026-11-20).
#[tokio::test]
async fn an_older_read_landing_late_never_undoes_a_newer_one() {
    use super::process::{HeartbeatRead, Heartbeats};
    let store = Arc::new(SlowNodeReads::default());
    let a = quiet_tls_node(&store, 100);
    let body = |state: &str| {
        let text = format!(
            "wasmkeep-node 3\n{state} beef\n{}\nb\nhttp://b\n0.0.0\nt/\nhttps://b.test:7443\n{}\nserving\n\ntake\n",
            now_ms(),
            "ab".repeat(32)
        );
        NodeInfo::decode(text.as_bytes()).unwrap()
    };
    let (older, newer) = (
        std::time::Instant::now(),
        std::time::Instant::now() + Duration::from_millis(1),
    );
    let found =
        |n: NodeInfo| Heartbeats::Read(vec![("b".to_owned(), HeartbeatRead::Found(Box::new(n)))]);
    let fresh = a
        .transport
        .note_heartbeats(found(body("fenced")), newer, &lease(), |_, _, f| f.to_vec());
    assert_eq!(fresh, ["b"]);
    let (all, fresh) =
        a.transport
            .note_heartbeats(found(body("live")), older, &lease(), |a, _, f| {
                (a.to_vec(), f.to_vec())
            });
    assert!(fresh.is_empty(), "an older read replaced a newer one");
    assert_eq!(
        all[0].lease,
        Some(wasmkeep_cluster::node_lease::NodeState::Fenced)
    );
    let all = a.transport.note_heartbeats(
        Heartbeats::Listed(Vec::new()),
        older,
        &lease(),
        |a, _, _| a.to_vec(),
    );
    assert_eq!(all.len(), 1, "an older listing dropped a node read since");
    let all = a.transport.note_heartbeats(
        Heartbeats::Read(vec![(
            "b".to_owned(),
            HeartbeatRead::Failed("down".to_owned()),
        )]),
        newer + Duration::from_millis(1),
        &lease(),
        |a, _, _| a.to_vec(),
    );
    assert_eq!(all.len(), 1, "a failed read keeps the node as last read");
}

/// The heartbeats a process reads raise the newest lease bodies its
/// ownership records are judged against (ADR 0020, amendment on lease
/// reads), by date and never back, whatever order the reads were issued
/// in: the table is the one the node's `Owners` holds.
#[tokio::test]
async fn heartbeat_reads_raise_the_newest_lease_bodies() {
    use super::process::{HeartbeatRead, Heartbeats};
    use wasmkeep_cluster::node_lease::NodeState;
    let store = Arc::new(SlowNodeReads::default());
    let a = quiet_tls_node(&store, 100);
    assert!(Arc::ptr_eq(&a.transport.lease_reads, a.owners.reads()));
    let body = |state: &str, instance: &str, at: u64| {
        let text = format!(
            "wasmkeep-node 3\n{state} {instance}\n{at}\nb\nhttp://b\n0.0.0\nt/\nhttps://b.test:7443\n{}\nserving\n\ntake\n",
            "ab".repeat(32)
        );
        NodeInfo::decode(text.as_bytes()).unwrap()
    };
    let found =
        |n: NodeInfo| Heartbeats::Read(vec![("b".to_owned(), HeartbeatRead::Found(Box::new(n)))]);
    let t0 = std::time::Instant::now();
    a.transport.note_heartbeats(
        found(body("live", "cafe", 2_000)),
        t0,
        &lease(),
        |_, _, _| (),
    );
    // Issued later, dated earlier (a stale read): the newest stays.
    a.transport.note_heartbeats(
        found(body("released", "beef", 1_000)),
        t0 + Duration::from_millis(1),
        &lease(),
        |_, _, _| (),
    );
    let newest = a.transport.lease_reads.newest("b").unwrap();
    assert_eq!(
        (
            newest.state,
            newest.instance.as_deref(),
            newest.written_at_ms
        ),
        (NodeState::Live, Some("cafe"), 2_000)
    );
    // A listing's bodies count too.
    a.transport.note_heartbeats(
        Heartbeats::Listed(vec![body("fenced", "cafe", 2_000)]),
        t0 + Duration::from_millis(2),
        &lease(),
        |_, _, _| (),
    );
    assert_eq!(
        a.transport.lease_reads.newest("b").map(|o| o.state),
        Some(NodeState::Fenced)
    );
}

/// A runtime restarted in place (same process, same node id, a new
/// instance) whose first heartbeat has landed is not a twin of its
/// predecessor: the process may still hold the predecessor's heartbeat as
/// last read, and a read of a peer alone applies every node as last read.
/// A heartbeat of another process under this id still is a twin.
#[tokio::test]
async fn a_runtime_restarted_in_place_is_not_its_own_predecessors_twin() {
    use super::process::{HeartbeatRead, Heartbeats};
    let store = Arc::new(SlowNodeReads::default());
    let process = super::process::NodeProcess::new();
    let runtime = || {
        let shared: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
        let mut config = ClusterConfig::over_one_client("a", "http://a", shared);
        config.heartbeat = Duration::from_millis(100);
        // A 3 h ttl, so nothing runs in the background.
        config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 100).unwrap();
        config.process = Some(Arc::clone(&process));
        Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap()
    };
    let body = |instance: &str| {
        let text = format!(
            "wasmkeep-node 3\nlive {instance}\n{}\na\nhttp://a\n0.0.0\nt/\n\n\nserving\n\ntake\n",
            now_ms()
        );
        NodeInfo::decode(text.as_bytes()).unwrap()
    };
    let first = runtime();
    let old = first.membership.instance().unwrap().to_owned();
    // Its own heartbeat, as the process last read it.
    first.transport.note_heartbeats(
        Heartbeats::Read(vec![(
            "a".to_owned(),
            HeartbeatRead::Found(Box::new(body(&old))),
        )]),
        std::time::Instant::now(),
        &lease(),
        |_, _, _| (),
    );
    first.leave_process();
    drop(first);
    let second = runtime();
    assert_ne!(second.membership.instance(), Some(old.as_str()));
    second.heartbeat_reached_bucket(now_ms());
    // A peer read before this runtime's first listing.
    publish_tls(&store, "b", now_ms(), 1).await;
    assert!(second.read_heartbeats(&["b".to_owned()]).await);
    assert!(
        !second.identity_taken(),
        "the restarted runtime stopped on its predecessor's heartbeat"
    );
    // Another process's heartbeat under this id: a twin.
    second.transport.note_heartbeats(
        Heartbeats::Read(vec![(
            "a".to_owned(),
            HeartbeatRead::Found(Box::new(body("beef"))),
        )]),
        std::time::Instant::now(),
        &lease(),
        |_, _, _| (),
    );
    assert!(second.read_heartbeats(&["b".to_owned()]).await);
    assert!(second.identity_taken());
}

/// The first read of a heartbeat dated ahead is the process's (ADR 0038:
/// its apps share the trust table): a runtime that joins the process after
/// another one clamped a dead peer with a fast clock, or one restarted in
/// place, does not count that heartbeat as written now and trust the peer
/// for another horizon, nor rebuild the pools for it.
#[tokio::test]
async fn a_runtime_that_joins_late_does_not_trust_a_dead_fast_clock_peer_again() {
    let store = Arc::new(SlowNodeReads::default());
    let process = super::process::NodeProcess::new();
    let runtime = |id: &str, app: &str| {
        let shared: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
        let mut config = ClusterConfig::over_one_client(id, format!("http://{id}"), shared);
        config.heartbeat = Duration::from_millis(100);
        // Horizon 400 ms; a 3 h ttl, so nothing runs in the background.
        config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 100).unwrap();
        config.cluster_tls = Some(ClusterTlsConfig::new("https://a.test:7443"));
        config.process = Some(Arc::clone(&process));
        Cluster::new(&config, &StateRoot::new("", "t", app)).unwrap()
    };
    let shop = runtime("shop-1", "shop");
    // c's clock is an hour fast; it dies right after this write.
    publish_tls(&store, "c", now_ms() + 3_600_000, 1).await;
    let first_read = std::time::Instant::now();
    assert!(shop.refresh_view(true).await);
    assert_eq!(shop.check_tls_target("https://c.test:7443"), Ok(()));
    tokio::time::sleep(Duration::from_millis(600).saturating_sub(first_read.elapsed())).await;
    assert!(shop.refresh_view(true).await);
    assert!(shop.check_tls_target("https://c.test:7443").is_err());
    let pools = shop.clients();
    // Another app joins the process, and reads the same heartbeat.
    let blog = runtime("blog-1", "blog");
    assert!(blog.refresh_view(true).await);
    assert!(
        shop.check_tls_target("https://c.test:7443").is_err(),
        "the process trusts dead c again once another runtime joined"
    );
    // Restarted in place: the same again.
    drop(blog);
    let blog = runtime("blog-1", "blog");
    assert!(blog.refresh_view(true).await);
    assert!(shop.refresh_view(true).await);
    assert!(blog.check_tls_target("https://c.test:7443").is_err());
    assert!(Arc::ptr_eq(&pools, &shop.clients()), "pools churned");
}

/// The intents are read one bucket operation at a time, each within a
/// read attempt, not the whole refresh within one limit: a bucket that
/// answers every operation of a refresh slowly (200 ms each here, under
/// the 266 ms attempt, five of them past two attempts together) still has
/// the intents applied, late.
#[tokio::test]
async fn a_slow_bucket_still_applies_the_intents() {
    let store = Arc::new(SlowNodeReads::default());
    let shared: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let a = fast_node("a", &shared);
    a.identity().await.unwrap();
    store
        .others_delay_ms
        .store(200, std::sync::atomic::Ordering::SeqCst);
    store
        .inner
        .put(&StorePath::from("control/drain/a"), Vec::new().into())
        .await
        .unwrap();
    store
        .inner
        .put(
            &StorePath::from("control/changed"),
            b"drain a".to_vec().into(),
        )
        .await
        .unwrap();
    let started = std::time::Instant::now();
    while !a.draining() {
        assert!(
            started.elapsed() < Duration::from_secs(8),
            "the drain intent was never applied on a slow bucket"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A read issued later can still have been served before a fence or a
/// release landed: its `live` body of the same instance must not undo the
/// `fenced` one read before it. That process can never write again (its
/// object only changes by conditional writes, and the fence took it), so
/// a live body of it is stale whenever it is read.
#[tokio::test]
async fn a_live_body_read_late_never_undoes_a_fence_of_its_instance() {
    use super::process::{HeartbeatRead, Heartbeats};
    let store = Arc::new(SlowNodeReads::default());
    let a = quiet_tls_node(&store, 100);
    let at = now_ms();
    let body = |state: &str, instance: &str| {
        let text = format!(
            "wasmkeep-node 3\n{state} {instance}\n{at}\nb\nhttp://b\n0.0.0\nt/\nhttps://b.test:7443\n{}\nserving\n\ntake\n",
            "ab".repeat(32)
        );
        NodeInfo::decode(text.as_bytes()).unwrap()
    };
    let found =
        |n: NodeInfo| Heartbeats::Read(vec![("b".to_owned(), HeartbeatRead::Found(Box::new(n)))]);
    let t0 = std::time::Instant::now();
    a.transport
        .note_heartbeats(found(body("fenced", "beef")), t0, &lease(), |_, _, _| ());
    let fresh = a.transport.note_heartbeats(
        found(body("live", "beef")),
        t0 + Duration::from_millis(1),
        &lease(),
        |_, _, f| f.to_vec(),
    );
    assert!(fresh.is_empty(), "a stale live body undid the fence");
    assert_eq!(
        a.transport.heard_body("b").and_then(|n| n.lease),
        Some(wasmkeep_cluster::node_lease::NodeState::Fenced)
    );
    // A new process under that id may go live.
    let fresh = a.transport.note_heartbeats(
        found(body("live", "cafe")),
        t0 + Duration::from_millis(2),
        &lease(),
        |_, _, f| f.to_vec(),
    );
    assert_eq!(fresh, ["b"]);
}

/// ADR 0020, amendment of 2026-11-20: a node whose heartbeat is `released`
/// or `fenced` for an instance cannot come back as that instance (a new
/// process under that id has a new instance, found by the next listing or
/// a hello), so a round reads only the nodes that may still write: with 90
/// released node leases left by earlier clusters on the prefix and three
/// live nodes, a round reads four objects (this node's own included), not
/// 94.
#[tokio::test]
async fn a_round_reads_only_the_nodes_that_may_still_write() {
    let store = Arc::new(SlowNodeReads::default());
    let a = quiet_tls_node(&store, 3_000);
    for i in 0..90 {
        let id = format!("old-{i}");
        let body = format!(
            "wasmkeep-node 3\nreleased i{i}\n{}\n{id}\nhttp://{id}\n0.0.0\nt/\n\n\nserving\n\ntake\n",
            now_ms() - 86_400_000
        );
        store
            .inner
            .put(
                &StorePath::from(format!("nodes/{id}")),
                body.into_bytes().into(),
            )
            .await
            .unwrap();
    }
    for (i, id) in ["b", "c", "d"].into_iter().enumerate() {
        publish_tls(&store, id, now_ms(), u8::try_from(i + 1).unwrap()).await;
    }
    assert!(a.refresh_view(true).await);
    let gets = || store.node_gets.load(std::sync::atomic::Ordering::SeqCst);
    let before = gets();
    a.refresh_view(false).await;
    assert_eq!(
        gets() - before,
        4,
        "a round read the released node leases too"
    );
    // The listing still sees them all (discovery, and the free rule's
    // evidence for whatever records name them).
    assert_eq!(a.known_nodes.lock().unwrap().len(), 93);
}

/// A node lease body of node `id` (format 3): `state` and `instance` (`-`:
/// none) on its second line, `written_at` on its third, the heartbeat's
/// fields after them.
fn node_lease_body(id: &str, state: &str, instance: &str, written_at: u64) -> String {
    format!(
        "wasmkeep-node 3\n{state} {instance}\n{written_at}\n{id}\nhttp://{id}\n0.0.0\nt/\n\n\nserving\n\ntake\n"
    )
}

/// Several apps in one process share the heartbeats as last read (ADR
/// 0038). A sibling app's listing, made before this app's first write over
/// its stopped predecessor's `released` lease, holds that body for this
/// node's id; a read of a peer alone then applies it to this app's view
/// before this app read its own object again. It is the body this app's
/// first write replaced, not a twin. A body of another instance applied the
/// same way still is one.
#[tokio::test]
async fn a_siblings_read_of_this_nodes_predecessor_is_not_a_twin() {
    use super::process::Heartbeats;
    let store = Arc::new(SlowNodeReads::default());
    let process = super::process::NodeProcess::new();
    let runtime = |id: &str, app: &str| {
        let shared: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
        let mut config = ClusterConfig::over_one_client(id, format!("http://{id}"), shared);
        config.heartbeat = Duration::from_millis(100);
        config.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
        config.app = format!("t/{app}");
        config.process = Some(Arc::clone(&process));
        Cluster::new(&config, &StateRoot::new("", "t", app)).unwrap()
    };
    // The predecessor stopped cleanly a minute ago: the start check ends
    // at once.
    let then = now_ms() - 60_000;
    let released = node_lease_body("a", "released", "cafe", then);
    store
        .inner
        .put(
            &StorePath::from("nodes/a"),
            released.clone().into_bytes().into(),
        )
        .await
        .unwrap();
    let peer = |at: u64| node_lease_body("b", "live", "beef", at);
    store
        .inner
        .put(
            &StorePath::from("nodes/b"),
            peer(now_ms()).into_bytes().into(),
        )
        .await
        .unwrap();
    let sibling = runtime("s", "other");
    let a = runtime("a", "default");
    a.identity().await.unwrap();
    // From now on this app's reads of its own object never answer: what
    // the process holds for it is what the sibling read.
    *store.hang.lock().unwrap() = Some("nodes/a".to_owned());
    let decoded = |body: &str| NodeInfo::decode(body.as_bytes()).unwrap();
    sibling.transport.note_heartbeats(
        Heartbeats::Listed(vec![decoded(&released), decoded(&peer(now_ms()))]),
        std::time::Instant::now(),
        &lease(),
        |_, _, _| (),
    );
    assert!(a.read_heartbeats(&["b".to_owned()]).await);
    assert!(
        !a.identity_taken(),
        "stopped on its predecessor's body, read by a sibling app"
    );
    // Another instance under this id, read by the sibling: a twin.
    sibling.transport.note_heartbeats(
        Heartbeats::Listed(vec![
            decoded(&node_lease_body("a", "live", "feed", now_ms())),
            decoded(&peer(now_ms())),
        ]),
        std::time::Instant::now(),
        &lease(),
        |_, _, _| (),
    );
    assert!(a.read_heartbeats(&["b".to_owned()]).await);
    assert!(a.identity_taken());
}

/// The running twin check against a body of this node's own id, once this
/// process's first write replaced the predecessor `cafe` written at `at`:
/// copies of that writer's past are not a twin (its `released` or `fenced`
/// body, an earlier one), everything else is (a later body of it, another
/// instance, or a body naming no instance).
#[tokio::test]
async fn only_the_replaced_writers_past_is_not_a_twin() {
    let store = Arc::new(SlowNodeReads::default());
    let at = now_ms() - 60_000;
    let cases = [
        (
            "its released body",
            node_lease_body("a", "released", "cafe", at),
            false,
        ),
        (
            "its fenced body",
            node_lease_body("a", "fenced", "cafe", at),
            false,
        ),
        (
            "an earlier live body",
            node_lease_body("a", "live", "cafe", at - 500),
            false,
        ),
        (
            "a later body of it",
            node_lease_body("a", "live", "cafe", at + 1),
            true,
        ),
        (
            "another instance",
            node_lease_body("a", "released", "feed", at - 500),
            true,
        ),
        (
            "no instance",
            node_lease_body("a", "fenced", "-", at - 500),
            true,
        ),
    ];
    for (what, body, twin) in cases {
        let a = quiet_node(&store);
        *a.replaced.lock().unwrap() = Some(("cafe".to_owned(), at));
        a.heartbeat_reached_bucket(now_ms());
        let listed = NodeInfo::decode(body.as_bytes()).unwrap_or_else(|| panic!("{what}"));
        a.check_twin(&[listed]);
        assert_eq!(a.identity_taken(), twin, "{what}");
    }
}

/// Issue #642: a runtime stopped cleanly (its lease task ended with the
/// `released` write) whose cluster still lives, as one of its tasks
/// outliving the server keeps it, reads its successor's first `live`
/// write under its id. The successor runs in another process (no shared
/// transport knows its instance), so before the fix the stopped runtime
/// judged it a twin and logged "another process runs with this node id".
/// It writes and holds nothing any more: it judges no heartbeat of its id,
/// and the successor stays unique.
#[tokio::test]
async fn a_stopped_runtime_does_not_judge_its_successor_a_twin() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let runtime = || {
        let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
        config.heartbeat = Duration::from_millis(100);
        config.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
        Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap()
    };
    let old = runtime();
    tokio::time::timeout(Duration::from_secs(10), old.identity())
        .await
        .expect("the first runtime's start check")
        .unwrap();
    // A clean stop: the lease task writes `released` and ends.
    assert!(old.stop_node_lease(old.node_lease_stop_limit()).await);
    let new = runtime();
    tokio::time::timeout(Duration::from_secs(10), new.identity())
        .await
        .expect("the successor's start check")
        .unwrap();
    // The successor's own heartbeat has landed: the old runtime reads it.
    tokio::time::timeout(Duration::from_secs(10), async {
        while new
            .heartbeat_ok_ms
            .load(std::sync::atomic::Ordering::Relaxed)
            == 0
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the successor's heartbeat never landed");
    assert!(old.read_heartbeats(&["a".to_owned()]).await);
    assert!(old.list_heartbeats(Duration::from_secs(5)).await);
    assert!(
        !old.identity_taken(),
        "the stopped runtime judged its successor: {:?}",
        *old.identity.borrow()
    );
    // A few periods of the old runtime's own tasks, and the successor's.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!old.identity_taken(), "{:?}", *old.identity.borrow());
    assert!(!new.identity_taken(), "{:?}", *new.identity.borrow());
}

/// A node `a` on `store` whose start check outlasts the test (a 3 h ttl,
/// no object): it writes and reads nothing in the background.
fn quiet_node(store: &Arc<SlowNodeReads>) -> Arc<Cluster> {
    let shared: Arc<dyn ObjectStore> = Arc::clone(store) as Arc<dyn ObjectStore>;
    let mut config = ClusterConfig::over_one_client("a", "http://a", shared);
    config.heartbeat = Duration::from_millis(100);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 100).unwrap();
    Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap()
}

/// Writes `body` as node b's object on `store`.
async fn put_b(store: &SlowNodeReads, body: String) {
    store
        .inner
        .put(&StorePath::from("nodes/b"), body.into_bytes().into())
        .await
        .unwrap();
}

/// A peer whose heartbeat reads fail past its horizon is kept as last
/// read, and the failover wait sees nothing new of it: the watch does not
/// take it for a node that stopped writing (a kept request would then wait
/// for a fence its reads cannot bring). A read that answers again judges
/// it as before.
#[tokio::test]
async fn a_peer_kept_as_last_read_is_not_stale_to_the_failover_wait() {
    use wasmkeep_cluster::failover::Verdict;
    let store = Arc::new(SlowNodeReads::default());
    // Horizon 400 ms.
    let a = quiet_tls_node(&store, 100);
    put_b(&store, node_lease_body("b", "live", "beef", now_ms())).await;
    assert!(a.refresh_view(true).await);
    assert_eq!(a.failover.verdict("b"), Verdict::Forward);
    *store.fail.lock().unwrap() = Some("nodes/b".to_owned());
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!a.refresh_view(false).await);
    assert_eq!(
        a.failover.verdict("b"),
        Verdict::Forward,
        "a body kept after a failed read was judged as read again"
    );
    *store.fail.lock().unwrap() = None;
    assert!(a.refresh_view(false).await);
    assert!(matches!(a.failover.verdict("b"), Verdict::Stale { .. }));
}

/// A read that returns a body older than one the process already read
/// (ADR 0020, amendment on lease reads: a replica or a cache serving an
/// earlier version) is not news to the failover wait: an earlier
/// instance's body does not look like a restart to a kept request.
#[tokio::test]
async fn an_older_lease_body_read_later_misleads_no_kept_request() {
    use wasmkeep_cluster::failover::Verdict;
    let store = Arc::new(SlowNodeReads::default());
    let a = quiet_tls_node(&store, 100);
    let t0 = now_ms();
    put_b(&store, node_lease_body("b", "live", "cafe", t0)).await;
    assert!(a.refresh_view(true).await);
    let held_since = now_ms();
    tokio::time::sleep(Duration::from_millis(5)).await;
    // A stale read: the predecessor's last body, dated before.
    put_b(&store, node_lease_body("b", "live", "beef", t0 - 1_000)).await;
    assert!(a.refresh_view(false).await);
    assert_eq!(
        a.failover.verdict_since("b", held_since),
        Verdict::Forward,
        "an older instance's body read late looked like a restart"
    );
}

#[tokio::test(start_paused = true)]
async fn a_slow_round_past_the_read_cap_is_not_stalled() {
    let store = Arc::new(SlowNodeReads::default());
    let a = quiet_tls_node(&store, 3_000);
    let t = &a.transport;
    store
        .delay_ms
        .store(90, std::sync::atomic::Ordering::SeqCst);
    for i in 0..=super::process::HEARTBEAT_READ_CONCURRENCY {
        t.rounds.join(&format!("n{i}"), 100, Arc::downgrade(&a));
    }
    let landed = t.rounds_landed();
    t.round_joined.notify_one();
    // Past the 125 ms stall bound, only the second batch is still in flight.
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        store
            .node_gets_in_flight
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert!(!landed.has_changed().unwrap());
    assert!(!t.rounds.rounds_stalled(t.rounds_quiet_ms(), 100));
}

#[tokio::test(start_paused = true)]
async fn a_round_without_a_landing_still_stalls() {
    let store = Arc::new(SlowNodeReads::default());
    let a = quiet_tls_node(&store, 3_000);
    let t = &a.transport;
    store
        .delay_ms
        .store(500, std::sync::atomic::Ordering::SeqCst);
    t.rounds.join("n", 100, Arc::downgrade(&a));
    t.round_joined.notify_one();
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(t.rounds_quiet_ms().is_some());
    assert!(t.rounds.rounds_stalled(t.rounds_quiet_ms(), 100));
}

/// The heartbeat reads of a round go out at once, but at most
/// `HEARTBEAT_READ_CONCURRENCY` at a time: a prefix with many nodes does
/// not open a connection per node in one burst. Every node is still read,
/// in the order given.
#[tokio::test]
async fn a_round_caps_its_reads_in_flight() {
    let store = Arc::new(SlowNodeReads::default());
    let a = quiet_tls_node(&store, 3_000);
    let ids: Vec<String> = (0..80).map(|i| format!("n{i:02}")).collect();
    store
        .delay_ms
        .store(20, std::sync::atomic::Ordering::SeqCst);
    let reads = a.transport.read_each(&ids, Duration::from_secs(5)).await;
    let peak = store
        .node_gets_peak
        .load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        peak <= super::process::HEARTBEAT_READ_CONCURRENCY as u64,
        "{peak} reads in flight at once"
    );
    assert!(peak > 1, "the reads went out one at a time");
    let got: Vec<&String> = reads.iter().map(|(id, _)| id).collect();
    assert_eq!(got, ids.iter().collect::<Vec<_>>());
}

/// A node whose object is gone (`cluster forget`) leaves the process's
/// table of live senders at the first read that shows it, as its pins do,
/// not only once its last heartbeat's horizon has passed.
#[tokio::test]
async fn a_gone_node_leaves_the_live_senders_at_once() {
    let store = Arc::new(SlowNodeReads::default());
    // Horizon 3.3 s: nothing expires during the test.
    let a = quiet_tls_node(&store, 3_000);
    publish_tls(&store, "b", now_ms(), 1).await;
    assert!(a.refresh_view(true).await);
    assert!(a.transport.live_app("b").is_some());
    store
        .inner
        .delete(&StorePath::from("nodes/b"))
        .await
        .unwrap();
    assert!(a.refresh_view(true).await);
    assert_eq!(a.transport.live_app("b"), None, "a gone node kept as live");
}

/// A node found gone is remembered (so that a read issued before, landing
/// late, does not bring it back) only as long as such a read can still
/// land: the heartbeats as last read do not grow with every node id the
/// prefix ever had.
#[tokio::test]
async fn gone_nodes_are_forgotten_once_no_earlier_read_can_land() {
    use super::process::{HeartbeatRead, Heartbeats};
    let store = Arc::new(SlowNodeReads::default());
    let a = quiet_tls_node(&store, 100);
    let t0 = std::time::Instant::now();
    let body =
        NodeInfo::decode(node_lease_body("b", "released", "beef", 1_000).as_bytes()).unwrap();
    let limit = a.listing_limit();
    a.transport.note_heartbeats(
        Heartbeats::Read(vec![("b".to_owned(), HeartbeatRead::Found(Box::new(body)))]),
        t0,
        &lease(),
        |_, _, _| (),
    );
    a.transport.note_heartbeats(
        Heartbeats::Read(vec![("b".to_owned(), HeartbeatRead::Gone)]),
        t0 + Duration::from_millis(1),
        &lease(),
        |_, _, _| (),
    );
    assert_eq!(a.transport.heard_ids(), ["b"], "gone, and remembered");
    // Within the longest a read may take: still remembered.
    a.transport.note_heartbeats(
        Heartbeats::Listed(Vec::new()),
        t0 + limit,
        &lease(),
        |_, _, _| (),
    );
    assert_eq!(a.transport.heard_ids(), ["b"]);
    // Past it: forgotten.
    a.transport.note_heartbeats(
        Heartbeats::Listed(Vec::new()),
        t0 + limit * 2 + Duration::from_millis(2),
        &lease(),
        |_, _, _| (),
    );
    assert!(
        a.transport.heard_ids().is_empty(),
        "{:?}",
        a.transport.heard_ids()
    );
}

/// A node that starts on a prefix holding only stopped nodes (or nodes of
/// other apps) has no peer to say hello to: its first round of hellos is
/// kept for the first peer of its app that shows up live, rather than
/// spent on nobody (`say_hello` sends to those peers only).
#[tokio::test]
async fn only_live_peers_of_this_app_count_as_found_for_the_hellos() {
    let store = Arc::new(SlowNodeReads::default());
    let a = quiet_tls_node(&store, 3_000);
    let b = |state: &str, instance: &str| {
        format!(
            "wasmkeep-node 3\n{state} {instance}\n{}\nb\nhttp://b\n0.0.0\nt/default\n\n\nserving\n\ntake\n",
            now_ms()
        )
    };
    put_b(&store, b("released", "beef")).await;
    let other = format!(
        "wasmkeep-node 3\nlive f00d\n{}\nc\nhttp://c\n0.0.0\nt/other\n\n\nserving\n\ntake\n",
        now_ms()
    );
    store
        .inner
        .put(&StorePath::from("nodes/c"), other.into_bytes().into())
        .await
        .unwrap();
    assert!(a.refresh_view(true).await);
    assert!(!a.found_peers(), "a stopped node or another app's counted");
    put_b(&store, b("live", "cafe")).await;
    assert!(a.refresh_view(true).await);
    assert!(a.found_peers());
}

/// A start over a lease which was released long ago has nothing to wait for: the
/// second read of the start check comes at once, not half a period later.
#[tokio::test]
async fn a_start_over_a_lease_which_was_released_long_ago_does_not_wait() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let body = node_lease_body("a", "released", "beef", now_ms() - 3_600_000);
    let key = StorePath::from("nodes/a");
    store.put(&key, body.into_bytes().into()).await.unwrap();
    let mut config = ClusterConfig::over_one_client("a", "http://a", store);
    config.heartbeat = Duration::from_secs(60);
    config.lease = LeaseConfig::new(180_000, 5_000, 2_000, 1_000).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    let mut identity = a.identity.subscribe();
    tokio::time::timeout(
        Duration::from_secs(10),
        identity.wait_for(|s| *s == super::identity::Identity::Unique),
    )
    .await
    .expect("still waiting")
    .unwrap();
    assert!(a.node_lease_valid());
}

/// A node is not ready while it refuses the calls that its peers sign now, whoever its view
/// shows: a peer may join, or call, before the view has it. The skew is an hour here.
#[tokio::test]
async fn a_node_is_not_ready_before_its_floor_has_passed() {
    let words = "calls that other nodes sign now are still refused after the start";
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let hour = 3_600_000;
    let left = node_lease_body("a", "released", "beef", now_ms() - 48 * hour);
    let key = StorePath::from("nodes/a");
    store.put(&key, left.into_bytes().into()).await.unwrap();
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(&store));
    config.heartbeat = Duration::from_millis(hour);
    config.lease = LeaseConfig::new(3 * hour, 2 * hour, 2_000, hour).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    a.load_secret().await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let why = a.not_ready().expect("ready an hour early");
        if why == words {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "{why}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Alone by a whole listing: all the same.
    assert!(a.refresh_view(true).await);
    assert_eq!(a.not_ready(), Some(words));
}

/// One start of node a under a lease of 2.5 s (ttl plus grace), with the first read `early`
/// made before: how long after `since` it had its own lease.
async fn started_after(
    store: &Arc<dyn ObjectStore>,
    early: Option<Arc<super::identity::FirstRead>>,
    since: tokio::time::Instant,
) -> Duration {
    let mut config = ClusterConfig::over_one_client("a", "http://a", Arc::clone(store));
    config.heartbeat = Duration::from_millis(600);
    config.lease = LeaseConfig::new(2_000, 500, 200, 100).unwrap();
    config.first_read = early;
    config.data_dir_held = true;
    config.after_removal_wait = Some(AFTER_A_REMOVAL);
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    let mut identity = a.identity.subscribe();
    let unique = identity.wait_for(|s| *s != super::identity::Identity::Checking);
    let verdict = tokio::time::timeout(Duration::from_secs(20), unique)
        .await
        .expect("still waiting")
        .unwrap()
        .clone();
    assert_eq!(verdict, super::identity::Identity::Unique);
    since.elapsed()
}

const A_LAPSE: Duration = Duration::from_millis(2_500);
const AFTER_A_REMOVAL: Duration = Duration::from_millis(4_000);

/// The mark of a removal that only the first read saw: the key is watched for the longer
/// wait all the same, since that removal's delete may be sent once more.
#[tokio::test]
async fn a_mark_that_only_the_first_read_saw_makes_the_wait_longer() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let key = StorePath::from("nodes/a");
    let mark = wasmkeep_cluster::node_lease::encode_forgotten(now_ms());
    store.put(&key, mark.into()).await.unwrap();
    let early =
        super::identity::first_lease_read(Arc::clone(&store), String::new(), "a".to_owned()).await;
    assert!(early.is_some());
    store.delete(&key).await.unwrap();
    let took = started_after(&store, early, tokio::time::Instant::now()).await;
    assert!(took >= AFTER_A_REMOVAL, "after {took:?}");
}

/// A first read that hangs, and then finds a lease renewed just now: the wait begins when
/// the answer is there, not when the question was sent.
#[tokio::test]
async fn a_first_read_that_hangs_shortens_no_wait() {
    let slow = Arc::new(SlowNodeReads::default());
    let store: Arc<dyn ObjectStore> = Arc::clone(&slow) as _;
    let key = StorePath::from("nodes/a");
    let live = |at| node_lease_body("a", "live", "beef", at).into_bytes();
    store.put(&key, live(now_ms()).into()).await.unwrap();
    slow.delay_ms
        .store(2_700, std::sync::atomic::Ordering::SeqCst);
    let read = tokio::spawn(super::identity::first_lease_read(
        Arc::clone(&store),
        String::new(),
        "a".to_owned(),
    ));
    // Its process renews it once more before the bucket looks.
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    store.put(&key, live(now_ms()).into()).await.unwrap();
    let renewed = tokio::time::Instant::now();
    let early = read.await.unwrap();
    assert!(early.is_some());
    slow.delay_ms.store(0, std::sync::atomic::Ordering::SeqCst);
    let took = started_after(&store, early, renewed).await;
    assert!(took >= A_LAPSE, "over a live lease after {took:?}");
}

/// How long a start of node a waits over `end`, which the process before wrote `ended_ms`
/// after the first read found it live, unseen: the check itself begins `compiled_ms` after
/// that read.
async fn over_an_end_after_the_first_read(
    end: String,
    (ended_ms, compiled_ms): (u64, u64),
) -> Duration {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let key = StorePath::from("nodes/a");
    let live = node_lease_body("a", "live", "beef", now_ms());
    store.put(&key, live.into_bytes().into()).await.unwrap();
    let early =
        super::identity::first_lease_read(Arc::clone(&store), String::new(), "a".to_owned()).await;
    let read = tokio::time::Instant::now();
    assert!(early.is_some());
    let ended = read + Duration::from_millis(ended_ms);
    let write = async {
        tokio::time::sleep_until(ended).await;
        store.put(&key, end.into_bytes().into()).await.unwrap();
    };
    let start = async {
        tokio::time::sleep_until(read + Duration::from_millis(compiled_ms)).await;
        started_after(&store, early, ended).await
    };
    tokio::join!(write, start).1
}

/// A process that renewed its lease and ended after the first read is waited for as if its
/// end had been read first: the wait that began earlier is over with what it watched.
#[tokio::test]
async fn an_end_that_came_after_the_first_read_has_a_wait_of_its_own() {
    // While the components were compiled, and between two reads of the check.
    for times in [(2_200, 3_000), (2_200, 0)] {
        let at = now_ms() + times.0;
        let ends = [
            node_lease_body("a", "released", "beef", at),
            node_lease_body("a", "fenced", "beef", at),
            // A clock an hour ahead: the wait of a live one, from when it is seen.
            node_lease_body("a", "released", "beef", at + 3_600_000),
            node_lease_body("a", "released", "beef", at)
                .replace("\ntake\n", "\ntake complete=beef\n"),
        ];
        assert!(wasmkeep_cluster::node_lease::is_stopped_complete(
            ends[3].as_bytes()
        ));
        let [released, fenced, ahead, complete] =
            ends.map(|end| over_an_end_after_the_first_read(end, times));
        let (released, fenced, ahead, complete) = tokio::join!(released, fenced, ahead, complete);
        let least = A_LAPSE - Duration::from_millis(50);
        assert!(released >= least, "{times:?}: released {released:?}");
        assert!(fenced >= least, "{times:?}: fenced {fenced:?}");
        assert!(ahead >= least, "{times:?}: a clock ahead {ahead:?}");
        assert!(ahead < A_LAPSE * 3, "{times:?}: a clock ahead {ahead:?}");
        assert!(complete < least, "{times:?}: a complete stop {complete:?}");
    }
}

/// The word of a complete stop is not earned while an attempt that the bucket client hid
/// behind its own retry may still land, nor when what the stop waited for did not end.
#[tokio::test(start_paused = true)]
async fn a_hidden_attempt_without_an_answer_costs_the_word() {
    use std::sync::atomic::Ordering::Acquire;
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let attempts = crate::settle::Settle::new();
    let mut config = ClusterConfig::over_one_client("a", "http://a", store);
    config.heartbeat = Duration::from_secs(3_600);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
    config.attempts = Some(Arc::clone(&attempts));
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    let says = async |ended: bool| {
        a.stop_writing(ended, tokio::time::Instant::now()).await;
        a.stopped_complete.load(Acquire)
    };
    assert!(says(true).await);
    assert!(!says(false).await);
    attempts.lose_one();
    assert!(!says(true).await);
    tokio::time::sleep(Duration::from_secs(39)).await;
    assert!(!says(true).await);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(says(true).await);
}

/// Without a record of the attempts nobody can tell what the client's own retries hid: a
/// server embedded in another program that gives none never says the word.
#[tokio::test]
async fn without_a_record_of_the_attempts_no_stop_is_complete() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let config = ClusterConfig::over_one_client("a", "http://a", store);
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    a.stop_writing(true, tokio::time::Instant::now()).await;
    let says = a
        .stopped_complete
        .load(std::sync::atomic::Ordering::Acquire);
    assert!(!says);
}

/// A runtime that starts in a process that already read the nodes (a
/// second app, or a runtime restarted in place) reads them by key in its
/// first round, and leaves the listing to the listing task: a slow LIST
/// holds up neither its view nor, so, its early reads. A process that read
/// nothing yet still lists first, to find its peers.
#[tokio::test]
async fn a_runtime_joining_a_process_does_not_wait_for_a_slow_listing() {
    let store = Arc::new(SlowNodeReads::default());
    let process = super::process::NodeProcess::new();
    let shared = || Arc::clone(&store) as Arc<dyn ObjectStore>;
    // Shop, which never gets past its start check, read b already.
    let mut config = ClusterConfig::over_one_client("shop-1", "http://shop-1", shared());
    config.heartbeat = Duration::from_millis(100);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 100).unwrap();
    config.process = Some(Arc::clone(&process));
    let shop = Cluster::new(&config, &StateRoot::new("", "t", "shop")).unwrap();
    put_b(&store, node_lease_body("b", "live", "beef", now_ms())).await;
    assert!(shop.read_heartbeats(&["b".to_owned()]).await);
    // Every LIST of `nodes/` 3 s late: past the two attempts (2 s) an
    // inline listing gets.
    store
        .list_nodes_delay_ms
        .store(3_000, std::sync::atomic::Ordering::SeqCst);
    // Blog joins with a short lease: its start check ends in about 1.2 s.
    let mut config = ClusterConfig::over_one_client("blog-1", "http://blog-1", shared());
    config.heartbeat = Duration::from_millis(100);
    config.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    config.process = Some(Arc::clone(&process));
    let blog = Cluster::new(&config, &StateRoot::new("", "t", "blog")).unwrap();
    let mut identity = blog.identity.subscribe();
    tokio::time::timeout(
        Duration::from_secs(20),
        identity.wait_for(|s| *s == super::identity::Identity::Unique),
    )
    .await
    .expect("blog never started")
    .unwrap();
    let unique = std::time::Instant::now();
    let attempt = blog.heartbeat_read_attempt;
    loop {
        if blog.known_nodes.lock().unwrap().iter().any(|n| n == "b") {
            break;
        }
        assert!(
            unique.elapsed() < attempt,
            "blog's first round waited for the slow listing"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Two apps in one process share the heartbeats as last read. When one
/// app's read finds a peer fenced, the other app's failover wait takes
/// the fence at its next view, though its own read was not the one that
/// found it (its rounds no longer read a stopped node).
#[tokio::test]
async fn a_fence_another_app_read_reaches_this_apps_failover_wait() {
    use wasmkeep_cluster::failover::Verdict;
    let store = Arc::new(SlowNodeReads::default());
    let process = super::process::NodeProcess::new();
    let runtime = |id: &str, app: &str| {
        let shared: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
        let mut config = ClusterConfig::over_one_client(id, format!("http://{id}"), shared);
        config.heartbeat = Duration::from_millis(100);
        // A 3 h ttl, so nothing runs in the background.
        config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 100).unwrap();
        config.process = Some(Arc::clone(&process));
        Cluster::new(&config, &StateRoot::new("", "t", app)).unwrap()
    };
    let shop = runtime("shop-1", "shop");
    let blog = runtime("blog-1", "blog");
    let at = now_ms();
    put_b(&store, node_lease_body("b", "live", "beef", at)).await;
    let c = node_lease_body("c", "live", "f00d", at);
    store
        .inner
        .put(&StorePath::from("nodes/c"), c.into_bytes().into())
        .await
        .unwrap();
    assert!(
        shop.read_heartbeats(&["b".to_owned(), "c".to_owned()])
            .await
    );
    assert!(
        blog.read_heartbeats(&["b".to_owned(), "c".to_owned()])
            .await
    );
    assert_eq!(blog.failover.verdict("b"), Verdict::Forward);
    put_b(&store, node_lease_body("b", "fenced", "beef", at)).await;
    assert!(shop.read_heartbeats(&["b".to_owned()]).await);
    // Blog reads another node only.
    assert!(blog.read_heartbeats(&["c".to_owned()]).await);
    assert!(
        matches!(blog.failover.verdict("b"), Verdict::Stopping { .. }),
        "{:?}",
        blog.failover.verdict("b")
    );
}

/// The runtimes of one process read each node's heartbeat once a round
/// between them, not once each (ADR 0020, amendment of 2026-12-18): one
/// task of the process reads, and every runtime applies each read as it
/// lands, so each keeps its own view at the age it had when it read
/// alone. The runtime whose cluster made the process's transport stopping
/// does not stop those reads: the other's trust keeps being renewed.
#[tokio::test]
async fn the_runtimes_of_a_process_share_one_read_of_each_heartbeat() {
    use std::sync::atomic::Ordering::SeqCst;
    let store = Arc::new(SlowNodeReads::default());
    let process = super::process::NodeProcess::new();
    let runtime = |id: &str, app: &str| {
        let shared: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
        let mut config = ClusterConfig::over_one_client(id, format!("http://{id}"), shared);
        config.heartbeat = Duration::from_millis(100);
        config.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
        config.process = Some(Arc::clone(&process));
        Cluster::new(&config, &StateRoot::new("", "t", app)).unwrap()
    };
    // Two peers of another process, renewing every 100 ms.
    let writer = {
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            loop {
                for (id, instance) in [("c", "f00d"), ("d", "d00d")] {
                    let body = node_lease_body(id, "live", instance, now_ms());
                    store
                        .inner
                        .put(
                            &StorePath::from(format!("nodes/{id}")),
                            body.into_bytes().into(),
                        )
                        .await
                        .unwrap();
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
    };
    let shop = runtime("shop-1", "shop");
    let blog = runtime("blog-1", "blog");
    for c in [&shop, &blog] {
        let mut identity = c.identity.subscribe();
        tokio::time::timeout(
            Duration::from_secs(20),
            identity.wait_for(|s| *s == super::identity::Identity::Unique),
        )
        .await
        .expect("a runtime never started")
        .unwrap();
    }
    let trusts = |c: &Cluster, id: &str| c.trust_ends.lock().unwrap().get(id).map(|t| t.0);
    let settled = std::time::Instant::now();
    while [&shop, &blog]
        .iter()
        .any(|c| trusts(c, "c").is_none() || trusts(c, "d").is_none())
    {
        assert!(settled.elapsed() < Duration::from_secs(5), "no view");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    // Four nodes (shop-1, blog-1, c, d) for 20 rounds: 80 reads shared,
    // 160 read apart, and the process listing (every ten rounds) reads
    // every body as well.
    let before = store.node_gets.load(SeqCst);
    tokio::time::sleep(Duration::from_millis(2_000)).await;
    let gets = store.node_gets.load(SeqCst) - before;
    eprintln!("{gets} reads of nodes/ in 20 rounds of two runtimes of one process");
    assert!(
        gets <= 120,
        "{gets} reads of nodes/ in 20 rounds of two runtimes of one process"
    );
    // The runtime that made the transport stops: the other's trust in c
    // is still renewed each round.
    shop.leave_process();
    drop(shop);
    let stopped = now_ms();
    let renewed = std::time::Instant::now();
    while trusts(&blog, "c").is_none_or(|w| w <= stopped + 200) {
        assert!(
            renewed.elapsed() < Duration::from_millis(2_000),
            "blog's view stopped with shop"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    writer.abort();
}

/// The early reads are planned again each time the process's round
/// lands, as they were after a runtime's own round (ADR 0020, amendments
/// of 2026-11-20 and 2026-12-18): a peer whose trust ends between two
/// rounds is read a lead before it ends, not at the runtime's next
/// period. With 1 s periods, c's trust (3.1 s) is made to end half a
/// period after the next round, and c writes again just after that round:
/// only an early read planned from that round's landing renews it in time.
#[tokio::test]
async fn a_trust_ending_between_two_rounds_is_read_early_in_time() {
    let store = Arc::new(SlowNodeReads::default());
    let shared: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let mut config = ClusterConfig::over_one_client("a", "http://a", shared);
    config.heartbeat = Duration::from_secs(1);
    // A 5 s lease: c, unchanged for 2.9 s, is not fenced meanwhile.
    config.lease = LeaseConfig::new(5_000, 200, 200, 100).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    let mut identity = a.identity.subscribe();
    tokio::time::timeout(
        Duration::from_secs(20),
        identity.wait_for(|s| *s == super::identity::Identity::Unique),
    )
    .await
    .expect("a never started")
    .unwrap();
    // Just after a round of the process was issued: the next one is about
    // a period away.
    let joined = std::time::Instant::now();
    let issued = loop {
        assert!(joined.elapsed() < Duration::from_secs(5), "no round");
        if let Some(next) = a.transport.next_round()
            && next > tokio::time::Instant::now() + Duration::from_millis(900)
        {
            break next;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    let round_ms =
        now_ms() + u64::try_from((issued - tokio::time::Instant::now()).as_millis()).unwrap();
    let put_c = |at: u64| {
        let store = Arc::clone(&store);
        async move {
            let body = node_lease_body("c", "live", "f00d", at);
            store
                .inner
                .put(&StorePath::from("nodes/c"), body.into_bytes().into())
                .await
                .unwrap();
        }
    };
    let trusted = |a: &Cluster| a.trust_ends.lock().unwrap().get("c").copied();
    // c's trust ends 500 ms after the next round.
    let first = round_ms + 500 - 3_100;
    put_c(first).await;
    a.want_listing();
    let seen = std::time::Instant::now();
    while trusted(&a).is_none() {
        assert!(seen.elapsed() < Duration::from_millis(500), "c not seen");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(trusted(&a), Some((first, first + 3_100)));
    // c writes again 300 ms after the next round.
    let second = round_ms + 300;
    tokio::time::sleep(Duration::from_millis(second.saturating_sub(now_ms()))).await;
    put_c(second).await;
    // Renewed by the end of the first trust, give or take a loaded runner
    // (the next round is 1 s after the last).
    tokio::time::sleep(Duration::from_millis(
        (first + 3_100 + 300).saturating_sub(now_ms()),
    ))
    .await;
    assert_eq!(
        trusted(&a).map(|t| t.0),
        Some(second),
        "c's trust was not renewed before it ended"
    );
}

/// A single runtime of its own, its process's rounds joined: started,
/// past its first round.
async fn joined_runtime(store: &Arc<SlowNodeReads>, every: Duration, ttl_ms: u64) -> Arc<Cluster> {
    let shared: Arc<dyn ObjectStore> = Arc::clone(store) as Arc<dyn ObjectStore>;
    let mut config = ClusterConfig::over_one_client("a", "http://a", shared);
    config.heartbeat = every;
    config.lease = LeaseConfig::new(ttl_ms, 200, 200, 100).unwrap();
    let a = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    let mut identity = a.identity.subscribe();
    tokio::time::timeout(
        Duration::from_secs(40),
        identity.wait_for(|s| *s == super::identity::Identity::Unique),
    )
    .await
    .expect("a never started")
    .unwrap();
    let joined = std::time::Instant::now();
    while a.transport.rounds.runtimes(|_| true).is_empty() {
        assert!(joined.elapsed() < Duration::from_secs(10), "a never joined");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    a
}

/// The process's rounds ending (a panic in them) leaves each runtime to
/// read the nodes itself, every period of its own, as it did alone: its
/// view, failovers and twin check are no later than before (ADR 0020,
/// amendment of 2026-12-18; ADR 0038, section 3). With the listings held
/// up, d (written once) is still read about once a period.
#[tokio::test]
async fn a_process_whose_rounds_ended_still_reads_each_node_every_period() {
    let store = Arc::new(SlowNodeReads::default());
    let body = node_lease_body("d", "live", "d00d", now_ms());
    store
        .inner
        .put(&StorePath::from("nodes/d"), body.into_bytes().into())
        .await
        .unwrap();
    let a = joined_runtime(&store, Duration::from_millis(200), 5_000).await;
    // No listing lands from now on.
    store
        .list_nodes_delay_ms
        .store(60_000, std::sync::atomic::Ordering::SeqCst);
    a.transport.end_rounds();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let gets_of_d = || {
        store
            .gets_by_key
            .lock()
            .unwrap()
            .get("nodes/d")
            .copied()
            .unwrap_or(0)
    };
    let before = gets_of_d();
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    let gets = gets_of_d() - before;
    assert!(
        gets >= 3,
        "d read {gets} times in five periods once the process's rounds ended"
    );
}

/// Each round of the process is timed in `wasmkeep_listing_seconds`, as
/// each runtime's round was (docs/operate/monitoring.md): once a period.
#[tokio::test]
async fn each_round_of_the_process_is_timed() {
    let store = Arc::new(SlowNodeReads::default());
    let _a = joined_runtime(&store, Duration::from_millis(100), 5_000).await;
    let before = crate::metrics::METRICS.listing_seconds.count();
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    let rounds = crate::metrics::METRICS.listing_seconds.count() - before;
    assert!(rounds >= 5, "{rounds} rounds timed in ten periods");
}

/// A runtime with a shorter period that joins between two rounds is read
/// at its own period from then on, not after the longer period the
/// rounds were waiting out.
#[tokio::test]
async fn a_shorter_period_joining_between_two_rounds_is_read_at_once() {
    let store = Arc::new(SlowNodeReads::default());
    let a = joined_runtime(&store, Duration::from_secs(2), 6_000).await;
    let mut landed = a.transport.rounds_landed();
    landed.borrow_and_update();
    tokio::time::timeout(Duration::from_secs(5), landed.changed())
        .await
        .expect("no round landed")
        .unwrap();
    // Just after a round: the next is 2 s away. A runtime of 200 ms joins.
    let token = a.transport.rounds.join("x", 200, Arc::downgrade(&a));
    a.transport.round_joined.notify_one();
    let next = tokio::time::timeout(Duration::from_millis(800), landed.changed()).await;
    a.transport.rounds.leave(token);
    assert!(
        next.is_ok(),
        "the runtime of 200 ms waited out the rounds' 2 s period"
    );
}

/// `wasmkeep_heartbeat_age_milliseconds` counts the peers' heartbeats
/// just read, once for the process, leaving out every node id the
/// process runs (whichever runtime issued the read).
#[test]
fn the_heartbeat_age_leaves_out_every_node_id_of_the_process() {
    let body = |id: &str, at: u64| {
        let text = format!(
            "wasmkeep-node 3\nlive beef\n{at}\n{id}\nhttp://{id}\n0.0.0\nt/\n\n\nserving\n\ntake\n"
        );
        NodeInfo::decode(text.as_bytes()).unwrap()
    };
    let all = [
        body("shop-1", 1_000),
        body("blog-1", 1_100),
        body("c", 1_200),
        body("d", 1_300),
    ];
    let fresh = ["shop-1", "blog-1", "c"].map(str::to_owned);
    let ages = super::view::heartbeat_ages(&all, &fresh, &["shop-1", "blog-1"], 2_000);
    assert_eq!(ages, [800]);
}

/// An early read that never ends (its task cancelled, or a panic in it)
/// counts as failed for the process: its heartbeat is not left marked
/// under way, and the next runtime due reads it instead of waiting for a
/// read that will never land.
#[tokio::test]
async fn a_cancelled_early_read_is_no_read_for_the_process() {
    let store = Arc::new(SlowNodeReads::default());
    let a = joined_runtime(&store, Duration::from_secs(1), 5_000).await;
    let body = node_lease_body("c", "live", "f00d", now_ms());
    store
        .inner
        .put(&StorePath::from("nodes/c"), body.into_bytes().into())
        .await
        .unwrap();
    a.want_listing();
    let held = std::time::Instant::now();
    while a.trust_ends.lock().unwrap().get("c").is_none() {
        assert!(held.elapsed() < Duration::from_secs(5), "c never trusted");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let w = a.trust_ends.lock().unwrap()["c"].0;
    *store.hang.lock().unwrap() = Some("nodes/c".to_owned());
    let mut read_early = HashMap::new();
    let cut = tokio::time::timeout(
        Duration::from_millis(200),
        a.read_early(&["c".to_owned()], &mut read_early),
    )
    .await;
    assert!(cut.is_err(), "the hanging read ended");
    let next = a.transport.rounds.read_early([("c".to_owned(), w)]);
    assert_eq!(next.read, ["c"], "{next:?}");
}

/// A read one runtime of a process makes is applied to every runtime in
/// the process's rounds as it lands, and a read issued before one already
/// applied changes nothing for any of them (ADR 0020, amendment of
/// 2026-12-18): no runtime judges a peer by a body older than the newest
/// the process has, whichever runtime read it.
#[tokio::test]
async fn a_read_of_one_runtime_reaches_the_others_and_an_older_one_none() {
    use super::process::{HeartbeatRead, Heartbeats};
    use wasmkeep_cluster::failover::Verdict;
    let store = Arc::new(SlowNodeReads::default());
    let process = super::process::NodeProcess::new();
    let runtime = |id: &str, app: &str| {
        let shared: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
        let mut config = ClusterConfig::over_one_client(id, format!("http://{id}"), shared);
        config.heartbeat = Duration::from_millis(100);
        // A 3 h ttl, so nothing runs in the background.
        config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 100).unwrap();
        config.process = Some(Arc::clone(&process));
        Cluster::new(&config, &StateRoot::new("", "t", app)).unwrap()
    };
    let shop = runtime("shop-1", "shop");
    let blog = runtime("blog-1", "blog");
    // Both in the process's rounds, as their heartbeat loops join them.
    for c in [&shop, &blog] {
        c.transport.rounds.join(&c.node_id, 100, Arc::downgrade(c));
    }
    let read = |written_at: u64| {
        let body = node_lease_body("c", "live", "f00d", written_at);
        Heartbeats::Read(vec![(
            "c".to_owned(),
            HeartbeatRead::Found(Box::new(NodeInfo::decode(body.as_bytes()).unwrap())),
        )])
    };
    let trusts = |c: &Cluster| c.trust_ends.lock().unwrap().get("c").map(|t| t.0);
    let (older, newer) = (now_ms() - 50, now_ms());
    let issued_first = std::time::Instant::now();
    let issued_last = issued_first + Duration::from_millis(1);
    // Shop's later read lands first: blog has it too, without reading.
    shop.apply_heartbeats(read(newer), issued_last);
    assert_eq!(trusts(&blog), Some(newer));
    assert_eq!(blog.failover.verdict("c"), Verdict::Forward);
    // A read issued before it lands late, by either runtime: neither
    // moves back.
    shop.apply_heartbeats(read(older), issued_first);
    blog.apply_heartbeats(read(older), issued_first);
    for c in [&shop, &blog] {
        assert_eq!(trusts(c), Some(newer), "{}", c.node_id);
        assert_eq!(c.failover.verdict("c"), Verdict::Forward);
    }
}

/// Past the cap on reads in flight, hung reads do not queue behind one
/// another: with three reads that never answer spread over 70 peers
/// (more than 32 apart), the round ends in about one attempt, and the
/// peers that answered are applied as they land, before the round ends,
/// so their trust is renewed while the others hang.
#[tokio::test]
async fn hung_reads_past_the_cap_hold_up_neither_the_round_nor_the_answers() {
    let store = Arc::new(SlowNodeReads::default());
    // Heartbeat reads time out after 1 s.
    let a = quiet_tls_node(&store, 3_000);
    let ids: Vec<String> = (0..70).map(|i| format!("n{i:02}")).collect();
    for (i, id) in ids.iter().enumerate() {
        publish_tls(&store, id, now_ms(), u8::try_from(i + 1).unwrap()).await;
    }
    assert!(a.refresh_view(true).await);
    let newer = now_ms() + 1;
    for (i, id) in ids.iter().enumerate() {
        publish_tls(&store, id, newer, u8::try_from(i + 1).unwrap()).await;
    }
    *store.hang_all.lock().unwrap() = ["nodes/n00", "nodes/n33", "nodes/n66"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    let started = std::time::Instant::now();
    let round = {
        let a = Arc::clone(&a);
        tokio::spawn(async move { a.refresh_view(false).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        a.transport.heard_body("n40").map(|n| n.written_at_ms),
        Some(newer),
        "an answered read waited for the round's hung ones"
    );
    assert!(!round.await.unwrap(), "hung reads are a failed round");
    let took = started.elapsed();
    assert!(
        took < Duration::from_millis(1_800),
        "the round took {took:?}"
    );
    assert_ne!(
        a.transport.heard_body("n33").map(|n| n.written_at_ms),
        Some(newer),
        "a hung read's node stays as last read"
    );
    assert!(a.transport.heard_body("n33").is_some());
}

/// Join reads (a hello, a hop, or the name on an unknown certificate,
/// which anyone reaching the cluster port can present) do not set the
/// latency the early reads are planned on: only rounds do.
#[tokio::test]
async fn join_reads_do_not_plan_the_early_reads() {
    let store = Arc::new(SlowNodeReads::default());
    let a = quiet_tls_node(&store, 3_000);
    publish_tls(&store, "b", now_ms(), 1).await;
    store
        .delay_ms
        .store(200, std::sync::atomic::Ordering::SeqCst);
    let slowest = || a.slowest_read_ms.load(std::sync::atomic::Ordering::Relaxed);
    let before = slowest();
    a.read_joined(&["b".to_owned()]).await;
    assert_eq!(slowest(), before, "a join read set the planned latency");
    a.read_heartbeats(&["b".to_owned()]).await;
    assert!(slowest() >= 200);
}

/// Two apps in one process: blog joins while every read of x fails, and
/// sees x only as the process last read it, long ago. Nothing blog read
/// shows x stopped writing, so a request for x's actors is not kept.
#[tokio::test]
async fn an_app_joining_while_a_peers_reads_fail_keeps_no_request_for_it() {
    use wasmkeep_cluster::failover::Verdict;
    let store = Arc::new(SlowNodeReads::default());
    let process = super::process::NodeProcess::new();
    let runtime = |id: &str, app: &str| {
        let shared: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
        let mut config = ClusterConfig::over_one_client(id, format!("http://{id}"), shared);
        config.heartbeat = Duration::from_millis(100);
        // Horizon 400 ms; a 3 h ttl, so nothing runs in the background.
        config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 100).unwrap();
        config.process = Some(Arc::clone(&process));
        Cluster::new(&config, &StateRoot::new("", "t", app)).unwrap()
    };
    let shop = runtime("shop-1", "shop");
    let x = node_lease_body("x", "live", "beef", now_ms());
    store
        .inner
        .put(&StorePath::from("nodes/x"), x.into_bytes().into())
        .await
        .unwrap();
    put_b(&store, node_lease_body("b", "live", "cafe", now_ms())).await;
    assert!(
        shop.read_heartbeats(&["x".to_owned(), "b".to_owned()])
            .await
    );
    *store.fail.lock().unwrap() = Some("nodes/x".to_owned());
    tokio::time::sleep(Duration::from_millis(500)).await;
    let blog = runtime("blog-1", "blog");
    put_b(&store, node_lease_body("b", "live", "cafe", now_ms())).await;
    assert!(blog.read_heartbeats(&["b".to_owned()]).await);
    assert_eq!(blog.failover.verdict("x"), Verdict::Forward);
}

/// Another app's read of an older body (a replica behind) is no news to
/// this app's failover wait either: it does not look like a restart.
#[tokio::test]
async fn another_apps_older_read_misleads_no_kept_request() {
    use wasmkeep_cluster::failover::Verdict;
    let store = Arc::new(SlowNodeReads::default());
    let process = super::process::NodeProcess::new();
    let runtime = |id: &str, app: &str| {
        let shared: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
        let mut config = ClusterConfig::over_one_client(id, format!("http://{id}"), shared);
        config.heartbeat = Duration::from_millis(100);
        config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 100).unwrap();
        config.process = Some(Arc::clone(&process));
        Cluster::new(&config, &StateRoot::new("", "t", app)).unwrap()
    };
    let shop = runtime("shop-1", "shop");
    let blog = runtime("blog-1", "blog");
    let t0 = now_ms();
    put_b(&store, node_lease_body("b", "live", "cafe", t0)).await;
    assert!(blog.read_heartbeats(&["b".to_owned()]).await);
    let held_since = now_ms();
    tokio::time::sleep(Duration::from_millis(5)).await;
    // Shop's read is served the predecessor's last body.
    put_b(&store, node_lease_body("b", "live", "beef", t0 - 1_000)).await;
    assert!(shop.read_heartbeats(&["b".to_owned()]).await);
    // Blog applies the process's view again, reading only its own object.
    blog.read_heartbeats(&["blog-1".to_owned()]).await;
    assert_eq!(
        blog.failover.verdict_since("b", held_since),
        Verdict::Forward
    );
}

/// A read issued before a node was found gone, landing while the gone
/// mark is kept, does not bring the node back.
#[tokio::test]
async fn a_late_read_does_not_bring_a_gone_node_back() {
    use super::process::{HeartbeatRead, Heartbeats};
    let store = Arc::new(SlowNodeReads::default());
    let a = quiet_tls_node(&store, 100);
    let t0 = std::time::Instant::now();
    let body = || {
        Box::new(NodeInfo::decode(node_lease_body("b", "live", "beef", 1_000).as_bytes()).unwrap())
    };
    a.transport.note_heartbeats(
        Heartbeats::Read(vec![("b".to_owned(), HeartbeatRead::Found(body()))]),
        t0,
        &lease(),
        |_, _, _| (),
    );
    a.transport.note_heartbeats(
        Heartbeats::Read(vec![("b".to_owned(), HeartbeatRead::Gone)]),
        t0 + Duration::from_millis(10),
        &lease(),
        |_, _, _| (),
    );
    let all = a.transport.note_heartbeats(
        Heartbeats::Read(vec![("b".to_owned(), HeartbeatRead::Found(body()))]),
        t0 + Duration::from_millis(5),
        &lease(),
        |all, _, _| all.to_vec(),
    );
    assert!(all.is_empty(), "a late read brought a gone node back");
    assert_eq!(a.transport.heard_ids(), ["b"], "still remembered as gone");
}

/// `wasmkeep_idle_compactions_total{outcome}` in this process.
fn idle_compactions(outcome: &str) -> u64 {
    crate::metrics::METRICS
        .idle_compactions
        .get(&[("outcome", outcome)])
        .load(std::sync::atomic::Ordering::SeqCst)
}

/// The counts of `continued` and `stopped` idle passes.
fn continued_stopped() -> (u64, u64) {
    (idle_compactions("continued"), idle_compactions("stopped"))
}

/// What [`pending_pass_release`] leaves.
struct PassReleasePending {
    gate: Arc<HangOneLeaseWrite>,
    store: Arc<dyn ObjectStore>,
    a: Arc<Cluster>,
    x: ActorAddress,
    key: String,
    generation: u64,
}

impl PassReleasePending {
    /// Lets releases through and retries the pending set until it is
    /// empty.
    async fn let_releases_land(&self) {
        self.gate
            .refuse_owner_releases
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let started = std::time::Instant::now();
        while !self.a.nothing_pending() {
            assert!(started.elapsed() < Duration::from_secs(10), "never ended");
            self.a.retry_pending().await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// ADR 0042: an idle pass stopped at its deadline whose release came back
/// pending. A node over a bucket that refuses releases of ownership
/// records holds `t/c/<name>`, arms a continuation for that hold as the
/// pass does, and releases: pending after a second, retried in the
/// background. The pass then detaches from its continuation, which stays
/// armed, and counts nothing.
async fn pending_pass_release(name: &str) -> PassReleasePending {
    let gate = Arc::new(HangOneLeaseWrite {
        inner: Arc::new(object_store::memory::InMemory::new()),
        hang: std::sync::atomic::AtomicBool::new(false),
        slow_owner_reads_ms: std::sync::atomic::AtomicU64::new(0),
        fail_releases: std::sync::atomic::AtomicU32::new(0),
        lose_release_replies: std::sync::atomic::AtomicU32::new(0),
        slow_owner_writes_ms: std::sync::atomic::AtomicU64::new(0),
        owner_writes: std::sync::atomic::AtomicU64::new(0),
        refuse_owner_releases: std::sync::atomic::AtomicBool::new(false),
        lose_owner_release_replies: std::sync::atomic::AtomicU32::new(0),
        owner_reads_passed: std::sync::atomic::AtomicU32::new(0),
        owner_reads_failed: std::sync::atomic::AtomicU32::new(0),
    });
    let store: Arc<dyn ObjectStore> = Arc::clone(&gate) as Arc<dyn ObjectStore>;
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let x = ActorAddress::new("t", "c", name).unwrap();
    let key = a.owner_key(&x);
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let generation = hold.generation().unwrap();
    a.idle_passes.arm(
        generation,
        crate::actor::compaction::Entry {
            key: key.to_string(),
            generation: generation - 1,
            snapshot_generation: generation - 1,
            version: wasmkeep_cluster::lease::Version("before".into()),
            released_ms: 1,
            due_ms: 1,
            attempts: 0,
            continued: 1,
            fruitless: 0,
            erase: false,
            again_ms: None,
            reseal: None,
        },
    );
    gate.refuse_owner_releases
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(hold.release().await, LeaseReturn::Pending);
    let counts = continued_stopped();
    assert_eq!(a.idle_passes.detach(&key, generation), None, "deferred");
    assert!(a.idle_passes.armed(&key));
    assert!(a.idle_passes.entries().is_empty());
    assert_eq!(continued_stopped(), counts, "not counted yet");
    PassReleasePending {
        gate,
        store,
        a,
        x,
        key: key.into(),
        generation,
    }
}

/// ADR 0042, a chain whose release is retried in the background: once it
/// lands, the continuation is queued on the version that release wrote,
/// at the pass's hold's generation, and the pass counts `continued`.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_release_landing_in_the_background_queues_its_continuation() {
    let p = pending_pass_release("landed").await;
    let (continued, stopped) = continued_stopped();
    p.let_releases_land().await;
    let meta = p
        .store
        .head(&StorePath::from(p.key.as_str()))
        .await
        .unwrap();
    let now = format!(
        "{}\n{}",
        meta.e_tag.unwrap_or_default(),
        meta.version.unwrap_or_default()
    );
    let queued = p.a.idle_passes.entries();
    assert_eq!(queued.len(), 1, "{queued:?}");
    assert_eq!(
        (
            queued[0].generation,
            queued[0].snapshot_generation,
            queued[0].continued
        ),
        (p.generation, p.generation - 1, 1)
    );
    assert!(
        same_version(&now, &queued[0].version.0),
        "the version the release wrote: {now:?} {:?}",
        queued[0].version
    );
    assert!(!p.a.idle_passes.armed(&p.key));
    assert_eq!(continued_stopped(), (continued + 1, stopped));
}

/// ADR 0042: a release retried in the background whose write lands with
/// its answer lost. The next try conflicts with it and comes back
/// superseded; the record read back names nobody at the pass's
/// generation, so it is that release: the continuation is queued on the
/// version read, and the pass counts `continued`.
#[tokio::test(flavor = "multi_thread")]
async fn a_background_release_landed_with_its_answer_lost_queues_its_continuation() {
    let p = pending_pass_release("lost").await;
    let (continued, stopped) = continued_stopped();
    p.gate
        .lose_owner_release_replies
        .store(1, std::sync::atomic::Ordering::SeqCst);
    p.let_releases_land().await;
    assert_eq!(
        p.gate
            .lose_owner_release_replies
            .load(std::sync::atomic::Ordering::SeqCst),
        0,
        "no reply was lost"
    );
    let meta = p
        .store
        .head(&StorePath::from(p.key.as_str()))
        .await
        .unwrap();
    let now = format!(
        "{}\n{}",
        meta.e_tag.unwrap_or_default(),
        meta.version.unwrap_or_default()
    );
    let queued = p.a.idle_passes.entries();
    assert_eq!(queued.len(), 1, "{queued:?}");
    assert_eq!(queued[0].generation, p.generation);
    assert!(same_version(&now, &queued[0].version.0));
    assert!(!p.a.idle_passes.armed(&p.key));
    assert_eq!(continued_stopped(), (continued + 1, stopped));
}

/// ADR 0042: a release retried in the background that finds the record
/// moved on (superseded) clears the armed continuation: nothing queued,
/// the pass counted `stopped`.
#[tokio::test(flavor = "multi_thread")]
async fn a_superseded_background_release_clears_the_continuation() {
    use wasmkeep_cluster::node_lease::OwnerRecord;
    let p = pending_pass_release("superseded").await;
    let (continued, stopped) = continued_stopped();
    // Another writer's record, a generation up.
    p.gate
        .inner
        .put(
            &StorePath::from(p.key.as_str()),
            OwnerRecord {
                holder: None,
                generation: p.generation + 1,
                recorded: None,
            }
            .encode()
            .into(),
        )
        .await
        .unwrap();
    p.let_releases_land().await;
    assert!(!p.a.idle_passes.armed(&p.key));
    assert!(p.a.idle_passes.entries().is_empty());
    assert_eq!(continued_stopped(), (continued, stopped + 1));
}

/// ADR 0042: an acquisition of the key here while the pass's release is
/// still retried clears the armed continuation (the record it would have
/// continued from is gone), and the release, superseded, queues nothing.
#[tokio::test(flavor = "multi_thread")]
async fn an_acquisition_here_clears_a_continuation_left_armed() {
    let p = pending_pass_release("acquired").await;
    let (continued, stopped) = continued_stopped();
    // The record still names this process: taken a generation up.
    let hold = LeaseHold::acquire(&p.a, &p.x).await.unwrap();
    assert_eq!(hold.generation(), Some(p.generation + 1));
    assert!(!p.a.idle_passes.armed(&p.key));
    assert_eq!(continued_stopped(), (continued, stopped + 1));
    p.let_releases_land().await;
    assert!(p.a.idle_passes.entries().is_empty());
    assert_eq!(
        continued_stopped(),
        (continued, stopped + 1),
        "counted once"
    );
    drop(hold);
}

/// ADR 0042: a lapse of this node's lease clears every armed continuation,
/// so a release that lands after it queues nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_lapse_clears_a_continuation_left_armed() {
    let p = pending_pass_release("lapsed").await;
    let (continued, stopped) = continued_stopped();
    p.a.end_holds_after_lapse();
    assert!(!p.a.idle_passes.armed(&p.key));
    assert_eq!(continued_stopped(), (continued, stopped + 1));
    wait_lease_valid(&p.a).await;
    p.let_releases_land().await;
    assert!(p.a.idle_passes.entries().is_empty(), "queued after a lapse");
    assert_eq!(continued_stopped(), (continued, stopped + 1));
}

/// A stale LIST must stay suppressed, but a LIST begun after DELETE proves
/// a same-key, same-second request was written again.
#[tokio::test]
async fn a_rewritten_move_survives_the_deleted_moves_cache() {
    use wasmkeep_cluster::control::Keys as _;
    let store = LaggingList::new();
    let cluster = fast_node("a", &(store.clone() as Arc<dyn ObjectStore>));
    let key = "state/t/default/moves/room/78/node-b";
    cluster.control_keys.put_empty(key).await.unwrap();
    assert!(cluster.refresh_control(None).await);
    let intent = cluster.moves()[0].clone();
    let started = Arc::new(tokio::sync::Notify::new());
    let resume = Arc::new(tokio::sync::Notify::new());
    *store.move_list_gate.lock().unwrap() = Some((started.clone(), resume.clone()));
    let reader = cluster.clone();
    let stale = tokio::spawn(async move { reader.refresh_control(None).await });
    started.notified().await;
    cluster.delete_move(&intent).await;
    cluster.control_keys.put_empty(key).await.unwrap();
    resume.notify_one();
    assert!(stale.await.unwrap());
    assert!(
        cluster.moves().is_empty(),
        "an in-flight listing resurrected a deleted move"
    );
    assert!(cluster.refresh_control(None).await);
    assert_eq!(
        cluster.moves(),
        [intent],
        "a later listing proves the identical request was rewritten"
    );
    assert!(cluster.deleted_moves.lock().unwrap().is_empty());
}

#[tokio::test]
async fn move_tie_warning_waits_for_a_successful_delete() {
    use tracing::instrument::WithSubscriber as _;
    use wasmkeep_cluster::control::Keys as _;
    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Logs {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let logs = Logs::default();
    let writer = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    async {
        let store = LaggingList::new();
        let cluster = fast_node("a", &(store.clone() as Arc<dyn ObjectStore>));
        // A 0.9 CLI writes the pair directly. The empty bodies contain no
        // evidence of whether the writers were old or concurrent.
        for target in ["node-a", "node-b"] {
            cluster
                .control_keys
                .put_empty(&format!("state/t/default/moves/room/78/{target}"))
                .await
                .unwrap();
        }
        assert!(cluster.refresh_control(None).await);
        store
            .fail_move_deletes
            .store(true, std::sync::atomic::Ordering::SeqCst);
        for _ in 0..3 {
            cluster.prune_moves().await;
        }
        let text = || String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        assert!(
            !text().contains("same time"),
            "warning before delete succeeded: {}",
            text()
        );
        assert_eq!(cluster.moves().len(), 2);
        store
            .fail_move_deletes
            .store(false, std::sync::atomic::Ordering::SeqCst);
        cluster.prune_moves().await;
        cluster.prune_moves().await;
        assert_eq!(text().matches("same time").count(), 1, "{}", text());
        assert!(text().contains("older CLI"), "{}", text());
        assert_eq!(cluster.moves().len(), 1);
    }
    .with_subscriber(subscriber)
    .await;
}

/// A move request whose key cannot be read is not started on, and the log
/// says so, once, when that has lasted three periods; a move already begun
/// goes on. Read again, it starts; gone, it is forgotten.
#[tokio::test]
async fn a_move_request_that_cannot_be_read_waits_and_is_said_once() {
    use tracing::instrument::WithSubscriber as _;
    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Logs {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let logs = Logs::default();
    let writer = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    async {
        let store = LaggingList::new();
        let cluster = fast_node("a", &(store.clone() as Arc<dyn ObjectStore>));
        let intent = control::MoveIntent {
            tenant: "t".into(),
            app: "default".into(),
            class: "room".into(),
            name: "x".into(),
            target: "node-b".into(),
            id: None,
            written_at_ms: now_ms(),
        };
        cluster.write_move_for_tests(&intent, true).await;
        cluster.set_moves_for_tests(vec![intent.clone()]);
        let refuse = |on| {
            store
                .fail_move_gets
                .store(on, std::sync::atomic::Ordering::SeqCst);
        };
        let said = || {
            String::from_utf8_lossy(&logs.0.lock().unwrap())
                .matches("cannot read the request")
                .count()
        };
        refuse(true);
        assert!(!cluster.move_stands(&intent).await);
        assert_eq!(said(), 0, "said at the first failure");
        assert!(cluster.move_still_stands(&intent.slot()).await);
        tokio::time::sleep(cluster.heartbeat_period() * 3).await;
        for _ in 0..3 {
            assert!(!cluster.move_stands(&intent).await);
        }
        assert_eq!(said(), 1);
        assert_eq!(
            cluster.moves(),
            std::slice::from_ref(&intent),
            "forgotten unread"
        );

        refuse(false);
        assert!(cluster.move_stands(&intent).await);
        cluster.write_move_for_tests(&intent, false).await;
        assert!(!cluster.move_still_stands(&intent.slot()).await);
        assert!(cluster.moves().is_empty());
    }
    .with_subscriber(subscriber)
    .await;
}

#[tokio::test]
async fn idle_sweep_election_ignores_a_lower_id_peer_of_the_version_before() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = ClusterConfig::over_one_client("b", "http://b", Arc::clone(&store));
    config.version = Some("0.20.0".into());
    config.heartbeat = Duration::from_millis(100);
    config.lease = LeaseConfig::new(1_000, 200, 200, 100).unwrap();
    let b = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    b.identity().await.unwrap();
    wait_lease_valid(&b).await;
    let mut info = node_info("a");
    info.version = "0.19.1".into();
    b.peers
        .write()
        .unwrap()
        .insert("a".into(), Peer::of(&info, 10_000).unwrap());
    assert!(!b.collects_expiry(), "older peer leads expiry");
    assert!(b.sweeps_idle(), "older peer cannot suppress the sweep");
    info.version = "0.20.0".into();
    b.peers
        .write()
        .unwrap()
        .insert("a".into(), Peer::of(&info, 10_000).unwrap());
    assert!(!b.sweeps_idle(), "lower-id sweep peer wins");
    info.drain = Some(DrainState::Draining);
    b.peers
        .write()
        .unwrap()
        .insert("a".into(), Peer::of(&info, 10_000).unwrap());
    assert!(b.sweeps_idle());
}

#[tokio::test(start_paused = true)]
async fn idle_sweep_loop_elects_one_node_and_recovers_a_pass() {
    use crate::actor::idle_sweep::tests::{SweepStore, fixture_with, released};
    let store: Arc<dyn ObjectStore> = Arc::new(SweepStore::aged());
    let config = |id: &str| {
        let mut c = ClusterConfig::over_one_client(id, format!("http://{id}"), Arc::clone(&store));
        c.version = Some("0.20.0".into());
        c.heartbeat = Duration::from_millis(100);
        c
    };
    let (_da, _sa, a) = fixture_with(config("a"));
    let (_db, _sb, b) = fixture_with(config("b"));
    a.identity().await.unwrap();
    b.identity().await.unwrap();
    for _ in 0..100 {
        if a.node_lease_valid() && b.node_lease_valid() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(a.node_lease_valid() && b.node_lease_valid());
    // Membership is supplied explicitly; the real spawned sweep loops
    // still make the election and execute discovery at their due time.
    let mut info = node_info("a");
    info.version = "0.20.0".into();
    b.peers
        .write()
        .unwrap()
        .insert("a".into(), Peer::of(&info, 10_000).unwrap());
    let key = released(&a, "loop").await;
    tokio::time::advance(Duration::from_secs(30 * 60)).await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(a.idle_passes.entries().len(), 1);
    assert_eq!(a.idle_passes.entries()[0].key, key);
    assert!(b.idle_passes.entries().is_empty());
}

/// A suspicion recorded before any heartbeat named the suspect's instance
/// takes the first instance seen and stays; one of another instance (the
/// node restarted) is dropped.
#[test]
fn a_suspicion_without_an_instance_takes_the_first_one_seen() {
    use super::view::keep_suspicion;
    let mut suspected = None;
    assert!(keep_suspicion(Some(Some("i1")), &mut suspected));
    assert_eq!(suspected.as_deref(), Some("i1"));
    // The next refresh, same instance: still suspected.
    assert!(keep_suspicion(Some(Some("i1")), &mut suspected));
    // The node restarted: chosen again at once.
    assert!(!keep_suspicion(Some(Some("i2")), &mut suspected));
    // Gone from the peer list, or a heartbeat naming no instance: kept.
    let mut none = None;
    assert!(keep_suspicion(None, &mut none));
    assert!(keep_suspicion(Some(None), &mut none));
    assert_eq!(none, None);
}

/// The instance id comes from the operating system's randomness, and the
/// start fails without it rather than fall back to the pid and the clock.
#[test]
fn the_instance_id_needs_randomness() {
    let id = instance_id(random_hex(8)).unwrap();
    assert_eq!(id.len(), 16);
    assert!(id.chars().all(|c| c.is_ascii_hexdigit()));
    assert_ne!(id, instance_id(random_hex(8)).unwrap());
    let refused = instance_id(Err("none".to_owned())).unwrap_err();
    assert!(refused.to_string().contains("instance id"), "{refused}");
}

/// A rebalance read takes the live peers and the nodes away from one
/// refresh (ADR 0040, section 14, amendment of 2026-11-28): held between
/// its two reads while a refresh publishes node a, stopped until then,
/// live again, it finds a in one list or the other, never in neither
/// (which would pause nothing). A read that let go of the view between
/// them would see the refresh publish meanwhile.
#[cfg(feature = "test-hooks")]
#[tokio::test(flavor = "multi_thread")]
async fn a_rebalance_read_never_finds_a_returning_node_in_neither_list() {
    use wasmkeep_cluster::node_lease::NodeState;
    let b = node("b");
    let info = |id: &str, state: NodeState| NodeInfo {
        address: format!("http://{id}"),
        app: b.serves.clone(),
        written_at_ms: now_ms(),
        lease: Some(state),
        ..node_info(id)
    };
    let stopped = vec![info("a", NodeState::Released), info("c", NodeState::Live)];
    b.apply_view(&stopped, &stopped, &["a".to_owned(), "c".to_owned()]);
    let lists = |(peers, away): &(Vec<RebalancePeer>, Vec<AwayNode>)| {
        (
            peers.iter().any(|p| p.node == "a"),
            away.iter().any(|g| g.node == "a"),
        )
    };
    assert_eq!(lists(&b.rebalance_view()), (false, true), "a stopped");

    let back = vec![info("a", NodeState::Live), info("c", NodeState::Live)];
    b.read_gap.arm();
    let reader = {
        let b = Arc::clone(&b);
        std::thread::spawn(move || b.rebalance_view())
    };
    assert!(b.read_gap.entered_within(Duration::from_secs(5)));
    let writer = {
        let b = Arc::clone(&b);
        std::thread::spawn(move || b.apply_view(&back, &back, &["a".to_owned()]))
    };
    // A read that holds the view keeps the refresh waiting; one that let
    // go of it sees the refresh end here.
    let until = std::time::Instant::now() + Duration::from_secs(1);
    while !writer.is_finished() && std::time::Instant::now() < until {
        std::thread::sleep(Duration::from_millis(10));
    }
    b.read_gap.release();
    let read = reader.join().unwrap();
    writer.join().unwrap();
    assert_ne!(lists(&read), (false, false), "a in neither list");
    assert_eq!(lists(&b.rebalance_view()), (true, false), "a back");
}

/// Move requests with ids (ADR 0017, amendment of 2026-12-10): a node
/// deletes exactly the request it pruned, and a request to the same
/// target written after that delete is neither deleted nor suppressed.
#[tokio::test]
async fn a_node_deletes_only_the_move_request_with_its_id() {
    use wasmkeep_cluster::control::Keys as _;
    let store = LaggingList::new();
    let cluster = fast_node("a", &(store.clone() as Arc<dyn ObjectStore>));
    let base = "state/t/default/moves/room/78";
    for last in ["node-b.02", "node-a.01"] {
        cluster
            .control_keys
            .put_empty(&format!("{base}/{last}"))
            .await
            .unwrap();
    }
    assert!(cluster.refresh_control(None).await);
    // The newer, or on a tie the key that sorts first: node-a's.
    let kept = cluster.prune_moves().await;
    assert_eq!(kept.len(), 1, "{kept:?}");
    assert_eq!(kept[0].id.as_deref(), Some("01"));
    assert_eq!(kept[0].slot(), format!("{base}/node-a"));
    let gone = format!("{base}/node-b.02");
    assert_eq!(cluster.control_keys.get_body(&gone).await.unwrap(), None);
    // Asked again for node-b: a key of its own, listed and not suppressed.
    let again = format!("{base}/node-b.03");
    cluster.control_keys.put_empty(&again).await.unwrap();
    assert!(cluster.refresh_control(None).await);
    assert!(
        cluster.moves().iter().any(|m| m.key() == again),
        "{:?}",
        cluster.moves()
    );
}

/// Idle expiry's read of the alarm index (#479, #473): at most `pages`
/// pages of 1,000 entries a pass, from where the previous pass stopped,
/// as `(class, name encoded as record keys are)`; the next read lists the
/// rest and says the index's end was reached. Keys that are no entry are
/// skipped.
#[tokio::test]
async fn the_alarm_index_is_read_at_most_its_pages_from_the_cursor() {
    use wasmkeep_cluster::alarm_index::{Entry, key_tail};
    use wasmkeep_cluster::expiry::ALARM_PAGES_PER_PASS;
    use wasmkeep_cluster::store::{PAGE, Store as _};
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let c = fast_node("a", &store);
    let total = 2 * PAGE + 500;
    for i in 0..total {
        let tail = key_tail("c", &format!("n{i:06}"), &Entry::legacy(1_000 + i as u64));
        c.control_keys
            .put(&c.state_root().key(Family::Alarms, &tail), Vec::new())
            .await
            .unwrap();
    }
    c.control_keys
        .put(
            &c.state_root().key(Family::Alarms, "not-an-entry"),
            Vec::new(),
        )
        .await
        .unwrap();
    let (first, to) = c.alarmed_actors(None, 2).await.unwrap();
    assert_eq!(first.len(), 2 * PAGE);
    let encoded = |i: usize| wasmkeep_storage::encode_segment(&format!("n{i:06}"));
    assert!(first.contains(&("c".to_owned(), encoded(0))));
    assert!(!first.contains(&("c".to_owned(), encoded(2 * PAGE))));
    assert!(to.is_some());
    let (rest, end) = c.alarmed_actors(to.as_deref(), 2).await.unwrap();
    assert_eq!(rest.len(), 500);
    assert!(rest.contains(&("c".to_owned(), encoded(total - 1))));
    assert_eq!(end, None, "the index's end was reached");
    assert_eq!(ALARM_PAGES_PER_PASS, 10);
}

/// Idle expiry's window (ADR 0054, section 6; #479): at most
/// `PAGES_PER_PASS` pages of 1,000 records of a class a pass, its cursor
/// the last name listed; from there the next window lists the rest and
/// says the class's end was reached. A pass starts up to 1,000 expiries.
#[tokio::test]
async fn an_expiry_window_lists_at_most_its_pages_from_the_cursor() {
    use wasmkeep_cluster::expiry::{Budget, MAX_PER_PASS, PAGES_PER_PASS};
    use wasmkeep_cluster::store::{PAGE, Store as _};
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let c = fast_node("a", &store);
    let folder = c.state_root().key(Family::Owners, "c");
    let total = PAGES_PER_PASS * PAGE + 500;
    for i in 0..total {
        c.control_keys
            .put(&format!("{folder}/n{i:06}"), vec![0])
            .await
            .unwrap();
    }
    let (first, to) = c
        .list_owner_window("c", None, PAGES_PER_PASS)
        .await
        .unwrap();
    assert_eq!(first.len(), PAGES_PER_PASS * PAGE);
    let last = format!("n{:06}", PAGES_PER_PASS * PAGE - 1);
    assert_eq!(to.as_deref(), Some(last.as_str()));
    assert!(first.iter().all(|l| !l.version.is_empty()));
    let (rest, end) = c
        .list_owner_window("c", to.as_deref(), PAGES_PER_PASS)
        .await
        .unwrap();
    assert_eq!(rest.len(), 500);
    assert_eq!(rest[0].name, format!("n{:06}", PAGES_PER_PASS * PAGE));
    assert_eq!(end, None);
    assert_eq!(MAX_PER_PASS, 1_000);
    assert_eq!(Budget::default().expiries, 1_000);
}

/// What a tenure reads of its witness's node (ADR 0046, "a node out of the
/// view is not a node that left"): a process stop says `draining` in its
/// heartbeats until its ports close (issue #484), and peers keep that in
/// their view a moment longer. A tenure whose level ends in that moment
/// sees a restart, not a node that left: away, waited for as a node out
/// of the view is, not leaving, which would have the record name another
/// store at once. Asked to drain, drained, stuck, or withholding the word
/// is leaving, as before.
#[tokio::test]
async fn a_witness_whose_process_stops_is_away_not_leaving() {
    use crate::replica::Standing;
    use wasmkeep_cluster::recorded_head::{NodeName, Witness};
    use wasmkeep_cluster::witness::StoreId;
    let me = node("me");
    let peer = |drain: Option<DrainState>, can_witness: bool, store: u8| Peer {
        sealed_state: None,
        renewed: false,
        plain: Some("http://w".into()),
        tls: Some("https://w:7443".into()),
        app: "t/default".into(),
        drain,
        instance: None,
        can_place: false,
        can_load_moves: false,
        can_run_jobs: false,
        believed_until_ms: u64::MAX,
        pool_claims: std::collections::BTreeMap::new(),
        traces: false,
        seen: None,
        version: String::new(),
        can_witness,
        witness_store: Some(StoreId([store; 16])),
        serving_since: None,
    };
    let named = Witness {
        node: NodeName::new("w").unwrap(),
        store: wasmkeep_cluster::recorded_head::StoreId([1; 16]),
    };
    let standing = |p: Option<Peer>| {
        let mut peers = me.peers.write().unwrap();
        peers.clear();
        if let Some(p) = p {
            peers.insert("w".to_owned(), p);
        }
        drop(peers);
        me.witness_standing(named)
    };
    let serving = Some(DrainState::Serving);
    let draining = Some(DrainState::Draining);
    assert_eq!(standing(Some(peer(serving, true, 1))), Standing::Here);
    assert_eq!(standing(None), Standing::Away);
    // Its process stops: not asked to drain, it says `draining`.
    assert_eq!(standing(Some(peer(draining, true, 1))), Standing::Away);
    assert_eq!(standing(Some(peer(serving, true, 2))), Standing::OtherStore);
    assert_eq!(
        standing(Some(peer(draining, true, 2))),
        Standing::OtherStore
    );
    // Withholding the word, or a drain state past `draining` (only a
    // drain sets those), or no drain line at all: leaving.
    assert_eq!(standing(Some(peer(serving, false, 1))), Standing::Leaving);
    assert_eq!(standing(Some(peer(draining, false, 1))), Standing::Leaving);
    for state in [DrainState::Drained, DrainState::Stuck] {
        assert_eq!(
            standing(Some(peer(Some(state), true, 1))),
            Standing::Leaving
        );
    }
    assert_eq!(standing(Some(peer(None, true, 1))), Standing::Leaving);
    // A node that publishes no store id: leaving.
    let mut storeless = peer(serving, true, 1);
    storeless.witness_store = None;
    assert_eq!(standing(Some(storeless)), Standing::Leaving);
    // Asked to drain (`control/`): leaving, whatever its heartbeat says.
    me.control.write().unwrap().draining.insert("w".to_owned());
    assert_eq!(standing(Some(peer(serving, true, 1))), Standing::Leaving);
    assert_eq!(standing(Some(peer(draining, true, 1))), Standing::Leaving);
}

/// #718: a hold of `t/c/<name>` that uploaded (its acknowledged head its
/// own), noted ended-shaped at that head as a delete notes it, an erase
/// owed for it; then `record` is written over its record and the hold is
/// dropped. Its release conflicts and comes back superseded, and is read
/// back. The node, the record key and the hold's generation.
async fn shaped_hold_released_over(
    name: &str,
    record: impl FnOnce(u64) -> wasmkeep_cluster::node_lease::OwnerRecord,
) -> (Arc<Cluster>, String, u64) {
    shaped_hold_released_over_in(&quiet_gate(), name, record).await
}

/// [`shaped_hold_released_over`] over `gate`.
async fn shaped_hold_released_over_in(
    gate: &Arc<HangOneLeaseWrite>,
    name: &str,
    record: impl FnOnce(u64) -> wasmkeep_cluster::node_lease::OwnerRecord,
) -> (Arc<Cluster>, String, u64) {
    use crate::replica::{Replica, SnapshotKind};
    use wasmkeep_storage::{Storage, StorageConfig};
    let store: Arc<dyn ObjectStore> = Arc::clone(gate) as Arc<dyn ObjectStore>;
    let a = fast_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let x = ActorAddress::new("t", "c", name).unwrap();
    let key = a.owner_key(&x);
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::new(
        StorageConfig::new(dir.path()),
        crate::state_dir(&StateRoot::new("", "t", "default")),
    );
    let hold = LeaseHold::acquire(&a, &x).await.unwrap();
    let generation = hold.generation().unwrap();
    let mut replica = Replica::restore(
        &a,
        &x,
        hold.view(),
        generation,
        storage.db_path("c", name),
        1 << 30,
    )
    .await
    .unwrap();
    let mut db = storage.open("c", name).unwrap();
    db.exec("CREATE TABLE t(v)", &[]).unwrap();
    db.start_capture().unwrap();
    let all = db.snapshot().unwrap();
    replica
        .ship_snapshot(&all, SnapshotKind::First)
        .await
        .unwrap();
    let head = replica.verified_head();
    drop((db, replica));
    a.note_ended_shape(&key, generation, head);
    a.idle_passes.owe_erase(
        &key,
        wasmkeep_cluster::replication::SegmentId {
            generation,
            txid: 1,
        },
    );
    gate.inner
        .put(&a.location(&key), record(generation).encode().into())
        .await
        .unwrap();
    drop(hold);
    assert!(a.releases_done(Duration::from_secs(10)).await);
    (a, key.into(), generation)
}

/// #718: the drop's release (`release_or_keep`) of an ended-shaped hold
/// conflicts with a release of the same record at its generation (the
/// resolver of an unresolved acquire of this instance at that generation,
/// or its own earlier try landed with its answer lost): the record read
/// back names nobody at that generation, so it is handled as landed. Its
/// ended entry is queued and its owed erase taken, as a release that
/// landed would; its frozen head's local entry stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_release_read_back_at_its_generation_queues_its_entry() {
    use wasmkeep_cluster::node_lease::OwnerRecord;
    let (a, key, generation) = shaped_hold_released_over("read-back", |generation| OwnerRecord {
        holder: None,
        generation,
        recorded: None,
    })
    .await;
    let entry = format!("{generation:020}");
    assert!(
        a.queued_ended_entries().iter().any(|k| k.ends_with(&entry)),
        "no entry at {generation}: {:?}",
        a.queued_ended_entries()
    );
    assert!(!a.idle_passes.owes(&key), "the owed erase was not taken");
    assert!(
        a.idle_passes
            .entries()
            .iter()
            .any(|e| e.key == key && e.generation == generation),
        "no erase queued: {:?}",
        a.idle_passes.entries()
    );
    assert!(a.pending.local_head(&key).is_some(), "the local head went");
}

/// #718: the same release superseded by another hold's record (released
/// a generation up): not this release. No entry is queued, the owed erase
/// stays, nothing is queued for the idle pass, and the local head stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_release_superseded_by_a_later_record_queues_nothing() {
    use wasmkeep_cluster::node_lease::OwnerRecord;
    let (a, key, _) = shaped_hold_released_over("superseded", |generation| OwnerRecord {
        holder: None,
        generation: generation + 1,
        recorded: None,
    })
    .await;
    assert!(
        a.queued_ended_entries().is_empty(),
        "{:?}",
        a.queued_ended_entries()
    );
    assert!(a.idle_passes.owes(&key), "the owed erase was taken");
    assert!(a.idle_passes.entries().iter().all(|e| e.key != key));
    assert!(a.pending.local_head(&key).is_some(), "the local head went");
}

/// #724, item 1: a release that conflicts reads the record once, and that
/// read is what judges it: no second read of the record follows. Here
/// the first read goes through and a second would fail: none is sent, so
/// the release is handled as landed at once, its entry queued and its
/// erase taken.
#[tokio::test(flavor = "multi_thread")]
async fn a_superseded_release_reads_its_record_once() {
    use wasmkeep_cluster::node_lease::OwnerRecord;
    let gate = quiet_gate();
    let (a, key, generation) = shaped_hold_released_over_in(&gate, "once", |generation| {
        let seq = std::sync::atomic::Ordering::SeqCst;
        gate.owner_reads_passed.store(1, seq);
        gate.owner_reads_failed.store(1, seq);
        OwnerRecord {
            holder: None,
            generation,
            recorded: None,
        }
    })
    .await;
    assert_eq!(
        gate.owner_reads_failed
            .load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the record was read a second time"
    );
    let entry = format!("{generation:020}");
    assert!(
        a.queued_ended_entries().iter().any(|k| k.ends_with(&entry)),
        "no entry at {generation}: {:?}",
        a.queued_ended_entries()
    );
    assert!(!a.idle_passes.owes(&key), "the owed erase was not taken");
}

/// #724, item 3: the release of an earlier hold of an actor, handled
/// after a later hold of it noted its shape or was judged (the earlier
/// release's answer late, or read back), leaves the later hold's notes:
/// the later release writes the entry its own shape calls for, and none
/// once judged not ended.
#[tokio::test(flavor = "multi_thread")]
async fn an_earlier_holds_release_leaves_a_later_holds_notes() {
    use wasmkeep_cluster::hold_cell::HoldHead;
    use wasmkeep_cluster::lease::Version;
    use wasmkeep_cluster::node_lease::Hold;
    use wasmkeep_cluster::recorded_head::Position;
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = fast_node("a", &store);
    let reset = Position::Known {
        generation: 5,
        txid: 9,
        checksum: 1,
    };
    let hold = |key: &str, generation: u64, acknowledged: Option<Position>| Hold {
        key: key.to_owned(),
        generation,
        version: Version(format!("v{generation}")),
        previous: None,
        died_at_ms: None,
        head: HoldHead {
            acknowledged,
            ..HoldHead::default()
        },
    };
    let entry_at_5 = |name: &str| {
        a.queued_ended_entries()
            .iter()
            .any(|k| k.contains(&format!("/{name}/")) && k.ends_with(&format!("{:020}", 5)))
    };
    // Its shape noted by the later hold: its entry is written.
    let shaped = a.owner_key(&ActorAddress::new("t", "c", "shaped").unwrap());
    a.note_ended_shape(&shaped, 5, reset);
    a.ended_after_release(&hold(&shaped, 4, None));
    a.ended_after_release(&hold(&shaped, 5, Some(reset)));
    assert!(
        entry_at_5("shaped"),
        "the later hold's shape was taken: {:?}",
        a.queued_ended_entries()
    );
    // Judged not ended under the later hold: no entry.
    let judged = a.owner_key(&ActorAddress::new("t", "c", "judged").unwrap());
    a.judged_not_ended(&judged, 5);
    a.ended_after_release(&hold(&judged, 4, None));
    a.note_ended_shape(&judged, 5, reset);
    a.ended_after_release(&hold(&judged, 5, Some(reset)));
    assert!(
        !entry_at_5("judged"),
        "the later hold's judgement was taken: {:?}",
        a.queued_ended_entries()
    );
}

/// #718: the read of a superseded release gets no answer: the release
/// stays pending, and the pending pass sends it and reads again; that
/// read answers, so its entry is queued and its erase taken. Before, a
/// read with no answer gave it up as superseded.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_back_with_no_answer_is_read_again_by_the_pending_pass() {
    use wasmkeep_cluster::node_lease::OwnerRecord;
    let gate = quiet_gate();
    let (a, key, generation) = shaped_hold_released_over_in(&gate, "unread", |generation| {
        // From the release on: the conflict's read fails once.
        let seq = std::sync::atomic::Ordering::SeqCst;
        gate.owner_reads_passed.store(0, seq);
        gate.owner_reads_failed.store(1, seq);
        OwnerRecord {
            holder: None,
            generation,
            recorded: None,
        }
    })
    .await;
    assert_eq!(
        gate.owner_reads_failed
            .load(std::sync::atomic::Ordering::SeqCst),
        0,
        "no read failed"
    );
    let entry = format!("{generation:020}");
    assert!(
        a.queued_ended_entries().iter().any(|k| k.ends_with(&entry)),
        "no entry at {generation}: {:?}",
        a.queued_ended_entries()
    );
    assert!(!a.idle_passes.owes(&key), "the owed erase was not taken");
}

/// ADR 0054, amendment 26: the floor a round raised is trusted by its
/// jobs only in the lease epoch it was raised in. Here the floor reads
/// lower again after a lapse (anything that could lower it would run
/// while this node was not live), and two actors of the round are held
/// in the new epoch: each removal raises the floor itself before its mark,
/// so no mark at G is written while the floor is below G.
#[tokio::test]
async fn a_round_floor_is_not_trusted_after_a_lapse() {
    use crate::cluster::removing::Cover;
    use wasmkeep_cluster::generation_floor::{self, GenerationFloor, Markers};
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = stall_tolerant_node("a", &store);
    a.identity().await.unwrap();
    wait_lease_valid(&a).await;
    let key = StorePath::from(generation_floor::key(a.state_root()));
    let put_floor = async |generation: u64| {
        let floor = GenerationFloor {
            generation,
            markers: Markers::None,
        };
        store.put(&key, floor.encode().into()).await.unwrap();
    };
    let read_floor = async || {
        let body = store.get(&key).await.unwrap().bytes().await.unwrap();
        generation_floor::decode(Some(&body)).unwrap().generation
    };
    put_floor(1).await;
    let Cover::Covered(covered) = a.cover_floor(5).await else {
        panic!("the round's raise failed");
    };
    assert_eq!(read_floor().await, 5);
    a.validity.bump_epoch();
    wait_lease_valid(&a).await;
    put_floor(1).await;
    for name in ["x", "y"] {
        let address = ActorAddress::new("t", "c", name).unwrap();
        let hold = LeaseHold::acquire(&a, &address).await.unwrap();
        let (hold, epoch) = hold.take_for_removal().unwrap();
        assert!(hold.generation <= 5);
        a.run_removal(&address, &hold, epoch, &[], Some(covered))
            .await
            .unwrap();
        assert!(
            read_floor().await >= hold.generation,
            "{name}'s mark at {} over a floor below it",
            hold.generation
        );
    }
}

/// Issue #484, item 4: the cooldowns of actors refused here are bounded.
/// Past [`COOLDOWNS_MAX`] entries, a new refusal drops those whose last
/// step ended more than [`COOLDOWN_KEPT`] ago; one still cooling, or just
/// ended, is kept, whatever the count.
#[tokio::test(start_paused = true)]
async fn cooldowns_past_the_cap_forget_only_the_actors_long_done_cooling() {
    let pending = Pending::default();
    for i in 0..COOLDOWNS_MAX - 1 {
        pending.refused(&format!("old/{i}"));
    }
    // A long cooldown: six refusals in a row, the last step 30 s.
    for _ in 0..6 {
        pending.witness_wait("long");
    }
    assert_eq!(pending.cooldowns_len(), COOLDOWNS_MAX);
    // The first steps (a second, with up to 20 percent more) ended more
    // than the margin ago; the long one's last step (30 s or a bit more)
    // ended less than that ago.
    tokio::time::advance(Duration::from_secs(3) + COOLDOWN_KEPT).await;
    assert!(pending.was_refused("old/0"));
    // A new actor refused at the cap: the old entries go.
    pending.refused("new");
    assert_eq!(pending.cooldowns_len(), 2);
    assert!(!pending.was_refused("old/0"));
    assert!(pending.was_refused("long"));
    assert!(pending.was_refused("new"));
    // Its backoff kept its step: the next is 30 s again.
    pending.witness_wait("long");
    let (left, why) = pending.cooldown("long").unwrap();
    assert!(left >= Duration::from_secs(30), "{left:?}");
    assert_eq!(why, Cooldown::Witness);
}

/// The cap never drops an actor still cooling down or just done: an
/// incident refusing far more actors than the cap within a minute keeps
/// them all, sweeps at most once per [`COOLDOWN_SWEEP_EVERY`], and once
/// they are done the next new refusal drops them all.
#[tokio::test(start_paused = true)]
async fn cooldowns_past_the_cap_keep_every_actor_still_cooling() {
    let pending = Pending::default();
    for i in 0..3 * COOLDOWNS_MAX {
        pending.refused(&format!("a/{i}"));
    }
    assert_eq!(pending.cooldowns_len(), 3 * COOLDOWNS_MAX);
    // Every step has ended, but not by more than the margin.
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(pending.cooldown("a/0").is_none());
    pending.refused("b");
    assert_eq!(pending.cooldowns_len(), 3 * COOLDOWNS_MAX + 1);
    assert!(pending.was_refused("a/0"));
    // Past the margin: the next new refusal sweeps them, however far past
    // the cap the incident took the map.
    tokio::time::advance(COOLDOWN_KEPT + Duration::from_secs(5)).await;
    assert!(pending.was_refused("a/0"));
    pending.refused("c");
    assert!(!pending.was_refused("a/0"));
    assert!(!pending.was_refused("b"));
    assert!(pending.was_refused("c"));
    assert_eq!(pending.cooldowns_len(), 1);
}

#[tokio::test(start_paused = true)]
async fn cooldowns_are_swept_without_another_refusal() {
    let pending = Pending::default();
    pending.refused("old");
    tokio::time::advance(COOLDOWN_KEPT).await;
    pending.witness_wait("recent");
    tokio::time::advance(Duration::from_secs(3)).await;
    pending.refused("active");
    pending.sweep_cooldowns();
    assert!(!pending.was_refused("old"));
    assert!(pending.was_refused("recent"));
    assert!(pending.cooldown("active").is_some());
}

/// The apps of one process wait for one listing of all nodes after a lapse, also when it fails:
/// each has its answer after the listing that it waited for, and not after one of its own for
/// each that waited before it (ADR 0051, section 9).
#[tokio::test]
async fn many_apps_wait_for_one_listing_also_when_it_fails() {
    use wasmkeep_cluster::sealed_state::standing::Since;
    let store = Arc::new(SlowNodeReads::default());
    let process = super::process::NodeProcess::new();
    let runtimes: Vec<_> = (0..20)
        .map(|n| {
            let shared: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
            let id = format!("n{n}");
            let mut config = ClusterConfig::over_one_client(&id, format!("http://{id}"), shared);
            config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 100).unwrap();
            config.process = Some(Arc::clone(&process));
            let c = Cluster::new(&config, &StateRoot::new("", "t", &id)).unwrap();
            c.transport.rounds.join(&c.node_id, 100, Arc::downgrade(&c));
            let _ = c.validity.publish(Some(until_wall(now_ms() + 600_000)));
            *c.lease_since.lock().unwrap() = Some((c.validity.epoch(), std::time::Instant::now()));
            c
        })
        .collect();
    let body = node_lease_body("z", "live", "f00d", now_ms());
    let at = StorePath::from("nodes/z");
    store
        .inner
        .put(&at, body.into_bytes().into())
        .await
        .unwrap();
    let slow = std::sync::atomic::Ordering::SeqCst;
    store.list_nodes_delay_ms.store(100, slow);
    let listings = || runtimes[0].transport.heard_anew.load(slow);
    let all = async || {
        let hear = runtimes.iter().map(|c| c.hears_since(Since::Lease));
        futures_util::future::join_all(hear).await
    };
    *store.fail.lock().unwrap() = Some("nodes/z".to_owned());
    assert_eq!(all().await, [false; 20]);
    let failed = listings();
    // The first was under way when the others came, or not.
    assert!((1..=2).contains(&failed), "{failed}");
    *store.fail.lock().unwrap() = None;
    assert_eq!(all().await, [true; 20]);
    assert_eq!(listings(), failed + 1);
    assert_eq!(all().await, [true; 20]);
    assert_eq!(listings(), failed + 1, "it is of this lease");
}

// Drive the actual periodic tasks on Tokio time. Keep the real start check
// asleep and supply its verdict and validity here (the lease uses real time).
fn idle_app(store: &Arc<SlowNodeReads>, process: &Arc<NodeProcess>, id: &str) -> Arc<Cluster> {
    let mut config = ClusterConfig::over_one_client(id, "http://127.0.0.1", store.clone());
    config.app = format!("t/{id}");
    config.process = Some(process.clone());
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
    config.lease_removal_every = Some(Duration::from_secs(15));
    let c = Cluster::new(&config, &StateRoot::new("", "t", id)).unwrap();
    c.validity.set_until(Some(now_ms() + 10_000_000));
    c.identity.send_replace(Identity::Unique);
    c
}

async fn count_idle_requests(n: u64) {
    use std::sync::atomic::Ordering::Relaxed;
    let store = Arc::new(SlowNodeReads::default());
    let process = NodeProcess::new();
    // A stopped peer is read only at discovery.
    put_b(&store, node_lease_body("b", "released", "beef", now_ms())).await;
    store
        .inner
        .put(
            &StorePath::from("nodes/p"),
            node_lease_body("p", "live", "f00d", now_ms())
                .into_bytes()
                .into(),
        )
        .await
        .unwrap();
    let apps: Vec<_> = (0..n)
        .map(|i| idle_app(&store, &process, &format!("app{i}")))
        .collect();
    tokio::time::sleep(Duration::from_secs(41)).await;
    assert!(apps.iter().all(|c| c.removes_released_leases()));
    store.lists.lock().unwrap().clear();
    store.gets_by_key.lock().unwrap().clear();
    store.marker_gets.store(0, Relaxed);
    tokio::time::sleep(Duration::from_secs(120)).await;
    let lists = store.lists.lock().unwrap();
    let gets = store.gets_by_key.lock().unwrap();
    // Four discoveries, eight removal rounds, forty markers, two drain
    // listings. Each app still lists its own intents.
    assert_eq!(
        (
            lists["nodes"],
            gets["nodes/b"],
            store.marker_gets.load(Relaxed),
            lists["control/drain"]
        ),
        (12, 4, 40, 2)
    );
    assert_eq!(gets["nodes/p"], 44);
    for c in &apps {
        for folder in ["moves", "deletes", "restores"] {
            assert_eq!(lists[&format!("state/{}/{folder}", c.serves)], 2);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn idle_requests_one_app() {
    count_idle_requests(1).await;
}

#[tokio::test(start_paused = true)]
async fn idle_requests_ten_apps() {
    count_idle_requests(10).await;
}

#[tokio::test(start_paused = true)]
async fn lease_removal_only_one_app_ends_a_stale_mark() {
    use wasmkeep_cluster::node_lease::encode_forgotten;
    let store = Arc::new(SlowNodeReads {
        mark_deletes: Some(Default::default()),
        ..Default::default()
    });
    let process = NodeProcess::new();
    let apps = ["shop", "blog"].map(|id| idle_app(&store, &process, id));
    tokio::time::sleep(Duration::from_secs(12)).await;
    assert!(apps.iter().all(|c| c.removes_released_leases()));
    let key = StorePath::from("nodes/b");
    store
        .inner
        .put(&key, encode_forgotten(1).into())
        .await
        .unwrap();
    // The round starts at 14 s. Reuse the name just after the first delete.
    tokio::time::sleep(Duration::from_millis(3500)).await;
    assert!(matches!(
        store.inner.get(&key).await,
        Err(object_store::Error::NotFound { .. })
    ));
    put_b(&store, node_lease_body("b", "live", "beef", now_ms())).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let deletes = store
        .mark_deletes
        .as_ref()
        .unwrap()
        .load(std::sync::atomic::Ordering::Relaxed);
    let reads = store.gets_by_key.lock().unwrap()["nodes/b"];
    // Both judge the key, only one reads it again before deleting.
    assert_eq!(
        (reads, deletes, store.inner.get(&key).await.is_ok()),
        (3, 1, true)
    );
}

#[tokio::test(start_paused = true)]
async fn lease_removal_busy_marks_allow_removals_and_cancellation_releases_the_lock() {
    use wasmkeep_cluster::lease_removal::{NodeListing, Remover, Settings};
    use wasmkeep_cluster::node_lease::encode_forgotten;
    let store = Arc::new(SlowNodeReads {
        mark_deletes: Some(Default::default()),
        ..Default::default()
    });
    let process = NodeProcess::new();
    let [shop, blog] = ["shop", "blog"].map(|id| idle_app(&store, &process, id));
    store
        .inner
        .put(&StorePath::from("nodes/b"), encode_forgotten(1).into())
        .await
        .unwrap();
    let body = node_lease_body("old", "released", "beef", 1).replace("t/\n", "t/blog\n");
    store
        .inner
        .put(&StorePath::from("nodes/old"), body.into_bytes().into())
        .await
        .unwrap();
    let listing = NodeListing::read(&shop.control_keys, &SystemClock).await;
    let settings = Settings::new(0, 10_000, shop.lease_config);
    let mut remover = Remover::new();
    let mut first = Box::pin(remover.round_from(
        listing.clone(),
        &shop.control_keys,
        &SystemClock,
        &shop.serves,
        &settings,
        std::future::pending,
        || true,
        || shop.transport.ending_marks.try_lock().ok(),
    ));
    assert!(futures_util::poll!(&mut first).is_pending());
    assert!(blog.transport.ending_marks.try_lock().is_err());
    let other = Remover::new()
        .round_from(
            listing,
            &blog.control_keys,
            &SystemClock,
            &blog.serves,
            &settings,
            std::future::pending,
            || true,
            || blog.transport.ending_marks.try_lock().ok(),
        )
        .await
        .unwrap();
    assert!(other.ended.is_empty());
    assert_eq!(other.removed, ["old"]);
    drop(first);
    assert!(blog.transport.ending_marks.try_lock().is_ok());
}

#[tokio::test(start_paused = true)]
async fn idle_requests_a_failed_listing_does_not_hide_another_apps_drain() {
    let store = Arc::new(SlowNodeReads::default());
    let process = NodeProcess::new();
    let a = idle_app(&store, &process, "shop");
    let b = idle_app(&store, &process, "blog");
    tokio::time::sleep(Duration::from_secs(5)).await;
    *store.fail_list.lock().unwrap() = Some("state/t/shop/moves".into());
    for key in ["control/drain/shop", "control/drain/blog", control::CHANGED] {
        store
            .inner
            .put(&StorePath::from(key), b"changed".to_vec().into())
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert!(!a.draining() && b.draining());
    *store.fail_list.lock().unwrap() = None;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(a.draining());
}

#[tokio::test(start_paused = true)]
async fn idle_requests_join_and_leave_during_a_slow_discovery() {
    use std::sync::atomic::Ordering::Relaxed;
    let store = Arc::new(SlowNodeReads::default());
    let process = NodeProcess::new();
    let a = idle_app(&store, &process, "shop");
    tokio::time::sleep(Duration::from_secs(7)).await;
    let blog = idle_app(&store, &process, "blog");
    tokio::time::sleep(Duration::from_secs(17)).await;
    a.validity.invalidate();
    blog.validity.invalidate();
    store.delay_next_nodes.store(20_000, Relaxed);
    put_b(&store, node_lease_body("b", "released", "beef", now_ms())).await;
    tokio::time::sleep(Duration::from_secs(15)).await;
    assert!(blog.known_nodes.lock().unwrap().iter().any(|id| id == "b"));
    a.leave_process();
    a.lease_stop.send_replace(true);
    drop(a);
    tokio::time::sleep(Duration::from_secs(21)).await;
    store.lists.lock().unwrap().clear();
    tokio::time::sleep(Duration::from_secs(65)).await;
    let lists = store.lists.lock().unwrap();
    assert!(!lists.contains_key("state/t/shop/moves"));
    assert!(lists.contains_key("state/t/blog/moves"));
}

/// The same bucket through two clients. The first fails the process-wide
/// drain LIST. Its sibling gets to try even in that same poll.
#[tokio::test(start_paused = true)]
async fn idle_requests_a_failed_shared_listing_is_not_an_empty_answer() {
    let bad = Arc::new(SlowNodeReads::default());
    let good = Arc::new(SlowNodeReads {
        inner: bad.inner.clone(),
        ..Default::default()
    });
    let process = NodeProcess::new();
    let shop = idle_app(&bad, &process, "shop");
    let blog = idle_app(&good, &process, "blog");
    tokio::time::sleep(Duration::from_secs(4)).await;
    let tick = shop.transport.polls.view.next(Duration::from_secs(5));
    tokio::time::sleep_until(tick.start).await;
    *bad.fail_list.lock().unwrap() = Some("control/drain".into());
    for id in ["shop", "blog"] {
        let key = StorePath::from(control::drain_key(id).unwrap());
        good.inner.put(&key, Vec::new().into()).await.unwrap();
    }
    let mut a = control::ControlWatch::new();
    let mut b = control::ControlWatch::new();
    shop.poll_control(&mut a, Some(tick)).await;
    blog.poll_control(&mut b, Some(tick)).await;
    assert!(!shop.draining());
    assert!(blog.draining());
    assert!(a.should_list(Ok(None)));
    assert!(!b.should_list(Ok(None)));
}

#[tokio::test(start_paused = true)]
async fn control_second_marker_cannot_reuse_the_first_markers_retried_list() {
    use std::sync::atomic::Ordering::Relaxed;
    let store = Arc::new(SlowNodeReads::default());
    let process = NodeProcess::new();
    let [a, b, c, d] = ["a", "b", "c", "d"].map(|id| idle_app(&store, &process, id));
    let tick = super::periodic::Schedule::default().next(Duration::from_secs(5));
    tokio::time::sleep_until(tick.start).await;
    store.marker_gets.store(0, Relaxed);
    store.lists.lock().unwrap().clear();

    // A's GET finishes before due but its LIST is slow. B shares the
    // GET and issues a second LIST at due, still under the first GET.
    store.others_delay_ms.store(600, Relaxed);
    let mut watch = control::ControlWatch::new();
    let mut first = Box::pin(a.poll_control(&mut watch, Some(tick)));
    assert!(futures_util::poll!(&mut first).is_pending());
    tokio::time::sleep(Duration::from_millis(650)).await;
    assert!(futures_util::poll!(&mut first).is_pending());
    store.others_delay_ms.store(0, Relaxed);
    b.poll_control(&mut control::ControlWatch::new(), Some(tick))
        .await;
    assert_eq!(store.marker_gets.load(Relaxed), 1);
    assert_eq!(store.lists.lock().unwrap()["control/drain"], 2);

    for key in ["control/drain/c", "control/drain/d", control::CHANGED] {
        store
            .inner
            .put(&StorePath::from(key), b"new".to_vec().into())
            .await
            .unwrap();
    }
    for app in [c, d] {
        let marker = app
            .poll_control(&mut control::ControlWatch::new(), Some(tick))
            .await;
        assert_eq!(marker, Some(Some(b"new".to_vec())));
        assert!(app.draining());
    }
    assert_eq!(store.marker_gets.load(Relaxed), 2);
    assert_eq!(store.lists.lock().unwrap()["control/drain"], 3);
}

#[tokio::test(start_paused = true)]
async fn control_late_private_marker_lists_for_itself() {
    use std::sync::atomic::Ordering::Relaxed;
    let store = Arc::new(SlowNodeReads::default());
    let process = NodeProcess::new();
    let [a, b] = ["a", "b"].map(|id| idle_app(&store, &process, id));
    let tick = super::periodic::Schedule::default().next(Duration::from_secs(5));
    tokio::time::sleep_until(tick.start).await;
    store.marker_gets.store(0, Relaxed);
    store.lists.lock().unwrap().clear();
    store.others_delay_ms.store(1100, Relaxed);
    let mut watch = control::ControlWatch::new();
    let mut first = Box::pin(a.poll_control(&mut watch, Some(tick)));
    assert!(futures_util::poll!(&mut first).is_pending());
    store.others_delay_ms.store(0, Relaxed);
    b.poll_control(&mut control::ControlWatch::new(), Some(tick))
        .await;
    for key in ["control/drain/a", control::CHANGED] {
        store
            .inner
            .put(&StorePath::from(key), b"new".to_vec().into())
            .await
            .unwrap();
    }
    assert_eq!(first.await, Some(Some(b"new".to_vec())));
    assert!(a.draining());
    assert_eq!(store.marker_gets.load(Relaxed), 2);
    assert_eq!(store.lists.lock().unwrap()["control/drain"], 2);
}

#[tokio::test(start_paused = true)]
async fn idle_requests_a_shared_listing_cannot_prove_a_later_publication() {
    use std::sync::atomic::Ordering::Relaxed;
    let store = Arc::new(SlowNodeReads::default());
    let process = NodeProcess::new();
    let apps = ["shop", "blog"].map(|id| idle_app(&store, &process, id));
    tokio::time::sleep(Duration::from_secs(24)).await;
    for c in &apps {
        c.validity.invalidate(); // no removal listings
    }
    store.lists.lock().unwrap().clear();
    store.delay_next_nodes.store(500, Relaxed);
    tokio::time::sleep(Duration::from_millis(5_250)).await;
    assert_eq!(store.lists.lock().unwrap()["nodes"], 1);
    for c in &apps {
        c.published_ms.store(now_ms(), Relaxed);
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    // The waiter needs its own listing. The issuer still has its old proof.
    assert_eq!(store.lists.lock().unwrap()["nodes"], 2);
    assert_eq!(apps.iter().filter(|c| c.peers_know()).count(), 1);
    tokio::time::sleep(Duration::from_secs(30)).await;
    assert_eq!(store.lists.lock().unwrap()["nodes"], 3);
    assert!(apps.iter().all(|c| c.peers_know()));
}
