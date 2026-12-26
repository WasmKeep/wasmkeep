//! The bytes of a hop, pinned: what a call, a forward and a hello sign and
//! send. A node of the previous patch release verifies what this one sends
//! and the other way round only while these stay the same, byte for byte.
//! The expected values were captured from 0.8.0's code; a change here is
//! a change of the wire between nodes.
//!
//! Each hop is sent to a listener that records the request as it arrives
//! on the socket. The timestamp, the call nonce (a random seed) and the
//! port are the only fields that vary between runs: they are replaced by
//! placeholders before the comparison, and every MAC is checked against
//! an HMAC this test computes itself over the message it spells out.

use super::*;
use signing::hmac_sha256;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const SECRET: &str = "abababababababababababababababababababababababababababababababab";

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// HMAC-SHA256 over `msg` under the cluster secret `key`, hex.
fn hmac_hex(key: &str, msg: &str) -> String {
    hex(&hmac_sha256(key.as_bytes(), msg.as_bytes()))
}

/// The HMAC itself (RFC 4231, test case 2).
#[test]
fn the_hmac_is_rfc_4231() {
    assert_eq!(
        hex(&hmac_sha256(b"Jefe", b"what do ya want for nothing?")),
        "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
    );
}

/// The v4 signature over fixed inputs, every signed header present, two
/// chain values: the MAC of the message spelled out here, and the value
/// the release before computed.
#[test]
fn a_v4_signature_signs_these_bytes() {
    let mut headers = hyper::HeaderMap::new();
    // Out of order and with unsigned ones between: the order signed is
    // the list's, each header's values in the order they came.
    for (name, value) in [
        ("x-wasmkeep-placed", "1"),
        ("x-other", "unsigned"),
        // Outside the signed set, as any header outside the host's range
        // (ADR 0044, section 3): the MAC below is the one captured
        // without it.
        (
            "traceparent",
            "00-1234567890abcdef1234567890abcdef-1234567890abcdef-01",
        ),
        ("x-wasmkeep-app", "t/default"),
        ("x-wasmkeep-chain", "t/room/one"),
        ("x-wasmkeep-caller", "t/room/caller"),
        ("x-wasmkeep-chain", "t/room/two"),
        ("x-wasmkeep-take", "1"),
        ("x-wasmkeep-upgrade", "websocket"),
        ("x-wasmkeep-alarm-handoff", "1"),
        ("x-wasmkeep-forwarded", "1"),
    ] {
        headers.append(name, value.parse().unwrap());
    }
    let body = body_sha256(b"hello");
    let msg = format!(
        "wasmkeep-call v4\n1700000000000\n0a1b\nowner\nPOST\n/actor/room/a%20b?x=1\n{body}\n\
         x-wasmkeep-caller:t/room/caller\n\
         x-wasmkeep-chain:t/room/one\n\
         x-wasmkeep-chain:t/room/two\n\
         x-wasmkeep-alarm-handoff:1\n\
         x-wasmkeep-take:1\n\
         x-wasmkeep-app:t/default\n\
         x-wasmkeep-upgrade:websocket\n\
         x-wasmkeep-placed:1\n"
    );
    let signed = signature(
        SECRET,
        1_700_000_000_000,
        "0a1b",
        "owner",
        &hyper::Method::POST,
        "/actor/room/a%20b?x=1",
        &body,
        &headers,
    );
    assert_eq!(signed, hmac_hex(SECRET, &msg));
    assert_eq!(
        signed,
        "444427f2ae2bc5d6d2d348765217dc6d7c63e21514665a5906e22df98e4f4640"
    );
    // Without any signed header: the seven lines are simply absent.
    let bare = signature(
        SECRET,
        1_700_000_000_000,
        "0a1b",
        "owner",
        &hyper::Method::GET,
        "/",
        &body,
        &hyper::HeaderMap::new(),
    );
    assert_eq!(
        bare,
        hmac_hex(
            SECRET,
            &format!("wasmkeep-call v4\n1700000000000\n0a1b\nowner\nGET\n/\n{body}\n")
        )
    );
    // The sender, bound to a hop's signature.
    assert_eq!(
        sender_value(SECRET, "internal", &signed, "me"),
        format!(
            "me {}",
            hmac_hex(
                SECRET,
                &format!("wasmkeep-sender v1\ninternal\n{signed}\nme\n")
            )
        )
    );
}

/// What a listener got: the request head and body as they came.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<Vec<u8>>>>);

impl Captured {
    fn take(&self) -> String {
        let mut all = self.0.lock().unwrap();
        assert_eq!(all.len(), 1, "one request");
        String::from_utf8(all.remove(0)).unwrap()
    }
}

/// A listener that records each request (head and body) and answers 200.
async fn recorder() -> (String, Captured) {
    answering("200 OK").await
}

/// [`recorder`], answering every request with `status` (`404 Not Found`).
async fn answering(status: &'static str) -> (String, Captured) {
    answering_in_turn(vec![status]).await
}

/// [`answering`] with each status of `statuses` in turn, the last one for
/// every request after. A status may be followed by header lines, an empty
/// line and a body.
async fn answering_in_turn(statuses: Vec<&'static str>) -> (String, Captured) {
    answering_after(statuses, Duration::ZERO).await
}

/// [`answering_in_turn`], the first answer `late` after its request.
async fn answering_after(statuses: Vec<&'static str>, late: Duration) -> (String, Captured) {
    let statuses = Arc::new(statuses);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Captured::default();
    let into = captured.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let into = into.clone();
            let statuses = Arc::clone(&statuses);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                let head_end = loop {
                    if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break end + 4;
                    }
                    let Ok(n) = socket.read(&mut chunk).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                };
                let head = String::from_utf8_lossy(&buf[..head_end]).to_lowercase();
                let length: usize = head
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length: "))
                    .map_or(0, |v| v.trim().parse().unwrap());
                while buf.len() < head_end + length {
                    let Ok(n) = socket.read(&mut chunk).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                let turn = {
                    let mut all = into.0.lock().unwrap();
                    all.push(buf);
                    all.len() - 1
                };
                if turn == 0 && !late.is_zero() {
                    tokio::time::sleep(late).await;
                }
                let status = statuses[turn.min(statuses.len() - 1)];
                let (head, body) = status.split_once("\r\n\r\n").unwrap_or((status, ""));
                let length = body.len();
                let answer = format!("HTTP/1.1 {head}\r\ncontent-length: {length}\r\n\r\n{body}");
                let _ = socket.write_all(answer.as_bytes()).await;
            });
        }
    });
    (format!("http://{addr}"), captured)
}

/// Node `me` of `t/default`, the secret loaded, `owner` listed at `base`.
async fn sender(base: &str) -> Arc<Cluster> {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    store
        .put(
            &StorePath::from(SECRET_KEY),
            SECRET.as_bytes().to_vec().into(),
        )
        .await
        .unwrap();
    let mut config = ClusterConfig::over_one_client("me", "http://me", store);
    config.heartbeat = Duration::from_secs(3_600);
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 1_000).unwrap();
    let c = Cluster::new(&config, &StateRoot::new("", "t", "default")).unwrap();
    c.load_secret().await;
    *c.peers.write().unwrap() = HashMap::from([(
        "owner".to_owned(),
        Peer {
            plain: Some(base.to_owned()),
            tls: None,
            app: "t/default".into(),
            drain: None,
            can_take: true,
            can_handoff: true,
            can_end: true,
            can_blobs: true,
            instance: None,
            can_place: false,
            can_load_moves: false,
            can_incarnations: false,
            believed_until_ms: u64::MAX,
            pool_claims: std::collections::BTreeMap::new(),
            traces: false,
            seen: None,
            version: String::new(),
            can_witness: false,
            can_witness_landings: false,
            sealed_state: None,
            can_witness_open: false,
            witness_store: None,
            serving_since: None,
        },
    )]);
    c
}

/// The fields of a v4 value (`v4 <ts> <nonce> <hash> <mac>`).
fn fields(value: &str) -> (u64, String, String, String) {
    let f: Vec<&str> = value.split(' ').collect();
    assert_eq!(f.len(), 5, "{value}");
    assert_eq!(f[0], "v4");
    (
        f[1].parse().unwrap(),
        f[2].to_owned(),
        f[3].to_owned(),
        f[4].to_owned(),
    )
}

/// The value of header `name` in a recorded head.
fn header<'a>(raw: &'a str, name: &str) -> &'a str {
    raw.lines()
        .find_map(|l| l.strip_prefix(&format!("{name}: ")))
        .unwrap_or_else(|| panic!("no {name} in {raw}"))
}

/// `raw` with the timestamp, the call nonce, the MACs and the port
/// replaced, so the rest compares exactly.
fn redact(raw: &str, base: &str, nonce: Option<&str>) -> String {
    let port = base.rsplit(':').next().unwrap();
    let mut out = raw.replace(&format!("127.0.0.1:{port}"), "127.0.0.1:PORT");
    for name in [INTERNAL, ADMITTED] {
        if let Some(value) = raw
            .lines()
            .find_map(|l| l.strip_prefix(&format!("{name}: ")))
        {
            let (ts, _, _, mac) = fields(value);
            out = out.replace(&ts.to_string(), "TS").replace(&mac, "MAC");
        }
    }
    if let Some(sender) = raw
        .lines()
        .find_map(|l| l.strip_prefix(&format!("{SENDER}: ")))
    {
        let (_, sender_mac) = sender.split_once(' ').unwrap();
        out = out.replace(sender_mac, "SENDER-MAC");
    }
    if let Some(nonce) = nonce {
        out = out.replace(nonce, "NONCE");
    }
    out
}

/// A call (`actors.call`) from `me` to an actor `owner` holds: the request
/// as sent, and the MACs over the message spelled out.
#[tokio::test]
async fn a_call_sends_these_bytes() {
    let (base, captured) = recorder().await;
    let me = sender(&base).await;
    let target = ActorAddress::new("t", "room", "a b").unwrap();
    let chain = [
        ActorAddress::new("t", "room", "one").unwrap(),
        ActorAddress::new("t", "room", "caller").unwrap(),
    ];
    let req = Request::post("/inner?x=1")
        .header("x-guest", "kept")
        .header(CALLER, "t/room/caller")
        .header(CHAIN, "stale")
        .body(http_body_util::Full::new(bytes::Bytes::from_static(
            b"payload",
        )))
        .unwrap();
    let response = me.call("owner", &target, &chain, req).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let raw = captured.take();
    let (ts, nonce, hash, mac) = fields(header(&raw, INTERNAL));
    assert_eq!(hash, body_sha256(b"payload"));
    let msg = format!(
        "wasmkeep-call v4\n{ts}\n{nonce}\nowner\nPOST\n/actor/room/a%20b/inner?x=1\n{hash}\n\
         x-wasmkeep-caller:t/room/caller\n\
         x-wasmkeep-chain:t/room/one\n\
         x-wasmkeep-chain:t/room/caller\n\
         x-wasmkeep-app:t/default\n"
    );
    assert_eq!(mac, hmac_hex(SECRET, &msg));
    assert_eq!(
        header(&raw, SENDER),
        format!(
            "me {}",
            hmac_hex(
                SECRET,
                &format!("wasmkeep-sender v1\ninternal\n{mac}\nme\n")
            )
        )
    );
    assert_eq!(redact(&raw, &base, Some(&nonce)), GOLDEN_CALL, "{raw}");
}

/// The caller's incarnation goes only to a node that announces it takes
/// one, signed as the last line; to any other the call is, byte for byte,
/// the one of [`a_call_sends_these_bytes`].
#[tokio::test]
async fn the_callers_incarnation_is_signed_and_sent_to_a_node_that_takes_it() {
    let target = ActorAddress::new("t", "room", "a b").unwrap();
    let chain = [
        ActorAddress::new("t", "room", "one").unwrap(),
        ActorAddress::new("t", "room", "caller").unwrap(),
    ];
    for takes in [false, true] {
        let (base, captured) = recorder().await;
        let me = sender(&base).await;
        me.peers
            .write()
            .unwrap()
            .get_mut("owner")
            .unwrap()
            .can_incarnations = takes;
        let req = Request::post("/inner?x=1")
            .header("x-guest", "kept")
            .header(CALLER, "t/room/caller")
            .header(CALLER_INCARNATION, "0123456789abcdef.7")
            .body(http_body_util::Full::new(bytes::Bytes::from_static(
                b"payload",
            )))
            .unwrap();
        me.call("owner", &target, &chain, req).await.unwrap();
        let raw = captured.take();
        let (ts, nonce, hash, mac) = fields(header(&raw, INTERNAL));
        if !takes {
            assert_eq!(redact(&raw, &base, Some(&nonce)), GOLDEN_CALL, "{raw}");
            continue;
        }
        assert_eq!(header(&raw, CALLER_INCARNATION), "0123456789abcdef.7");
        let msg = format!(
            "wasmkeep-call v4\n{ts}\n{nonce}\nowner\nPOST\n/actor/room/a%20b/inner?x=1\n{hash}\n\
             x-wasmkeep-caller:t/room/caller\n\
             x-wasmkeep-chain:t/room/one\n\
             x-wasmkeep-chain:t/room/caller\n\
             x-wasmkeep-app:t/default\n\
             x-wasmkeep-caller-incarnation:0123456789abcdef.7\n"
        );
        assert_eq!(mac, hmac_hex(SECRET, &msg));
    }
}

/// A view that says a node does not take the caller's incarnation is
/// believed while the heartbeat it rests on is: past that, the call is not
/// sent without it. One that carries none goes as before.
#[tokio::test]
async fn an_old_view_never_takes_the_callers_incarnation_out_of_a_call() {
    let target = ActorAddress::new("t", "room", "a").unwrap();
    for (age_ms, carries, sent) in [
        (0, true, true),
        (60_000, true, false),
        (60_000, false, true),
    ] {
        let (base, captured) = recorder().await;
        let me = sender(&base).await;
        me.peers
            .write()
            .unwrap()
            .get_mut("owner")
            .unwrap()
            .believed_until_ms = now_ms() + 30_000 - age_ms;
        let mut req = Request::post("/")
            .header(CALLER, "t/room/caller")
            .body(http_body_util::Full::new(bytes::Bytes::new()))
            .unwrap();
        if carries {
            req.headers_mut()
                .insert(CALLER_INCARNATION, "0123456789abcdef.7".parse().unwrap());
        }
        let answer = me.call("owner", &target, &[], req).await;
        assert_eq!(answer.is_ok(), sent, "{age_ms} {carries}: {answer:?}");
        assert_eq!(captured.0.lock().unwrap().len(), usize::from(sent));
    }
}

/// A call is sent only while this node holds its caller, checked once it is
/// signed: a process paused past its lease sends nothing for an actor that
/// may have been restored elsewhere (ADR 0058, section 1.2).
#[tokio::test]
async fn a_call_is_not_sent_once_this_node_lost_its_caller() {
    let target = ActorAddress::new("t", "room", "a").unwrap();
    for held in [true, false] {
        let (base, captured) = recorder().await;
        let me = sender(&base).await;
        let (view, validity) = LeaseView::lapsable(1);
        let mut req = Request::post("/")
            .header(CALLER, "t/room/caller")
            .body(http_body_util::Full::new(bytes::Bytes::new()))
            .unwrap();
        req.extensions_mut().insert(CallerHold(view));
        if !held {
            validity.invalidate();
        }
        let answer = me.call("owner", &target, &[], req).await;
        assert_eq!(answer.is_ok(), held, "{answer:?}");
        assert_eq!(captured.0.lock().unwrap().len(), usize::from(held));
    }
}

/// Until when a call may start: the limit after it was signed, whichever
/// clock says so first, and never later than the limit after it arrived.
#[test]
fn a_call_may_start_until_its_sender_gave_up() {
    let limit = Duration::from_secs(30);
    let at = std::time::Instant::now();
    let now = 1_000_000_000;
    let by = |ts: u64| {
        let signed = Signed {
            mac: [0; 32],
            ts,
            body: String::new(),
            sender: None,
            arrived: (at, now),
        };
        StartBy::new(&signed, limit)
    };
    // (signed at, and how long after its arrival it may still start)
    for (ts, left_ms) in [
        (now, 30_000),
        (now - 10_000, 20_000),
        (now - 30_000, 0),
        (now - 45_000, 0),
        // Ahead of this node's clock: no more than from its arrival.
        (now + 5_000, 30_000),
    ] {
        let by = by(ts);
        let left = Duration::from_millis(left_ms);
        let wall = ts + 30_000;
        assert!(!by.passed_at(at + left, wall), "{ts}");
        let more = left + Duration::from_millis(1);
        assert!(by.passed_at(at + more, 0), "{ts}: the steady clock");
        assert!(by.passed_at(at, wall + 1), "{ts}: the wall clock");
    }
}

/// The gate of `actor restore` opens once every node has announced the word
/// for as long as a call sent by a view from before may still run.
#[tokio::test]
async fn the_gate_waits_for_the_views_and_the_calls_of_the_other_nodes() {
    let me = sender("http://unused").await;
    let node = |id: &str, word: bool| {
        let words = if word { "take incarnations" } else { "take" };
        let body = format!(
            "wasmkeep-node 3\nlive i\n1\n{id}\nhttp://{id}\n0.18.0\nt/default\n\n\nserving\n\n{words}\n"
        );
        NodeInfo::decode(body.as_bytes()).unwrap()
    };
    let settle = me.incarnations_settle();
    // The oldest view another node may act on, by a clock behind this one's,
    // then the longest a call sent by it may wait before it runs.
    let view = me.heartbeat_horizon_ms + me.lease_config.max_skew_ms();
    assert_eq!(settle, Duration::from_millis(view) + FORWARD_TIMEOUT);
    assert_eq!(super::actor_restore_settle(), Duration::from_secs(41));

    let mut since = super::AnnouncedSince::default();
    let (a, old, new) = (node("a", true), node("b", false), node("b", true));
    let both = [a.clone(), new];
    let start = tokio::time::Instant::now();
    since.note(&[a.clone(), old.clone()], "t/default", start);
    // Known by the gate's own listing alone: not yet.
    let upgraded = start + settle * 2;
    assert_eq!(since.settled(&both, settle, upgraded), None);
    since.note(&both, "t/default", upgraded);
    let last = upgraded + settle - Duration::from_millis(1);
    since.note(&both, "t/default", last);
    assert_eq!(since.settled(&both, settle, last), Some(false));
    let open = upgraded + settle;
    assert_eq!(since.settled(&both, settle, open), Some(true));
    // Put back to the older version, then upgraded again: from the start.
    since.note(&[a, old], "t/default", open);
    since.note(&both, "t/default", open);
    assert_eq!(since.settled(&both, settle, open), Some(false));
    // Another app's nodes do not count.
    since.note(&both, "t/other", open);
    assert_eq!(since.settled(&both, settle, open), None);
}

/// A hello from `me` to `owner`.
#[tokio::test]
async fn a_hello_sends_these_bytes() {
    let (base, captured) = recorder().await;
    let me = sender(&base).await;
    assert_eq!(me.hello("owner").await.unwrap(), StatusCode::OK);
    let raw = captured.take();
    let (ts, nonce, hash, mac) = fields(header(&raw, INTERNAL));
    assert_eq!(hash, body_sha256(b""));
    let msg = format!(
        "wasmkeep-call v4\n{ts}\n{nonce}\nowner\nPOST\n/_wasmkeep/hello\n{hash}\n\
         x-wasmkeep-app:t/default\n"
    );
    assert_eq!(mac, hmac_hex(SECRET, &msg));
    assert_eq!(
        header(&raw, SENDER),
        format!(
            "me {}",
            hmac_hex(
                SECRET,
                &format!("wasmkeep-sender v1\ninternal\n{mac}\nme\n")
            )
        )
    );
    assert_eq!(redact(&raw, &base, Some(&nonce)), GOLDEN_HELLO, "{raw}");
}

/// A hello a peer answers 404 was not taken, and another round is sent
/// (ADR 0043, section 6). Until 0.9 a 404 passed for the answer of a node
/// of 0.4.1 and before, which knew no hello: no node this version runs
/// beside is one, and a node of 0.8.1 answers 200 or 403.
/// A take answered `503` is a node alive that cannot take the actor at
/// that moment (ADR 0040, section 14, amendment of 2026-11-28): signed and
/// sent again until it is answered, within the take's time; one answered
/// `503` to the end is `Unavailable` (neither suspected nor backed off by
/// the callers), not `Failed`. Any other refusal is not sent again.
#[tokio::test]
async fn a_take_answered_503_is_sent_again_within_its_time() {
    let target = ActorAddress::new("t", "room", "a b").unwrap();
    let (base, captured) = answering_in_turn(vec![
        "503 Service Unavailable",
        "503 Service Unavailable",
        "200 OK\r\n\r\nheld\n",
    ])
    .await;
    let me = sender(&base).await;
    assert_eq!(me.take("owner", &target).await.0, TakeAnswer::Held);
    let sent = captured.0.lock().unwrap().clone();
    assert_eq!(sent.len(), 3, "sent until answered");
    let macs: std::collections::HashSet<String> = sent
        .iter()
        .map(|raw| fields(header(&String::from_utf8_lossy(raw), INTERNAL)).3)
        .collect();
    assert_eq!(macs.len(), 3, "each try signed anew");

    let (base, captured) = answering("503 Service Unavailable").await;
    let me = sender(&base).await;
    let started = std::time::Instant::now();
    let answer = me
        .take_within("owner", &target, Duration::from_millis(1_200))
        .await;
    assert!(matches!(answer, TakeAnswer::Unavailable(_)), "{answer:?}");
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(captured.0.lock().unwrap().len() >= 3);

    // A try after a `503` that fails otherwise (no answer in time, an
    // error) still says the node asked for a retry: not `Failed`.
    let (base, _) =
        answering_in_turn(vec!["503 Service Unavailable", "500 Internal Server Error"]).await;
    let me = sender(&base).await;
    let answer = me.take("owner", &target).await.0;
    assert!(matches!(answer, TakeAnswer::Unavailable(_)), "{answer:?}");

    let (base, captured) = answering("500 Internal Server Error").await;
    let me = sender(&base).await;
    assert!(matches!(
        me.take("owner", &target).await.0,
        TakeAnswer::Failed(_)
    ));
    assert_eq!(captured.0.lock().unwrap().len(), 1, "not sent again");
}

/// A node whose first `503` comes after the retry window's length (it waited
/// for the actor's queue, or for a restore) is still sent the take again: the
/// window begins with that answer, within the take's time.
#[tokio::test]
async fn a_take_answered_503_late_is_still_sent_again() {
    let target = ActorAddress::new("t", "room", "late").unwrap();
    let window = Duration::from_millis(400);
    let late = window * 2;
    let (base, captured) = answering_after(
        vec!["503 Service Unavailable", "200 OK\r\n\r\nheld\n"],
        late,
    )
    .await;
    let me = sender(&base).await;
    let answer = me.take_within("owner", &target, window).await;
    assert_eq!(answer, TakeAnswer::Held);
    assert_eq!(captured.0.lock().unwrap().len(), 2);
}

/// A take that fails after its target restarted: the process it is blamed on
/// is the one that was asked, not the one whose heartbeat was read since,
/// which stays a peer like any other.
#[tokio::test]
async fn a_failed_take_names_the_process_that_was_asked() {
    let target = ActorAddress::new("t", "room", "restarted").unwrap();
    let (base, captured) = answering_after(
        vec!["500 Internal Server Error"],
        Duration::from_millis(500),
    )
    .await;
    let me = sender(&base).await;
    me.set_peer_instance_for_tests("owner", "first");
    let restarts = async {
        while captured.0.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        me.set_peer_instance_for_tests("owner", "second");
    };
    let ((answer, asked), ()) = tokio::join!(me.take("owner", &target), restarts);
    assert!(matches!(answer, TakeAnswer::Failed(_)), "{answer:?}");
    assert_eq!(asked.as_deref(), Some("first"));
    me.suspect_asked("owner", asked);
    assert!(!me.suspects.lock().unwrap().contains_key("owner"));
    // The process there now, asked in vain itself, is suspected.
    me.suspect_asked("owner", Some("second".into()));
    assert!(me.suspects.lock().unwrap().contains_key("owner"));
}

/// A take is held, and an alarm armed, only on the node's own word (issue
/// #484, item 2). An answer an actor gave is not one, whatever its status,
/// its body and its other headers: the host marks it. Nor is a `200` that
/// does not say so, from something else at the node's address.
#[tokio::test]
async fn an_answer_that_is_not_the_nodes_own_confirms_nothing() {
    let target = ActorAddress::new("t", "room", "a").unwrap();
    let ask = async |answer: &'static str| {
        let (base, _) = answering(answer).await;
        let me = sender(&base).await;
        (
            me.take("owner", &target).await.0,
            me.hand_off_alarm("owner", &target, 1).await,
        )
    };
    let (take, _) = ask("200 OK\r\n\r\nheld\n").await;
    assert_eq!(take, TakeAnswer::Held);
    let (_, armed) = ask("200 OK\r\n\r\narmed\n").await;
    assert!(armed.is_ok(), "{armed:?}");
    for answer in [
        "200 OK",
        "200 OK\r\n\r\nok\n",
        "200 OK\r\nx-wasmkeep-node: owner\r\n\r\nheld\n",
        "200 OK\r\nx-wasmkeep-node: owner\r\n\r\narmed\n",
        "404 Not Found\r\nx-wasmkeep-node: owner",
        "409 Conflict\r\nx-wasmkeep-node: owner\r\nx-wasmkeep-holder: b",
        "409 Conflict\r\nx-wasmkeep-node: owner\r\nx-wasmkeep-no-alarms: 1",
    ] {
        let (take, armed) = ask(answer).await;
        assert!(matches!(take, TakeAnswer::Failed(_)), "{answer}: {take:?}");
        assert!(
            matches!(armed, Err(HandOffError::Failed(_))),
            "{answer}: {armed:?}"
        );
    }
}

#[tokio::test]
async fn a_hello_answered_404_is_not_taken() {
    for (status, fails) in [("200 OK", false), ("404 Not Found", true)] {
        let (base, captured) = answering(status).await;
        let me = sender(&base).await;
        let failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        me.say_hello(Arc::clone(&failed));
        // The hello was sent and its answer read.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while captured.0.lock().unwrap().is_empty() {
            assert!(tokio::time::Instant::now() < deadline, "{status}: no hello");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            failed.load(std::sync::atomic::Ordering::Acquire),
            fails,
            "{status}"
        );
    }
}

/// A client's request, as a front node forwards it to `owner`: the proof
/// of the client's identity over its headers, and the headers sent.
fn forwarded<B>(body: B) -> Request<B> {
    let mut req = Request::post("/inner?q=1")
        .header("host", "app.test")
        .header("x-client-id", "alice")
        .header("accept", "text/plain")
        .header("connection", "keep-alive, x-dropped")
        .header("x-dropped", "per hop")
        .header("expect", "100-continue")
        .header("content-length", "7")
        .header(CALLER, "t/room/forged")
        .header(APP, "t/forged")
        .body(body)
        .unwrap();
    req.extensions_mut()
        .insert(OriginalPath("/actor/room/a%20b/inner?q=1".to_owned()));
    req.extensions_mut()
        .insert(crate::http::PeerAddress("192.0.2.1:1234".parse().unwrap()));
    req
}

/// What a forward of [`forwarded`] must carry, `raw` as recorded.
fn check_forward(raw: &str, base: &str, golden: &str) {
    let (ts, nonce, hash, mac) = fields(header(raw, ADMITTED));
    // Uncharged, the IPv4 address mapped into IPv6.
    assert_eq!(nonce, "000000000000000000000ffffc0000201");
    // The client's identity: every header outside the range, not
    // hop-by-hop, not host or expect, sorted, `name\0value\0`.
    assert_eq!(
        hash,
        body_sha256(b"accept\0text/plain\0x-client-id\0alice\0")
    );
    let msg = format!(
        "wasmkeep-call v4\n{ts}\n{nonce}\nowner\nPOST\n/actor/room/a%20b/inner?q=1\n{hash}\n\
         x-wasmkeep-caller:t/room/forged\n\
         x-wasmkeep-app:t/default\n"
    );
    assert_eq!(
        mac,
        hmac_hex(&format!("wasmkeep-ingress-identity-v2:{SECRET}"), &msg)
    );
    // The sender's MAC is under the cluster secret itself.
    assert_eq!(
        header(raw, SENDER),
        format!(
            "me {}",
            hmac_hex(
                SECRET,
                &format!("wasmkeep-sender v1\nadmitted\n{mac}\nme\n")
            )
        )
    );
    assert_eq!(redact(raw, base, None), golden, "{raw}");
}

/// A forward of a body read into memory.
#[tokio::test]
async fn a_buffered_forward_sends_these_bytes() {
    let (base, captured) = recorder().await;
    let me = sender(&base).await;
    let req = forwarded(http_body_util::Full::new(bytes::Bytes::from_static(
        b"payload",
    )));
    let response = me.forward("owner", req).await;
    assert_eq!(response.status(), StatusCode::OK);
    check_forward(&captured.take(), &base, GOLDEN_FORWARD);
}

/// A forward of a client's streamed body: the request arrives at a
/// listener of its own, which forwards it as the public port does.
#[tokio::test]
async fn a_streamed_forward_sends_these_bytes() {
    let (base, captured) = recorder().await;
    let me = sender(&base).await;
    let front = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let front_addr = front.local_addr().unwrap();
    let forwarder = Arc::clone(&me);
    tokio::spawn(async move {
        let (socket, _) = front.accept().await.unwrap();
        let service = hyper::service::service_fn(move |req: Request<Incoming>| {
            let me = Arc::clone(&forwarder);
            async move {
                let (parts, body) = req.into_parts();
                let mut req = forwarded(body);
                // As the client sent it, framing and all.
                *req.headers_mut() = parts.headers;
                Ok::<_, std::convert::Infallible>(me.forward("owner", req).await)
            }
        });
        let _ = hyper::server::conn::http1::Builder::new()
            .serve_connection(hyper_util::rt::TokioIo::new(socket), service)
            .await;
    });
    let mut client = tokio::net::TcpStream::connect(front_addr).await.unwrap();
    client
        .write_all(
            b"POST /inner?q=1 HTTP/1.1\r\n\
              host: app.test\r\n\
              x-client-id: alice\r\n\
              accept: text/plain\r\n\
              connection: keep-alive, x-dropped\r\n\
              x-dropped: per hop\r\n\
              content-length: 7\r\n\
              x-wasmkeep-caller: t/room/forged\r\n\
              x-wasmkeep-app: t/forged\r\n\
              \r\n\
              payload",
        )
        .await
        .unwrap();
    let mut answer = [0u8; 12];
    client.read_exact(&mut answer).await.unwrap();
    assert_eq!(&answer, b"HTTP/1.1 200");
    check_forward(&captured.take(), &base, GOLDEN_FORWARD);
}

/// The spans a test's tracer made.
#[derive(Debug, Clone, Default)]
struct Spans(Arc<Mutex<Vec<opentelemetry_sdk::trace::SpanData>>>);
impl opentelemetry_sdk::trace::SpanExporter for Spans {
    async fn export(
        &self,
        spans: Vec<opentelemetry_sdk::trace::SpanData>,
    ) -> opentelemetry_sdk::error::OTelSdkResult {
        self.0.lock().unwrap().extend(spans);
        Ok(())
    }
}

/// The `traceparent` a traced hop carried in `raw`: this node's `hop`
/// span in the trace of [`crate::traces::test_context`], sampled. And
/// `raw` without that line.
fn traced(raw: &str) -> (String, String) {
    let value = header(raw, "traceparent").to_owned();
    let context = crate::traces::test_context(true);
    let (trace, parent) = (
        "00-1234567890abcdef1234567890abcdef-",
        "1234567890abcdef-01",
    );
    assert!(
        value.len() == 55 && value.starts_with(trace) && value.ends_with("-01"),
        "{value}"
    );
    assert!(
        !value.ends_with(parent),
        "{value}: the hop span's id, not {context:?}"
    );
    let line = format!("traceparent: {value}\r\n");
    assert_eq!(raw.matches("traceparent").count(), 1, "{raw}");
    (value, raw.replace(&line, ""))
}

/// With tracing on, a call and a forward sent inside a sampled trace
/// (ADR 0044, section 3; ADR 0043, section 7): what is on the wire is
/// what 0.8.1 sends, byte for byte, and one header outside the host's
/// range.
///
/// - A call: its signature is over the same message, the header in no
///   line of it; without the `traceparent` line the request is the one
///   captured from the release before.
/// - A forward: the proof's grammar, key and message are the same, and
///   its hash of the client's headers now lists `traceparent` among them,
///   as it does for a client that sent one to 0.8.1. Without the line, and
///   with the hash of the two other headers, the request is the one
///   captured.
#[tokio::test]
async fn a_traced_call_and_forward_add_one_header_and_sign_as_before() {
    let spans = Spans::default();
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_simple_exporter(spans.clone())
        .build();
    let _guard = crate::traces::install(provider, 1.0, false).unwrap();
    let context = Some(crate::traces::test_context(true));

    let (base, captured) = recorder().await;
    let me = sender(&base).await;
    let target = ActorAddress::new("t", "room", "a b").unwrap();
    let chain = [
        ActorAddress::new("t", "room", "one").unwrap(),
        ActorAddress::new("t", "room", "caller").unwrap(),
    ];
    let req = Request::post("/inner?x=1")
        .header("x-guest", "kept")
        .header(CALLER, "t/room/caller")
        .header(CHAIN, "stale")
        .body(http_body_util::Full::new(bytes::Bytes::from_static(
            b"payload",
        )))
        .unwrap();
    let response = crate::traces::scope(context, me.call("owner", &target, &chain, req))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let raw = captured.take();
    let (_, without) = traced(&raw);
    let (ts, nonce, hash, mac) = fields(header(&raw, INTERNAL));
    assert_eq!(hash, body_sha256(b"payload"));
    let msg = format!(
        "wasmkeep-call v4\n{ts}\n{nonce}\nowner\nPOST\n/actor/room/a%20b/inner?x=1\n{hash}\n\
         x-wasmkeep-caller:t/room/caller\n\
         x-wasmkeep-chain:t/room/one\n\
         x-wasmkeep-chain:t/room/caller\n\
         x-wasmkeep-app:t/default\n"
    );
    assert_eq!(mac, hmac_hex(SECRET, &msg));
    assert_eq!(redact(&without, &base, Some(&nonce)), GOLDEN_CALL, "{raw}");

    let (base, captured) = recorder().await;
    let me = sender(&base).await;
    let req = forwarded(http_body_util::Full::new(bytes::Bytes::from_static(
        b"payload",
    )));
    let response = crate::traces::scope(context, me.forward("owner", req)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let raw = captured.take();
    let (value, without) = traced(&raw);
    let (ts, nonce, hash, mac) = fields(header(&raw, ADMITTED));
    assert_eq!(nonce, "000000000000000000000ffffc0000201");
    // The client's identity, as 0.8.1 hashes it: every header outside the
    // range, sorted, `name\0value\0`, the node's `traceparent` among them.
    assert_eq!(
        hash,
        body_sha256(
            format!("accept\0text/plain\0traceparent\0{value}\0x-client-id\0alice\0").as_bytes()
        )
    );
    let msg = format!(
        "wasmkeep-call v4\n{ts}\n{nonce}\nowner\nPOST\n/actor/room/a%20b/inner?q=1\n{hash}\n\
         x-wasmkeep-caller:t/room/forged\n\
         x-wasmkeep-app:t/default\n"
    );
    assert_eq!(
        mac,
        hmac_hex(&format!("wasmkeep-ingress-identity-v2:{SECRET}"), &msg)
    );
    let plain = body_sha256(b"accept\0text/plain\0x-client-id\0alice\0");
    assert_eq!(
        redact(&without, &base, None).replace(&hash, &plain),
        GOLDEN_FORWARD,
        "{raw}"
    );

    // An alarm hand-off and a take sent inside a trace are hops of it
    // too: signed as every call, one header more.
    for (kind, answer) in [
        ("hand_off", "200 OK\r\n\r\narmed\n"),
        ("take", "200 OK\r\n\r\nheld\n"),
    ] {
        let (base, captured) = answering(answer).await;
        let me = sender(&base).await;
        let marker = if kind == "take" { TAKE } else { ALARM_HANDOFF };
        crate::traces::scope(context, async {
            if kind == "take" {
                assert_eq!(me.take("owner", &target).await.0, TakeAnswer::Held);
            } else {
                me.hand_off_alarm("owner", &target, 1_700_000_000_000)
                    .await
                    .unwrap();
            }
        })
        .await;
        let raw = captured.take();
        traced(&raw);
        let (ts, nonce, hash, mac) = fields(header(&raw, INTERNAL));
        let msg = format!(
            "wasmkeep-call v4\n{ts}\n{nonce}\nowner\nPOST\n/actor/room/a%20b/\n{hash}\n\
             {marker}:1\n\
             x-wasmkeep-app:t/default\n"
        );
        assert_eq!(mac, hmac_hex(SECRET, &msg), "{kind}");
        // Outside any trace (a drain, a sweep, a move): no header.
        let (base, captured) = answering(answer).await;
        let me = sender(&base).await;
        if kind == "take" {
            assert_eq!(me.take("owner", &target).await.0, TakeAnswer::Held);
        } else {
            me.hand_off_alarm("owner", &target, 1_700_000_000_000)
                .await
                .unwrap();
        }
        assert!(!captured.take().contains("traceparent"), "{kind}");
    }
    // One hop span for each hop sent inside the trace, and none for the
    // others.
    let hops: Vec<(String, String)> = spans
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|s| s.name == "hop")
        .map(|s| {
            let attribute = |key: &str| {
                s.attributes
                    .iter()
                    .find(|a| a.key.as_str() == key)
                    .map(|a| a.value.to_string())
                    .unwrap_or_default()
            };
            assert_eq!(
                (attribute("node"), attribute("peer"), attribute("status")),
                ("me".into(), "owner".into(), "200".into())
            );
            assert_eq!(s.parent_span_id.to_string(), "1234567890abcdef");
            (attribute("kind"), attribute("carried"))
        })
        .collect();
    let carried = |kind: &str| (kind.to_owned(), "true".to_owned());
    assert_eq!(
        hops,
        [
            carried("call"),
            carried("forward"),
            carried("hand_off"),
            carried("take")
        ]
    );

    // Outside any trace (a sweep's hand-off, a move's take): nothing is
    // added, and a client's header does not go on either.
    let (base, captured) = recorder().await;
    let me = sender(&base).await;
    let mut req = forwarded(http_body_util::Full::new(bytes::Bytes::from_static(
        b"payload",
    )));
    req.headers_mut().insert(
        "traceparent",
        "00-feedfacefeedfacefeedfacefeedface-feedfacefeedface-01"
            .parse()
            .unwrap(),
    );
    assert_eq!(me.forward("owner", req).await.status(), StatusCode::OK);
    let raw = captured.take();
    assert!(!raw.contains("traceparent"), "{raw}");
    let (_, _, hash, _) = fields(header(&raw, ADMITTED));
    assert_eq!(hash, plain);
    // The same lines as captured; removing a header moves the others.
    let lines = |head: &str| {
        let mut lines: Vec<String> = head.split("\r\n").map(str::to_owned).collect();
        lines.sort();
        lines
    };
    assert_eq!(
        lines(&redact(&raw, &base, None)),
        lines(GOLDEN_FORWARD),
        "{raw}"
    );
}

/// Captured from the release before.
const GOLDEN_CALL: &str = "POST /actor/room/a%20b/inner?x=1 HTTP/1.1\r\nx-guest: kept\r\nx-wasmkeep-caller: t/room/caller\r\nx-wasmkeep-app: t/default\r\nx-wasmkeep-forwarded: 1\r\nx-wasmkeep-chain: t/room/one\r\nx-wasmkeep-chain: t/room/caller\r\nx-wasmkeep-internal: v4 TS NONCE 239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5 MAC\r\nx-wasmkeep-sender: me SENDER-MAC\r\nhost: 127.0.0.1:PORT\r\ncontent-length: 7\r\n\r\npayload";
const GOLDEN_HELLO: &str = "POST /_wasmkeep/hello HTTP/1.1\r\nhost: node.wasmkeep.internal\r\nconnection: close\r\nx-wasmkeep-app: t/default\r\nx-wasmkeep-internal: v4 TS NONCE e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855 MAC\r\nx-wasmkeep-sender: me SENDER-MAC\r\n\r\n";
/// Both body types, the same bytes.
const GOLDEN_FORWARD: &str = "POST /actor/room/a%20b/inner?q=1 HTTP/1.1\r\nhost: app.test\r\nx-client-id: alice\r\naccept: text/plain\r\nx-wasmkeep-app: t/default\r\nx-wasmkeep-caller: t/room/forged\r\ncontent-length: 7\r\nx-wasmkeep-forwarded: 1\r\nx-wasmkeep-admitted: v4 TS 000000000000000000000ffffc0000201 62a92262abe143250b1a5c93d6b447e0fc89c558c87f1bfbf119d57f0a538d81 MAC\r\nx-wasmkeep-sender: me SENDER-MAC\r\n\r\npayload";

#[test]
fn witness_bodies_use_the_unchanged_v4_signed_set() {
    use wasmkeep_cluster::witness::{StoreId, codec::Message};
    let body = Message::Seal {
        store: StoreId([1; 16]),
        actor: "counter/a".into(),
        generation: 1,
        head: Default::default(),
    }
    .encode()
    .unwrap();
    let hash = body_sha256(&body);
    let mut headers = hyper::HeaderMap::new();
    headers.insert(APP, "t/default".parse().unwrap());
    let expected = format!(
        "wasmkeep-call v4\n1700000000000\n0a1b\nw\nPOST\n/_wasmkeep/witness\n{hash}\nx-wasmkeep-app:t/default\n"
    );
    assert_eq!(
        signature(
            SECRET,
            1_700_000_000_000,
            "0a1b",
            "w",
            &hyper::Method::POST,
            witness::PATH,
            &hash,
            &headers
        ),
        hmac_hex(SECRET, &expected)
    );
}
