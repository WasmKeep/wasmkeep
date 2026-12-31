//! The ways out of a gated actor on a cluster (ADR 0067, section 2): what
//! an event sends beside its answer leaves once the bucket has every commit
//! before it, and the event waits in place for that.

use super::gated::{gated_pair, segments, spawn_send, warmed};
use super::*;

type Seen = Arc<std::sync::Mutex<Vec<(String, usize)>>>;

/// A server for one request of the guest's own. It notes each piece that
/// arrives with the number of history segments in the bucket at that
/// moment, and answers `200` when the request is whole.
async fn sink(p: &Pair) -> (SocketAddr, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Seen::default();
    let store: Arc<dyn ObjectStore> = p.flaky.clone();
    let noted = Arc::clone(&seen);
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut all = String::new();
        let mut buf = vec![0; 4096];
        loop {
            let n = stream.read(&mut buf).await.unwrap();
            let piece = String::from_utf8_lossy(&buf[..n]).into_owned();
            let now = bucket_keys(&store)
                .await
                .iter()
                .filter(|k| k.contains("/wal/"))
                .count();
            all.push_str(&piece);
            noted.lock().unwrap().push((piece, now));
            let head_end = all.find("\r\n\r\n");
            let chunked = all
                .to_ascii_lowercase()
                .contains("transfer-encoding: chunked");
            let whole = match head_end {
                None => false,
                Some(_) if chunked => all.ends_with("0\r\n\r\n"),
                Some(_) => true,
            };
            if n == 0 || whole {
                break;
            }
        }
        let _ = stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
            .await;
    });
    (addr, seen)
}

fn may_call_out(c: &mut ActorConfig) {
    c.egress = wasmkeep_server::EgressPolicy::allowing(vec!["127.0.0.1".parse().unwrap()]);
}

/// The first piece of `seen` that has `word`, and the segments then.
fn when(seen: &Seen, word: &str) -> usize {
    let seen = seen.lock().unwrap();
    seen.iter()
        .find(|(piece, _)| piece.contains(word))
        .unwrap_or_else(|| panic!("{word} never arrived: {seen:?}"))
        .1
}

/// A request of the guest's own (`wasi:http`) leaves once the bucket has
/// the write before it: the host's own `handle` is linked over the
/// library's, and without it the request is out while the upload runs.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_of_the_guests_own_leaves_after_its_write_is_in_the_bucket() {
    let p = gated_pair(Duration::from_secs(30), may_call_out).await;
    warmed(&p).await;
    let before = segments(&p).await;
    p.flaky.delay_wal_ms.store(400, Ordering::SeqCst);
    let (to, seen) = sink(&p).await;
    let r = send(
        p.a.addr,
        "POST",
        &format!("/actor/t/x/out?do=fetch&to=http%3A%2F%2F{to}%2F"),
        "",
    )
    .await;
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(r.body.starts_with("200\n"), "{}", r.body);
    assert_eq!(
        when(&seen, "GET / "),
        before + 1,
        "the request left before the bucket had the write"
    );
}

/// While the body of such a request is open, a commit is in the bucket
/// before the guest runs on and writes into the body: the next piece
/// arrives after the second segment.
#[tokio::test(flavor = "multi_thread")]
async fn a_commit_is_in_the_bucket_before_the_next_piece_of_an_open_body_leaves() {
    let p = gated_pair(Duration::from_secs(30), may_call_out).await;
    warmed(&p).await;
    let before = segments(&p).await;
    p.flaky.delay_wal_ms.store(400, Ordering::SeqCst);
    let (to, seen) = sink(&p).await;
    let r = send(
        p.a.addr,
        "POST",
        &format!("/actor/t/x/out?do=stream&to=http%3A%2F%2F{to}%2F"),
        "",
    )
    .await;
    assert_eq!((r.status, r.body.trim()), (200, "200"), "{}", r.body);
    assert_eq!(when(&seen, "POST / "), before + 1);
    assert_eq!(when(&seen, "one"), before + 1);
    assert_eq!(
        when(&seen, "two"),
        before + 2,
        "a piece left with a commit before it not in the bucket: {:?}",
        seen.lock().unwrap()
    );
}

/// A call to another actor leaves once the bucket has the write before it
/// (G6): until then the other actor is not asked, so it is not even held.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_leaves_after_the_write_before_it_is_in_the_bucket() {
    let p = gated_pair(Duration::from_secs(30), |_| {}).await;
    warmed(&p).await;
    let store: Arc<dyn ObjectStore> = p.flaky.clone();
    p.flaky.hold_wal_puts.send_replace(true);
    let call = spawn_send(p.a.addr, "POST", "/actor/t/x/out?do=call&to=t%2Fy");
    eventually("the write's upload is at the bucket", async || {
        p.flaky.held_wal_puts.load(Ordering::SeqCst) == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        holder(&store, "t", "y").await,
        None,
        "the other actor was asked before the bucket had the write"
    );
    assert!(!call.is_finished());
    p.flaky.hold_wal_puts.send_replace(false);
    let r = call.await.unwrap();
    assert_eq!((r.status, r.body.trim()), (200, "200:0"), "{}", r.body);
    assert_eq!(holder(&store, "t", "y").await.as_deref(), Some("a"));
}

/// Inside an open transaction nothing can be made durable, so a call is
/// refused before it leaves: the event ends, its caller reads which call
/// it was and what to do, and the other actor was never asked.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_inside_a_transaction_is_refused_and_says_what_to_do() {
    let p = gated_pair(Duration::from_secs(30), |_| {}).await;
    warmed(&p).await;
    let store: Arc<dyn ObjectStore> = p.flaky.clone();
    // Asked by another actor, which is told why its call failed. A client
    // outside is told only that the event did not end well.
    let r = send(
        p.a.addr,
        "POST",
        "/actor/t/z/call?to=t%2Fx&path=%2Fout%3Fdo%3Dtx-call%26to%3Dt%252Fy",
        "",
    )
    .await;
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(
        r.body.contains("`actors.call` inside an open transaction")
            && r.body.contains("Commit or roll back before you call out."),
        "{}",
        r.body
    );
    assert_eq!(holder(&store, "t", "y").await, None);
    // The transaction went with the event, and the actor serves on.
    let r = send(p.a.addr, "GET", "/actor/t/x/plain", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
}

/// Two actors that wait for each other (ADR 0067, "What must hold"): x
/// calls y, whose answer is held; y's next event calls x. Both end soon,
/// since y's second event waits for the bucket before its call, which
/// frees its first answer.
#[tokio::test(flavor = "multi_thread")]
async fn two_actors_that_call_each_other_do_not_stand_still() {
    let p = gated_pair(Duration::from_secs(30), |_| {}).await;
    warmed(&p).await;
    let r = send(p.a.addr, "POST", "/actor/t/y/plain", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    p.flaky.delay_wal_ms.store(300, Ordering::SeqCst);
    let started = std::time::Instant::now();
    let x = spawn_send(p.a.addr, "POST", "/actor/t/x/out?do=call&to=t%2Fy");
    tokio::time::sleep(Duration::from_millis(350)).await;
    let y = spawn_send(p.a.addr, "POST", "/actor/t/y/out?do=call&to=t%2Fx");
    for answer in [x, y] {
        let r = tokio::time::timeout(Duration::from_secs(8), answer)
            .await
            .expect("they stand still")
            .unwrap();
        assert_eq!((r.status, r.body.trim()), (200, "200:0"), "{}", r.body);
    }
    assert!(started.elapsed() < Duration::from_secs(8));
}

/// A socket: whether it is accepted leaves the actor, so the client is
/// connected once the bucket has what `on-websocket-open` wrote; and a
/// message to it leaves once the bucket has the write before it.
#[tokio::test(flavor = "multi_thread")]
async fn a_socket_is_told_nothing_before_the_bucket_has_the_write() {
    use futures_util::StreamExt as _;
    use tokio_tungstenite::tungstenite::Message;
    let p = gated_pair(Duration::from_secs(30), |_| {}).await;
    warmed(&p).await;
    let before = segments(&p).await;
    p.flaky.hold_wal_puts.send_replace(true);
    let url = format!("ws://{}/actor/t/x", p.a.addr);
    let mut open = tokio::spawn(async move { tokio_tungstenite::connect_async(url).await });
    eventually("what the open event wrote is at the bucket", async || {
        p.flaky.held_wal_puts.load(Ordering::SeqCst) == 1
    })
    .await;
    assert!(
        tokio::time::timeout(Duration::from_millis(500), &mut open)
            .await
            .is_err(),
        "the client was connected before the bucket had what the event wrote"
    );
    assert_eq!(segments(&p).await, before);
    p.flaky.hold_wal_puts.send_replace(false);
    let (mut ws, _) = open.await.unwrap().unwrap();
    assert_eq!(segments(&p).await, before + 1);

    p.flaky.hold_wal_puts.send_replace(true);
    let sent = spawn_send(p.a.addr, "POST", "/actor/t/x/out?do=send");
    assert!(
        tokio::time::timeout(Duration::from_millis(700), ws.next())
            .await
            .is_err(),
        "a message left before the bucket had the write before it"
    );
    assert_eq!(segments(&p).await, before + 1);
    p.flaky.hold_wal_puts.send_replace(false);
    let got = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .expect("the message never came")
        .unwrap()
        .unwrap();
    assert_eq!(got, Message::text("2"));
    let r = sent.await.unwrap();
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
}

/// The actor accepted a socket, and the bucket never got what its open
/// event wrote: the client is refused, and the actor is told of the
/// socket's end as of one that broke (1006). Without that a member row
/// that landed after all would name a socket that never was.
#[tokio::test(flavor = "multi_thread")]
async fn a_socket_that_was_accepted_and_never_told_is_closed_for_the_actor() {
    let p = gated_pair(Duration::from_secs(30), |_| {}).await;
    warmed(&p).await;
    p.flaky.hold_wal_puts.send_replace(true);
    let url = format!("ws://{}/actor/t/x", p.a.addr);
    let open = tokio::spawn(async move { tokio_tungstenite::connect_async(url).await });
    eventually("what the open event wrote is at the bucket", async || {
        p.flaky.held_wal_puts.load(Ordering::SeqCst) == 1
    })
    .await;
    // Its upload fails for good; later ones pass.
    p.flaky.fail_wal.store(u32::MAX, Ordering::SeqCst);
    p.flaky.hold_wal_puts.send_replace(false);
    assert!(
        open.await.unwrap().is_err(),
        "the client was connected to a socket whose open is not saved"
    );
    p.flaky.fail_wal.store(0, Ordering::SeqCst);
    eventually("the actor is told of the socket's end", async || {
        let r = send(p.a.addr, "POST", "/actor/t/x/ws-closed", "").await;
        r.status == 200 && r.body.trim() == "1"
    })
    .await;
    let r = send(p.a.addr, "POST", "/actor/t/x/ws-close-code", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1006"), "{}", r.body);
}

/// A socket's open that meets a failed `on-init` is refused no sooner than
/// the bucket has what `on-init` wrote.
#[tokio::test(flavor = "multi_thread")]
async fn a_socket_refused_by_a_failed_on_init_waits_for_what_it_wrote() {
    let p = gated_pair(Duration::from_secs(30), |c| {
        c.env
            .extend("t", wasmkeep_server::env::parse("INIT_FAILS=1").unwrap());
    })
    .await;
    p.flaky.hold_wal_puts.send_replace(true);
    let url = format!("ws://{}/actor/t/x", p.a.addr);
    let mut open = tokio::spawn(async move { tokio_tungstenite::connect_async(url).await });
    eventually("what on-init wrote is at the bucket", async || {
        p.flaky.held_wal_puts.load(Ordering::SeqCst) == 1
    })
    .await;
    assert!(
        tokio::time::timeout(Duration::from_millis(500), &mut open)
            .await
            .is_err(),
        "the client was refused before the bucket had what on-init wrote"
    );
    p.flaky.hold_wal_puts.send_replace(false);
    assert!(open.await.unwrap().is_err());
}
