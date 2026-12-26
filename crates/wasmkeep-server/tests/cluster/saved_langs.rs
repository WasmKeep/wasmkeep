//! `flush` and the durable delete of every SDK, on two nodes: what a guest
//! was told is saved is what another node has once the first is gone
//! (docs/what-saved-means.md). The guests are the behaviour script's
//! (tests/languages.rs has its answers); Rust always runs, the others when
//! they are built. CI's languages job builds them and requires each.

use super::*;

const REFUSED_FLUSH: &str = "not-allowed: flush inside a transaction: commit or roll back first";
const REFUSED_DELETE: &str =
    "not-allowed: delete-self-durable inside a transaction: commit or roll back first";

/// Asks node `addr` for the script's `route` of actor `name`.
async fn ask(addr: SocketAddr, name: &str, route: &str) -> Reply {
    send_runnable(addr, "GET", &format!("/actor/t/{name}/sdk/{route}"), "").await
}

/// The answer of a request that must work.
async fn told(addr: SocketAddr, name: &str, route: &str) -> String {
    let r = ask(addr, name, route).await;
    assert_eq!(r.status, 200, "{name}: {route}: {}", r.body);
    assert_eq!(r.node.as_deref(), Some("a"), "{name}: {route}");
    r.body.trim().to_owned()
}

/// What `keep` counts on node b once b has the actor: its own row included.
async fn kept_on(b: SocketAddr, name: &str) -> i64 {
    let path = format!("/actor/t/{name}/sdk/keep");
    let started = std::time::Instant::now();
    loop {
        let r = poll_get(b, &path).await;
        if r.node.as_deref() == Some("b") && r.status == 200 {
            return r.body.trim().parse().unwrap();
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "{name}: b never had it: {} {}",
            r.status,
            r.body
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Waits until `n` segment uploads of this process have ended: landed, or given
/// up. A refused one is sent again half a second and a second and a half later:
/// until it is given up, it lands as soon as the bucket takes segments again.
async fn uploads_ended(n: u64) {
    use super::snapshots::counter;
    eventually(&format!("{n} uploads ended"), async || {
        let landed = counter("wasmkeep_segment_upload_seconds_count").await;
        landed + counter("wasmkeep_segment_upload_failures_total").await >= n
    })
    .await;
}

async fn saved(wasm: &[u8]) {
    let p = pair_of(wasm, Duration::from_secs(3), Duration::from_secs(60)).await;
    let a = p.a.addr;
    // One row each, in the bucket: actors that a placed on itself.
    let (mut names, mut n) = (Vec::new(), 0);
    while names.len() < 6 {
        let name = format!("x{n}");
        n += 1;
        let r = ask(a, &name, "keep").await;
        assert_eq!((r.status, r.body.trim()), (200, "1"), "{name}: {}", r.body);
        if r.node.as_deref() == Some("a") {
            names.push(name);
        }
    }
    let [plain, flushed, deleted, failed, kept, cut] = &names[..] else {
        unreachable!()
    };
    // One upload for each `keep`, those that b answered included.
    let mut ended = n;
    uploads_ended(ended).await;

    // An event cut by its wall clock inside the flush says nothing: its
    // write is kept or gone, and what a later flush says is true either way.
    p.a.service
        .hold_next_capture_for_tests(Duration::from_millis(3_500));
    let r = ask(a, cut, "flush").await;
    assert_ne!(r.status, 200, "the event was not cut: {}", r.body);
    let read: i64 = told(a, cut, "keep").await.parse().unwrap();
    // Of the event that was cut, nothing was sent.
    ended += 1;
    uploads_ended(ended).await;

    // Nothing of these lands. A plain write is answered all the same; a
    // flush and a durable delete say that they did not save.
    p.flaky.wal_left.store(0, Ordering::SeqCst);
    assert_eq!(told(a, plain, "keep").await, "2");
    let flush = told(a, failed, "flush").await;
    let (first, inside) = flush.split_once(" | ").unwrap();
    assert!(
        first.starts_with("internal: replication stopped"),
        "{flush}"
    );
    assert_eq!(inside, REFUSED_FLUSH);
    let delete = told(a, kept, "delete-durable").await;
    let answers: Vec<&str> = delete.split(" | ").collect();
    assert_eq!(answers[0], REFUSED_DELETE);
    assert!(answers[1].starts_with("internal: "), "{delete}");
    ended += 3;
    uploads_ended(ended).await;

    // One segment lands: the flush's, with the write before it. The write
    // after it is answered too, and its upload fails.
    for name in [flushed, cut] {
        p.flaky.wal_left.store(1, Ordering::SeqCst);
        let flush = told(a, name, "flush").await;
        assert_eq!(flush, format!("ran | {REFUSED_FLUSH}"), "{name}");
        ended += 2;
        uploads_ended(ended).await;
    }

    // The delete is the last answer of a: it is cut off from the bucket and
    // killed at once.
    p.flaky.wal_left.store(u32::MAX, Ordering::SeqCst);
    let delete = told(a, deleted, "delete-durable").await;
    p.flaky.down.store(true, Ordering::SeqCst);
    let after = "not-allowed: the actor was deleted in this event";
    assert_eq!(delete, format!("{REFUSED_DELETE} | ran | {after}"));
    drop(p.a);

    // On b, with b's own row: what a was told is saved, and only that.
    let b = p.b.addr;
    assert_eq!(kept_on(b, deleted).await, 1, "the delete was lost");
    assert_eq!(kept_on(b, flushed).await, 3, "one row flushed");
    assert_eq!(kept_on(b, cut).await, read + 2, "one row flushed");
    assert_eq!(kept_on(b, plain).await, 2, "never said to be saved");
    assert_eq!(kept_on(b, failed).await, 2, "said not to be saved");
    assert_eq!(kept_on(b, kept).await, 2, "said not to be deleted");
}

/// The script's guest of another language, if it is built.
async fn saved_in(guest: &str) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/guests")
        .join(guest);
    match std::fs::read(&path) {
        Ok(wasm) => saved(&wasm).await,
        Err(_) if std::env::var_os("WASMKEEP_REQUIRE_LANGS").is_none() => {
            eprintln!("{guest} not built; skipping (see its build.sh)");
        }
        Err(e) => panic!("{}: {e}", path.display()),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn rust() {
    saved(test_actor_wasm()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn typescript() {
    saved_in("ts-fetch/ts_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn python() {
    saved_in("py-fetch/py_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn go() {
    saved_in("go-fetch/go_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn go_standard() {
    saved_in("go-fetch/go_fetch-std.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn c() {
    saved_in("c-fetch/c_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn zig() {
    saved_in("zig-fetch/zig_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn d() {
    saved_in("d-fetch/d_fetch.wasm").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn moonbit() {
    saved_in("moonbit-fetch/moonbit_fetch.wasm").await;
}
