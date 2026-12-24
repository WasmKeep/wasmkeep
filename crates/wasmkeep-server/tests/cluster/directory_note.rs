//! ADR 0058, section 2: what a map's directory says of its last change is never
//! ahead of the bucket.

use super::*;

fn directory_wasm() -> &'static [u8] {
    static WASM: std::sync::OnceLock<Vec<u8>> = std::sync::OnceLock::new();
    WASM.get_or_init(|| {
        guests::build_guest("../wasmkeep-sdk/tests/directory-guest", "directory_guest")
    })
}

/// Has the owner take `step` on the map.
async fn step(addr: SocketAddr, step: &str) -> Reply {
    send(addr, "POST", &format!("/actor/t/owner/step/{step}"), "").await
}

/// A directory makes a change, is asked for its note while the change is still
/// uploading, and dies before it is in the bucket. In a class with batched
/// writes, which keeps a write that missed its deadline: a strict one goes back
/// to what the bucket holds. It must not have said that the change runs: shards act on
/// that answer, and the next node has a map without the change.
#[tokio::test(flavor = "multi_thread")]
async fn a_directory_says_nothing_that_the_bucket_does_not_hold() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(
        Arc::clone(&shared),
        Arc::new(AtomicBool::new(false)),
    ));
    let seen_by_a: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let node = async |id: &str, data: &Path, store: &Arc<dyn ObjectStore>| {
        let (idle, wall) = (Duration::from_secs(30), Duration::from_secs(10));
        let wasm = directory_wasm();
        let batched = |config: &mut ActorConfig| {
            config.batched.insert("t".into());
        };
        node_configured(id, data, store, idle, &["t"], wasm, wall, "", batched).await
    };
    let a = node("a", dirs.0.path(), &seen_by_a).await;
    settle().await;
    let created = step(a.addr, "create").await;
    assert_eq!((created.status, created.body.trim()), (200, "1"));
    let named = step(a.addr, "named").await;
    assert_eq!((named.status, named.body.trim()), (200, "1 ended"));

    // The change is made here, and its upload is under way when the event has
    // to answer.
    flaky.hold_wal_puts.send_replace(true);
    let split = step(a.addr, "split").await;
    assert_ne!(split.status, 200, "{}", split.body);
    let named = step(a.addr, "named").await;
    assert_ne!(named.status, 200, "ahead of the bucket: {}", named.body);

    // It never lands: the bucket is gone for this node, for good.
    flaky.down.store(true, Ordering::SeqCst);
    let b = node("b", dirs.1.path(), &shared).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let named = loop {
        let r = step(b.addr, "named").await;
        if r.status == 200 {
            break r.body;
        }
        assert!(std::time::Instant::now() < deadline, "{}", r.body);
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(named.trim(), "1 ended", "the change never happened");
}
