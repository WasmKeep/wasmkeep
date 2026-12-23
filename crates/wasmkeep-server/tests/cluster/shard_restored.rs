//! A split whose two shards an operator puts back into it after it ended,
//! with no hold (ADR 0049, amendment of 2026-12-22, "a copy belongs to one
//! incarnation of its source"), on real nodes: `actor restore` counts in
//! what the host says of the source, the target keeps its copy, and the
//! calls `repair` advises serve the range again.
use super::restore::{
    actor_restore_outcome, actor_restore_stage_at, actor_restore_stage_of, actor_restore_submit_of,
};
use super::shard_target::{eventually, get, http, operator, shard_node_held};
use super::*;

const KEYS: u32 = 60;

async fn write_all(client: &reqwest::Client, addr: SocketAddr, value: &str) {
    for i in 0..KEYS {
        let path = format!("/kv/r{i}");
        let put = reqwest::Method::PUT;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let r = http(client, addr, "app/writer", put.clone(), &path, value).await;
            if r.0 == 200 {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline, "{path}: {r:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}
async fn read_all(client: &reqwest::Client, addr: SocketAddr, value: &str) {
    for i in 0..KEYS {
        eventually(client, addr, "app/reader", &format!("/kv/r{i}"), value).await;
    }
}
/// The operator's call, until the shards are taken over from a killed node.
async fn asked(client: &reqwest::Client, addr: SocketAddr, call: &str) -> (u16, String) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(40);
    loop {
        let r = operator(client, addr, call).await;
        let waiting = r.0 >= 500 || r.1.contains("silent") || r.1.contains("no-");
        if !waiting || tokio::time::Instant::now() >= deadline {
            return r;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_shards_put_back_into_an_ended_split_are_served_again_by_the_calls_advised() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("wasmkeep_server=warn,wasmkeep_runtime=warn")
        .with_test_writer()
        .try_init();
    let guest = guests::build_guest("../wasmkeep-sdk/tests/shard-guest", "shard_guest");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(35))
        .build()
        .unwrap();
    let mut a = shard_node_held("a", store.clone(), guest.clone(), None).await;
    assert_eq!(operator(&client, a.addr, "/admin/setup").await.0, 200);
    write_all(&client, a.addr, "first").await;

    // The split stops with one page of the range at its target.
    let cut = "/matrix/prepare/0/P3/release";
    let r = get(&client, a.addr, "driver/control", cut).await;
    assert_eq!(r, (200, "a".into()));
    let split = {
        let (client, addr) = (client.clone(), a.addr);
        let call = "/admin/split?lo=0&at=9223372036854775808";
        tokio::spawn(async move { operator(&client, addr, call).await })
    };
    let mark = "users.0 P3 a";
    eventually(&client, a.addr, "driver/observer", "/matrix/seen", mark).await;
    let mut stages = Vec::new();
    for name in ["users.0", "users.1"] {
        stages.push((name, actor_restore_stage_of(&store, "kv", name).await));
    }
    // It goes on and ends, and the map's clients write.
    let release = http(
        &client,
        a.addr,
        "driver/observer",
        reqwest::Method::POST,
        "/matrix/released",
        mark,
    );
    assert_eq!(release.await.0, 200);
    assert!(matches!(split.await.unwrap().0, 200 | 503));
    eventually(&client, a.addr, "driver/control", "/matrix/map", "2 true").await;
    write_all(&client, a.addr, "second").await;

    // Both put back into the split, by a real `actor restore`, no hold.
    for (i, (name, stage)) in stages.iter().enumerate() {
        let id = format!("{:016x}", i + 1);
        let key = actor_restore_submit_of(&store, "kv", name, &id, stage).await;
        actor_restore_outcome(&store, &key, "done").await;
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(40);
    let check = loop {
        let r = asked(&client, a.addr, "/admin/check?highest=1").await;
        // The source heard of the kept copy, and gave its change up.
        if r.1.contains("keeps its copy of change") && r.1.contains("orphan 1") {
            break r;
        }
        assert!(tokio::time::Instant::now() < deadline, "{r:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(check.0, 409, "{check:?}");
    assert!(check.1.contains("WASMKEEP_SHARD_HOLD=users"), "{check:?}");

    // Held: neither copy is complete, and the repair says what to call.
    a.kill();
    let mut b = shard_node_held("b", store.clone(), guest.clone(), Some("users")).await;
    let repair = asked(&client, b.addr, "/admin/repair?highest=1").await;
    assert_eq!(repair.0, 409, "{repair:?}");
    assert!(repair.1.contains("none 8000000000000000-max"), "{repair:?}");
    let half = 1u64 << 63;
    let reopen = format!("Admin::clear_aside(1, 0, {half}, AsideHow::Reopen)");
    assert!(repair.1.contains(&reopen), "{}", repair.1);
    let clear = |shard: u64, how: &str| {
        format!("/admin/clear-aside?highest=1&shard={shard}&lo={half}&how={how}")
    };
    // Not the target's copy while the source's is there, nor any drop.
    for (shard, how) in [(1, "reopen"), (0, "drop"), (1, "drop")] {
        let r = asked(&client, b.addr, &clear(shard, how)).await;
        assert_eq!(r.0, 409, "{shard} {how}: {r:?}");
    }
    // One step at a time: the next is named once this one is done.
    let r = asked(&client, b.addr, &clear(0, "reopen")).await;
    assert_eq!(r.0, 200, "{r:?}");
    let check = asked(&client, b.addr, "/admin/check?highest=1").await;
    for call in [
        format!("Admin::clear_aside(1, 1, {half}, AsideHow::Drop"),
        "Admin::repair(1)".to_owned(),
    ] {
        assert!(check.1.contains(&call), "{call}: {}", check.1);
    }
    let r = asked(&client, b.addr, &clear(1, "drop")).await;
    assert_eq!(r.0, 200, "{r:?}");
    let repair = asked(&client, b.addr, "/admin/repair?highest=1").await;
    assert_eq!(repair.0, 200, "{repair:?}");
    assert!(repair.1.contains("lift the hold, then run check again"));

    // The hold lifted: every key is served again, at its shard's restore
    // point, and takes a write that outlasts a node.
    b.kill();
    let mut c = shard_node_held("c", store.clone(), guest.clone(), None).await;
    let check = asked(&client, c.addr, "/admin/check?highest=1").await;
    assert_eq!(check.0, 200, "{check:?}");
    read_all(&client, c.addr, "first").await;
    write_all(&client, c.addr, "third").await;
    c.kill();
    let d = shard_node_held("d", store, guest, None).await;
    read_all(&client, d.addr, "third").await;
}

/// The source alone put back to before its seal, by a real `actor restore`
/// with no hold, while its target serves the range it opened (#919): it
/// gives way by itself, its rows are kept and named, and the map serves
/// what the target has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_put_back_beside_its_open_target_gives_way() {
    use wasmkeep_server::history::Point;
    let _ = tracing_subscriber::fmt()
        .with_env_filter("wasmkeep_server=warn,wasmkeep_runtime=warn")
        .with_test_writer()
        .try_init();
    let guest = guests::build_guest("../wasmkeep-sdk/tests/shard-guest", "shard_guest");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(35))
        .build()
        .unwrap();
    let a = shard_node_held("a", store.clone(), guest, None).await;
    assert_eq!(operator(&client, a.addr, "/admin/setup").await.0, 200);
    write_all(&client, a.addr, "first").await;

    // The split stops once the target has opened the range.
    let cut = "/matrix/prepare/0/P7/release";
    let r = get(&client, a.addr, "driver/control", cut).await;
    assert_eq!(r, (200, "a".into()));
    let split = {
        let (client, addr) = (client.clone(), a.addr);
        let call = "/admin/split?lo=0&at=9223372036854775808";
        tokio::spawn(async move { operator(&client, addr, call).await })
    };
    let mark = "users.0 P7 a";
    eventually(&client, a.addr, "driver/observer", "/matrix/seen", mark).await;

    // The latest point of the source's history at which it was copying.
    let mut point = Point::Head;
    let stage = loop {
        let (txid, bytes, request, mut db) =
            actor_restore_stage_at(&store, "kv", "users.0", point).await;
        let rows = db
            .query("SELECT step FROM wasmkeep_shard_change WHERE id = 1", &[])
            .unwrap();
        if format!("{rows:?}").contains("copying") {
            break (bytes, request);
        }
        point = Point::Txid(txid - 1);
    };
    let id = format!("{:016x}", 7);
    let key = actor_restore_submit_of(&store, "kv", "users.0", &id, &stage).await;
    let release = http(
        &client,
        a.addr,
        "driver/observer",
        reqwest::Method::POST,
        "/matrix/released",
        mark,
    );
    assert_eq!(release.await.0, 200);
    actor_restore_outcome(&store, &key, "done").await;
    let _ = split.await.unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(40);
    let check = loop {
        let r = asked(&client, a.addr, "/admin/check?highest=1").await;
        if r.0 == 200 && r.1.contains("aside 0 8000000000000000-max") {
            break r;
        }
        assert!(tokio::time::Instant::now() < deadline, "{r:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert!(check.1.contains("-> kv/users.0 keeps "), "{check:?}");
    assert!(check.1.contains("which it does not serve"), "{check:?}");
    read_all(&client, a.addr, "first").await;
    write_all(&client, a.addr, "second").await;
    read_all(&client, a.addr, "second").await;
}
