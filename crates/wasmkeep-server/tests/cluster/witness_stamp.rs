//! Two premises of the decision "which history is this actor's" (the ADR proposed
//! beside ADR 0067), on real nodes. Nothing of the decision is built: these pin what
//! the released server does, which the decision relies on.
//!
//! 1. When a hold stamps a head in its record, every write that an earlier hold
//!    acknowledged as durable is on the chain to that head: in the bucket, or brought
//!    there from a witness's tail first. So what the stamp leaves out (objects of holds
//!    below it that are not on that chain) holds no acknowledged write. For a `batched`
//!    class and a `peer-held` one; a strict one acknowledges nothing else.
//! 2. A history that is a first snapshot and nothing else holds no row of the guest. An
//!    event that made no durable write is answered while its segment is on its way, in
//!    a strict class as in a `batched` one, so such a history exists after an answer;
//!    but the first snapshot was taken before any guest code ran. (The premise as first
//!    written, "no answer before the first segment is up", does not hold: the first
//!    form of the strict test here failed on it.)
//!
//! A child of the takeover tests, whose rig it uses. The `peer-held` one runs in the
//! copy of the suite over TLS only, as they do.

use super::*;

use wasmkeep_cluster::recorded_head::Position;
use wasmkeep_cluster::replication::{EMPTY, Listing, SegmentId};

/// The history objects of x in the bucket, as the planner names them.
async fn history(store: &Arc<dyn ObjectStore>) -> Vec<String> {
    let keys = bucket_keys(store).await;
    let of_x = keys.iter().filter(|k| k.contains("t/x/"));
    of_x.filter_map(|k| {
        let at = k.rfind("/wal/").or_else(|| k.rfind("/snapshot/"))?;
        Some(k[at + 1..].to_owned())
    })
    .collect()
}

/// Once x's record carries a head stamped by a hold above `after`: the stamp, the head,
/// and the history objects of holds below the stamp that are not on the chain to it.
async fn stamped_above(store: &Arc<dyn ObjectStore>, after: u64) -> (u64, SegmentId, Vec<String>) {
    let started = std::time::Instant::now();
    let (stamp, head) = loop {
        let recorded = record(store).await.and_then(|r| r.recorded);
        if let Some(r) = recorded.as_ref().filter(|r| r.set_at > after)
            && let Position::Known {
                generation, txid, ..
            } = r.head
        {
            break (r.set_at, SegmentId { generation, txid });
        }
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "no stamp above {after}: {recorded:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let keys = history(store).await;
    let listing = Listing::from_keys(keys.iter().map(String::as_str));
    let mut chain = Vec::new();
    let mut at = head;
    while at != EMPTY {
        chain.push(at);
        match listing.segments.iter().find(|s| s.id == at) {
            Some(segment) => at = segment.parent(),
            None => break,
        }
    }
    assert!(
        listing.snapshots.iter().any(|s| chain.contains(s)),
        "the chain to {head:?} has no snapshot: {keys:?}"
    );
    let ids = listing.segments.iter().map(|s| s.id);
    let off: Vec<String> = ids
        .chain(listing.snapshots.iter().copied())
        .filter(|id| id.generation < stamp && !chain.contains(id))
        .map(|id| format!("{}:{}", id.generation, id.txid))
        .collect();
    (stamp, head, off)
}

/// Whoever but `a` serves x: its name and its answer to a read of `path`.
async fn taken_from_a(t: &Trio, path: &str) -> (String, Reply) {
    let started = std::time::Instant::now();
    loop {
        let r = poll_get(t.node("b").addr, path).await;
        if let Some(node) = r.node.clone().filter(|n| r.status == 200 && n != "a") {
            return (node, r);
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "nobody took x: {} {}",
            r.status,
            r.body
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Premise 1, `peer-held`: writes that only the witness had are in the bucket, on the
/// chain to the head that the taker's release stamps; and the third hold serves them.
#[tokio::test(flavor = "multi_thread")]
async fn what_a_witness_alone_held_is_on_the_chain_of_the_next_stamp() {
    if !over_tls() {
        return;
    }
    let mut t = trio().await;
    let (witness, other) = owned_by_a(&t).await;
    backlog_on_a(&t, 4).await;
    let held_by_a = record(&t.shared).await.unwrap().generation;
    t.kill("a");
    let r = served_by(&t, other, Duration::from_secs(15)).await;
    assert_eq!(r.body.trim(), "4", "every acknowledged write survived");
    // The taker hands x over in order: its release stamps what it verified.
    let third = t.node(witness).addr;
    let i = t.index(other);
    stop_listening(t.nodes.remove(i)).await;
    let (stamp, head, off) = stamped_above(&t.shared, held_by_a).await;
    assert!(
        off.is_empty(),
        "below the stamp {stamp} and off {head:?}: {off:?}"
    );
    let r = send_reachable(third, "GET", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "4"), "{}", r.body);
}

/// Premise 1, `batched`: a durable write, and the plain writes before it, are on the
/// chain to the head that the next hold's release stamps. A plain write whose upload
/// was held when the node was lost was never acknowledged as durable; it is not there.
#[tokio::test(flavor = "multi_thread")]
async fn an_acknowledged_batched_write_is_on_the_chain_of_the_next_stamp() {
    let batched: &dyn Fn(&mut ActorConfig) = &|c| {
        c.peer_held.remove("t");
        c.batched.insert("t".into());
    };
    let mut t = trio_on(Arc::new(InMemory::new()), None, None, batched).await;
    let a = t.node("a").addr;
    let plain = "/actor/t/x/plain";
    for n in ["1", "2", "3"] {
        let r = send_reachable(a, "POST", plain, "").await;
        assert_eq!(
            (r.status, r.body.trim(), r.node.as_deref()),
            (200, n, Some("a")),
            "{}",
            r.body
        );
    }
    let r = send(a, "POST", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    let held_by_a = record(&t.shared).await.unwrap().generation;
    t.flaky[0].hold_wal_puts.send_replace(true);
    let r = send(a, "POST", plain, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "4"), "{}", r.body);
    t.kill("a");

    let (taker, r) = taken_from_a(&t, PATH).await;
    assert_eq!(r.body.trim(), "1", "the durable write survived");
    let addr = t.node(&taker).addr;
    let r = send(addr, "GET", plain, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "3"), "{}", r.body);
    let third = t.node(if taker == "b" { "c" } else { "b" }).addr;
    let i = t.index(&taker);
    stop_listening(t.nodes.remove(i)).await;
    let (stamp, head, off) = stamped_above(&t.shared, held_by_a).await;
    assert!(
        off.is_empty(),
        "below the stamp {stamp} and off {head:?}: {off:?}"
    );
    let r = send_reachable(third, "GET", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
    let r = send(third, "GET", plain, "").await;
    assert_eq!((r.status, r.body.trim()), (200, "3"), "{}", r.body);
}

/// Premise 2, a strict class. An event that made no durable write is answered while
/// its segment is on its way, the first event too: the bucket then holds a first
/// snapshot and nothing else. That snapshot was taken before any guest code ran: it
/// holds no row, and the next owner starts the actor anew from it.
#[tokio::test(flavor = "multi_thread")]
async fn a_strict_first_snapshot_alone_holds_no_row() {
    let p = pair(Duration::from_secs(30), Duration::from_secs(30)).await;
    let store: Arc<dyn ObjectStore> = p.flaky.clone();
    p.flaky.hold_wal_puts.send_replace(true);
    let plain = "/actor/t/x/plain";
    let r = send_reachable(p.a.addr, "POST", plain, "").await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "1", Some("a")),
        "{}",
        r.body
    );
    eventually("the first event's segment is on its way", async || {
        p.flaky.held_wal_puts.load(Ordering::SeqCst) > 0
    })
    .await;
    let keys = history(&store).await;
    assert!(
        keys.len() == 1 && keys[0].starts_with("snapshot/"),
        "a first snapshot and nothing else: {keys:?}"
    );
    p.flaky.down.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    let mut r = poll_get(p.b.addr, plain).await;
    while r.node.as_deref() != Some("b") && started.elapsed() < Duration::from_secs(20) {
        tokio::time::sleep(Duration::from_millis(100)).await;
        r = poll_get(p.b.addr, plain).await;
    }
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "0", Some("b")),
        "the snapshot held a row: {}",
        r.body
    );
}

/// Premise 2, a `batched` class, which answers before its upload: the first snapshot
/// that its first answer leaves alone in the bucket holds no row. The next owner starts
/// the actor anew from it.
#[tokio::test(flavor = "multi_thread")]
async fn a_batched_first_snapshot_alone_holds_no_row() {
    let batched: &dyn Fn(&mut ActorConfig) = &|c| {
        c.peer_held.remove("t");
        c.batched.insert("t".into());
    };
    let t = trio_on(Arc::new(InMemory::new()), None, None, batched).await;
    t.flaky[0].hold_wal_puts.send_replace(true);
    let plain = "/actor/t/x/plain";
    let r = send_reachable(t.node("a").addr, "POST", plain, "").await;
    assert_eq!(
        (r.status, r.body.trim(), r.node.as_deref()),
        (200, "1", Some("a")),
        "{}",
        r.body
    );
    let keys = history(&t.shared).await;
    assert!(
        keys.len() == 1 && keys[0].starts_with("snapshot/"),
        "a first snapshot and nothing else: {keys:?}"
    );
    t.kill("a");
    let (_, r) = taken_from_a(&t, plain).await;
    assert_eq!(r.body.trim(), "0", "the snapshot held a row");
}
