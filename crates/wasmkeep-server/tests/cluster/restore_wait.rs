//! A restored actor runs once nothing sent in its past can still start
//! (ADR 0058, section 1.2): the wait, wherever the actor is loaded next, and
//! the calls that a node no longer starts. And what the host tells an actor
//! of itself in each kind of event (section 1.1).

use super::*;
use futures_util::SinkExt as _;
use object_store::ObjectStoreExt as _;
use object_store::path::Path as Key;
use wasmkeep_cluster::restore_wait::{KEY, over, waiting};

use super::incarnations::{
    Stage, Store, count, edited, incarnation, node_as, node_t, replace_history, restore,
    restored_by_0_17, scope,
};
use super::restore::{
    actor_restore_meta, actor_restore_outcome, actor_restore_stage, actor_restore_submit,
};

/// Long enough to see an event refused in it, on a loaded machine too.
const WAIT: Duration = Duration::from_secs(3);

/// A node on which a restored actor waits [`WAIT`].
async fn waits(id: &str, data: &Path, store: &Store) -> Node {
    waits_with(id, data, store, |_| {}).await
}

async fn waits_with(
    id: &str,
    data: &Path,
    store: &Store,
    adjust: impl FnOnce(&mut ActorConfig),
) -> Node {
    node_as(id, data, store, test_actor_wasm(), |config| {
        config.cluster.as_mut().unwrap().restore_wait = Some(WAIT);
        adjust(config);
    })
    .await
}

const ASK: &str = "/actor/t/x/env?name=WASMKEEP_HOST_INCARNATION";

/// Asks `t/x` who it is until it answers: the answer, and when. Every
/// answer before it must be a refusal; the actor's own word is never `old`.
async fn first_answer(addr: SocketAddr, old: &str) -> (String, std::time::Instant) {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let r = poll_get(addr, ASK).await;
        let at = std::time::Instant::now();
        if r.status == 200 {
            let own = r.body.trim().strip_suffix(" wasi=unset").unwrap();
            assert_ne!(own, old, "it ran under the name of its past");
            return (own.to_owned(), at);
        }
        assert!(matches!(r.status, 0 | 503), "{} {}", r.status, r.body);
        assert!(at < deadline, "never answered: {}", r.body);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Whether `r` is the refusal of an actor that waits.
fn is_waiting(r: &Reply) -> bool {
    r.status == 503 && r.body.starts_with("actor restored;")
}

/// The first refusal of an actor that waits. Just after a restore the node
/// can still be ending its hold: another 503 for a moment, and never a 200.
async fn refused(addr: SocketAddr, path: &str) -> Reply {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let r = send(addr, "GET", path, "").await;
        if is_waiting(&r) {
            return r;
        }
        assert_eq!(r.status, 503, "it ran: {}", r.body);
        assert!(std::time::Instant::now() < deadline, "{}", r.body);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Requests, calls and sockets get 503 with when to come back, an alarm
/// waits, and then all of them run, under the new name.
#[tokio::test(flavor = "multi_thread")]
async fn a_restored_actor_answers_nothing_until_its_wait_is_over() {
    let store: Store = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = waits("a", dirs.0.path(), &store).await;
    let b = waits("b", dirs.1.path(), &store).await;
    settle().await;
    super::deletes::write(a.addr, "x", 1).await;
    super::deletes::write(a.addr, "near", 1).await;
    super::deletes::write(b.addr, "far", 1).await;
    let old = incarnation(a.addr, "x").await;
    // An alarm that comes due during the wait.
    let r = send(a.addr, "POST", "/actor/t/x/alarm?in=1500", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    write(a.addr).await;
    let stage = actor_restore_stage(&store, "x").await;
    let r = send(a.addr, "GET", "/actor/t/x/fired", "").await;
    assert_eq!(r.body.trim(), "0", "too slow: the alarm fired before");
    let asked = std::time::Instant::now();
    restore(&store, "x", 1, &stage).await;

    let r = refused(a.addr, "/actor/t/x/durable").await;
    let secs: u64 = r.retry_after.clone().unwrap().parse().unwrap();
    assert!((1..=WAIT.as_secs()).contains(&secs), "{secs}");
    // Relayed: the same, and nothing of the nodes' own marks.
    let r = refused(b.addr, "/actor/t/x/durable").await;
    assert!(r.retry_after.is_some());
    assert!(!r.head.contains("x-wasmkeep-actor-busy"), "{}", r.head);
    // Calls, from here and from another node.
    for (addr, from) in [(a.addr, "near"), (b.addr, "far")] {
        let path = format!("/actor/t/{from}/call?to=t/x&path=%2Fdurable");
        let r = send_reachable(addr, "POST", &path, "").await;
        let refused = r.body.trim().starts_with("503:actor restored;");
        assert!(refused, "{from}: {}", r.body);
    }
    // A socket, before its 101.
    assert_eq!(upgrade_status(a.addr, "/actor/t/x/ws").await, 503);
    let (_, page) = metrics_page(&a).await;
    let value = |name: &str| {
        let line = page.lines().find(|l| l.starts_with(name));
        line.unwrap_or_else(|| panic!("no {name}"))
            .rsplit(' ')
            .next()
            .unwrap()
            .parse::<u64>()
            .unwrap()
    };
    assert_eq!(value("wasmkeep_restored_actors_waiting "), 1);
    assert!(value("wasmkeep_admission_unavailable_total{cause=\"restored\"}") >= 4);
    assert!(asked.elapsed() < WAIT, "too slow to see it wait");

    let (own, at) = first_answer(a.addr, &old).await;
    assert!(at.duration_since(asked) >= WAIT);
    assert_eq!(own, format!("{}.1", scope(&old)));
    eventually("the alarm", async || {
        let r = send(a.addr, "GET", "/actor/t/x/fired", "").await;
        r.body.trim() == "1"
    })
    .await;
    // Once: not on its way back into the queue.
    let r = send(a.addr, "GET", "/actor/t/x/attempts", "").await;
    assert_eq!(r.body.trim(), "1");
    assert_eq!(upgrade_status(a.addr, "/actor/t/x/ws").await, 101);
    // The next holder waits for nothing.
    write(a.addr).await;
    drop(a);
    let c = tempfile::tempdir().unwrap();
    let c = waits("c", c.path(), &store).await;
    eventually("c serves x", async || {
        let r = send(c.addr, "GET", ASK, "").await;
        assert!(!is_waiting(&r), "waited again");
        r.status == 200
    })
    .await;
}

/// A durable write of `t/x`: all before it is in the bucket too.
async fn write(addr: SocketAddr) {
    let r = send_runnable(addr, "POST", "/actor/t/x/durable", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
}

async fn metrics_page(node: &Node) -> (u16, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(wasmkeep_server::serve_metrics(
        listener,
        Some(node.service.clone()),
        std::future::pending(),
    ));
    get_raw(addr, "/metrics").await
}

/// An actor nobody asks for while it waits answers its first request at
/// once: the node that restored it ends the wait by itself.
#[tokio::test(flavor = "multi_thread")]
async fn the_wait_ends_without_a_request() {
    let store: Store = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = waits("a", dirs.0.path(), &store).await;
    write(a.addr).await;
    let stage = actor_restore_stage(&store, "x").await;
    restore(&store, "x", 1, &stage).await;
    let restored = actor_restore_meta(&store, "x", "operator_restore").await;
    let restored = restored.unwrap();
    assert_eq!(
        actor_restore_meta(&store, "x", KEY).await,
        Some(waiting(&restored))
    );
    eventually("the mark says it is over", async || {
        actor_restore_meta(&store, "x", KEY).await == Some(over(&restored))
    })
    .await;
    stop_listening(a).await;
    let b = waits("b", dirs.1.path(), &store).await;
    let r = send_runnable(b.addr, "GET", ASK, "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(count(r.body.split(' ').next().unwrap()), 1);
}

/// The first event after the wait keeps that it is over with its own writes,
/// whether or not the node's job for it ran: here the wait is nothing, and
/// no job is left.
#[tokio::test(flavor = "multi_thread")]
async fn the_first_event_after_the_wait_says_that_it_is_over() {
    let store: Store = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = node_t("a", dir.path(), &store).await;
    write(a.addr).await;
    let stage = actor_restore_stage(&store, "x").await;
    restore(&store, "x", 1, &stage).await;
    write(a.addr).await;
    let restored = actor_restore_meta(&store, "x", "operator_restore").await;
    assert_eq!(
        actor_restore_meta(&store, "x", KEY).await,
        Some(over(&restored.unwrap()))
    );
}

/// A wait outlives the actor's stay in memory: asked for less often than it
/// hibernates, it still answers once the wait is over.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_that_hibernates_while_it_waits_does_not_begin_again() {
    let store: Store = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = waits_with("a", dir.path(), &store, |config| {
        config.mailbox.idle_timeout = Duration::from_millis(100);
    })
    .await;
    write(a.addr).await;
    let old = incarnation(a.addr, "x").await;
    let stage = actor_restore_stage(&store, "x").await;
    restore(&store, "x", 1, &stage).await;
    let done = std::time::Instant::now();
    let mut refused = 0;
    let own = loop {
        let r = send(a.addr, "GET", ASK, "").await;
        if r.status == 200 {
            break r.body;
        }
        refused += 1;
        assert!(done.elapsed() < WAIT * 2, "began again");
        tokio::time::sleep(Duration::from_millis(700)).await;
    };
    assert!(refused >= 2, "{refused}");
    assert!(own.starts_with(&format!("{}.1 ", scope(&old))), "{own}");
}

/// A node lost right after the reset, before it could say so, and one lost
/// in the middle of the wait: the next waits from when it loaded the actor,
/// which never runs under its past's name.
#[tokio::test(flavor = "multi_thread")]
async fn the_next_holder_waits_from_the_start() {
    for before_the_outcome in [true, false] {
        let store: Store = Arc::new(InMemory::new());
        let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
        let seen: Store = flaky.clone();
        let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let a = waits("a", dirs.0.path(), &seen).await;
        write(a.addr).await;
        let old = incarnation(a.addr, "x").await;
        let stage = actor_restore_stage(&store, "x").await;
        let id = "00000000000000cc";
        if before_the_outcome {
            let root = StateRoot::new("", "default", "default");
            let key = wasmkeep_cluster::control::checked_restore_key(&root, "t", "x", id);
            *flaky.fail_puts_of.lock().unwrap() = Some(key.unwrap() + ".done");
        }
        let key = actor_restore_submit(&store, "x", id, &stage).await;
        eventually("the reset", async || {
            let mark = actor_restore_meta(&store, "x", KEY).await;
            mark.is_some_and(|m| m.starts_with("wait "))
        })
        .await;
        if !before_the_outcome {
            actor_restore_outcome(&store, &key, "done").await;
            tokio::time::sleep(WAIT / 2).await;
        }
        drop(a);
        let b = waits("b", dirs.1.path(), &store).await;
        let started = std::time::Instant::now();
        let (own, at) = first_answer(b.addr, &old).await;
        assert!(
            at.duration_since(started) >= WAIT,
            "before the outcome {before_the_outcome}: {:?}",
            at.duration_since(started)
        );
        assert_eq!(own, format!("{}.1", scope(&old)));
    }
}

/// Moved to another node and back while it waits. The first node counts from
/// when it restored the actor, the time it did not hold it included: what
/// must pass is time since the restore, and no node ran the actor meanwhile.
/// Restored again, the actor waits again.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_that_comes_back_waits_since_the_restore_and_anew_after_another() {
    let store: Store = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let long = |config: &mut ActorConfig| {
        config.cluster.as_mut().unwrap().restore_wait = Some(WAIT * 2);
    };
    let a = waits_with("a", dirs.0.path(), &store, long).await;
    let b = waits_with("b", dirs.1.path(), &store, long).await;
    settle().await;
    write(a.addr).await;
    let old = incarnation(a.addr, "x").await;
    let stage = actor_restore_stage(&store, "x").await;
    let asked = std::time::Instant::now();
    restore(&store, "x", 1, &stage).await;
    let restored = std::time::Instant::now();
    refused(a.addr, ASK).await;
    for (to, node) in [("b", &b), ("a", &a)] {
        request_move(&store, "x", to).await;
        eventually("moved", async || {
            holder(&store, "t", "x").await.as_deref() == Some(to)
        })
        .await;
        // It waits there too, whoever is asked.
        eventually("refused there", async || {
            is_waiting(&send(node.addr, "GET", ASK, "").await)
        })
        .await;
        if to == "b" {
            tokio::time::sleep(WAIT / 2).await;
        }
    }
    let returned = std::time::Instant::now();
    assert!(restored.elapsed() < WAIT * 2, "too slow to see it move");
    let (own, at) = first_answer(a.addr, &old).await;
    assert_eq!(own, format!("{}.1", scope(&old)));
    assert!(at.duration_since(asked) >= WAIT * 2);
    // Not from its return.
    let after = at.duration_since(returned);
    assert!(after < WAIT * 2 - WAIT / 4, "began again: {after:?}");

    write(a.addr).await;
    let asked = std::time::Instant::now();
    restore(&store, "x", 2, &stage).await;
    let (again, at) = first_answer(a.addr, &own).await;
    assert_eq!(again, format!("{}.2", scope(&old)));
    assert!(
        at.duration_since(asked) >= WAIT * 2,
        "waited for the first only"
    );
}

/// A restore whose reset never landed leaves the actor as it was: it waits
/// for nothing, under the same name.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_restore_changes_nothing() {
    let store: Store = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let seen: Store = flaky.clone();
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = waits("a", dirs.0.path(), &seen).await;
    write(a.addr).await;
    let old = incarnation(a.addr, "x").await;
    let stage = actor_restore_stage(&store, "x").await;
    flaky.fail_wal.store(1_000, Ordering::SeqCst);
    let key = actor_restore_submit(&store, "x", "00000000000000cc", &stage).await;
    eventually("the reset sent", async || {
        flaky.fail_wal.load(Ordering::SeqCst) < 1_000
    })
    .await;
    drop(a);
    store.delete(&Key::from(key)).await.unwrap();
    announce_intent(&store).await;
    let b = waits("b", dirs.1.path(), &store).await;
    eventually("b serves x", async || {
        let r = send(b.addr, "GET", ASK, "").await;
        assert!(!is_waiting(&r), "it waits");
        r.status == 200
    })
    .await;
    assert_eq!(incarnation(b.addr, "x").await, old);
}

/// What an `actor restore` to `stage` by a node of 0.18 leaves: counted, and
/// no mark of its own.
fn restored_by_0_18(stage: &Stage) -> Stage {
    edited("x", stage, |db| {
        let marker = format!("{} 00000000000000e8", now_ms());
        db.set_meta("operator_restore", &marker).unwrap();
        db.set_meta("restore_counted", &marker).unwrap();
        db.set_meta("restores", "1").unwrap();
        db.set_meta("replaced", &format!("restore 9 {marker}"))
            .unwrap();
    })
}

/// A restore that an older node carried out left no mark. One of 0.17 is
/// known by its missing count: the actor waits, and begins another life at
/// `.1`. One of 0.18 is counted, and reads as any restore that is over.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_by_an_older_node_is_waited_for() {
    let store: Store = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = waits("a", dir.path(), &store).await;
    write(a.addr).await;
    let old = incarnation(a.addr, "x").await;
    let stage = actor_restore_stage(&store, "x").await;
    stop_listening(a).await;
    // The staged snapshot can hold the mark of a restore before it.
    let stale = edited("x", &stage, |db| {
        db.set_meta(KEY, &over("900 00000000000000e0")).unwrap();
    });
    let marker = format!("{} 00000000000000e7", now_ms());
    for (i, (left, waited)) in [
        (restored_by_0_17("x", &stale, &marker), true),
        (restored_by_0_18(&stale), false),
    ]
    .into_iter()
    .enumerate()
    {
        replace_history(&store, "x", &left).await;
        let dir = tempfile::tempdir().unwrap();
        let b = waits(&format!("b{i}"), dir.path(), &store).await;
        let started = std::time::Instant::now();
        let (own, at) = first_answer(b.addr, &old).await;
        assert_eq!(at.duration_since(started) >= WAIT, waited, "{i}");
        assert_eq!(count(&own), 1, "{i}");
        assert_eq!(scope(&own) == scope(&old), i > 0, "{i}");
        stop_listening(b).await;
    }
}

/// An actor deleted while it waits: the next life of the address is another
/// actor, which has no past.
#[tokio::test(flavor = "multi_thread")]
async fn an_actor_deleted_while_it_waits_begins_at_once() {
    let store: Store = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let long = |config: &mut ActorConfig| {
        config.cluster.as_mut().unwrap().restore_wait = Some(Duration::from_secs(60));
    };
    let a = waits_with("a", dirs.0.path(), &store, long).await;
    write(a.addr).await;
    let old = incarnation(a.addr, "x").await;
    let stage = actor_restore_stage(&store, "x").await;
    restore(&store, "x", 1, &stage).await;
    refused(a.addr, ASK).await;
    request_delete_of(&store, "t", "x").await;
    eventually("the delete", async || {
        let replaced = actor_restore_meta(&store, "x", "replaced").await;
        replaced.is_some_and(|r| r.starts_with("delete "))
    })
    .await;
    let (own, _) = first_answer(a.addr, &old).await;
    assert_ne!(scope(&own), scope(&old));
    assert_eq!(count(&own), 0);
    // Nor is it counted as one that waits.
    let (_, page) = metrics_page(&a).await;
    let none = "wasmkeep_restored_actors_waiting 0";
    assert!(page.lines().any(|l| l == none), "{page}");
    // The delete carried the restore's marker over: the next node to load the
    // new life does not take it for one to wait for either.
    write(a.addr).await;
    stop_listening(a).await;
    let b = waits_with("b", dirs.1.path(), &store, long).await;
    let r = send_runnable(b.addr, "GET", ASK, "").await;
    assert_eq!(r.body.trim(), format!("{own} wasi=unset"));
}

/// Deleted while it waits by another node than the first that had it wait:
/// once that node has the actor back, a new life, it remembers no wait of it,
/// and the new life waits for nothing. Whether the new life begins on the
/// other node, here while the other still runs, or here once it stopped.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_forgets_the_wait_of_an_actor_deleted_elsewhere() {
    for begun in ["on b", "on a", "on a, b stopped"] {
        let store: Store = Arc::new(InMemory::new());
        let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        // The node that is asked takes an actor nobody has: with placement, it
        // may have the other one take it.
        let long = |config: &mut ActorConfig| {
            let cluster = config.cluster.as_mut().unwrap();
            cluster.restore_wait = Some(Duration::from_secs(60));
            cluster.placement = false;
        };
        let a = waits_with("a", dirs.0.path(), &store, long).await;
        let b = waits_with("b", dirs.1.path(), &store, long).await;
        settle().await;
        write(a.addr).await;
        let old = incarnation(a.addr, "x").await;
        let stage = actor_restore_stage(&store, "x").await;
        restore(&store, "x", 1, &stage).await;
        refused(a.addr, ASK).await;
        request_move(&store, "x", "b").await;
        eventually("moved", async || {
            holder(&store, "t", "x").await.as_deref() == Some("b")
        })
        .await;
        refused(b.addr, ASK).await;
        request_delete_of(&store, "t", "x").await;
        eventually("the delete", async || {
            let replaced = actor_restore_meta(&store, "x", "replaced").await;
            replaced.is_some_and(|r| r.starts_with("delete "))
        })
        .await;
        // Nobody's, and for a while: a remembers for a second that b had it,
        // and would ask b.
        let mut since = std::time::Instant::now();
        eventually("nobody has it", async || {
            if holder(&store, "t", "x").await.is_some() {
                since = std::time::Instant::now();
            }
            since.elapsed() > Duration::from_millis(1500)
        })
        .await;
        if begun == "on b" {
            first_answer(b.addr, &old).await;
            write(b.addr).await;
            assert_eq!(holder(&store, "t", "x").await.as_deref(), Some("b"));
        }
        assert_eq!(b.service.gauges().restored_waiting, 0, "{begun}");
        // It read the delete's request too, and found it ended without taking
        // the actor.
        assert_eq!(a.service.gauges().restored_waiting, 1, "not a's to know");
        let b = if begun == "on a" {
            Some(b)
        } else {
            stop_listening(b).await;
            None
        };
        // Within 20 s, of a wait of 60.
        let (new, _) = first_answer(a.addr, &old).await;
        assert_eq!(holder(&store, "t", "x").await.as_deref(), Some("a"));
        assert_ne!(scope(&new), scope(&old), "{begun}");
        assert_eq!(count(&new), 0, "{begun}");
        assert_eq!(a.service.gauges().restored_waiting, 0, "{begun}");
        drop(b);
    }
}

/// A node that forwards to an actor that waits was right about its owner. Its
/// 503 is an answer of the node that holds it: it keeps the owner's name
/// remembered as any answer does, and nothing is sent a second time, to that
/// node or by the record, be it a request without a body or a call.
#[tokio::test(flavor = "multi_thread")]
async fn the_refusal_of_an_actor_that_waits_is_its_owners_answer() {
    let store: Store = Arc::new(InMemory::new());
    let seen_by_b = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let long = |config: &mut ActorConfig| {
        config.cluster.as_mut().unwrap().restore_wait = Some(Duration::from_secs(60));
    };
    let a = waits_with("a", dirs.0.path(), &store, long).await;
    let b_store: Store = seen_by_b.clone();
    let b = waits_with("b", dirs.1.path(), &b_store, long).await;
    settle().await;
    write(a.addr).await;
    super::deletes::write(b.addr, "far", 1).await;
    let stage = actor_restore_stage(&store, "x").await;
    restore(&store, "x", 1, &stage).await;
    refused(a.addr, ASK).await;
    refused(b.addr, ASK).await;
    // Every refusal is counted once, where the actor is.
    let refusals = async || {
        let (_, page) = metrics_page(&a).await;
        let name = "wasmkeep_admission_unavailable_total{cause=\"restored\"} ";
        let line = page.lines().find_map(|l| l.strip_prefix(name));
        line.unwrap().parse::<u32>().unwrap()
    };
    let (before, reads) = (
        refusals().await,
        seen_by_b.lease_gets.load(Ordering::SeqCst),
    );
    let started = std::time::Instant::now();
    let mut sent = 0;
    // Three seconds: a name that is only read lasts one.
    while started.elapsed() < Duration::from_secs(3) {
        assert!(is_waiting(&send(b.addr, "GET", ASK, "").await));
        let call = "/actor/t/far/call?to=t/x&path=%2Fdurable";
        let r = send(b.addr, "POST", call, "").await;
        assert!(r.body.starts_with("503:actor restored;"), "{}", r.body);
        sent += 2;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let reads = seen_by_b.lease_gets.load(Ordering::SeqCst) - reads;
    assert!(reads <= 1, "{reads} record reads for {sent} refusals");
    assert_eq!(refusals().await - before, sent, "something was sent twice");
}

/// A batched class: what the first event after the wait keeps is in its
/// first segment, with no job of the node's to write it.
#[tokio::test(flavor = "multi_thread")]
async fn a_batched_class_uploads_that_the_wait_is_over_with_its_first_segment() {
    let store: Store = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = node_as("a", dir.path(), &store, test_actor_wasm(), |config| {
        config.batched.insert("t".into());
    })
    .await;
    write(a.addr).await;
    let stage = actor_restore_stage(&store, "x").await;
    restore(&store, "x", 1, &stage).await;
    let restored = actor_restore_meta(&store, "x", "operator_restore").await;
    let restored = restored.unwrap();
    assert_eq!(
        actor_restore_meta(&store, "x", KEY).await,
        Some(waiting(&restored))
    );
    let r = send_runnable(a.addr, "POST", "/actor/t/x/flush?n=1", "").await;
    assert!(r.body.starts_with("ok:"), "{} {}", r.status, r.body);
    // Flushed: in the bucket when the event answered.
    assert_eq!(
        actor_restore_meta(&store, "x", KEY).await,
        Some(over(&restored))
    );
}

/// The value in every kind of event, and that a new life has none before its
/// first `on-init` is recorded, nor the event that deleted itself.
#[tokio::test(flavor = "multi_thread")]
async fn every_kind_of_event_is_told_the_same() {
    let store: Store = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = node_t("a", dir.path(), &store).await;
    super::deletes::write(a.addr, "told", 1).await;
    super::deletes::write(a.addr, "echo", 1).await;
    let check = async |name: &str, init: &str| {
        let own = incarnation(a.addr, name).await;
        let url = format!("ws://{}/actor/t/{name}/ws", a.addr);
        let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
        ws.send("hello".into()).await.unwrap();
        ws.close(None).await.unwrap();
        let alarm = format!("/actor/t/{name}/alarm?in=1");
        assert_eq!(send(a.addr, "POST", &alarm, "").await.status, 200);
        let all = format!("alarm={own}\nclose={own}\ninit={init}\nmessage={own}\nopen={own}");
        let mut told = String::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while told != all && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let r = send(a.addr, "GET", &format!("/actor/t/{name}/told"), "").await;
            told = r.body.trim().to_owned();
        }
        assert_eq!(told, all);
        own
    };
    let first = check("told", "none").await;
    // Restored: the rows of before come back, and each event overwrites its
    // own. `on-init` does not run again for the same code.
    let stage = actor_restore_stage(&store, "told").await;
    restore(&store, "told", 1, &stage).await;
    let second = check("told", "none").await;
    assert_eq!(second, format!("{}.1", scope(&first)));
    let r = send(a.addr, "POST", "/actor/t/told/delete-durable?then=told", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "none"));
    // Other names of the prefix are the host's too.
    let r = send(a.addr, "GET", "/actor/t/echo/env?name=WASMKEEP_HOST_X", "").await;
    assert_eq!(r.body.trim(), "(none) wasi=unset");
}

/// A client that leaves while the actor is still being made ready: `on-init`
/// ran, and is kept, but not its request.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_whose_client_left_during_on_init_is_not_run() {
    let store: Store = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = node_t("a", dir.path(), &store).await;
    super::deletes::write(a.addr, "echo", 1).await;
    let busy = tokio::spawn(send(a.addr, "POST", "/actor/t/echo/sleep?ms=2000", ""));
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut stream = TcpStream::connect(a.addr).await.unwrap();
    stream
        .write_all(
            b"POST /actor/t/call-on-init/durable HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\n\r\n",
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    drop(stream);
    assert_eq!(busy.await.unwrap().status, 200);
    for (what, count) in [("durable", "0"), ("inits", "1"), ("init-called", "1")] {
        let r = send(a.addr, "GET", &format!("/actor/t/call-on-init/{what}"), "").await;
        assert_eq!(r.body.trim(), count, "{what}");
    }
}

/// A call from node `b` to `/actor/t/<name>/durable`, signed at `ts` as a node
/// signs it, its head and its body apart.
async fn signed_write(store: &Store, ts: u64, body: &str) -> String {
    signed_write_to(store, "x", ts, body).await
}

async fn signed_write_to(store: &Store, name: &str, ts: u64, body: &str) -> String {
    let secret = store.get(&Key::from("cluster/secret")).await.unwrap();
    let secret = String::from_utf8(secret.bytes().await.unwrap().to_vec()).unwrap();
    let secret = secret.trim();
    let path = format!("/actor/t/{name}/durable");
    let (caller, app) = ("default/t/y", "default/default");
    // Another each time: two calls signed in one millisecond differ.
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let nonce = format!("{:x}", NEXT.fetch_add(1, Ordering::SeqCst));
    let hash = sha256_hex(body.as_bytes());
    let msg = format!(
        "wasmkeep-call v4\n{ts}\n{nonce}\na\nPOST\n{path}\n{hash}\n\
         x-wasmkeep-caller:{caller}\nx-wasmkeep-app:{app}\n"
    );
    let mac = hmac_hex(secret.as_bytes(), msg.as_bytes());
    format!(
        "POST {path} HTTP/1.1\r\nHost: t\r\nx-wasmkeep-forwarded: 1\r\n\
         x-wasmkeep-caller: {caller}\r\nx-wasmkeep-app: {app}\r\n\
         x-wasmkeep-internal: v4 {ts} {nonce} {hash} {mac}\r\n{}\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        sender_line(secret, &mac, "b"),
        body.len()
    )
}

/// A call starts within the limit after it was sent, whenever it arrives,
/// and never after: not one that waited behind a long event with its
/// connection held open, nor one whose body came slowly.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_starts_no_call_sent_too_long_ago() {
    if over_tls() {
        return; // Signed by hand: the cluster port wants a certificate.
    }
    const LIMIT: Duration = Duration::from_secs(2);
    let store: Store = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = node_as("a", dir.path(), &store, test_actor_wasm(), |config| {
        config.cluster.as_mut().unwrap().call_start_limit = Some(LIMIT);
    })
    .await;
    // The signatures below are of up to 10 s ago: not from before the start.
    tokio::time::sleep(Duration::from_secs(11)).await;
    let writes = async || {
        let r = send(a.addr, "GET", "/actor/t/x/durable", "").await;
        r.body.trim().parse::<u32>().unwrap()
    };
    assert_eq!(writes().await, 0);
    let mut ran = 0;
    for (age_ms, runs) in [
        (0, true),
        (1_000, true),
        (2_050, false),
        (3_000, false),
        (10_000, false),
        // A clock ahead of this node's.
        (-500, true),
    ] {
        let ts = now_ms().checked_add_signed(-age_ms).unwrap();
        let r = exchange(a.addr, &signed_write(&store, ts, "").await).await;
        ran += u32::from(runs);
        let expected = if runs { 200 } else { 503 };
        assert_eq!(r.status, expected, "{age_ms}: {}", r.body);
        // Nothing ran, so it may be sent again.
        assert_eq!(r.retry_after.is_some(), !runs, "{age_ms}");
        assert_eq!(r.header("x-wasmkeep-outcome"), None);
        assert_eq!(writes().await, ran, "{age_ms}");
    }

    // Behind a long event.
    let busy = tokio::spawn(send(a.addr, "POST", "/actor/t/x/sleep?ms=3000", ""));
    tokio::time::sleep(Duration::from_millis(300)).await;
    let r = exchange(a.addr, &signed_write(&store, now_ms(), "").await).await;
    assert_eq!(r.status, 503, "{}", r.body);
    assert_eq!(busy.await.unwrap().status, 200);
    assert_eq!(writes().await, ran, "it ran after its wait in the queue");

    // Its body slow to come, all of it before the sender would give up.
    let head = signed_write(&store, now_ms(), "body").await;
    let mut stream = TcpStream::connect(a.addr).await.unwrap();
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(b"bo").await.unwrap();
    tokio::time::sleep(LIMIT + Duration::from_millis(300)).await;
    stream.write_all(b"dy").await.unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    assert!(answer.starts_with("HTTP/1.1 503"), "{answer}");
    assert_eq!(writes().await, ran, "it ran with a late body");

    // To an actor whose first `on-init` takes longer: `on-init` ran, and is
    // kept, but not the call. (It asks t/echo, which is busy.)
    super::deletes::write(a.addr, "echo", 1).await;
    let busy = tokio::spawn(send(a.addr, "POST", "/actor/t/echo/sleep?ms=3000", ""));
    tokio::time::sleep(Duration::from_millis(300)).await;
    let late = signed_write_to(&store, "call-on-init", now_ms(), "").await;
    let r = exchange(a.addr, &late).await;
    assert_eq!(r.status, 503, "{}", r.body);
    assert_eq!(busy.await.unwrap().status, 200);
    for (what, count) in [("durable", "0"), ("inits", "1"), ("init-called", "1")] {
        let path = format!("/actor/t/call-on-init/{what}");
        let r = send(a.addr, "GET", &path, "").await;
        assert_eq!(r.body.trim(), count, "{what}");
    }
}

/// How often `t/x` has run an alarm, and when its next one is, by its database in
/// the bucket: nobody asks the actor.
async fn alarms_run(store: &Store) -> (i64, Option<u64>) {
    let stage = actor_restore_stage(store, "x").await;
    let (mut runs, mut next) = (-1, None);
    super::incarnations::edited("x", &stage, |db| {
        let rows = db.query("SELECT count(*) FROM attempts", &[]).unwrap();
        if let Some(wasmkeep_storage::SqlValue::Integer(n)) = rows.values[0].first() {
            runs = *n;
        }
        next = db.alarm().unwrap();
    });
    (runs, next)
}

/// A restored actor finds out in its first event that it was put back. A part of
/// a sharded map is waited for by others, so the restore gives it one, whether
/// the moment it was put back to has no alarm or one far off: after the wait,
/// also when the node that did the restore died as soon as it was done. Any other
/// actor keeps what it had.
#[tokio::test(flavor = "multi_thread")]
async fn a_restored_part_of_a_map_wakes_though_nobody_calls_it() {
    for (part, far, node_goes) in [
        (true, false, false),
        (true, true, false),
        (true, true, true),
        (true, false, true),
        (false, false, false),
        (false, true, false),
    ] {
        let case = format!("part of a map: {part}, far alarm: {far}, its node goes: {node_goes}");
        let store: Store = Arc::new(InMemory::new());
        let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let flaky = Arc::new(Flaky::new(store.clone(), Arc::new(AtomicBool::new(false))));
        let seen_by_a: Store = flaky.clone();
        let a = waits("a", dirs.0.path(), &seen_by_a).await;
        write(a.addr).await;
        let mut stage = actor_restore_stage(&store, "x").await;
        let later = far.then(|| now_ms() + 10 * 24 * 3_600_000);
        if let Some(at) = later {
            stage = super::incarnations::edited("x", &stage, |db| db.set_alarm(at).unwrap());
        }
        if part {
            stage = super::incarnations::edited("x", &stage, |db| {
                for sql in [
                    "CREATE TABLE wasmkeep_shard_meta (id INTEGER)",
                    "INSERT INTO wasmkeep_shard_meta VALUES (1)",
                ] {
                    db.exec(sql, &[]).unwrap();
                }
            });
        }
        restore(&store, "x", 1, &stage).await;
        // Dead for everybody else: it writes nothing more, not even that it goes.
        flaky.down.store(node_goes, Ordering::SeqCst);
        assert_eq!(alarms_run(&store).await.0, 0, "{case}: too early");
        let _b = if node_goes {
            Some(waits("b", dirs.1.path(), &store).await)
        } else {
            None
        };
        if part {
            let deadline = std::time::Instant::now() + Duration::from_secs(40);
            while alarms_run(&store).await.0 == 0 {
                assert!(std::time::Instant::now() < deadline, "{case}: never woke");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        } else {
            tokio::time::sleep(WAIT + Duration::from_secs(3)).await;
            assert_eq!(alarms_run(&store).await, (0, later), "{case}");
        }
    }
}
