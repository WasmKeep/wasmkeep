//! A pool limit for a whole cluster (ADR 0055) across nodes: each node's
//! claim for a binding with `pool-total`, as its lease shows it. Three
//! nodes split a total of 12 into 4 each; a fourth node's start takes them
//! to 3 each, and the confirmed claims of the nodes never add up to more
//! than 12; a node cut off from the bucket keeps its claim counted until
//! it is fenced, and its part is taken after; a total of 2 on three nodes
//! leaves the last by id with no share.
//!
//! The claims bound the connections (a node never holds more than its
//! confirmed claim: `connect::tests`), so no database is needed here.

use super::*;

use std::collections::{BTreeMap, BTreeSet};

use object_store::ObjectStoreExt;
use wasmkeep_cluster::membership::NodeInfo;
use wasmkeep_cluster::node_lease::{NodeLeaseObject, NodeState};

/// A binding `main` with `total` for the whole cluster, a ceiling of 8
/// per node. Its URL names nothing: no call is made.
pub(super) fn with_total(total: u32) -> impl FnOnce(&mut ActorConfig) {
    move |config| {
        no_placement(config);
        config.connections = BTreeMap::from([(
            "main".to_owned(),
            wasmkeep_server::apps::Connection {
                kind: "postgres".into(),
                pool: 8,
                max_rows: 100,
                read_only: false,
                pooler: None,
                mode: None,
                transaction_timeout_ms: None,
                pool_total: Some(total),
                signed_size: false,
                conditional_writes: false,
                allow_connection: Vec::new(),
                max_bytes: 65_536,
                classes: BTreeSet::from(["counter".to_owned()]),
            },
        )]);
        config.connection_urls = BTreeMap::from([(
            "main".to_owned(),
            "postgres://u:p@127.0.0.1:9/db".to_owned(),
        )]);
    }
}

/// Every lease under `nodes/`: its node, whether its claim counts, and
/// its claim for `main`.
async fn leases(store: &Arc<dyn ObjectStore>) -> Vec<(String, bool, Option<u32>)> {
    use futures_util::StreamExt;
    let mut out = Vec::new();
    let mut listing = store.list(Some(&"nodes".into()));
    while let Some(Ok(meta)) = listing.next().await {
        let Ok(got) = store.get(&meta.location).await else {
            continue;
        };
        let body = got.bytes().await.unwrap();
        let Some(info) = NodeInfo::decode(&body) else {
            continue;
        };
        let lease = NodeLeaseObject {
            state: info.lease.unwrap_or(NodeState::Live),
            instance: info.instance.clone(),
            written_at_ms: info.written_at_ms,
        };
        let counts = wasmkeep_cluster::pool_total::counts(
            &lease,
            now_ms(),
            &LeaseConfig::new(1_000, 200, 200, 100).unwrap(),
        );
        out.push((info.id, counts, info.pool_claims.get("main").copied()));
    }
    out.sort();
    out
}

/// The claims of the leases that count, by node.
async fn counted(store: &Arc<dyn ObjectStore>) -> BTreeMap<String, u32> {
    leases(store)
        .await
        .into_iter()
        .filter(|(_, counts, _)| *counts)
        .map(|(id, _, claim)| (id, claim.unwrap_or(0)))
        .collect()
}

/// Polls the leases every 20 ms until `want` holds of the counted claims,
/// checking at every poll that the nodes' confirmed claims (their bounds,
/// read in one pass with no wait between them) never add up to more than
/// `total`. The claims the leases show may: a raise written and then
/// refused shows above it until the next write (ADR 0055, section 11).
async fn until_claims(
    store: &Arc<dyn ObjectStore>,
    nodes: &[Node],
    total: u32,
    what: &str,
    want: impl Fn(&BTreeMap<String, u32>) -> bool,
) -> BTreeMap<String, u32> {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let bounds: Vec<u32> = nodes
            .iter()
            .map(|n| n.service.pool_bound("main").unwrap_or(0))
            .collect();
        assert!(
            bounds.iter().sum::<u32>() <= total,
            "the nodes' bounds passed {total}: {bounds:?}"
        );
        let claims = counted(store).await;
        if want(&claims) {
            return claims;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{what}: never reached, last {claims:?}, bounds {bounds:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn node_of(id: &str, dir: &Path, store: &Arc<dyn ObjectStore>, total: u32) -> Node {
    node_configured(
        id,
        dir,
        store,
        Duration::from_secs(30),
        &["counter"],
        counter_wasm(),
        Duration::from_secs(30),
        "",
        with_total(total),
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn three_nodes_split_a_total_and_a_fourth_takes_its_part_never_passing_it() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut nodes = Vec::new();
    for (i, id) in ["a", "b", "c"].iter().enumerate() {
        nodes.push(node_of(id, dirs[i].path(), &store, 12).await);
    }
    settle().await;
    let even = |n: usize, each: u32| {
        move |c: &BTreeMap<String, u32>| c.len() == n && c.values().all(|v| *v == each)
    };
    until_claims(&store, &nodes, 12, "4 each", even(3, 4)).await;
    // A fourth node, started while the three hold their parts: refused
    // until they lower, never past the total.
    nodes.push(node_of("d", dirs[3].path(), &store, 12).await);
    until_claims(&store, &nodes, 12, "3 each", even(4, 3)).await;
    // A node stopped cleanly writes `released`: its claim leaves the
    // count, and the others raise after ten periods.
    drop(nodes.pop());
    until_claims(&store, &nodes, 12, "4 each again", even(3, 4)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_cut_off_keeps_its_claim_counted_until_it_is_fenced() {
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut nodes = Vec::new();
    let mut downs = Vec::new();
    for (i, id) in ["a", "b", "c"].iter().enumerate() {
        let down = Arc::new(AtomicBool::new(false));
        let store: Arc<dyn ObjectStore> =
            Arc::new(Flaky::new(Arc::clone(&shared), Arc::clone(&down)));
        nodes.push(node_of(id, dirs[i].path(), &store, 12).await);
        downs.push(down);
    }
    settle().await;
    until_claims(&shared, &nodes, 12, "4 each", |c| {
        c.len() == 3 && c.values().all(|v| *v == 4)
    })
    .await;
    // `c` loses the bucket: its lease lapses, it holds nothing, and a peer
    // fences it. Until then its claim counts and nobody raises.
    downs[2].store(true, Ordering::SeqCst);
    // Not before: while `c`'s lease counts, `a` and `b` stay at 4.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        // The bounds first: once `c` no longer counts it never does again,
        // so a bound above 4 read before a lease that still counts it was
        // raised while it counted.
        let (a, b) = (
            nodes[0].service.pool_bound("main").unwrap_or(0),
            nodes[1].service.pool_bound("main").unwrap_or(0),
        );
        let c_counts = leases(&shared)
            .await
            .iter()
            .any(|(id, counts, _)| id == "c" && *counts);
        if !c_counts {
            break;
        }
        assert!(
            a <= 4 && b <= 4,
            "a part taken while c's claim counts: {a}, {b}"
        );
        assert!(std::time::Instant::now() < deadline, "c was never fenced");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let claims = until_claims(&shared, &nodes, 12, "c fenced and its part taken", |c| {
        !c.contains_key("c") && c.len() == 2 && c.values().all(|v| *v == 6)
    })
    .await;
    assert_eq!(claims.values().sum::<u32>(), 12);
    drop(nodes);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_total_below_what_the_nodes_need_leaves_the_last_with_no_share() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut nodes = Vec::new();
    for (i, id) in ["a", "b", "c"].iter().enumerate() {
        nodes.push(node_of(id, dirs[i].path(), &store, 2).await);
    }
    settle().await;
    until_claims(&store, &nodes, 2, "1, 1 and 0", |c| {
        c.get("a") == Some(&1) && c.get("b") == Some(&1) && c.get("c") == Some(&0)
    })
    .await;
    // No raise passes for `c`: its part stays 0 for as long as the three
    // count (it answers `no pool share`, `connect::tests`).
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(counted(&store).await.get("c"), Some(&0));
    drop(nodes);
}

/// ADR 0055, section 4: a raise is confirmed only when the claims that
/// count fit. `z` is a lease the test writes and renews itself, copied
/// from `a`'s: drained, so it has no part and `a`'s part is the whole
/// total within its ceiling (8); but live, so its claim of 10 counts and
/// `a`, at 6 beside it, is refused its raise to 8 period after period.
/// Once `z` shows 4, the raise fits and passes.
#[tokio::test(flavor = "multi_thread")]
async fn a_raise_is_refused_while_a_live_claim_leaves_no_room() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let a = node_of("a", dir.path(), &store, 12).await;
    settle().await;
    let bound = || a.service.pool_bound("main").unwrap_or(0);
    let until_bound = |want: u32, what: &'static str| async move {
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while bound() != want {
            assert!(std::time::Instant::now() < deadline, "{what}: {}", bound());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    until_bound(8, "a alone never at its ceiling of 8").await;
    let template = String::from_utf8(
        store
            .get(&"nodes/a".into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    // `z`'s state and claim, renewed every 50 ms as a node would.
    let z = Arc::new(std::sync::Mutex::new(("serving", 10u32)));
    let renew = {
        let (store, z) = (Arc::clone(&store), Arc::clone(&z));
        tokio::spawn(async move {
            loop {
                let (drain, claim) = *z.lock().unwrap();
                let mut lines: Vec<String> = template.lines().map(str::to_owned).collect();
                lines[1] = "live 7a".to_owned();
                lines[2] = now_ms().to_string();
                lines[3] = "z".to_owned();
                lines[9] = drain.to_owned();
                lines[11] = lines[11]
                    .split_whitespace()
                    .map(|w| {
                        if w.starts_with("pool:main=") {
                            format!("pool:main={claim}")
                        } else {
                            w.to_owned()
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(" ");
                let body = lines.join("\n") + "\n";
                store.put(&"nodes/z".into(), body.into()).await.unwrap();
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
    };
    // Serving beside `a`: the split is 6 and 6, and `a` lowers to 6.
    until_bound(6, "a never lowered to 6").await;
    // Drained: `a`'s part is 8 again, and its raise is refused, since 8
    // and `z`'s 10 pass 12: ten periods of wait, then refusal after
    // refusal.
    z.lock().unwrap().0 = "drained";
    let until = std::time::Instant::now() + Duration::from_secs(3);
    while std::time::Instant::now() < until {
        assert_eq!(bound(), 6, "a raise passed beside a claim of 10");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // `z` lowers to 4: 8 fits.
    z.lock().unwrap().1 = 4;
    until_bound(8, "a never raised to 8 once it fit").await;
    renew.abort();
    drop(a);
}
