//! What a node keeps on its disk of actors that left it and come back (ADR
//! 0054, amendment 33).

use super::*;

/// Upgrades of the whole cluster.
const UPGRADES: usize = 4;

/// Node `id` of class `t`, whose actors sleep after 300 ms. No placement at
/// wake-up: an actor nobody holds wakes on the node its request reached.
async fn upgraded(id: &str, data: &Path, store: &Arc<dyn ObjectStore>) -> Node {
    node_configured(
        id,
        data,
        store,
        Duration::from_millis(300),
        &["t"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |config| config.cluster.as_mut().unwrap().placement = false,
    )
    .await
}

/// The files of `t/x` in `data`, by name, but its database, that database's
/// WAL and shared memory, and its sidecar.
fn beside_its_database(data: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(data.join(test_dir("t")))
        .into_iter()
        .flatten()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.starts_with("x.db"))
        .filter(|n| !["x.db", "x.db-wal", "x.db-shm", "x.db.replica"].contains(&n.as_str()))
        .collect();
    names.sort();
    names
}

/// Wakes `t/x` on `node` (id `id`), writes it `writes` times, and waits
/// until it sleeps.
pub(super) async fn works_on(store: &Arc<dyn ObjectStore>, node: &Node, id: &str, writes: usize) {
    for i in 0..writes {
        let r = send_reachable(node.addr, "POST", "/actor/t/x/durable", "").await;
        assert_eq!(
            (r.status, r.node.as_deref()),
            (200, Some(id)),
            "write {i} on {id}: {}",
            r.body
        );
    }
    eventually("t/x sleeps", async || {
        lease_holder(store, "x").await.is_none()
    })
    .await;
}

/// `UPGRADES` rolling upgrades of three nodes, each node drained, stopped
/// and started again on its data directory, `t/x` at work on the next node
/// meanwhile: it comes back to each node once an upgrade. What each node
/// then has beside the database of `t/x`.
async fn after_upgrades() -> Vec<(String, Vec<String>)> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let ids = ["a", "b", "c"];
    let dirs: Vec<_> = ids.iter().map(|_| tempfile::tempdir().unwrap()).collect();
    let mut nodes = Vec::new();
    for (id, dir) in ids.into_iter().zip(&dirs) {
        nodes.push(Some(upgraded(id, dir.path(), &store).await));
    }
    settle().await;
    works_on(&store, nodes[0].as_ref().unwrap(), "a", 3).await;
    for _ in 0..UPGRADES {
        for i in 0..ids.len() {
            drain(&store, ids[i]).await;
            wait_drain_line(&store, ids[i], "drained").await;
            stop_listening(nodes[i].take().unwrap()).await;
            let next = (i + 1) % ids.len();
            works_on(&store, nodes[next].as_ref().unwrap(), ids[next], 3).await;
            let marker = object_store::path::Path::from(format!("control/drain/{}", ids[i]));
            object_store::ObjectStoreExt::delete(store.as_ref(), &marker)
                .await
                .unwrap();
            announce_intent(&store).await;
            nodes[i] = Some(upgraded(ids[i], dirs[i].path(), &store).await);
            wait_drain_line(&store, ids[i], "serving").await;
            settle().await;
        }
    }
    let r = send_reachable(
        nodes[0].as_ref().unwrap().addr,
        "GET",
        "/actor/t/x/durable",
        "",
    )
    .await;
    let written = 3 * (1 + UPGRADES * ids.len());
    assert_eq!(r.body.trim(), written.to_string(), "a write was lost");
    ids.into_iter()
        .map(str::to_owned)
        .zip(dirs.iter().map(|d| beside_its_database(d.path())))
        .collect()
}

/// With the default retention of an hour, the position each node left the
/// actor at is still in the bucket, below the snapshot a restore starts from.
/// Four copies on a and three on each other node before restores looked
/// there. For an actor back once that position was collected, nothing says yet
/// that the bucket had it: its file is set aside.
#[tokio::test(flavor = "multi_thread")]
async fn rolling_upgrades_leave_no_copy_of_an_actor_that_comes_back() {
    let nothing = ["a", "b", "c"].map(|id| (id.to_owned(), Vec::<String>::new()));
    assert_eq!(after_upgrades().await, nothing);
}

/// A node counts the copies on its disk as it starts, whatever version left
/// them, and leaves them there.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_counts_the_copies_on_its_disk() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = tempfile::tempdir().unwrap();
    let class = data.path().join(test_dir("t"));
    std::fs::create_dir_all(&class).unwrap();
    std::fs::write(class.join("x.db.replaced"), "older").unwrap();
    std::fs::write(class.join("x.db.replaced.2"), "later").unwrap();
    std::fs::write(class.join("x.db.replaced.2-wal"), "its wal").unwrap();
    let _node = upgraded("a", data.path(), &store).await;
    let app = "{tenant=\"default\",app=\"default\"}";
    let counted = [
        format!("wasmkeep_local_copies{app} 2\n"),
        format!("wasmkeep_local_copies_bytes{app} 17\n"),
    ];
    eventually("the copies are counted", async || {
        let page = super::snapshots::metrics_page().await;
        counted.iter().all(|line| page.contains(line.as_str()))
    })
    .await;
    assert_eq!(beside_its_database(data.path()).len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_copies_not_in_use_after_a_move() {
    use object_store::ObjectStoreExt as _;

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let start = |id, path| {
        node_configured(
            id,
            path,
            &store,
            Duration::from_secs(60),
            &["t"],
            test_actor_wasm(),
            Duration::from_secs(30),
            "",
            |config| config.cluster.as_mut().unwrap().placement = false,
        )
    };
    let a = start("a", da.path()).await;
    let b = start("b", db.path()).await;
    settle().await;
    let r = send(a.addr, "POST", "/actor/t/traveller/durable", "").await;
    assert_eq!((r.status, r.node.as_deref()), (200, Some("a")));

    let report = async |node: &Node| {
        node.service.report_local_copies_for_tests().await;
        let gauges = node.service.gauges();
        let page = wasmkeep_server::metrics::render_for(gauges, node.service.metrics_identity());
        assert!(!page.contains("traveller"));
        let gauge = |name: &str| {
            let key = format!("wasmkeep_local_{name}{{tenant=\"default\",app=\"default\"}} ");
            page.lines()
                .find_map(|line| line.strip_prefix(&key))
                .unwrap_or_else(|| panic!("missing {key}"))
                .parse::<u64>()
                .unwrap()
        };
        (gauge("copies_not_in_use"), gauge("copies_not_in_use_bytes"))
    };
    assert_eq!(report(&a).await, (0, 0));
    let key = request_move(&store, "traveller", "b").await;
    eventually("move finished on b", async || {
        matches!(
            store.head(&key).await,
            Err(object_store::Error::NotFound { .. })
        ) && lease_holder(&store, "traveller").await.as_deref() == Some("b")
    })
    .await;
    eventually("old mailbox retired", async || a.service.resident() == 0).await;
    let dir = da.path().join(test_dir("t"));
    let bytes = ["traveller.db", "traveller.db.replica"]
        .map(|name| std::fs::metadata(dir.join(name)).unwrap().len());
    assert_eq!(report(&a).await, (1, bytes.iter().sum()));
    assert_eq!(report(&b).await, (0, 0));
}
