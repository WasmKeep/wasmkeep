//! A restore of the whole app counts as one restore of each actor that it put
//! back (ADR 0058, amendment of 2026-12-26): once, at its first write, and not
//! for an actor that it did not.

use object_store::ObjectStoreExt as _;
use object_store::path::Path as Key;

use super::app_delete::{app_node_following, deploy};
use super::incarnations::{Store, count, incarnation, scope};
use super::restore::archive_command;
use super::*;

const OBJECT: &str = "state/default/shop/restored-to";

/// The app `default/shop`, and an archive.
struct Shop {
    store: Store,
    archive: Store,
    nodes: u32,
    /// The backup that `restore` takes: after a restore, the latest run is its undo run.
    run: String,
}

impl Shop {
    async fn deployed() -> Self {
        let store: Store = Arc::new(InMemory::new());
        deploy(&store).await.unwrap();
        Self {
            store,
            archive: Arc::new(InMemory::new()),
            nodes: 0,
            run: String::new(),
        }
    }

    /// A node that has never been here, over `store`.
    async fn node_over(&mut self, store: &Store) -> Running {
        self.nodes += 1;
        let dir = tempfile::tempdir().unwrap();
        let id = format!("n{}", self.nodes);
        let (node, follows) = app_node_following(&id, dir.path(), store).await.unwrap();
        Running {
            node,
            follows,
            _dir: dir,
        }
    }

    async fn node(&mut self) -> Running {
        self.node_over(&self.store.clone()).await
    }

    async fn backup(&mut self) {
        let args = ["create", "--bucket", "s3://live", "--to", "s3://archive"];
        let args = [&args[..], &["--app", "default/shop"]].concat();
        let made = archive_command(&args, &self.store, &self.archive).await;
        self.run = made.expect("a run");
    }

    async fn restore(&self) {
        // One that stopped while the bucket was slow counts until its lease has run out.
        eventually("no node is live", async || {
            let live = wasmkeep_server::apps::live_nodes(
                self.store.clone(),
                "",
                "default",
                "shop",
                super::now_ms(),
            );
            live.await.unwrap().is_empty()
        })
        .await;
        let args = ["restore", "--from", "s3://archive", "--bucket", "s3://live"];
        let args = [
            &args[..],
            &["--app", "default/shop", "--in-place", "--run", &self.run],
        ]
        .concat();
        archive_command(&args, &self.archive, &self.store).await;
    }

    async fn object(&self) -> Option<Vec<u8>> {
        let found = self.store.get(&Key::from(OBJECT)).await.ok()?;
        Some(found.bytes().await.unwrap().to_vec())
    }
}

struct Running {
    node: Node,
    follows: tokio::task::JoinHandle<()>,
    _dir: tempfile::TempDir,
}

impl Running {
    fn addr(&self) -> SocketAddr {
        self.node.addr
    }

    /// Stops cleanly, and is gone.
    async fn stop(self) {
        self.follows.abort();
        stop_listening(self.node).await;
    }
}

async fn write(node: &Running, name: &str) {
    let path = format!("/actor/t/{name}/durable");
    eventually(name, async || {
        send(node.addr(), "POST", &path, "").await.status == 200
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn each_actor_that_was_put_back_counts_it_once() {
    let mut shop = Shop::deployed().await;
    let a = shop.node().await;
    for name in ["x", "quiet", "ended"] {
        write(&a, name).await;
    }
    let before = incarnation(a.addr(), "x").await;
    let r = send(a.addr(), "POST", "/actor/t/ended/delete-durable", "").await;
    assert_eq!(r.body.trim(), "deleted", "{}", r.body);
    shop.backup().await;
    write(&a, "x").await;
    a.stop().await;
    assert_eq!(shop.object().await, None);

    shop.restore().await;
    let b = shop.node().await;
    let started = std::time::Instant::now();
    let after = incarnation(b.addr(), "x").await;
    // The restore waited for the app's nodes: no actor waits 31 s once more.
    assert!(started.elapsed() < Duration::from_secs(10));
    assert_eq!((count(&before), count(&after)), (0, 1));
    assert_ne!(scope(&before), scope(&after));
    // Nobody can hold a number of a life that had ended before the backup, nor of
    // one that begins now.
    for name in ["ended", "new"] {
        write(&b, name).await;
        assert_eq!(count(&incarnation(b.addr(), name).await), 0, "{name}");
    }
    write(&b, "x").await;
    b.stop().await;

    // Once, also on the next node, and also for one that nobody asked for until now.
    let c = shop.node().await;
    assert_eq!(incarnation(c.addr(), "x").await, after);
    assert_eq!(count(&incarnation(c.addr(), "new").await), 0);
    let quiet = incarnation(c.addr(), "quiet").await;
    assert_eq!(count(&quiet), 1);
    c.stop().await;

    // From the same backup again: another restore, and nothing given twice.
    shop.restore().await;
    let d = shop.node().await;
    let again = incarnation(d.addr(), "x").await;
    assert_eq!(count(&again), 1);
    assert_ne!(scope(&again), scope(&after));
}

/// The node dies before the count is in the bucket: the actor has not run, and the
/// next node counts it.
#[tokio::test(flavor = "multi_thread")]
async fn no_event_runs_before_the_count_is_uploaded() {
    let mut shop = Shop::deployed().await;
    let a = shop.node().await;
    write(&a, "x").await;
    shop.backup().await;
    a.stop().await;
    shop.restore().await;

    let flaky = Arc::new(Flaky::new(
        shop.store.clone(),
        Arc::new(AtomicBool::new(false)),
    ));
    let seen: Store = flaky.clone();
    let b = shop.node_over(&seen).await;
    flaky.fail_wal.store(1_000, Ordering::SeqCst);
    eventually("the count sent, and refused", async || {
        let r = send(b.addr(), "GET", "/actor/t/x/durable", "").await;
        assert!(r.status >= 500, "{} {}", r.status, r.body);
        flaky.fail_wal.load(Ordering::SeqCst) < 1_000
    })
    .await;
    b.follows.abort();
    drop(b.node);

    let c = shop.node().await;
    eventually("x runs", async || {
        send(c.addr(), "GET", "/actor/t/x/durable", "").await.status == 200
    })
    .await;
    assert_eq!(count(&incarnation(c.addr(), "x").await), 1);
}

/// Beside nodes of an older version, which do not read what the restore wrote (here:
/// nodes that start while it is not there). A count stays through them. An actor that
/// one of them runs first after the restore counts nothing, as before.
#[tokio::test(flavor = "multi_thread")]
async fn an_older_node_keeps_a_count_and_makes_none() {
    let mut shop = Shop::deployed().await;
    let a = shop.node().await;
    for name in ["x", "y"] {
        write(&a, name).await;
    }
    shop.backup().await;
    a.stop().await;
    shop.restore().await;

    let new = shop.node().await;
    let x = incarnation(new.addr(), "x").await;
    assert_eq!(count(&x), 1);
    write(&new, "x").await;
    new.stop().await;

    let object = shop.object().await.unwrap();
    shop.store.delete(&Key::from(OBJECT)).await.unwrap();
    let older = shop.node().await;
    assert_eq!(incarnation(older.addr(), "x").await, x);
    let y = incarnation(older.addr(), "y").await;
    assert_eq!(count(&y), 0);
    write(&older, "y").await;
    older.stop().await;

    let key = Key::from(OBJECT);
    shop.store.put(&key, object.into()).await.unwrap();
    let new = shop.node().await;
    assert_eq!(incarnation(new.addr(), "x").await, x);
    assert_eq!(incarnation(new.addr(), "y").await, y);
}
