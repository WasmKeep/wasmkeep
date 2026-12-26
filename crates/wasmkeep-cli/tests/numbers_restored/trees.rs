//! Aggregation trees: the numbers of a leaf's batches.

use super::*;

/// An aggregation tree with one leaf, and `driver/d`, which asks it.
struct Tree(App);

impl Tree {
    /// The leaf and the root, each of its SDK.
    async fn start(leaf: &std::path::Path, root: &std::path::Path) -> Self {
        let tree = Self(App::start(&Self::classes(leaf, root), None).await);
        assert_eq!(tree.drive("setup/tree/1"), "ok");
        tree
    }

    fn classes(leaf: &std::path::Path, root: &std::path::Path) -> [(&'static str, PathBuf); 4] {
        [
            ("leaf", leaf),
            ("sum", root),
            ("directory", root),
            ("driver", root),
        ]
        .map(|(class, wasm)| (class, wasm.to_owned()))
    }

    fn drive(&self, command: &str) -> String {
        let ask = |path: &str| {
            let path = format!("/actor/driver/d/test/{path}");
            self.0.ask("POST", &path, "").1
        };
        assert_eq!(ask(&format!("cmd/{command}")), "queued");
        let begun = Instant::now();
        loop {
            match ask("result") {
                said if said != "pending" => return said,
                _ => assert!(begun.elapsed().as_secs() < 60, "{command}: no answer"),
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Adds `n`, one batch after another, and waits until the leaf has nothing left to
    /// send: the root's count.
    async fn add(&self, n: u64) -> u64 {
        for _ in 0..n {
            let begun = Instant::now();
            // A leaf that was put back waits before it runs again: it adds nothing.
            loop {
                match self.drive("add/tree/1/1").as_str() {
                    "ok" => break,
                    said => assert!(begun.elapsed().as_secs() < 90, "{said}"),
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            self.sent().await;
        }
        let total = self.drive("read/tree");
        total.split(',').next().unwrap().parse().unwrap()
    }

    async fn sent(&self) {
        let left = "SELECT 'left: ' || ((SELECT count(*) FROM wasmkeep_aggregate_pending) + (SELECT count(*) FROM wasmkeep_aggregate_outbox))";
        let begun = Instant::now();
        loop {
            let output = command(&self.0.live)
                .args(["actor", "sql", "acme/shop", "leaf/tree.0", left])
                .args(BUCKET)
                .output()
                .unwrap();
            let said = String::from_utf8_lossy(&output.stdout).into_owned();
            if said.contains("left: 0") {
                return;
            }
            assert!(begun.elapsed().as_secs() < 60, "{said}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// 3 adds, a moment, 4 more, and the leaf is put back to that moment: 7 were
    /// counted, and stay so. Then 3 more.
    async fn put_back(&self) -> u64 {
        assert_eq!(self.add(3).await, 3);
        let before = quiet_moment().await;
        assert_eq!(self.add(4).await, 7);
        self.0.restore("leaf/tree.0", &before);
        self.add(3).await
    }
}

fn tree_of_this_sdk() -> PathBuf {
    prebuilt::guest(
        "crates/wasmkeep-sdk/tests/aggregate-guest",
        "aggregate_guest",
    )
}
fn tree_of_a_released_sdk() -> PathBuf {
    prebuilt::guest(
        "crates/wasmkeep-sdk/tests/aggregate-guest-v0150",
        "aggregate_guest_v0150",
    )
}

/// What is added to a leaf that was put back reaches the total.
#[tokio::test(flavor = "multi_thread")]
async fn a_leaf_put_back_adds_to_the_total() {
    let sdk = tree_of_this_sdk();
    let tree = Tree::start(&sdk, &sdk).await;
    assert_eq!(tree.put_back().await, 10);
    // reached, batches applied, repeats skipped, gaps, children
    let stats = tree.drive("stats/tree");
    assert!(stats.ends_with(",1,1"), "one gap: {stats}");
}

/// The same below a root of a released SDK, which knows nothing of it.
#[tokio::test(flavor = "multi_thread")]
async fn a_leaf_put_back_adds_to_the_total_of_an_older_root() {
    let tree = Tree::start(&tree_of_this_sdk(), &tree_of_a_released_sdk()).await;
    assert_eq!(tree.put_back().await, 10);
}

/// A leaf of a released SDK below a root of this one loses what is added after it was
/// put back, as before: the root cannot tell. Once the leaf has this SDK, its adds count.
#[tokio::test(flavor = "multi_thread")]
async fn an_older_leaf_put_back_adds_to_the_total_once_it_has_this_sdk() {
    let (new, old) = (tree_of_this_sdk(), tree_of_a_released_sdk());
    let mut tree = Tree::start(&old, &new).await;
    assert_eq!(tree.put_back().await, 7, "3 adds were skipped as repeats");
    App::deploy(&tree.0.live, &Tree::classes(&new, &new), None);
    tree.0.restart();
    assert_eq!(tree.add(3).await, 10);
}
