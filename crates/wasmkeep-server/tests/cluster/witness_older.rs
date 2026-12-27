//! #1046 on three real nodes: a witness whose data directory was put back from
//! an older copy of itself has the same store id and fewer writes. It is found
//! out by its own lease before it answers: the takeover waits, as for a witness
//! whose disk was replaced, where it served the actor without its last
//! acknowledged writes. A child of the owed writes' tests, whose rig it uses.

use super::*;
use std::path::Path;
use wasmkeep_cluster::membership::NodeInfo;

/// Copies the directory `from` as it is, a node running on it or not.
fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let to = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy(&entry.path(), &to);
        } else {
            // One that its node removed meanwhile is in no copy.
            let _ = std::fs::copy(entry.path(), to);
        }
    }
}

/// Puts `copied` in the place of `data`, whose node is stopped.
fn put_back(copied: &Path, data: &Path) {
    for entry in std::fs::read_dir(data).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            std::fs::remove_dir_all(&path).unwrap();
        } else {
            std::fs::remove_file(&path).unwrap();
        }
    }
    copy(copied, data);
}

/// What `node`'s lease says.
async fn lease(t: &Trio, node: &str) -> NodeInfo {
    let key = StorePath::from(format!("nodes/{node}"));
    let body = t.shared.get(&key).await.unwrap().bytes().await.unwrap();
    NodeInfo::decode(&body).unwrap()
}

/// Waits until `node` has written its lease twice more: the second was begun
/// after this was called.
async fn lease_written(t: &Trio, node: &str) {
    for _ in 0..2 {
        let before = lease(t, node).await.written_at_ms;
        eventually("the lease is written again", async || {
            lease(t, node).await.written_at_ms > before
        })
        .await;
    }
}

/// Kills all three at once: none writes anything more, no release either.
async fn kill_all(t: &mut Trio) {
    for id in ["a", "b", "c"] {
        t.kill(id);
    }
    t.cut_and_stop(&["a", "b", "c"]).await;
}

/// One more write on `a`, acknowledged by the witness alone.
async fn held(t: &Trio, n: u32) {
    let r = send(t.at("a").addr, "POST", PATH, "").await;
    assert_eq!((r.status, r.body.trim()), (200, &*n.to_string()));
}

/// The folders of `data` that a witness store was set aside in.
fn set_aside(data: &Path) -> Vec<String> {
    std::fs::read_dir(data)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.starts_with("witness-older-"))
        .collect()
}

/// `node` asked for `x` for longer than a takeover needs to serve it: it must
/// never do so, and the record must keep pointing at the tail.
async fn waits(t: &Trio, node: &str) {
    let until = std::time::Instant::now() + Duration::from_secs(15);
    while std::time::Instant::now() < until {
        let r = poll_get(t.at(node).addr, PATH).await;
        assert_ne!(
            r.status,
            200,
            "served {} where 4 were acknowledged",
            r.body.trim()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let rec = record(&t.shared).await.unwrap();
    assert!(rec.carries(), "the tail is given up: {rec:?}");
}

/// Copied while it runs, more writes acknowledged, the owner and the witness
/// dead, the copy put back: nothing is served without those writes. Put back a
/// second time, over the lease that names the store which took its place: the same.
/// The right disk then brings them all.
#[tokio::test(flavor = "multi_thread")]
async fn a_witness_put_back_from_an_older_copy_answers_nothing() {
    if !over_tls() {
        return;
    }
    let mut t = soon_trio().await;
    let (witness, other) = owned_by_a(&t).await;
    t.flaky[0].hold_wal_puts.send_replace(true);
    held(&t, 2).await;
    let copied = tempfile::tempdir().unwrap();
    let data = t._dirs[t.index(witness)].path().to_owned();
    copy(&data, copied.path());
    held(&t, 3).await;
    held(&t, 4).await;
    lease_written(&t, witness).await;

    kill_all(&mut t).await;
    let right = tempfile::tempdir().unwrap();
    copy(&data, right.path());
    put_back(copied.path(), &data);
    t.start_anew(witness).await;
    t.start_anew(other).await;
    waits(&t, other).await;
    assert_eq!(set_aside(&data).len(), 1);
    let named = lease(&t, witness).await;
    assert_eq!(named.witness_says.older.len(), 1, "{named:?}");
    let page = metrics_page().await;
    assert_eq!(value(&page, "wasmkeep_witness_older_stores"), 1);
    assert_eq!(logged(&["is an older copy of its disk"]).len(), 1);

    t.cut_and_stop(&[witness]).await;
    put_back(copied.path(), &data);
    t.start_anew(witness).await;
    waits(&t, other).await;
    assert_eq!(set_aside(&data).len(), 1);

    t.cut_and_stop(&[witness]).await;
    put_back(right.path(), &data);
    t.start_anew(witness).await;
    home(&t).await;
    // Not asked of the other node: it waited for this one again and again, and tries
    // up to 30 s later.
    assert_eq!(served(&t, witness).await.body.trim(), "4");
    assert_eq!(set_aside(&data), Vec::<String>::new());
}

/// The same disk, not a copy: every write is served, and nothing set aside.
#[tokio::test(flavor = "multi_thread")]
async fn a_witness_back_with_its_own_disk_is_no_older_copy() {
    if !over_tls() {
        return;
    }
    let mut t = soon_trio().await;
    let (witness, other) = owned_by_a(&t).await;
    backlog_on_a(&t, 4).await;
    lease_written(&t, witness).await;
    kill_all(&mut t).await;
    let data = t._dirs[t.index(witness)].path().to_owned();
    t.start_anew(witness).await;
    home(&t).await;
    t.start_anew(other).await;
    assert_eq!(served(&t, other).await.body.trim(), "4");
    assert_eq!(set_aside(&data), Vec::<String>::new());
}
