//! Which nodes run is told to a restore by the bucket's clock, not by the machine's it runs on.
use super::content_type::ByContent;
use super::*;
use std::time::Duration;
use wasmkeep_cluster::node_lease::NodeState;

/// By how much the machine's clock is ahead of the bucket's and of the nodes'.
const AHEAD_SECS: u32 = 600;

/// `inner`, whose clock is behind this machine's.
fn behind(inner: &Store) -> Store {
    Arc::new(ByContent::of(inner, "", AHEAD_SECS.into()))
}

/// Registers a node of the app, of 0.19, that wrote its lease just now, by its own clock.
async fn node(target: &Store, state: NodeState) {
    let now = this_clock() - u64::from(AHEAD_SECS) * 1000;
    let lease = current_app_node_lease("n1", state, now);
    put(target, "nodes/n1", lease, true).await.unwrap();
}

async fn refused(args: &Restore, archive: &Store, target: &Store, why: &str) {
    let ended = restore::execute(args, archive, "", &behind(target), "", Duration::ZERO).await;
    let said = format!("{:#}", ended.unwrap_err());
    assert!(said.contains(why), "{said}");
    let lock = optional(target, "apps/acme/shop/restore-lock").await;
    assert!(lock.unwrap().unwrap().starts_with(b"unlocked "));
}

/// A machine ahead of the bucket took a node that runs for one that had stopped, fenced it
/// and replaced the app under it.
#[tokio::test]
async fn a_node_that_runs_is_seen_by_a_machine_that_is_ahead() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    set_floor(&target, NINETEEN).await;
    node(&target, NodeState::Live).await;
    let lease = optional(&target, "nodes/n1").await.unwrap();
    refused(&restore_args(&id, false), &f.dest, &target, "live nodes").await;
    assert_eq!(
        keys_of(&target).await,
        ["apps/acme/shop/restore-lock", FLOOR_KEY, "nodes/n1"]
    );
    assert_eq!(optional(&target, "nodes/n1").await.unwrap(), lease);

    // Nor is what a restore left behind removed beside it.
    let mut args = restore_args("lost", false);
    args.run = None;
    args.abort = true;
    let journal = json!({"phase":"copy", "run":"lost",
        "binding":{"in_place":false, "deploy":"Backup"}});
    json_put(&target, "apps/acme/shop/restoring", &journal, false)
        .await
        .unwrap();
    put(&target, "state/acme/shop/partial", b"x".to_vec(), false)
        .await
        .unwrap();
    let before = keys_of(&target).await;
    refused(&args, &f.dest, &target, "live nodes").await;
    assert_eq!(keys_of(&target).await, before);
}

/// An older node that was fenced a moment ago may still act: the floor is not raised over it,
/// and the restore does not go on under the floor that is there.
#[tokio::test]
async fn an_older_node_just_fenced_is_not_stopped_for_a_machine_that_is_ahead() {
    let f = Fixture::new().await;
    set_floor(&f.source, TWENTY).await;
    let id = f.create().await;
    for floor in [NINETEEN, TWENTY] {
        let target: Store = Arc::new(object_store::memory::InMemory::new());
        set_floor(&target, floor).await;
        node(&target, NodeState::Fenced).await;
        let args = restore_args(&id, false);
        refused(&args, &f.dest, &target, "not stopped for sure").await;
        assert_eq!(floor_at(&target).await, Some(floor));
        let state = list_bounded(&target, "state/").await.unwrap();
        assert!(state.is_empty(), "{state:?}");
    }
}
