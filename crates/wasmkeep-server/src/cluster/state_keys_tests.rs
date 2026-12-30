//! The spelling of every actor-state key and local path, written out:
//! each app's state under `state/<tenant>/<app>/` (ADR 0022).
//! The layout is part of the bucket format (ADRs 0007, 0009, 0014, 0020
//! and 0022): a change to any line here is a change to that format and
//! must be one on purpose.

use super::*;
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_storage::{Storage, StorageConfig};

/// Names that cover the encodings: plain, escaped, and one long enough to
/// be hashed (`encode_segment` keeps 200 bytes).
const PLAIN: &str = "room-1";
const ESCAPED: &str = "Room 1 é";
fn long() -> String {
    "x".repeat(256)
}

/// A node on a memory store under `prefix`, serving app `acme/blog`.
fn node_on(prefix: &str) -> Arc<Cluster> {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = ClusterConfig::over_one_client("n1", "http://n1", store);
    config.prefix = prefix.into();
    Cluster::new(&config, &StateRoot::new("ignored/", "acme", "blog")).unwrap()
}

fn actor(name: &str) -> ActorAddress {
    ActorAddress::new("acme", "chat", name).unwrap()
}

#[tokio::test]
async fn owner_keys_are_relative_to_the_prefix() {
    for prefix in ["", "p", "p/"] {
        let c = node_on(prefix);
        assert_eq!(
            c.owner_key(&actor(PLAIN)),
            "state/acme/blog/owners/chat/room-1"
        );
        assert_eq!(
            c.owner_key(&actor(ESCAPED)),
            "state/acme/blog/owners/chat/%52oom%201%20%C3%A9"
        );
        assert_eq!(
            &*c.owner_key(&actor(&long())),
            format!("state/acme/blog/owners/chat/{}", long_encoded())
        );
    }
}

/// #702: the removal pass reads a record by its class and record segment
/// alone (an entry's key), with no name: the same key as the actor's.
#[tokio::test]
async fn a_record_key_from_its_segment_is_the_actors() {
    for prefix in ["", "p", "p/"] {
        let c = node_on(prefix);
        for name in [PLAIN.to_owned(), ESCAPED.to_owned(), long()] {
            assert_eq!(
                c.record_key("chat", &wasmkeep_storage::encode_segment(&name)),
                c.owner_key(&actor(&name))
            );
        }
    }
}

/// `encode_segment` of [`long`]: cut to 167 bytes, then `~` and a hash.
fn long_encoded() -> String {
    format!("{}~85e62acd750c4eb56b7b6a1d66dca5bf", "x".repeat(167))
}

#[tokio::test]
async fn alarm_keys_carry_the_prefix() {
    for (prefix, p) in [("", ""), ("p", "p/"), ("p/", "p/")] {
        let c = node_on(prefix);
        assert_eq!(
            c.alarm_base().as_ref(),
            format!("{p}state/acme/blog/alarms")
        );
        let tagged = Entry::owned(1_700_000_000_000, 7, "ab12").unwrap();
        assert_eq!(
            c.alarm_key(&actor(PLAIN), &tagged).as_ref(),
            format!(
                "{p}state/acme/blog/alarms/001700000000000/chat.t/726f6f6d2d31/00000000000000000007-ab12"
            )
        );
        assert_eq!(
            c.alarm_entries_base(&actor(PLAIN), 1_700_000_000_000)
                .as_ref(),
            format!("{p}state/acme/blog/alarms/001700000000000/chat.t/726f6f6d2d31")
        );
        assert_eq!(
            c.alarm_key(&actor(ESCAPED), &Entry::legacy(5)).as_ref(),
            format!("{p}state/acme/blog/alarms/000000000000005/chat/526f6f6d203120c3a9")
        );
        assert_eq!(
            c.alarm_key(&actor(&long()), &Entry::legacy(5)).as_ref(),
            format!(
                "{p}state/acme/blog/alarms/000000000000005/chat/{}",
                "78".repeat(256)
            )
        );
    }
}

#[test]
fn move_keys_are_relative_to_the_prefix() {
    for prefix in ["", "p", "p/"] {
        let root = StateRoot::new(prefix, "acme", "blog");
        assert_eq!(
            wasmkeep_cluster::control::checked_move_key(&root, "chat", ESCAPED, "node-b").unwrap(),
            "state/acme/blog/moves/chat/526f6f6d203120c3a9/node-b"
        );
        assert_eq!(
            wasmkeep_cluster::control::checked_move_key(&root, "chat", &long(), "node-b").unwrap(),
            format!("state/acme/blog/moves/chat/{}/node-b", "78".repeat(256))
        );
    }
}

/// A key is built from the node's tenant, never the address's: an address
/// of another tenant is refused in every build, not given this tenant's
/// keys.
#[tokio::test]
#[should_panic(expected = "not of this node's tenant")]
async fn a_key_for_another_tenant_is_refused() {
    let other = ActorAddress::new("other", "chat", PLAIN).unwrap();
    let _ = node_on("").owner_key(&other);
}

#[test]
fn database_files_are_per_app_and_class() {
    let at = |tenant: &str| {
        Storage::new(
            StorageConfig::new("/data"),
            crate::state_dir(&StateRoot::new("p/", tenant, "blog")),
        )
    };
    let storage = at("acme");
    assert_eq!(
        storage.db_path("chat", PLAIN),
        std::path::Path::new("/data/state/acme/blog/actors/chat/room-1.db")
    );
    assert_eq!(
        at("Acme").db_path("chat", ESCAPED),
        std::path::Path::new("/data/state/%41cme/blog/actors/chat/%52oom%201%20%C3%A9.db")
    );
    assert_eq!(
        storage.db_path("chat", &long()),
        std::path::Path::new(&format!(
            "/data/state/acme/blog/actors/chat/{}.db",
            long_encoded()
        ))
    );
    assert_eq!(
        storage.scratch_dir(),
        std::path::Path::new("/data/state/acme/blog/.deleting")
    );
}

#[tokio::test]
async fn history_keys_carry_the_prefix() {
    use wasmkeep_cluster::replication::{SegmentId, snapshot_key};
    for (prefix, p) in [("", ""), ("p", "p/"), ("p/", "p/")] {
        let c = node_on(prefix);
        assert_eq!(
            c.history_key(&actor(PLAIN)),
            format!("{p}state/acme/blog/actors/chat/room-1")
        );
        assert_eq!(
            c.history_key(&actor(ESCAPED)),
            format!("{p}state/acme/blog/actors/chat/%52oom%201%20%C3%A9")
        );
        // The command line's view of the same folder (ADR 0028).
        for name in [PLAIN, ESCAPED, long().as_str()] {
            assert_eq!(
                format!(
                    "{p}{}",
                    crate::history_folder(&StateRoot::new("", "acme", "blog"), "chat", name)
                ),
                format!("{}/", c.history_key(&actor(name)))
            );
        }
        assert_eq!(
            c.history_key(&actor(&long())),
            format!("{p}state/acme/blog/actors/chat/{}", long_encoded())
        );
        let snapshot = snapshot_key(SegmentId {
            txid: 9,
            generation: 2,
        });
        assert_eq!(
            format!("{}/{snapshot}", c.history_key(&actor(PLAIN))),
            format!(
                "{p}state/acme/blog/actors/chat/room-1/snapshot/0000000000000009-0000000000000002.ltx"
            )
        );
    }
}

/// #621: the witness store's sweep reads a held segment back where its
/// uploaders wrote it, under every prefix: the actor's history folder,
/// then the segment's key. A mismatch would keep everything (the read
/// finds nothing), a silent no-op.
#[tokio::test]
async fn a_sweep_reads_a_segment_where_it_was_uploaded() {
    use wasmkeep_cluster::replication::{Segment, SegmentId, segment_key};
    let key = segment_key(&Segment {
        id: SegmentId {
            txid: 7,
            generation: 3,
        },
        parent_generation: 2,
    });
    for prefix in ["", "p", "p/"] {
        let c = node_on(prefix);
        let address = actor(PLAIN);
        let witness = super::witness_actor(&address).unwrap();
        let tail = super::witness_client::history_tail(&witness).unwrap();
        assert_eq!(
            c.witness_sweep_location(tail, &key),
            format!("{}/{key}", c.history_key(&address)),
            "prefix {prefix:?}"
        );
    }
    // A name the witness holds as a digest has no history key to read: the
    // sweep keeps it.
    let escaped = super::witness_actor(&actor(ESCAPED)).unwrap();
    assert_eq!(super::witness_client::history_tail(&escaped), None);
}

#[test]
fn a_listed_move_is_deleted_under_the_key_it_was_listed_at() {
    let listed = "state/other/shop/moves/chat/526f6f6d203120c3a9/node-b".to_owned();
    let (control, _) = wasmkeep_cluster::control::parse(&[(listed.clone(), 5)], 5);
    assert_eq!(control.moves[0].key(), listed);
}

/// The two reads of an ownership record this node sends to its store
/// itself find it under every prefix.
#[tokio::test]
async fn an_ownership_record_is_read_under_the_prefix() {
    use object_store::ObjectStoreExt as _;
    use wasmkeep_cluster::node_lease::OwnerRecord;
    use wasmkeep_cluster::recorded_head::RecordedHead;
    for (prefix, p) in [("", ""), ("p", "p/"), ("p/q", "p/q/")] {
        let c = node_on(prefix);
        c.owners.set_recorded_head(true);
        let record = OwnerRecord {
            holder: None,
            generation: 3,
            recorded: Some(RecordedHead {
                idle_since_ms: Some(1_234),
                ..RecordedHead::UNKNOWN
            }),
        };
        let key = format!("{p}state/acme/blog/owners/chat/room-1");
        c.store
            .put(&StorePath::from(key), record.encode().into())
            .await
            .unwrap();
        let listed = c
            .owner_record_listed(&actor(PLAIN))
            .await
            .unwrap()
            .map(|(l, _)| l);
        let version = listed.as_ref().unwrap().version.clone();
        assert_eq!(
            listed.map(|l| l.idle_origin_ms()),
            Some(1_234),
            "{prefix:?}"
        );
        // Read only for an actor judged, or refused, here.
        assert_eq!(c.carried_idle_since(&actor(PLAIN), &version).await, None);
        c.note_judged(&actor(PLAIN));
        assert_eq!(
            c.carried_idle_since(&actor(PLAIN), &version).await,
            Some(1_234),
            "{prefix:?}"
        );
    }
}

/// A runtime of `process` whose lease begins now, with nothing of it in the background.
fn runtime_in(
    process: &Arc<super::process::NodeProcess>,
    store: &Arc<dyn ObjectStore>,
    id: &str,
) -> Arc<Cluster> {
    let mut config = ClusterConfig::over_one_client(id, format!("http://{id}"), Arc::clone(store));
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 100).unwrap();
    config.process = Some(Arc::clone(process));
    let cluster = Cluster::new(&config, &StateRoot::new("", "t", id)).unwrap();
    begins(&cluster);
    cluster
}

/// Its lease is valid from now on, as after a write of it.
fn begins(cluster: &Cluster) {
    let _ = cluster
        .validity
        .publish(Some(crate::cluster::now().plus(60_000)));
    let since = (cluster.validity.epoch(), std::time::Instant::now());
    *cluster.lease_since.lock().unwrap() = Some(since);
}

/// What node `id` of the app of `of` says: it saw the app stand so.
fn says(of: &Cluster, id: &str, used: &str) -> NodeInfo {
    let line = format!("sealed-state keys=0 seen=0:0:{used}");
    NodeInfo {
        app: of.serves.clone(),
        written_at_ms: now_ms(),
        lease: Some(wasmkeep_cluster::node_lease::NodeState::Live),
        sealed_state: wasmkeep_cluster::sealed_state::SealedState::parse(&line),
        ..super::tests::node_info(id)
    }
}

fn read_now(cluster: &Cluster, nodes: Vec<NodeInfo>) {
    use super::process::{HeartbeatRead, Heartbeats};
    let found = |n: NodeInfo| (n.id.clone(), HeartbeatRead::Found(Box::new(n)));
    let read = Heartbeats::Read(nodes.into_iter().map(found).collect());
    cluster.apply_heartbeats(read, std::time::Instant::now());
}

/// ADR 0051, section 9: from the moment on at which a heartbeat is read that saw the app
/// encrypted, this node writes nothing in the clear. And without its lease it reads nothing
/// that would count once it has it again.
#[tokio::test]
async fn a_heartbeat_that_is_read_counts_at_once_and_nothing_does_without_a_lease() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let a = runtime_in(&super::process::NodeProcess::new(), &store, "a");
    let _ = a.validity.publish(None);
    let without = a.sealing_gate(a.validity.epoch()).await;
    assert!(
        matches!(without, Err(OwnershipError::Unavailable(_))),
        "{without:?}"
    );
    assert_eq!(a.sealing().encrypts(), None);

    begins(&a);
    a.sealing_gate(a.validity.epoch()).await.unwrap();
    assert_eq!(a.sealing().encrypts(), Some(false));
    read_now(&a, vec![says(&a, "b", "unused")]);
    assert_eq!(a.sealing().encrypts(), Some(false));
    read_now(&a, vec![says(&a, "b", "sealed")]);
    assert_eq!(a.sealing().encrypts(), None);
}

/// When the view of the other nodes is of this lease epoch: once all nodes that there are were
/// listed since the lease was back, and that listing is in this runtime's view. To read each
/// node that it knows of is not enough: one of them may have been replaced.
#[tokio::test]
async fn a_view_is_of_a_lease_epoch_once_all_nodes_were_listed_in_it() {
    use super::process::Heartbeats;
    use wasmkeep_cluster::sealed_state::standing::Since;
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let before = std::time::Instant::now();
    let process = super::process::NodeProcess::new();
    let a = runtime_in(&process, &store, "a");
    let other = runtime_in(&process, &store, "o");
    let since = |c: &Cluster| c.seen_by_peers().since;
    let all = |c: &Cluster| ["a", "b", "o"].map(|id| says(c, id, "unused")).to_vec();
    let list = |c: &Cluster, issued| c.apply_heartbeats(Heartbeats::Listed(all(c)), issued);
    assert_eq!(since(&a), Since::Unknown, "nothing was read");
    list(&a, before);
    assert_eq!(since(&a), Since::Unknown, "listed before it had its lease");
    list(&a, std::time::Instant::now());
    assert_eq!(since(&a), Since::Lease);
    // The other runtime is in no round yet: what was listed is not in its view.
    assert_eq!(since(&other), Since::Unknown);
    // What is read after it takes nothing back.
    read_now(&a, all(&a));
    assert_eq!(since(&a), Since::Lease);

    begins(&a);
    assert_eq!(since(&a), Since::Unknown, "listed before");
    read_now(&a, all(&a));
    assert_eq!(since(&a), Since::Unknown, "each that it knows, and not all");
    assert!(a.hears_since(Since::Lease).await);
    assert_eq!(since(&a), Since::Lease);
    // A new epoch whose lease was not acknowledged yet: nothing is of it.
    let _ = a.validity.publish(None);
    a.validity.invalidate();
    assert_eq!(since(&a), Since::Unknown);
}

/// X knows node y. While X stood still z took y's place, and saw the app encrypted. Line and
/// floor were put back, so nothing else says so: X lists all nodes before it writes.
#[tokio::test]
async fn a_node_that_took_anothers_place_is_heard_too() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let x = runtime_in(&super::process::NodeProcess::new(), &store, "x");
    let put = async |n: NodeInfo| {
        let at = StorePath::from(format!("nodes/{}", n.id));
        let lease = format!("wasmkeep-node 3\nlive f00d\n{}\n", n.written_at_ms);
        let body = [lease.into_bytes(), n.payload()].concat();
        store.put(&at, body.into()).await.unwrap();
    };
    // It never saw a line: there was none.
    let y = |x: &Cluster| NodeInfo {
        sealed_state: None,
        ..says(x, "y", "unused")
    };
    put(y(&x)).await;
    x.sealing_gate(x.validity.epoch()).await.unwrap();
    assert_eq!(x.sealing().encrypts(), Some(false));

    put(says(&x, "z", "sealed")).await;
    x.validity.invalidate();
    begins(&x);
    // The rounds read y again.
    read_now(&x, vec![y(&x)]);
    let gate = x.sealing_gate(x.validity.epoch()).await;
    assert!(matches!(gate, Err(OwnershipError::Refused(_))), "{gate:?}");
}

/// The heartbeat that goes out with a new lease is made before the node looked in that epoch, and
/// is believed for a while, also if the node ends right after: it bears no line out for another.
#[tokio::test]
async fn a_heartbeat_bears_a_line_out_only_once_the_node_looked_in_its_epoch() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let secret = crate::secrets::SecretsKey::generate().unwrap();
    let keys = crate::state_keys::StateKeys::new(Arc::clone(&store), "", "t", "x");
    keys.first(std::slice::from_ref(&secret)).await.unwrap();
    let mut config = ClusterConfig::over_one_client("x", "http://x", Arc::clone(&store));
    config.lease = LeaseConfig::new(10_800_000, 5_000, 2_000, 100).unwrap();
    config.sealing.secrets = vec![secret];
    let x = Cluster::new(&config, &StateRoot::new("", "t", "x")).unwrap();
    let serves = || {
        let body = [
            b"wasmkeep-node 3\nlive f00d\n1\n".to_vec(),
            x.membership.lease_payload(),
        ];
        let said = NodeInfo::decode(&body.concat()).unwrap().sealed_state;
        said.unwrap().serves_by().is_some()
    };
    assert!(!serves(), "it has no lease");
    begins(&x);
    assert!(!serves(), "it did not look");
    x.sealing_gate(x.validity.epoch()).await.unwrap();
    assert_eq!(x.sealing().encrypts(), Some(false));
    assert!(serves());

    x.validity.invalidate();
    assert!(!serves(), "its lease is over");
    begins(&x);
    assert!(!serves(), "a new epoch");
    x.sealing_gate(x.validity.epoch()).await.unwrap();
    assert!(serves());
}
