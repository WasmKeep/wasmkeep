//! A client of a big room is disconnected while a deploy goes from node to node: the room's
//! classes of a released version (0.21.0, which disconnects nobody) beside this one's.
//! `scripts/released-room.sh TAG` builds the released ones and runs this.
use super::*;
use futures_util::StreamExt as _;
use tokio_tungstenite::tungstenite::Message;
use wasmkeep_server::apps::{Changes, FrontChange};

const ROOM: [&str; 4] = ["room", "pusher", "edge", "relay"];

/// The app's classes: the room's as `room`, and its directory.
fn classes(room: &[u8]) -> Vec<(String, Vec<u8>)> {
    let directory = guests::build_guest(
        "../../examples/sharded-kv/directory",
        "sharded_kv_directory",
    );
    let mut all: Vec<_> = ROOM.map(|c| (c.to_owned(), room.to_vec())).into();
    all.push(("directory".into(), directory));
    all
}

/// The new version at this node alone, as after a deploy that the other has not heard of.
fn takes(node: &Node, room: &[u8], front: &[u8]) {
    let runtime = node.service.runtime();
    let classes: Vec<_> = classes(room)
        .into_iter()
        .map(|(name, wasm)| (name, runtime.compile(&wasm).unwrap(), wasm))
        .collect();
    let front = wasmkeep_server::DeployedFront {
        component: runtime.compile(front).unwrap(),
        config: Default::default(),
        requires: Default::default(),
    };
    node.service
        .apply_deployed(
            2,
            &classes,
            &Default::default(),
            &Default::default(),
            &Default::default(),
            &Default::default(),
            &Default::default(),
            &Default::default(),
            Some(&front),
            &Default::default(),
        )
        .unwrap();
}

/// The first answer that is one of the room's, and not of a node that cannot run it now.
async fn disconnect(node: &Node) -> (u16, String) {
    let route = "/r6/disconnect?room=quiet&c=ann";
    let begun = std::time::Instant::now();
    loop {
        let r = send_runnable(node.addr, "GET", route, "").await;
        let known = r.status == 200 || r.body.contains("before 0.22");
        if known || begun.elapsed() > Duration::from_secs(20) {
            return (r.status, r.body.trim().to_owned());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_edge_of_the_released_version_is_an_error_and_never_a_zero() {
    let Some(released) = skips::var("WASMKEEP_RELEASED_ROOM") else {
        return;
    };
    let old = std::fs::read(&released).unwrap();
    let new = guests::build_guest("../../examples/patterns/big-room", "patterns_big_room");
    let front = guests::build_guest("tests/guests/room-scaling-front", "room_scaling_front");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(store.clone(), "", "default", "shop");
    let changes = Changes {
        front: FrontChange::Set(front.clone()),
        classes: Some(classes(&old)),
        ..Changes::default()
    };
    app.deploy_changes(&deploy_runtime(), changes)
        .await
        .unwrap();

    // One node, so all of the room is on it, with its client.
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let b = super::front_deploys::front_app_node("b", db.path(), &store, None).await;
    // A node that starts, or an actor on its way, says 503 for a moment.
    let publish = async |node: &Node| {
        let begun = std::time::Instant::now();
        loop {
            let r = send(node.addr, "GET", "/r6/publish?room=quiet", "").await;
            if r.status == 200 {
                break r.body.trim().parse::<u64>().unwrap();
            }
            assert!(begun.elapsed().as_secs() < 20, "{} {}", r.status, r.body);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    publish(&b).await;
    let url = format!("ws://{}/r6/join?room=quiet&c=ann&n=1", b.addr);
    let begun = std::time::Instant::now();
    let mut ann = loop {
        match tokio_tungstenite::connect_async(&url).await {
            Ok((ann, _)) => break ann,
            Err(e) => assert!(begun.elapsed().as_secs() < 20, "{e}"),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let reads = async |ann: &mut tokio_tungstenite::WebSocketStream<_>, n: u64| {
        let number = format!(r#""n":{n},"#);
        let frames = async {
            loop {
                let frame = ann.next().await.unwrap().unwrap();
                assert!(!frame.is_close(), "closed before {n}: {frame}");
                if frame.to_string().contains(&number) && frame.to_string().contains(r#""m":"#) {
                    break;
                }
            }
        };
        let heard = tokio::time::timeout(Duration::from_secs(20), frames).await;
        heard.unwrap_or_else(|_| panic!("ann does not read {n}"));
    };
    reads(&mut ann, publish(&b).await).await;

    // The front may be new before the classes are.
    let (status, said) = disconnect(&b).await;
    assert!(
        status != 200 && said.contains("pusher is from an SDK before 0.22"),
        "{status} {said}"
    );

    // The other node has the new version, and the pusher goes there.
    let a = super::front_deploys::front_app_node("a", da.path(), &store, None).await;
    settle().await;
    takes(&a, &new, &front);
    let root = wasmkeep_cluster::state_root::StateRoot::new("", "default", "shop");
    let key = wasmkeep_cluster::control::checked_move_key(&root, "pusher", "quiet", "a").unwrap();
    let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(Arc::clone(&store), "");
    wasmkeep_cluster::control::write_move(&keys, &key)
        .await
        .unwrap();
    announce_intent(&store).await;
    let key = object_store::path::Path::from(key);
    eventually("the pusher moved", async || {
        use object_store::ObjectStoreExt as _;
        matches!(
            store.head(&key).await,
            Err(object_store::Error::NotFound { .. })
        )
    })
    .await;
    let (status, said) = disconnect(&a).await;
    assert!(
        status != 200 && said.contains("edge/quiet") && said.contains("before 0.22"),
        "{status} {said}"
    );
    // Nobody was told that ann is out while she reads on: at the old edge, from the new pusher.
    reads(&mut ann, publish(&a).await).await;

    // The deploy arrives at the other node: now it is done, and it says so.
    takes(&b, &new, &front);
    let (status, said) = disconnect(&a).await;
    assert_eq!(status, 200, "{said}");
    let counts: Vec<u32> = said.split(',').map(|n| n.parse().unwrap()).collect();
    let end = async {
        loop {
            if let Message::Close(Some(close)) = ann.next().await.unwrap().unwrap() {
                break u16::from(close.code);
            }
        }
    };
    let code = tokio::time::timeout(Duration::from_secs(20), end).await;
    // An edge that woke with the new class does not know who its sockets are: it sends them
    // through the front once more.
    match (code.expect("ann is still connected"), &counts[..]) {
        (4403, [1, 0]) | (4801, [0, 1]) => {}
        (code, counts) => panic!("closed with {code}, counted {counts:?}"),
    }
}
