//! What a command asks the nodes through the bucket (`wasmkeep_server::asks`).
use super::app_delete::{app_node_following, app_ref};
use super::*;
use wasmkeep_cluster::control::{self, Keys as _};
use wasmkeep_cluster::object_store::ObjectStoreBucket;
use wasmkeep_server::asks::{self, Answer, Ask, Call, Called};

/// Files the request, and gives what these nodes answer.
async fn answers(
    keys: &ObjectStoreBucket,
    root: &wasmkeep_server::StateRoot,
    ask: &Ask,
    nodes: &[&str],
) -> Vec<Answer> {
    let key = asks::key(root, &control::new_ordered_request_id());
    keys.create_request(&key, ask.encode()).await.unwrap();
    control::announce(keys, &key).await.unwrap();
    let mut answers = Vec::new();
    for node in nodes {
        let begun = std::time::Instant::now();
        let key = asks::answer_key(&key, node);
        loop {
            if let Some(body) = keys.get_body(&key).await.unwrap() {
                answers.push(Answer::decode(&body).unwrap());
                break;
            }
            assert!(begun.elapsed().as_secs() < 30, "{node} did not answer");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    for (key, _) in keys.list_keys(&asks::folder(root)).await.unwrap() {
        keys.delete(&key).await.unwrap();
    }
    answers
}

/// In an app without an actor yet: the first one is the operator that is called.
///
/// Every node answers with the deploy that it runs, and one of them makes the call: not
/// for another deploy, nor once the time that the request gives has passed.
#[tokio::test(flavor = "multi_thread")]
async fn every_node_answers_a_command_and_one_makes_its_call() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = app_ref(&store);
    let rt = Runtime::new(&RuntimeConfig::default()).unwrap();
    let classes = vec![("operator".to_owned(), test_actor_wasm().to_vec())];
    let deploy = app.deploy(&rt, classes).await.unwrap().seq;
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let (a, _follow_a) = app_node_following("node-a", dirs[0].path(), &store)
        .await
        .unwrap();
    let (b, _follow_b) = app_node_following("node-b", dirs[1].path(), &store)
        .await
        .unwrap();

    let keys = ObjectStoreBucket::new(Arc::clone(&store), String::new());
    let root = wasmkeep_server::StateRoot::new("", "default", "shop");
    let ask = async |deploy: u64, within_ms: u64, op: &str| -> Vec<Option<Called>> {
        let call = Call {
            map: "users".into(),
            op: op.into(),
            body: b"hello".to_vec(),
        };
        let ask = Ask {
            run: "test".into(),
            deploy,
            within_ms,
            held: Vec::new(),
            call: Some(call),
        };
        // A node calls no actor before it has looked for its app's tombstone, which it does
        // after its start, and again once its lease had run out.
        for node in [&a, &b] {
            eventually("the node is ready", async || {
                send(node.addr, "GET", "/_wasmkeep/ready", "").await.status == 200
            })
            .await;
        }
        let answers = answers(&keys, &root, &ask, &["node-a", "node-b"]).await;
        assert!(answers.iter().all(|a| a.deploy == 1 && a.settled.is_none()));
        answers.into_iter().map(|a| a.called).collect()
    };
    let the_call = |answers: Vec<Option<Called>>| -> Called {
        let mut called = answers.into_iter().flatten();
        let first = called.next().expect("no node made the call");
        assert_eq!(called.next(), None, "two nodes made it");
        first
    };
    // The operator's answer, whatever it is: this one is no operator.
    let called = the_call(ask(deploy, 60_000, "check").await);
    assert!(matches!(called, Called::Answered(..)), "{called:?}");
    let Called::Failed(why) = the_call(ask(deploy, 60_000, "clear-aside").await) else {
        panic!("it was made");
    };
    assert!(why.contains("knows no call \"clear-aside\""), "{why}");
    let Called::Failed(why) = the_call(ask(deploy, 0, "check").await) else {
        panic!("it was made late");
    };
    assert!(why.contains("too late"), "{why}");
    for other in [deploy - 1, deploy + 1] {
        assert_eq!(ask(other, 60_000, "check").await, [None, None]);
    }
}

/// A node says that nothing of before a hold runs on it only once that is so: an event
/// that began before runs to its end without the hold, also after the node has taken the
/// deploy over.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_has_settled_once_the_events_of_before_the_hold_have_ended() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = app_ref(&store);
    let rt = Runtime::new(&RuntimeConfig::default()).unwrap();
    let wasm = test_actor_wasm().to_vec();
    let classes = vec![("t".to_owned(), wasm.clone()), ("other".to_owned(), wasm)];
    app.deploy(&rt, classes).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (node, _follow) = app_node_following("node-a", dir.path(), &store)
        .await
        .unwrap();

    let addr = node.addr;
    for class in ["t", "other"] {
        let r = send_runnable(addr, "POST", &format!("/actor/{class}/x/plain"), "").await;
        assert_eq!(r.status, 200, "{}", r.body);
    }
    let slow = |path: &'static str| {
        tokio::spawn(async move {
            let r = send(addr, "POST", path, "").await;
            assert_eq!(r.status, 200, "{path}: {}", r.body);
        })
    };
    let of_the_class = slow("/actor/t/x/sleep?ms=16000");
    let of_another = slow("/actor/other/x/sleep?ms=28000");
    tokio::time::sleep(Duration::from_secs(1)).await;
    let hold = wasmkeep_server::env::parse("WASMKEEP_SHARD_HOLD=users,orders\n").unwrap();
    let held = wasmkeep_server::apps::Changes {
        config: vec![("t".to_owned(), Some(hold))],
        ..Default::default()
    };
    let deploy = app.deploy_changes(&rt, held).await.unwrap().current.seq;
    runs_deploy(&node.service, deploy).await;
    assert!(
        !of_the_class.is_finished(),
        "the node took the deploy too late to tell"
    );

    let keys = ObjectStoreBucket::new(Arc::clone(&store), String::new());
    let root = wasmkeep_server::StateRoot::new("", "default", "shop");
    let settled = async |deploy: u64, held: &[&str]| -> Result<(), String> {
        let ask = Ask {
            run: "test".into(),
            deploy,
            within_ms: 60_000,
            held: held.iter().map(|m| (*m).to_owned()).collect(),
            call: None,
        };
        let [answer] = &answers(&keys, &root, &ask, &["node-a"]).await[..] else {
            panic!("one node");
        };
        answer.settled.clone().unwrap()
    };
    assert_eq!(settled(deploy, &["t/users", "t/orders"]).await, Ok(()));
    assert!(
        of_the_class.is_finished(),
        "it answered before that event had ended"
    );
    of_the_class.await.unwrap();
    assert!(!of_another.is_finished(), "of no matter here");
    // A map that is not held, a class that is not here, another deploy.
    let why = settled(deploy, &["t/users", "t/carts"]).await.unwrap_err();
    assert!(why.contains("without the hold of carts"), "{why}");
    assert_eq!(settled(deploy, &["gone/users"]).await, Ok(()));
    for other in [deploy - 1, deploy + 1] {
        let why = settled(other, &["t/users"]).await.unwrap_err();
        assert!(why.contains("another deploy"), "{why}");
    }
    // Whoever has looked at a version deploys on that one alone; and what it lifts is said.
    let lift = |only_on| wasmkeep_server::apps::Changes {
        config: vec![("t".to_owned(), None)],
        lift_hold: ["t/users".to_owned(), "t/orders".to_owned()].into(),
        only_on: Some(only_on),
        ..Default::default()
    };
    let refused = app.deploy_changes(&rt, lift(deploy - 1)).await;
    let refused = refused.err().unwrap();
    assert!(matches!(
        refused,
        wasmkeep_server::apps::DeployError::Conflict
    ));
    assert_eq!(app.current().await.unwrap().unwrap().seq, deploy);
    let done = app.deploy_changes(&rt, lift(deploy)).await.unwrap();
    let said = app.lifted_holds(&done.current.version).await.unwrap();
    assert_eq!(said.as_deref(), Some("t: orders, users\n"));
}
