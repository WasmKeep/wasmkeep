//! What a command asks the nodes through the bucket (`wasmkeep_server::asks`).
use super::app_delete::{app_node_following, app_ref};
use super::*;
use wasmkeep_cluster::control::{self, Keys as _};
use wasmkeep_cluster::object_store::ObjectStoreBucket;
use wasmkeep_server::asks::{self, Answer, Ask, Call, Called};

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
    let _a = app_node_following("node-a", dirs[0].path(), &store)
        .await
        .unwrap();
    let _b = app_node_following("node-b", dirs[1].path(), &store)
        .await
        .unwrap();

    let keys = ObjectStoreBucket::new(Arc::clone(&store), String::new());
    let root = wasmkeep_server::StateRoot::new("", "default", "shop");
    let ask = async |deploy: u64, within_ms: u64, op: &str| -> Vec<Option<Called>> {
        let key = asks::key(&root, &control::new_ordered_request_id());
        let ask = Ask {
            run: "test".into(),
            deploy,
            within_ms,
            call: Call {
                map: "users".into(),
                op: op.into(),
                body: b"hello".to_vec(),
            },
        };
        keys.create_request(&key, ask.encode()).await.unwrap();
        control::announce(&keys, &key).await.unwrap();
        let answer = async |node: &str| -> Option<Called> {
            let begun = std::time::Instant::now();
            loop {
                let key = asks::answer_key(&key, node);
                if let Some(body) = keys.get_body(&key).await.unwrap() {
                    let answer = Answer::decode(&body).unwrap();
                    assert_eq!(answer.deploy, 1);
                    return answer.called;
                }
                assert!(begun.elapsed().as_secs() < 30, "{node} did not answer");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        let answers = vec![answer("node-a").await, answer("node-b").await];
        for (key, _) in keys.list_keys(&asks::folder(&root)).await.unwrap() {
            keys.delete(&key).await.unwrap();
        }
        answers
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
    // A call that a node does not know: a repair is one, for now.
    let Called::Failed(why) = the_call(ask(deploy, 60_000, "repair").await) else {
        panic!("it was made");
    };
    assert!(why.contains("knows no call \"repair\""), "{why}");
    let Called::Failed(why) = the_call(ask(deploy, 0, "check").await) else {
        panic!("it was made late");
    };
    assert!(why.contains("too late"), "{why}");
    for other in [deploy - 1, deploy + 1] {
        assert_eq!(ask(other, 60_000, "check").await, [None, None]);
    }
}
