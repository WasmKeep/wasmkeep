//! What a command asks the nodes through the bucket (`wasmkeep_server::asks`).
use super::app_delete::{app_node_following, app_ref};
use super::*;
use wasmkeep_cluster::control::{self, Keys as _};
use wasmkeep_cluster::object_store::ObjectStoreBucket;
use wasmkeep_server::asks::{self, Answer, Ask, Asker, Call, Called, Carried, JobCall, Terms};

/// Files the request, and gives what these nodes answer.
pub(super) async fn answers(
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
    let map = |op: &str| Call::Map {
        map: "users".into(),
        op: op.into(),
        body: b"hello".to_vec(),
    };
    let ask = async |deploy: u64, within_ms: u64, call: Call| -> Vec<Option<Called>> {
        let ask = Ask {
            run: "test".into(),
            deploy,
            within_ms,
            held: Vec::new(),
            call: Some(Carried::Plain(call)),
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
        let plain = |called| match called {
            Carried::Plain(called) => called,
            Carried::Sealed(_) => panic!("the app is not encrypted"),
        };
        let called = answers.into_iter().map(|a| a.called.map(plain));
        called.collect()
    };
    let the_call = |answers: Vec<Option<Called>>| -> Called {
        let mut called = answers.into_iter().flatten();
        let first = called.next().expect("no node made the call");
        assert_eq!(called.next(), None, "two nodes made it");
        first
    };
    // The operator's answer, whatever it is: this one is no operator.
    let called = the_call(ask(deploy, 60_000, map("check")).await);
    assert!(matches!(called, Called::Answered(..)), "{called:?}");
    let Called::Failed(why) = the_call(ask(deploy, 60_000, map("clear-aside")).await) else {
        panic!("it was made");
    };
    assert!(why.contains("knows no call \"clear-aside\""), "{why}");
    let Called::Failed(why) = the_call(ask(deploy, 0, map("check")).await) else {
        panic!("it was made late");
    };
    assert!(why.contains("too late"), "{why}");
    let job = || {
        Call::Job(JobCall::Show {
            name: "nightly".into(),
        })
    };
    for within in [0, 60_000] {
        let called = ask(deploy, within, job()).await;
        if wasmkeep_cluster::membership::RUNS_JOBS {
            // Versioned empty apps install the scheduler too. Exactly one
            // eligible node claims the request, even for an absent job.
            let Called::Failed(why) = the_call(called) else {
                panic!("there is no nightly job");
            };
            if within == 0 {
                assert!(why.contains("too late"), "{why}");
            } else {
                assert_eq!(why, "missing job");
            }
        } else {
            let unsupported = Some(Called::Failed(
                "this service does not run scheduled jobs".into(),
            ));
            assert_eq!(called, [unsupported.clone(), unsupported]);
        }
    }
    for other in [deploy - 1, deploy + 1] {
        assert_eq!(ask(other, 60_000, map("check")).await, [None, None]);
        assert_eq!(ask(other, 60_000, job()).await, [None, None]);
    }
    assert!(
        keys.list_keys(&asks::folder(&root))
            .await
            .unwrap()
            .is_empty()
    );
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
    let both = || ["t", "other"].map(|class| node.service.busy_for_tests(class, "x"));
    eventually("the two writes have ended", async || both() == [false; 2]).await;
    let slow = |path: &'static str| {
        tokio::spawn(async move {
            let r = send(addr, "POST", path, "").await;
            assert_eq!(r.status, 200, "{path}: {}", r.body);
        })
    };
    let of_the_class = slow("/actor/t/x/sleep?ms=16000");
    let of_another = slow("/actor/other/x/sleep?ms=28000");
    eventually("both requests are under way", async || both() == [true; 2]).await;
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

/// The app is encrypted: its nodes make no call that came in the clear, and say so. One that
/// is sealed is made by one of them, and its answer is sealed; under a data key that the app
/// takes no more it is not made. Nothing of either is in the bucket in the clear.
#[tokio::test(flavor = "multi_thread")]
async fn the_nodes_of_an_encrypted_app_are_asked_and_answer_sealed() {
    use super::prefixed::PREFIX;
    use super::sealed_app::seal_line;
    use super::sealed_state::{root, said, whole};
    use wasmkeep_server::SealingConfig;
    use wasmkeep_server::secrets::SecretsKey;
    use wasmkeep_server::state_keys::{Current, Use};
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let rt = Runtime::new(&RuntimeConfig::default()).unwrap();
    let classes = vec![("operator".to_owned(), test_actor_wasm().to_vec())];
    let deploy = app_ref(&store).deploy(&rt, classes).await.unwrap().seq;
    let secret = SecretsKey::generate().unwrap();
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let node = async |id: &str, dir: &tempfile::TempDir| {
        let started = super::app_delete::app_node_adjusted(id, dir.path(), &store, |cluster| {
            cluster.sealing = SealingConfig {
                secrets: vec![secret.clone()],
                on: true,
                serves: true,
                reseals: false,
                ..SealingConfig::default()
            };
        });
        started.await.unwrap()
    };
    let _a = node("node-a", &dirs[0]).await;
    let _b = node("node-b", &dirs[1]).await;
    let keys = ObjectStoreBucket::new(Arc::clone(&store), String::new());
    let at = wasmkeep_server::StateRoot::new("", "default", "shop");
    let row = "alice@example.org";
    let call = || Call::Map {
        map: "users".into(),
        op: "check".into(),
        body: row.into(),
    };
    // Each answer with whether it is sealed; and that no object has the row in the clear.
    let ask =
        async |key: &str, call: Carried<Call>, hidden: bool| -> Vec<Option<Carried<Called>>> {
            let ask = Ask {
                run: "test".into(),
                deploy,
                within_ms: 60_000,
                held: Vec::new(),
                call: Some(call),
            };
            keys.create_request(key, ask.encode()).await.unwrap();
            control::announce(&keys, key).await.unwrap();
            let mut answers = Vec::new();
            for node in ["node-a", "node-b"] {
                let answer = asks::answer_key(key, node);
                let begun = std::time::Instant::now();
                let body = loop {
                    if let Some(body) = keys.get_body(&answer).await.unwrap() {
                        break body;
                    }
                    assert!(begun.elapsed().as_secs() < 30, "{node} did not answer");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                };
                answers.push(Answer::decode(&body).unwrap().called);
            }
            for (key, _) in keys.list_keys(&asks::folder(&at)).await.unwrap() {
                let body = keys.get_body(&key).await.unwrap().unwrap();
                let body = String::from_utf8(body).unwrap();
                let shows = body.contains(row) || body.contains(&asks::hex(row.as_bytes()));
                assert!(!(hidden && shows), "{key}: {body}");
                keys.delete(&key).await.unwrap();
            }
            answers
        };
    let key = || asks::key(&at, &control::new_ordered_request_id());
    let state = whole(&store);
    let asker = Asker::new(&state, &root("shop"), vec![secret.clone()]);
    let terms = Terms {
        deploy,
        within_ms: 60_000,
    };
    let before = asker.carry(&key(), call(), terms).await.unwrap();
    assert_eq!(before, Carried::Plain(call()));
    let called = ask(&key(), before, false).await;
    assert_eq!(called.iter().flatten().count(), 1, "one makes it");

    let line = seal_line(&state, &root("shop"), &secret, Use::Sealed).await;
    let seals = async |number: u64| {
        wasmkeep_server::apps::announce_change(state.as_ref(), PREFIX, "default", "shop")
            .await
            .unwrap();
        for node in ["node-a", "node-b"] {
            eventually("it seals", async || {
                said(&store, node)
                    .await
                    .is_some_and(|s| s.seals == Some(number))
            })
            .await;
        }
    };
    seals(0).await;
    for called in ask(&key(), Carried::Plain(call()), false).await {
        let Some(Carried::Plain(Called::Failed(why))) = called else {
            panic!("{called:?}");
        };
        assert!(why.contains("run the command again"), "{why}");
    }

    let made = async |of: &str, call: Call| {
        let sealed = asker.carry(of, call, terms).await.unwrap();
        assert!(matches!(sealed, Carried::Sealed(_)));
        let called = ask(of, sealed.clone(), true).await;
        let nodes = ["node-a", "node-b"].into_iter().zip(called);
        let mut made = nodes.filter_map(|(node, called)| Some((node, called?)));
        let (node, called) = made.next().expect("no node made the call");
        assert!(made.next().is_none(), "two nodes made it");
        assert!(matches!(called, Carried::Sealed(_)), "{called:?}");
        asker.read(of, node, &sealed, called).await
    };
    let said = made(&key(), call()).await;
    assert!(matches!(said, Called::Answered(..)), "{said:?}");
    // The same sealed envelope carries a manual id, without interpreting it
    // as a map or actor call. Empty versioned apps have no nightly job.
    let job = Call::Job(JobCall::Run {
        name: "nightly".into(),
        request_id: row.into(),
    });
    let job_key = key();
    let carried = asker.carry(&job_key, job, terms).await.unwrap();
    let replies = ask(&job_key, carried.clone(), true).await;
    let mut decoded = Vec::new();
    for (node, reply) in ["node-a", "node-b"].into_iter().zip(replies) {
        let Some(reply) = reply else { continue };
        assert!(
            matches!(reply, Carried::Sealed(_)),
            "job failure must be sealed"
        );
        decoded.push(asker.read(&job_key, node, &carried, reply).await);
    }
    if wasmkeep_cluster::membership::RUNS_JOBS {
        assert_eq!(decoded, [Called::Failed("missing job".into())]);
    } else {
        let unsupported = Called::Failed("this service does not run scheduled jobs".into());
        assert_eq!(decoded, [unsupported.clone(), unsupported]);
    }
    // One that was sealed for another deploy, and one that is put back later than its id
    // says: neither is made, though each opens.
    let changed = key();
    let other_deploy = Terms {
        deploy: deploy + 1,
        ..terms
    };
    let earlier = format!("{}{:011x}{}", asks::folder(&at), 1_000_000_u64, "abcde");
    for (key, terms) in [(changed, other_deploy), (earlier, terms)] {
        let sealed = asker.carry(&key, call(), terms).await.unwrap();
        for called in ask(&key, sealed, true).await {
            let Some(Carried::Plain(Called::Failed(why))) = called else {
                panic!("{called:?}");
            };
            assert!(why.contains("was put back"), "{why}");
        }
    }
    // One request under the id of another: no node takes it for its own.
    let (one, other) = (key(), key());
    let moved = asker.carry(&one, call(), terms).await.unwrap();
    for called in ask(&other, moved.clone(), true).await {
        assert!(matches!(called, Some(Carried::Plain(Called::Failed(_)))));
    }

    // After the end of a rotation, one from before.
    let secrets = std::slice::from_ref(&secret);
    line.rotate(secrets, 0).await.unwrap();
    let stands = |oldest| Current {
        number: 1,
        oldest,
        used: Use::Sealed,
        files: None,
        turn: wasmkeep_server::state_keys::Turn::default(),
    };
    line.advance(secrets, stands(0), stands(1)).await.unwrap();
    seals(1).await;
    for called in ask(&one, moved, true).await {
        let Some(Carried::Plain(Called::Failed(why))) = called else {
            panic!("{called:?}");
        };
        assert!(why.contains("rotated since"), "{why}");
    }
    assert!(matches!(made(&key(), call()).await, Called::Answered(..)));
}

/// `serve --actor` uses the unversioned constructor even in a jobs-capable
/// build. It must leave the job claim alone and report unsupported.
#[tokio::test(flavor = "multi_thread")]
async fn an_unversioned_node_still_refuses_job_commands() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let deploy = app_ref(&store)
        .deploy(
            &deploy_runtime(),
            vec![("operator".into(), test_actor_wasm().to_vec())],
        )
        .await
        .unwrap()
        .seq;
    let dir = tempfile::tempdir().unwrap();
    let node = node_configured(
        "unversioned",
        dir.path(),
        &store,
        Duration::from_secs(30),
        &["operator"],
        test_actor_wasm(),
        Duration::from_secs(30),
        "",
        |config| {
            config.cluster.as_mut().unwrap().app = "default/shop".into();
            config.deploy_seq = deploy;
        },
    )
    .await;
    eventually("the unversioned node is ready", async || {
        send(node.addr, "GET", "/_wasmkeep/ready", "").await.status == 200
    })
    .await;
    let keys = ObjectStoreBucket::new(Arc::clone(&store), String::new());
    let root = wasmkeep_server::StateRoot::new("", "default", "shop");
    let ask = Ask {
        run: "unversioned-job-refusal".into(),
        deploy,
        within_ms: 60_000,
        held: Vec::new(),
        call: Some(Carried::Plain(Call::Job(JobCall::Show {
            name: "nightly".into(),
        }))),
    };
    let [answer] = &answers(&keys, &root, &ask, &["unversioned"]).await[..] else {
        panic!("one node");
    };
    assert_eq!(answer.deploy, deploy);
    assert_eq!(
        answer.called,
        Some(Carried::Plain(Called::Failed(
            "this service does not run scheduled jobs".into(),
        )))
    );
    node.service.shutdown(Duration::from_secs(5)).await;
    stop_listening(node).await;
    after_stopped(dir.path()).await;
}
