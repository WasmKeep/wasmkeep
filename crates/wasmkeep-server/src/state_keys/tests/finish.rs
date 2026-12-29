//! `--finish` of `state seal` and `state rotate-key`: what stops each, what does not,
//! and what each says.

use wasmkeep_cluster::app_changed;
use wasmkeep_cluster::lease::LeaseConfig;
use wasmkeep_cluster::node_lease::OwnerRecord;
use wasmkeep_cluster::recorded_head::{NodeName, RecordedHead, StoreId, Tail};
use wasmkeep_cluster::replication::{SegmentId, snapshot_key};
use wasmkeep_cluster::sealed_state::{Pass, SealedState};
use wasmkeep_cluster::state_root::{Family, StateRoot};

use super::commands::{
    NEXT, all, history_object, live_node_saying, next_release, node_saying, node_with, object,
    put_at, root, serving,
};
use super::*;
use crate::sealed::{ObjectName, seal};

/// An encrypted app under data key 0, and its operator, who does not wait for long.
struct App {
    bucket: Arc<Bucket>,
    app: StateKeys,
    operator: Operator,
    keys: [SecretsKey; 2],
    first: DataKey,
}

const SEALED: Current = current(0, 0, Use::Sealed);

async fn sealed() -> App {
    let (bucket, app, operator) = next_release().await;
    let keys = two_keys();
    operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
    let first = app.read(&keys, 0).await.unwrap();
    let lease = LeaseConfig::new(300, 100, 50, 20).unwrap();
    let (late, every) = (Duration::from_millis(200), Duration::from_millis(20));
    App {
        bucket,
        app,
        operator: operator.with_pace(lease, late, every),
        keys,
        first,
    }
}

impl App {
    async fn finish(&self, what: Finish) -> Result<Finished, OperateError> {
        self.operator.finish(what, &self.keys, self.wait()).await
    }

    fn wait(&self) -> Wait<'static> {
        Wait {
            most: Duration::from_secs(5),
            say: &|_| {},
        }
    }

    /// Refused, each of `parts` said, and nothing changed but the app's change marker.
    async fn refused(&self, what: Finish, parts: &[&str]) -> OperateError {
        let but_the_marker = async || {
            let mut all = all(&self.app).await;
            all.remove("prod/apps/acme/shop/changed");
            all
        };
        let before = but_the_marker().await;
        let refused = self.finish(what).await.unwrap_err();
        let said = refused.to_string();
        for part in parts {
            assert!(said.contains(part), "{part}: {said}");
        }
        assert_eq!(but_the_marker().await, before, "{said}");
        refused
    }

    async fn line(&self) -> Current {
        self.app.read_current(&self.keys).await.unwrap().unwrap().0
    }

    async fn deletes(&self, key: &str) {
        self.app.store.delete(&StorePath::from(key)).await.unwrap();
    }

    /// Puts an object of the actor `cart/<name>`, sealed under `key` or plain.
    async fn puts(&self, name: &str, object: &str, key: Option<&DataKey>) -> String {
        let ltx = b"LTX1 and a file".to_vec();
        let named = ObjectName::history(&root(), "cart", name, object);
        let body = key.map_or_else(
            || ltx.clone(),
            |key| seal(key, &named, ltx.clone()).unwrap(),
        );
        let at = root().bucket_key(Family::History, &format!("cart/{name}/{object}"));
        put_at(&self.app, &at, &body).await;
        at
    }

    async fn record(&self, name: &str, record: &OwnerRecord) {
        let at = root().bucket_key(Family::Owners, &format!("cart/{name}"));
        put_at(&self.app, &at, &record.encode()).await;
    }
}

fn snapshot(txid: u64) -> String {
    let generation = 1;
    snapshot_key(SegmentId { generation, txid })
}

#[tokio::test]
async fn a_conversion_ends_once_nothing_is_in_the_clear() {
    let app = sealed().await;
    node_with(&app.app, "n1", serving(&app.keys, Some(SEALED))).await;
    let plain = history_object(&app.app, 0, None).await;
    history_object(&app.app, 1, Some(&app.first)).await;
    // Nobody opens these: they are named, and in nobody's way.
    let staged = root().bucket_key(Family::Restores, "cart/78/0123456789abcdef");
    put_at(&app.app, &staged, b"a request").await;
    put_at(&app.app, &format!("{staged}.done"), b"its outcome").await;
    let notes = root().bucket_key(Family::History, "cart/78/notes");
    put_at(&app.app, &notes, b"LTX1").await;

    let parts = ["1 object(s)", "1 actor(s)", "cart/78", "Nothing written"];
    let refused = app.refused(Finish::Conversion, &parts).await;
    assert!(matches!(refused, OperateError::Left(_)));
    // The nodes are asked to look again, by the marker.
    let marker = all(&app.app).await["prod/apps/acme/shop/changed"].clone();
    assert!(app_changed::asks_to_look_again(&marker));

    app.deletes(&plain).await;
    let done = app.finish(Finish::Conversion).await.unwrap();
    let ended = current(0, 0, Use::SealedOnly);
    assert_eq!((done.current, done.already), (ended, false));
    assert_eq!((done.history.total(), done.history.other), (1, 1));
    assert_eq!((app.line().await, done.silent), (ended, vec![]));
    let marker = all(&app.app).await["prod/apps/acme/shop/changed"].clone();
    assert!(!app_changed::asks_to_look_again(&marker));
    // Again, whatever is there: it ended.
    history_object(&app.app, 0, None).await;
    assert!(app.finish(Finish::Conversion).await.unwrap().already);
}

/// The end of a rotation refuses what is under an older key, and takes what is in the
/// clear, which needs none.
#[tokio::test]
async fn a_rotation_ends_with_plain_objects_left() {
    let app = sealed().await;
    history_object(&app.app, 0, None).await;
    let old = history_object(&app.app, 1, Some(&app.first)).await;
    let rotated = app.operator.rotate(&app.keys, None, Wait::none()).await;
    assert_eq!(rotated.unwrap().to, 1);
    let next = app.app.read(&app.keys, 1).await.unwrap();
    history_object(&app.app, 2, Some(&next)).await;
    // The end of the conversion does not mind the older key: it takes both.
    app.refused(Finish::Conversion, &["1 object(s)"]).await;
    app.refused(Finish::Rotation, &["1 object(s)", "cart/78"])
        .await;
    app.deletes(&old).await;
    let done = app.finish(Finish::Rotation).await.unwrap();
    assert_eq!(done.current, current(1, 1, Use::Sealed));
    assert_eq!(app.line().await, done.current);
    assert_eq!((done.history.plain, done.history.total()), (1, 2));
    // An app that never was sealed has neither.
    let (_, _, operator) = next_release().await;
    let keys = two_keys();
    let not = operator.finish(Finish::Rotation, &keys, Wait::none());
    assert_eq!(not.await, Err(OperateError::NotSealed));
}

/// Each reason why something is in the way is named with what to do, an actor by its name.
#[tokio::test]
async fn what_is_in_the_way_is_named_with_its_remedy() {
    let app = sealed().await;
    let off = SealedState {
        pass: Some(Pass::Off),
        window: Some(7_200),
        ..serving(&app.keys, Some(SEALED))
    };
    let old = object(0);
    let alone = async |parts: &[&str]| {
        app.refused(Finish::Conversion, parts).await;
    };

    // No node is there to do anything about it.
    app.puts("a", &old, None).await;
    alone(&["cart/a", "have not written again", "No node of the app is"]).await;
    node_with(&app.app, "n1", off).await;
    alone(&["cart/a", "Every live node of the app is told"]).await;

    // Held by a node that takes no part.
    app.puts("b", &old, None).await;
    let held = |by: Option<&str>, recorded| OwnerRecord {
        holder: by.map(|by| (by.to_owned(), "test".to_owned())),
        generation: 1,
        recorded,
    };
    app.record("b", &held(Some("n1"), None)).await;
    alone(&["1 actor(s) held by node n1 (cart/b)"]).await;
    node_with(&app.app, "n2", serving(&app.keys, Some(SEALED))).await;

    // Written again: a good snapshot, and its segment, lie above.
    app.puts("c", &old, None).await;
    app.puts("c", &object(1), Some(&app.first)).await;
    app.puts("c", &snapshot(2), Some(&app.first)).await;
    alone(&[
        "written again (cart/c), whose old objects go",
        "in about 2 h",
    ])
    .await;

    // Its tail is with a node that is gone; with one that is live it is the nodes' work.
    let tail = |node: &str| RecordedHead {
        tail: Some(Tail {
            node: NodeName::new(node).unwrap(),
            store: StoreId([1; 16]),
            generation: 1,
        }),
        ..RecordedHead::UNKNOWN
    };
    app.puts("d", &old, None).await;
    app.record("d", &held(None, Some(tail("gone")))).await;
    alone(&["acknowledged writes on node gone (cart/d)", "accept-loss"]).await;
    app.record("d", &held(None, Some(tail("n2")))).await;
    let refused = app.finish(Finish::Conversion).await.unwrap_err();
    assert!(!refused.to_string().contains("accept-loss"), "{refused}");

    // The others were never removed: each has its record.
    for name in ["a", "c"] {
        app.record(name, &held(None, None)).await;
    }

    // What a removed actor left: no first segment, no record, and below the floor.
    app.puts("e", &object(4), None).await;
    let floor = wasmkeep_cluster::generation_floor::GenerationFloor {
        generation: 4,
        markers: wasmkeep_cluster::generation_floor::Markers::None,
    };
    let at = wasmkeep_cluster::generation_floor::key(&StateRoot::new("", "acme", "shop"));
    put_at(&app.app, &format!("prod/{at}"), &floor.encode()).await;
    alone(&["1 actor(s) that were removed", "cart/e"]).await;

    // A removed one of which a history that opens is left, or an older restore's.
    app.puts("f", &object(0), None).await;
    alone(&["1 actor(s) without an ownership record", "cart/f"]).await;

    // Of no actor, or of no form.
    let staged = root().bucket_key(Family::Restores, "cart/66/0123456789abcdef.ltx");
    put_at(&app.app, &staged, b"LTX1").await;
    app.puts("g", &old, None).await;
    let at = root().bucket_key(Family::History, &format!("cart/g/{}", object(1)));
    put_at(&app.app, &at, b"neither").await;
    alone(&[
        "1 staged database(s)",
        "1 object(s) that are neither plain nor encrypted",
        &format!("{at} ("),
        "9 object(s) of the history",
    ])
    .await;
}

/// A name that the keys spell otherwise, and that a store spells once more: its record and
/// its history are found, and it is named as its operator knows it.
#[tokio::test]
async fn an_actor_with_an_escaped_name_is_named_with_its_own_reason() {
    let app = sealed().await;
    node_with(&app.app, "n1", serving(&app.keys, Some(SEALED))).await;
    let name = wasmkeep_storage::encode_segment("Room 1");
    let at = async |object: &str, key: Option<&DataKey>| {
        let ltx = b"LTX1 and a file".to_vec();
        let named = ObjectName::history(&root(), "cart", &name, object);
        let body = key.map_or_else(
            || ltx.clone(),
            |key| seal(key, &named, ltx.clone()).unwrap(),
        );
        let at = root().bucket_key(Family::History, &format!("cart/{name}/{object}"));
        put_at(&app.app, &at, &body).await;
    };
    at(&object(0), None).await;
    let without = app.operator.without_a_record().await.unwrap();
    assert_eq!(without.actors, 0, "above the floor");
    let gone = RecordedHead {
        tail: Some(Tail {
            node: NodeName::new("gone").unwrap(),
            store: StoreId([1; 16]),
            generation: 1,
        }),
        ..RecordedHead::UNKNOWN
    };
    let record = |recorded| OwnerRecord {
        holder: None,
        generation: 1,
        recorded,
    };
    app.record(&name, &record(Some(gone))).await;
    let parts = ["acknowledged writes on node gone (cart/Room 1)"];
    app.refused(Finish::Conversion, &parts).await;
    // Written again: what is left of it goes after the window.
    app.record(&name, &record(None)).await;
    at(&object(1), Some(&app.first)).await;
    at(&snapshot(2), Some(&app.first)).await;
    let parts = ["1 actor(s) that are written again (cart/Room 1)"];
    app.refused(Finish::Conversion, &parts).await;

    // Without a record, below the floor, it is named so too.
    let relative = StateRoot::new("", "acme", "shop");
    let floor = wasmkeep_cluster::generation_floor::GenerationFloor {
        generation: 4,
        markers: wasmkeep_cluster::generation_floor::Markers::None,
    };
    let key = wasmkeep_cluster::generation_floor::key(&relative);
    put_at(&app.app, &format!("prod/{key}"), &floor.encode()).await;
    let owner = root().bucket_key(Family::Owners, &format!("cart/{name}"));
    app.deletes(&owner).await;
    let without = app.operator.without_a_record().await.unwrap();
    assert_eq!(
        (without.actors, without.named),
        (1, vec!["cart/Room 1".into()])
    );
}

/// What an `actor restore` staged may be in the clear; the whole app may be on its way
/// out, or back.
#[tokio::test]
async fn nothing_ends_beside_a_restore() {
    let app = sealed().await;
    let request = root().bucket_key(Family::Restores, "cart/78/0123456789abcdef");
    put_at(&app.app, &request, b"a request").await;
    for what in [Finish::Conversion, Finish::Rotation] {
        // A rotation has an end only once there is another key.
        if what == Finish::Rotation {
            let rotated = app.operator.rotate(&app.keys, None, Wait::none()).await;
            rotated.unwrap();
        }
        let refused = app.refused(what, &["a restore of cart/x is asked"]).await;
        assert!(matches!(refused, OperateError::RestoresPending(_)));
        app.refused_early(what, false).await;
    }
    put_at(&app.app, &format!("{request}.done"), b"ended").await;
    let fence = "prod/apps/acme/shop/restoring";
    put_at(&app.app, fence, b"x").await;
    app.refused(Finish::Rotation, &["restoring"]).await;
    app.deletes(fence).await;
    app.finish(Finish::Rotation).await.unwrap();
}

/// A restore that is asked for while everything is read stops it all the same.
#[tokio::test]
async fn a_restore_asked_for_meanwhile_is_seen() {
    let app = sealed().await;
    let request = root().bucket_key(Family::Restores, "cart/78/0123456789abcdef");
    let refused = app
        .finish_beside(|line| {
            let asks = line.contains("Looking");
            let asks = asks.then(|| (request.clone(), b"x".to_vec()));
            asks.into_iter().collect()
        })
        .await;
    assert!(matches!(refused, Err(OperateError::RestoresPending(_))));
    assert_eq!(app.line().await, SEALED);
}

impl App {
    /// The end of the conversion, somebody else writing what `then` says after a line
    /// that the command prints.
    async fn finish_beside(
        &self,
        then: impl Fn(&str) -> Vec<(String, Vec<u8>)> + Send + Sync,
    ) -> Result<Finished, OperateError> {
        let say = |line: &str| {
            for (key, body) in then(line) {
                let put = put_at(&self.app, &key, &body);
                futures_util::FutureExt::now_or_never(put).unwrap();
            }
        };
        let most = Duration::from_secs(2);
        let wait = Wait { most, say: &say };
        let what = Finish::Conversion;
        self.operator.finish(what, &self.keys, wait).await
    }

    /// What was refused before anything was read, and before anybody was waited for if
    /// `at_once`: for a large app each takes long.
    async fn refused_early(&self, what: Finish, at_once: bool) {
        let said = Mutex::new(Vec::<String>::new());
        let say = |line: &str| said.lock().unwrap().push(line.to_owned());
        let most = Duration::from_secs(5);
        let wait = Wait { most, say: &say };
        let refused = self.operator.finish(what, &self.keys, wait).await;
        let said = said.into_inner().unwrap();
        assert!(
            !said.iter().any(|line| line.contains("Looking")),
            "{said:?}"
        );
        assert!(!at_once || said.is_empty(), "{said:?}");
        refused.unwrap_err();
    }

    fn node(&self, id: &str, said: &SealedState) -> (String, Vec<u8>) {
        let words = format!(
            "take sealed-state\nload actors=0 sockets=0\n{}",
            said.line()
        );
        let body = node_saying(id, &format!("{NEXT}.0"), &words);
        (format!("prod/nodes/{id}"), body)
    }
}

/// It waits for each node to say that it is done, or to be gone for long enough, and
/// names those that went without a word.
#[tokio::test]
async fn every_node_is_waited_for_and_the_silent_are_named() {
    let app = sealed().await;
    let unsaid = SealedState {
        seals: None,
        ..serving(&app.keys, Some(SEALED))
    };
    // One that lives and says nothing.
    let alive = async {
        loop {
            let (key, body) = app.node("n1", &unsaid);
            put_at(&app.app, &key, &body).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let (key, body) = app.node("n1", &unsaid);
    put_at(&app.app, &key, &body).await;
    let refused = async {
        let short = Wait {
            most: Duration::from_millis(900),
            say: &|_| {},
        };
        let finish = Finish::Conversion;
        app.operator.finish(finish, &app.keys, short).await
    };
    let refused = tokio::select! {
        refused = refused => refused.unwrap_err(),
        () = alive => unreachable!(),
    };
    assert!(matches!(refused, OperateError::NodesMaySend(_)));
    let said = refused.to_string();
    assert!(said.contains("n1 (it does not say"), "{said}");
    assert_eq!(app.line().await, SEALED);
    // It is gone now, and there is nothing of it but its lease.
    let done = app.finish(Finish::Conversion).await.unwrap();
    assert_eq!(done.silent, ["n1"]);
}

/// A process that begins while everything is read, and has not said yet what it encrypts
/// under, has all of it read once more: three times, then the command gives up. One that
/// says so from its first word changes nothing.
#[tokio::test]
async fn a_node_that_begins_meanwhile_has_it_read_again() {
    let app = sealed().await;
    let says = serving(&app.keys, Some(SEALED));
    let unsaid = SealedState {
        seals: None,
        ..says.clone()
    };
    let said = Mutex::new(Vec::<String>::new());
    let begins = |times: usize, first: &SealedState| {
        said.lock().unwrap().clear();
        let first = first.clone();
        let (app, said, says) = (&app, &said, &says);
        app.finish_beside(move |line| {
            let mut said = said.lock().unwrap();
            said.push(line.to_owned());
            let looks = said.iter().filter(|line| line.contains("Looking")).count();
            if line.contains("Looking") && looks <= times {
                return vec![app.node(&format!("n{looks}"), &first)];
            }
            // Then it says so, as every node does once it has read the line.
            let again = line.contains("once more");
            let again = again.then(|| app.node(&format!("n{looks}"), says));
            again.into_iter().collect()
        })
    };
    let keep = begins(9, &unsaid).await.unwrap_err();
    assert_eq!(keep, OperateError::NodesKeepComing(vec!["n3".into()]));
    assert_eq!(app.line().await, SEALED);
    let looks = || {
        let said = said.lock().unwrap();
        said.iter().filter(|line| line.contains("Looking")).count()
    };
    assert_eq!(looks(), 3);
    begins(1, &says).await.unwrap();
    assert_eq!(looks(), 1);
}

/// A node that cannot stay beside the change is named, before anything is read and after.
#[tokio::test]
async fn nodes_are_asked_before_and_after() {
    let app = sealed().await;
    let refuses = SealedState {
        refused: Some("needs-key".into()),
        ..serving(&app.keys, Some(SEALED))
    };
    let (key, body) = app.node("n1", &refuses);
    let meanwhile = app
        .finish_beside(|line| {
            let comes = line.contains("Looking");
            let comes = comes.then(|| (key.clone(), body.clone()));
            comes.into_iter().collect()
        })
        .await;
    assert!(matches!(meanwhile, Err(OperateError::NodesNotReady(_))));
    app.refused(Finish::Conversion, &["n1 refuses the app"])
        .await;
    let unsaid = SealedState {
        seals: None,
        ..refuses
    };
    let (key, body) = app.node("n1", &unsaid);
    put_at(&app.app, &key, &body).await;
    app.refused_early(Finish::Conversion, true).await;
    live_node_saying(&app.app, "n1", &format!("{NEXT}.0"), "take sealed-state").await;
    app.refused(Finish::Conversion, &["n1 does not say which"])
        .await;
    assert_eq!(app.line().await, SEALED);
}

/// The whole app is restored, from begin to end, while its history is read, and what it
/// brings lies behind where the reading is. It is all read once more, and the end is
/// refused for what is in the clear.
#[tokio::test]
async fn a_whole_app_restore_that_ends_meanwhile_is_seen() {
    let app = sealed().await;
    app.puts("z", &object(0), Some(&app.first)).await;
    let brought = root().bucket_key(Family::History, &format!("cart/a/{}", object(0)));
    let restored = wasmkeep_cluster::restored_to::RestoredTo {
        generation: 1,
        at_ms: 5,
        id: "a".into(),
    };
    let at = wasmkeep_cluster::restored_to::key(&StateRoot::new("", "acme", "shop"));
    let ended = app
        .finish_beside(|line| {
            if !line.contains("1 so far") {
                return Vec::new();
            }
            let restored = (format!("prod/{at}"), restored.encode());
            vec![(brought.clone(), b"LTX1".to_vec()), restored]
        })
        .await;
    assert!(matches!(ended, Err(OperateError::Left(_))), "{ended:?}");
    assert_eq!(app.line().await, SEALED);
}

/// The end and a restore of the whole app shut each other out: while one holds the app's
/// lock no line is written, and what a restore did before the lock was taken is found under it.
#[tokio::test]
async fn an_end_and_a_whole_app_restore_shut_each_other_out() {
    let app = sealed().await;
    // Its rotation, whose end has the same race.
    let rotated = app.operator.rotate(&app.keys, None, Wait::none()).await;
    rotated.unwrap();
    let restored = wasmkeep_cluster::restored_to::RestoredTo {
        generation: 1,
        at_ms: 5,
        id: "0123456789abcdef".into(),
    };
    let at = wasmkeep_cluster::restored_to::key(&StateRoot::new("", "acme", "shop"));
    let ended = (format!("prod/{at}"), restored.encode());
    let fence = ("prod/apps/acme/shop/restoring".to_owned(), b"{}".to_vec());
    let held = br#"{"binding":{"run":"r"},"holder":"0123456789abcdef"}"#;
    let lets_go = |body: &[u8]| body.starts_with(b"unlocked ");
    for (what, line) in [
        (Finish::Rotation, current(1, 1, Use::Sealed)),
        (Finish::Conversion, current(1, 1, Use::SealedOnly)),
    ] {
        let before = app.line().await;
        put_at(&app.app, RESTORE_LOCK, held).await;
        let parts = ["restore of the whole app", RESTORE_LOCK, "Nothing written"];
        app.refused(what, &parts).await;
        app.deletes(RESTORE_LOCK).await;

        // One that was cut off left its fence, just before the lock was taken.
        let follows = |raw: &Raw| Some(("restore-lock".to_owned(), vec![raw.clone()]));
        *app.bucket.follows.lock().unwrap() = follows(&fence);
        let said = app.finish(what).await.unwrap_err().to_string();
        assert!(said.contains("restoring"), "{said}");
        assert_eq!(app.line().await, before);
        assert!(lets_go(&all(&app.app).await[RESTORE_LOCK]));
        app.deletes(&fence.0).await;

        // One that began and ended by then: all is read once more.
        *app.bucket.follows.lock().unwrap() = follows(&ended);
        let said = std::sync::Mutex::new(String::new());
        let say = |line: &str| said.lock().unwrap().push_str(line);
        let wait = Wait {
            say: &say,
            ..app.wait()
        };
        let done = app.operator.finish(what, &app.keys, wait).await.unwrap();
        assert_eq!((done.current, app.line().await), (line, line));
        assert!(said.lock().unwrap().contains("was restored meanwhile"));
        assert!(lets_go(&all(&app.app).await[RESTORE_LOCK]));
        app.deletes(&ended.0).await;
    }
}

/// The command dies with its lock, and what it had sent may still land. Nobody has to take the
/// lock away: another one goes on once nothing of that command can come any more.
#[tokio::test(start_paused = true)]
async fn an_end_that_was_cut_off_leaves_no_lock_that_holds() {
    let app = sealed().await;
    let left = br#"{"binding":{"operation":"state-finish"},"holder":"0123456789abcdef"}"#;
    put_at(&app.app, RESTORE_LOCK, left).await;
    let began = tokio::time::Instant::now();
    let done = app.finish(Finish::Conversion).await.unwrap();
    assert_eq!(done.current, current(0, 0, Use::SealedOnly));
    let took = began.elapsed().as_secs();
    assert!((60..90).contains(&took), "{took}");
}

/// A node that may not stay beside the end begins while the command waits for a lock that was
/// left: what was asked before the wait is asked again after it.
#[tokio::test(start_paused = true)]
async fn a_node_that_begins_while_the_lock_is_waited_for_is_seen() {
    let app = sealed().await;
    let before = app.line().await;
    let left = br#"{"binding":{"operation":"state-finish"},"holder":"0123456789abcdef"}"#;
    put_at(&app.app, RESTORE_LOCK, left).await;
    let (ended, ()) = tokio::join!(app.finish(Finish::Conversion), async {
        tokio::time::sleep(Duration::from_secs(30)).await;
        super::commands::live_node(&app.app, "n9", "0.18.0").await;
    });
    let said = ended.unwrap_err().to_string();
    assert!(said.contains("n9"), "{said}");
    assert_eq!(app.line().await, before);
}

/// The line's write gets no answer: the lock stays, since it may land yet.
#[tokio::test]
async fn an_end_without_an_answer_keeps_its_lock() {
    let app = sealed().await;
    let nth = {
        let (probe, plan) = (sealed().await, 0);
        let before = probe.bucket.plan().writes;
        probe.finish(Finish::Conversion).await.unwrap();
        // The line, then the marker, then the lock is let go.
        (probe.bucket.plan().writes - before - 3) + plan
    };
    let from = app.bucket.plan().writes;
    app.bucket.plan().fault = Some((from + nth, Fault::LostThenDown));
    app.finish(Finish::Conversion).await.unwrap_err();
    assert!(app.bucket.heal().await);
    assert_eq!(app.line().await, current(0, 0, Use::SealedOnly));
    let lock = all(&app.app).await[RESTORE_LOCK].clone();
    assert!(String::from_utf8(lock).unwrap().contains("state-finish"));
}

/// The whole app was restored by a version that left no word of it, and encrypted since.
/// Nothing tells an actor of it that has not run from one that was removed: the end is
/// refused and names the command, by which an operator says so. From then on these are
/// actors like any other, which the nodes have yet to write again, and what a later removal
/// leaves is not among them.
#[tokio::test]
async fn an_app_restored_by_an_older_version_ends_once_somebody_says_so() {
    let app = sealed().await;
    node_with(&app.app, "n1", serving(&app.keys, Some(SEALED))).await;
    let relative = StateRoot::new("", "acme", "shop");
    let floor = wasmkeep_cluster::generation_floor::GenerationFloor {
        generation: 4,
        markers: wasmkeep_cluster::generation_floor::Markers::None,
    };
    let at = wasmkeep_cluster::generation_floor::key(&relative);
    put_at(&app.app, &format!("prod/{at}"), &floor.encode()).await;
    let nothing = app.operator.without_a_record().await.unwrap();
    assert_eq!(nothing.actors, 0);
    // Two that have not run since, one that has, and what landed late of a removed one.
    let mut brought = vec![app.puts("a", &object(0), None).await];
    brought.push(app.puts("b", &object(0), None).await);
    brought.push(app.puts("b", &snapshot(1), None).await);
    brought.push(app.puts("c", &object(0), None).await);
    let record = OwnerRecord {
        holder: None,
        generation: 5,
        recorded: None,
    };
    app.record("c", &record).await;
    let late = app.puts("d", &object(4), None).await;

    let parts = [
        "2 actor(s) without an ownership record",
        "cart/a, cart/b",
        "`wasmkeep state was-restored`",
    ];
    app.refused(Finish::Conversion, &parts).await;
    let found = app.operator.without_a_record().await.unwrap();
    assert_eq!(
        (found.actors, found.named.join(" ")),
        (2, "cart/a cart/b".into())
    );

    // What a restore wrote carries earlier times; here they are of the same second.
    tokio::time::sleep(Duration::from_millis(5)).await;
    let said = app.operator.was_restored().await.unwrap();
    assert_eq!(said.generation, 4);
    let at = format!("prod/{}", wasmkeep_cluster::was_restored::key(&relative));
    let written = all(&app.app).await;
    assert_eq!(written[&at], said.encode());
    let marker = &written["prod/apps/acme/shop/changed"];
    assert!(app_changed::asks_to_look_again(marker));

    // The nodes' work now, as that of `c`: and nobody is told to move anything away.
    let refused = app.refused(Finish::Conversion, &["3 actor(s) that the nodes"]);
    let refused = refused.await.to_string();
    assert!(!refused.contains("was-restored") && refused.contains("landed late"));
    // Later than what was said, or of a later hold: whose it is, nobody said.
    tokio::time::sleep(Duration::from_millis(5)).await;
    brought.push(app.puts("e", &object(0), None).await);
    let parts = ["1 actor(s) without an ownership record", "(cart/e)"];
    app.refused(Finish::Conversion, &parts).await;

    // They do it.
    for at in brought.iter().chain([&late]) {
        app.deletes(at).await;
    }
    for name in ["a", "b", "c"] {
        app.puts(name, &object(1), Some(&app.first)).await;
    }
    let done = app.finish(Finish::Conversion).await.unwrap();
    assert_eq!(
        (done.current.used, done.history.plain),
        (Use::SealedOnly, 0)
    );
}

/// Nobody says it of an app that is not encrypted, nor beside a restore.
#[tokio::test]
async fn what_was_restored_is_said_of_an_encrypted_app_at_rest() {
    let (_, _, operator) = next_release().await;
    let not = operator.was_restored().await;
    assert_eq!(not, Err(OperateError::NotSealed));
    assert_eq!(
        operator.without_a_record().await,
        Err(OperateError::NotSealed)
    );
    let app = sealed().await;
    let asked = root().bucket_key(Family::Restores, "cart/78/0123456789abcdef");
    put_at(&app.app, &asked, b"a request").await;
    let before = all(&app.app).await;
    let not = app.operator.was_restored().await;
    assert!(
        matches!(not, Err(OperateError::RestoresPending(_))),
        "{not:?}"
    );
    assert_eq!(all(&app.app).await, before);
}

/// What a command asked the app's maps has keys of rows in it. No end of a conversion or of
/// a rotation comes beside one that the app would take no more, also one that came while the
/// history was read. What is too old for anybody goes with it.
#[tokio::test]
async fn nothing_ends_beside_what_maps_are_asked_in_the_clear() {
    use crate::asks::{Call, seal_call};
    let app = sealed().await;
    node_with(&app.app, "n1", serving(&app.keys, Some(SEALED))).await;
    let id = "0123456789abcdef";
    let call = Call::Map {
        map: "users".into(),
        op: "check".into(),
        body: Vec::new(),
    };
    let terms = crate::asks::Terms {
        deploy: 1,
        within_ms: 1,
    };
    let relative = StateRoot::new("", "acme", "shop");
    let at = crate::asks::key(&relative, id);
    let sealed = seal_call(&relative, &at, &call, terms, &app.first).unwrap();
    let sealed = format!(r#"{{"call":{{"sealed":"{}"}}}}"#, crate::asks::hex(&sealed));
    let plain = r#"{"call":{"map":"users","op":"check","body":""}}"#;
    // In nobody's way: what every node answers, a claim, and one under the key in use.
    let claim = format!("{id}=claim");
    for (tail, body) in [
        (format!("{id}.n1"), r#"{"deploy":1,"version":"1"}"#),
        (claim.clone(), "n1\n"),
        (id.to_owned(), &sealed),
    ] {
        asks::put_ask(&app.app, &tail, body.as_bytes()).await;
    }
    let is = asks::put_ask(&app.app, "0123456789abcde0", plain.as_bytes()).await;
    let parts = ["map repair", is.as_str(), "ten minutes", "Nothing written"];
    let refused = app.refused(Finish::Conversion, &parts).await;
    assert!(matches!(refused, OperateError::Asked(all) if all.len() == 1));
    app.deletes(&is).await;

    let late = |line: &str| {
        let asks = line.contains("Looking");
        let asks = asks.then(|| (is.clone(), plain.as_bytes().to_vec()));
        asks.into_iter().collect()
    };
    let refused = app.finish_beside(late).await;
    assert!(
        matches!(refused, Err(OperateError::Asked(_))),
        "{refused:?}"
    );
    app.deletes(&is).await;
    app.finish(Finish::Conversion).await.unwrap();

    app.app.rotate(&app.keys, 0).await.unwrap();
    let line = current(1, 0, Use::SealedOnly);
    node_with(&app.app, "n1", serving(&app.keys, Some(line))).await;
    let refused = app.refused(Finish::Rotation, &[id]).await;
    assert!(matches!(refused, OperateError::Asked(all) if all.len() == 1));
}

/// One that comes between the last look and the line goes right after it: no node acts on it.
#[tokio::test]
async fn what_came_with_the_line_that_refuses_it_is_deleted() {
    let (bucket, app, operator) = next_release().await;
    let keys = two_keys();
    operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
    let at = "prod/control/asks/acme/shop/0123456789abcdef".to_owned();
    let plain = br#"{"call":{"map":"users","op":"check","body":""}}"#.to_vec();
    *bucket.follows.lock().unwrap() = Some(("current".into(), vec![(at.clone(), plain)]));
    let lease = LeaseConfig::new(300, 100, 50, 20).unwrap();
    let operator = operator.with_pace(lease, Duration::ZERO, Duration::from_millis(20));
    let wait = Wait {
        most: Duration::from_secs(5),
        say: &|_| {},
    };
    operator
        .finish(Finish::Conversion, &keys, wait)
        .await
        .unwrap();
    assert!(bucket.follows.lock().unwrap().is_none(), "it came");
    assert!(!all(&app).await.contains_key(&at));
}

/// A copy of the secrets key opens the app's data key before anything is sealed under it,
/// leaves the date, and says so in the status; one that does not would not save the app.
#[tokio::test]
async fn a_copy_of_the_secrets_key_is_tried() {
    let (_, app, operator) = next_release().await;
    let keys = two_keys();
    let now = crate::alarm::now_ms();
    let none = app.try_copy(&keys[0]).await;
    assert_eq!(none, Err(StateKeyError::Missing(0)));
    let given = &keys[..1];
    let refused = operator.seal(given, &keys[1], Wait::none()).await;
    assert!(
        matches!(refused, Err(OperateError::CopyDoesNotOpen(_))),
        "{refused:?}"
    );
    let line = app.current().await.unwrap().unwrap();
    assert_eq!(line.used, Use::Unused, "nothing is sealed");
    operator.seal(given, &keys[0], Wait::none()).await.unwrap();
    assert!(app.last_tried(keys[0].id()).await.unwrap().is_some());
    let report = app.report(&keys, None, now + 60_000).await.unwrap();
    assert!(report.to_do.is_empty(), "{:?}", report.to_do);
    assert!(report.to_text().contains("was last tried"));

    // The key is changed: nobody tried a copy of the new one.
    app.wrap_again(&keys, &keys[1]).await.unwrap();
    let report = app.report(&keys, None, now + 60_000).await.unwrap();
    let to_do = report.to_do.join("\n");
    assert!(
        to_do.contains(keys[1].id()) && to_do.contains("try-copy"),
        "{to_do}"
    );
    assert_eq!(report.to_do.len(), 1);
    // The next data key is under the new one alone: an old copy does not open it.
    app.retire_other_keys(&keys[1], &keys[..1]).await.unwrap();
    app.rotate(&keys[1..], 0).await.unwrap();
    assert!(app.try_copy(&keys[0]).await.is_err());
    let tried = app.try_copy(&keys[1]).await.unwrap();
    assert_eq!((tried.opens, tried.other), (vec![0, 1], vec![]));
}
