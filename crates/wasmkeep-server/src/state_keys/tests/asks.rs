//! What a command asks the maps of an encrypted app, and is answered ([`crate::asks`]).

use wasmkeep_cluster::state_root::StateRoot;

use super::commands::{all, forbidding, meanwhile, put_at};
use super::*;
use crate::asks::{
    Answer, Ask, Asker, Call, Called, Carried, Carries, Terms, carries, key, open_called,
};
use crate::sealed::{ObjectName, SealedError, seal};

const ID: &str = "0123456789abcdef";
const ROW: &str = "alice@example.org";

const TERMS: Terms = Terms {
    deploy: 7,
    within_ms: 5,
};

fn root() -> StateRoot {
    StateRoot::new("prod", "acme", "shop")
}

fn asker(app: &StateKeys, secrets: &[SecretsKey]) -> Asker {
    Asker::new(&app.store, &root(), secrets.to_vec())
}

fn call() -> Call {
    Call::Map {
        map: "users".into(),
        op: "repair".into(),
        body: ROW.into(),
    }
}

async fn encrypted() -> (StateKeys, [SecretsKey; 2]) {
    let (_, app) = new_app();
    let keys = two_keys();
    app.first(&keys).await.unwrap();
    let (unused, sealed) = (current(0, 0, Use::Unused), current(0, 0, Use::Sealed));
    app.advance(&keys, unused, sealed).await.unwrap();
    (app, keys)
}

/// As a node seals what came of a call.
fn answered(key: &DataKey, node: &str, called: &Called) -> Vec<u8> {
    let name = ObjectName::answered(&root(), ID, node);
    seal(key, &name, crate::asks::words_of(called)).unwrap()
}

/// The call goes sealed, with the rest as it is, and its answer is read back; neither has a
/// key of a row in the clear.
#[tokio::test]
async fn what_an_encrypted_apps_maps_are_asked_is_encrypted() {
    let (app, keys) = encrypted().await;
    let at = key(&root(), ID);
    let asker = asker(&app, &keys);
    let carried = asker.carry(&at, call(), TERMS).await.unwrap();
    let ask = Ask {
        run: "r".into(),
        deploy: 7,
        within_ms: 5,
        held: vec!["kv/users".into()],
        call: Some(carried.clone()),
    };
    let body = ask.encode();
    let text = String::from_utf8(body.clone()).unwrap();
    for hidden in [ROW, &crate::asks::hex(ROW.as_bytes()), "repair"] {
        assert!(!text.contains(hidden), "{hidden}: {text}");
    }
    assert!(text.contains("kv/users"), "each node settles by it: {text}");
    assert_eq!(Ask::decode(&body), Some(ask));
    assert_eq!(carries(&body), Carries::Under(0));

    let under = app.read(&keys, 0).await.unwrap();
    for called in [
        Called::Answered(200, ROW.into()),
        Called::Failed(ROW.into()),
    ] {
        let object = answered(&under, "n1", &called);
        let answer = Answer {
            deploy: 7,
            version: "1".into(),
            settled: None,
            called: Some(Carried::Sealed(object.clone())),
        };
        let body = answer.encode();
        assert_eq!(Answer::decode(&body), Some(answer));
        assert_eq!(carries(&body), Carries::Under(0));
        let read = asker
            .read(&at, "n1", &carried, Carried::Sealed(object.clone()))
            .await;
        assert_eq!(read, called);
        // As that of another node it is none.
        let read = asker
            .read(&at, "n2", &carried, Carried::Sealed(object))
            .await;
        let Called::Failed(why) = read else {
            panic!("{read:?}");
        };
        assert!(why.contains("cannot be relied on"), "{why}");
    }
}

/// A request is no answer, fits no other id, app or node, and is no object of a history.
#[tokio::test]
async fn an_ask_opens_only_as_itself() {
    let (app, keys) = encrypted().await;
    let under = app.read(&keys, 0).await.unwrap();
    let object = |name: &ObjectName| seal(&under, name, b"{}".to_vec()).unwrap();
    let (r, other) = (root(), StateRoot::new("prod", "acme", "blog"));
    let names = [
        ObjectName::asked(&r, ID),
        ObjectName::asked(&r, "0123456789abcde0"),
        ObjectName::asked(&other, ID),
        ObjectName::answered(&r, ID, "n1"),
        ObjectName::answered(&r, ID, "n2"),
        ObjectName::answered(&r, ID, "request"),
        ObjectName::staged(&r, ID),
    ];
    for (n, name) in names.iter().enumerate().take(6) {
        for (m, as_name) in names.iter().enumerate() {
            let limit = 100;
            let accept = crate::sealed::Accept::SealedOnly;
            let opened = crate::sealed::open([&under], as_name, object(name), limit, accept);
            assert_eq!(opened.is_ok(), n == m, "{name:?} as {as_name:?}");
        }
    }
    // Words are never an actor's history, nor what is staged.
    for name in [&names[6], &ObjectName::history(&r, "c", "x", "wal/1")] {
        let refused = seal(&under, name, b"{}".to_vec()).unwrap_err();
        assert_eq!(refused.error, SealedError::NotLtx);
    }
    // Nor is one in the clear an answer.
    let plain = open_called(&r, &key(&r, ID), "n1", b"LTX1".to_vec(), &under);
    assert!(plain.is_err());
}

/// A plain answer to a sealed request is not believed, but for why there is none.
#[tokio::test]
async fn an_answer_is_taken_as_the_request_went() {
    let (app, keys) = encrypted().await;
    let at = key(&root(), ID);
    let asker = asker(&app, &keys);
    let sealed = asker.carry(&at, call(), TERMS).await.unwrap();
    let plain = Carried::Plain(call());
    let good = || Called::Answered(200, b"clean".to_vec());
    let told = Called::Failed("run it again".into());
    let read = async |asked: &Carried<Call>, called| asker.read(&at, "n1", asked, called).await;
    assert_eq!(read(&sealed, Carried::Plain(told.clone())).await, told);
    assert_eq!(read(&plain, Carried::Plain(good())).await, good());
    let read = read(&sealed, Carried::Plain(good())).await;
    assert!(matches!(&read, Called::Failed(why) if why.contains("not encrypted")));
}

/// Nothing is made, and so nothing written, by a command that does not know how the app
/// stands, or lacks its key.
#[tokio::test]
async fn a_command_that_does_not_know_asks_nothing() {
    let at = key(&root(), ID);
    let (app, keys) = encrypted().await;
    let before = all(&app).await;
    let refused = async |asker: Asker, says: &str| {
        let refused = asker.carry(&at, call(), TERMS).await.unwrap_err();
        for part in [says, "othing is asked"] {
            assert!(refused.contains(part), "{part}: {refused}");
        }
    };
    refused(asker(&app, &[]), "--secrets-key").await;
    refused(asker(&app, &[secrets_key("33")]), "is encrypted").await;
    for forbidden in [("GET", "prod/formats/"), ("LIST", "prod/formats/")] {
        let store = forbidding(&app, forbidden).await;
        let asker = Asker::new(&store, &root(), keys.to_vec());
        match forbidden.0 {
            "GET" => refused(asker, "permission").await,
            // It is there, and says it.
            _ => drop(asker.carry(&at, call(), TERMS).await.unwrap()),
        }
    }
    assert_eq!(all(&app).await, before);
    // All of the keys gone: the floor still knows.
    for at in before.keys().filter(|at| at.contains("state-keys/")) {
        let at = StorePath::from(at.as_str());
        app.store.delete(&at).await.unwrap();
    }
    refused(asker(&app, &keys), "by its upgrade floor").await;

    // Marked, with a line that says otherwise: it is being encrypted, or an older line was
    // put back.
    let (_, app) = new_app();
    app.first(&keys).await.unwrap();
    app.mark().await.unwrap();
    refused(asker(&app, &keys), "is being encrypted").await;

    // One that never was encrypted is asked as before.
    let (_, app) = new_app();
    for keys in [&keys[..], &[]] {
        let carried = asker(&app, keys).carry(&at, call(), TERMS).await;
        assert_eq!(carried, Ok(Carried::Plain(call())));
    }
    // With the credentials refused it is not known.
    let store = forbidding(&app, ("GET", "prod/formats/acme/shop/state-keys")).await;
    refused(Asker::new(&store, &root(), Vec::new()), "is not known").await;
}

/// The line goes away, or an older one is put back, between any two requests of the command:
/// it never takes the app for one that is not encrypted.
#[tokio::test]
async fn a_line_that_changes_while_it_is_read_lets_nothing_out() {
    let at = key(&root(), ID);
    let (_, plain) = new_app();
    let keys = two_keys();
    plain.first(&keys).await.unwrap();
    let older = body_of(&plain, CURRENT).await.unwrap();
    let (app, _) = encrypted().await;
    for older in [None, Some(older), Some(b"none\n".to_vec())] {
        for nth in 0..12 {
            let store = meanwhile(&app, nth, app.path(CURRENT), older.clone()).await;
            let asker = Asker::new(&store, &root(), keys.to_vec());
            let carried = asker.carry(&at, call(), TERMS).await;
            let plain = matches!(carried, Ok(Carried::Plain(_)));
            assert!(!plain, "at request {nth}: {carried:?}");
        }
    }
}

/// The time in an id is when it was made: what is put back later has another date.
#[test]
fn a_request_is_of_the_time_that_its_id_says() {
    let made = 0x0012_3456_789a_u64;
    let at = key(&root(), &format!("{made:011x}bcdef"));
    let ttl = crate::asks::TTL_MS;
    for (dated, of_then) in [
        (made, true),
        (made + ttl, true),
        (made - ttl, true),
        (made + ttl + 1, false),
        (made - ttl - 1, false),
    ] {
        assert_eq!(crate::asks::is_of_its_time(&at, dated), of_then, "{dated}");
    }
    assert!(!crate::asks::is_of_its_time("control/asks/a/b/short", 0));
}

/// What is left of a command that was cut off is named by `state status`, once the app takes
/// it no more.
#[tokio::test]
async fn a_status_names_what_maps_were_asked_and_the_app_takes_no_more() {
    let (app, keys) = encrypted().await;
    let plain = r#"{"call":{"map":"m","op":"check","body":""}}"#;
    let there = put_ask(&app, ID, plain.as_bytes()).await;
    let now = crate::alarm::now_ms();
    let names = async |app: &StateKeys| {
        let report = app.report(&keys, None, now).await.unwrap();
        assert_eq!(report.problems, Vec::<String>::new());
        report.to_do.iter().any(|one| one.contains(&there))
    };
    assert!(!names(&app).await, "it still takes both");
    let (sealed, only) = (current(0, 0, Use::Sealed), current(0, 0, Use::SealedOnly));
    app.advance(&keys, sealed, only).await.unwrap();
    assert!(names(&app).await);
}

/// What each object of the folder has, for whoever ends a conversion or a rotation.
#[test]
fn what_an_ask_carries_is_seen_without_a_key() {
    for (body, has) in [
        (r#"{"run":"r","deploy":1,"within_ms":1}"#, Carries::Nothing),
        (
            r#"{"deploy":1,"version":"1","settled":true}"#,
            Carries::Nothing,
        ),
        (
            r#"{"deploy":1,"version":"1","failed":"why"}"#,
            Carries::Nothing,
        ),
        (
            r#"{"deploy":1,"version":"1","status":200,"body":""}"#,
            Carries::InTheClear,
        ),
        (
            r#"{"call":{"map":"m","op":"check","body":""}}"#,
            Carries::InTheClear,
        ),
        (r#"{"call":{"sealed":"00"}}"#, Carries::Unknown),
        // What stands beside a call says nothing of it.
        (
            r#"{"call":{"map":"m","op":"check","body":""},"sealed":"00"}"#,
            Carries::InTheClear,
        ),
        ("not json", Carries::Unknown),
    ] {
        assert_eq!(carries(body.as_bytes()), has, "{body}");
    }
}

/// Puts what an ask leaves in the bucket.
pub(super) async fn put_ask(app: &StateKeys, tail: &str, body: &[u8]) -> String {
    let at = root().whole(&format!("{}{tail}", crate::asks::folder(&root())));
    put_at(app, &at, body).await;
    at
}
