//! What a command asks the maps of an encrypted app, and is answered ([`crate::asks`]).

use wasmkeep_cluster::state_root::StateRoot;

use super::commands::{all, forbidding, put_at};
use super::*;
use crate::asks::{Answer, Ask, Asker, Call, Called, Carried, Carries, carries, key, open_called};
use crate::sealed::{ObjectName, SealedError, seal};

const ID: &str = "0123456789abcdef";
const ROW: &str = "alice@example.org";

fn root() -> StateRoot {
    StateRoot::new("prod", "acme", "shop")
}

fn asker(app: &StateKeys, secrets: &[SecretsKey]) -> Asker {
    Asker::new(&app.store, &root(), secrets.to_vec())
}

fn call() -> Call {
    Call {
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
    let carried = asker.carry(&at, call()).await.unwrap();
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
    let sealed = asker.carry(&at, call()).await.unwrap();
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
        let refused = asker.carry(&at, call()).await.unwrap_err();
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
            _ => drop(asker.carry(&at, call()).await.unwrap()),
        }
    }
    assert_eq!(all(&app).await, before);
    // All of the keys gone: the floor still knows.
    for at in before.keys().filter(|at| at.contains("state-keys/")) {
        let at = StorePath::from(at.as_str());
        app.store.delete(&at).await.unwrap();
    }
    refused(asker(&app, &keys), "by its upgrade floor").await;

    // One that never was encrypted is asked as before.
    let (_, app) = new_app();
    for keys in [&keys[..], &[]] {
        let carried = asker(&app, keys).carry(&at, call()).await;
        assert_eq!(carried, Ok(Carried::Plain(call())));
    }
    // With the credentials refused it is not known.
    let store = forbidding(&app, ("GET", "prod/formats/acme/shop/state-keys")).await;
    refused(Asker::new(&store, &root(), Vec::new()), "is not known").await;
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
