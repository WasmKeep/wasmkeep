//! Restores of an app that is encrypted (ADR 0051, section 7): into an empty
//! root, in place, into another prefix and under other secrets keys; what is
//! refused, before anything is written; and each one stopped at every request,
//! then resumed, given up or undone.
use super::parallel::{self, Traffic, clear_locks, dynamic, journal, killed, restore_now};
use super::sealed::{body, delete_under, reseal_all, rotate_all, why};
use super::*;
use object_store::memory::InMemory;
use std::path::Path;
use wasmkeep_cluster::state_root::StateRoot;
use wasmkeep_cluster::upgrade::STATE_SEALING_RELEASE;
use wasmkeep_server::sealed::{Form, peek};
use wasmkeep_server::secrets::SecretsKey;
use wasmkeep_server::state_keys::{Current, StateKeyError, StateKeys, Use};

use crate::sealed_app::{seal_app, secrets_key};

const FORMATS: &str = "formats/acme/shop/";
const ACTORS: &str = "state/acme/shop/actors/";

/// The number that each actor holds.
type State = BTreeMap<String, i64>;

fn holds(actors: &[(&str, i64)]) -> State {
    actors.iter().map(|(a, n)| ((*a).to_owned(), *n)).collect()
}

/// An app of four actors with files and assets, which was backed up before it
/// was encrypted and after.
struct App {
    app: parallel::App,
    /// It before it was encrypted.
    plain: Arc<InMemory>,
    /// Of it encrypted; `app.run` is of it plain.
    run: String,
    key: SecretsKey,
    file: PathBuf,
    /// Another secrets key.
    other: (SecretsKey, PathBuf),
    dir: tempfile::TempDir,
}

fn root(prefix: &str) -> StateRoot {
    StateRoot::new(prefix, "acme", "shop")
}

fn keys_in(store: &Store, prefix: &str) -> StateKeys {
    StateKeys::new(store.clone(), prefix, "acme", "shop")
}

fn line(number: u64, oldest: u64, used: Use) -> Current {
    Current {
        number,
        oldest,
        used,
    }
}

fn empty() -> Store {
    Arc::new(InMemory::new())
}

impl App {
    async fn new(used: Use) -> Self {
        let app = parallel::App::new().await;
        let plain = Arc::new(app.source.fork());
        let dir = tempfile::tempdir().unwrap();
        let (key, file) = secrets_key(dir.path(), "key");
        let other = secrets_key(dir.path(), "other");
        let source = dynamic(&app.source);
        set_floor(&source, STATE_SEALING_RELEASE).await;
        seal_app(&source, &root(""), &key, used).await;
        let mut new = Self {
            app,
            plain,
            run: String::new(),
            key,
            file,
            other,
            dir,
        };
        new.run = new.back_up(&source, &[&new.file]).await.unwrap();
        new
    }

    async fn back_up(&self, source: &Store, keys: &[&Path]) -> anyhow::Result<String> {
        let args = Create {
            bucket: "s3://source".into(),
            to: "s3://destination".into(),
            app: Some(("acme".into(), "shop".into())),
            all: false,
            history: History::Head,
            require_continuous: None,
            history_retention_secs: 3600,
            cache: None,
            to_env: None,
            secrets: given(keys),
        };
        create(&args, source, "", &self.archive(), "").await
    }

    fn archive(&self) -> Store {
        dynamic(&self.app.archive)
    }

    fn source(&self) -> Store {
        dynamic(&self.app.source)
    }

    fn own(&self) -> &[SecretsKey] {
        std::slice::from_ref(&self.key)
    }

    /// A restore of `run` to where the app was backed up, with its key.
    fn args(&self, run: &str, in_place: bool) -> Restore {
        let mut args = restore_args(run, in_place);
        args.deploy = Some(DeployChoice::Backup);
        args.bucket = "s3://source".into();
        args.writer = Some(STATE_SEALING_RELEASE);
        args.secrets = given(&[&self.file]);
        args
    }

    /// The live app after more writes, encrypted as it was.
    async fn moved_on(&self, used: Use) -> Store {
        let live = dynamic(&self.app.moved_on().await);
        seal_app(&live, &root(""), &self.key, used).await;
        live
    }

    async fn restore(&self, args: &Restore, target: &Store) -> anyhow::Result<()> {
        restore_now(args, &self.archive(), target).await
    }

    /// Every actor of a target, as a node that holds `key` alone reads it.
    async fn state(&self, store: &Store, prefix: &str, key: &SecretsKey) -> State {
        let opener = history::Opener::new(store, &root(prefix), vec![key.clone()]);
        let folder = format!("{}{ACTORS}counter/", root(prefix).prefix());
        let mut state = State::new();
        for path in list_bounded(store, &folder).await.unwrap().keys() {
            let name = path.split('/').next().unwrap();
            if state.contains_key(name) {
                continue;
            }
            let dir = tempfile::tempdir_in(self.dir.path()).unwrap();
            let db = dir.path().join("actor.db");
            let actor = wasmkeep_runtime::ActorAddress::new("acme", "counter", name).unwrap();
            let point = history::Point::Head;
            history::export_raw_with(store, &opener, &actor, point, &db, MAX)
                .await
                .unwrap_or_else(|e| panic!("{name}: {e}"));
            let conn = rusqlite::Connection::open(db).unwrap();
            let n = conn.query_row("SELECT n FROM counts", [], |r| r.get(0));
            state.insert(name.to_owned(), n.unwrap());
        }
        state
    }
}

fn given(files: &[&Path]) -> crate::SecretsKeyArgs {
    crate::SecretsKeyArgs {
        files: files.iter().map(|file| file.to_path_buf()).collect(),
    }
}

/// Every object of a bucket, by name and version.
async fn everything(store: &Store) -> Vec<(String, Option<String>)> {
    let all = list_bounded(store, "").await.unwrap();
    all.into_iter().map(|(k, m)| (k, m.e_tag)).collect()
}

/// How many objects of the history are plain, and how many sealed under each
/// number.
async fn forms(store: &Store, prefix: &str) -> (u64, BTreeMap<u64, u64>) {
    let (mut plain, mut sealed) = (0, BTreeMap::new());
    let folder = format!("{}{ACTORS}", root(prefix).prefix());
    for meta in list_bounded(store, &folder).await.unwrap().values() {
        match peek(&body(store, &meta.location).await).unwrap() {
            Form::Plain => plain += 1,
            Form::Sealed { number, .. } => *sealed.entry(number).or_default() += 1,
        }
    }
    (plain, sealed)
}

fn run_state() -> State {
    holds(&[("alice", 5), ("bob", 4), ("carol", 1), ("dave", 1)])
}

fn live_state() -> State {
    holds(&[
        ("alice", 5),
        ("bob", 3),
        ("carol", 1),
        ("dave", 1),
        ("eve", 3),
    ])
}

/// Back where it was: the bytes of the bucket, its data keys and its line.
/// Elsewhere: the same bytes, and a data key of its own for what comes next,
/// which the first app does not have. Under another prefix the keys are wrapped
/// for that one, and under another secrets key for that one alone.
#[tokio::test]
async fn an_encrypted_app_comes_back_encrypted() {
    for used in [Use::Sealed, Use::SealedOnly] {
        let app = App::new(used).await;
        for (bucket, prefix, other_key) in [
            ("s3://source", "", false),
            ("s3://elsewhere", "", false),
            ("s3://source/copy", "copy", false),
            ("s3://elsewhere/copy", "copy", true),
        ] {
            let at = format!("{bucket} {used:?}");
            let target = empty();
            let mut args = app.args(&app.run, false);
            args.bucket = bucket.into();
            let mut key = &app.key;
            if other_key {
                key = &app.other.0;
                args.secrets = given(&[&app.other.1]);
                args.from_secrets = vec![app.file.clone()];
            }
            let late = std::time::Duration::ZERO;
            restore::execute(&args, &app.archive(), "", &target, prefix, late)
                .await
                .unwrap_or_else(|e| panic!("{at}: {e:#}"));
            assert_eq!(app.state(&target, prefix, key).await, run_state(), "{at}");
            assert_eq!(forms(&target, prefix).await.0, 0, "{at}");
            for (tail, meta) in list_bounded(&app.source(), ACTORS).await.unwrap() {
                let there = Key::from(format!("{}{ACTORS}{tail}", root(prefix).prefix()));
                let there = body(&target, &there).await;
                assert_eq!(there, body(&app.source(), &meta.location).await, "{at}");
            }
            let keys = keys_in(&target, prefix);
            let own = std::slice::from_ref(key);
            let (now, current) = keys.read_current(own).await.unwrap().unwrap();
            let copy = bucket != "s3://source";
            assert_eq!(now, line(u64::from(copy), 0, used), "{at}");
            let live = keys_in(&app.source(), "").read(app.own(), 0).await.unwrap();
            assert_eq!(keys.read(own, 0).await.unwrap().id(), live.id(), "{at}");
            assert_eq!(current.id() == live.id(), !copy, "{at}");
            // Under no other secrets key than the one the nodes hold.
            for listed in keys.list().await.unwrap().into_values() {
                assert!(listed.reserved, "{at}");
                assert_eq!(listed.under, BTreeSet::from([key.id().to_owned()]), "{at}");
            }
            assert_eq!(floor_at_prefix(&target, prefix).await, "0.19", "{at}");
        }
    }
}

async fn floor_at_prefix(store: &Store, prefix: &str) -> String {
    let floor = format!("{}{FORMATS}floor", root(prefix).prefix());
    let floor = optional(store, &floor).await.unwrap();
    upgrade_floor::decode(floor.as_deref())
        .unwrap()
        .unwrap()
        .to_string()
}

/// What cannot open the run, or cannot be written for the target's nodes, is
/// refused before the target is written to.
#[tokio::test]
async fn a_restore_without_the_right_keys_writes_nothing() {
    let app = App::new(Use::Sealed).await;
    let key = app.key.id().to_owned();
    let (file, other) = (app.file.as_path(), app.other.1.as_path());
    for (secrets, from, words) in [
        (&[][..], &[][..], [key.as_str(), "none was given"]),
        (&[other], &[], [&key, "not with what was given"]),
        (&[other], &[other], [&key, "not with what was given"]),
        // The key that opens it, and nothing to leave the target under.
        (&[], &[file], ["encrypted", "--secrets-key"]),
    ] {
        let target = empty();
        let mut args = app.args(&app.run, false);
        args.secrets = given(secrets);
        args.from_secrets = from.iter().map(|file| file.to_path_buf()).collect();
        why(app.restore(&args, &target).await, &words);
        assert_eq!(everything(&target).await, [], "{words:?}");
    }
    // Over the app itself, encrypted under a key that was not given.
    let live = app.moved_on(Use::Sealed).await;
    let before = everything(&live).await;
    let archive = everything(&app.archive()).await;
    for (run, secrets) in [
        (&app.run, &[][..]),
        (&app.run, &[other]),
        (&app.app.run, &[]),
        (&app.app.run, &[other]),
    ] {
        let mut args = app.args(run, true);
        args.secrets = given(secrets);
        args.force = true;
        let words = [
            "encrypted in the target bucket",
            &key,
            "Nothing was changed",
        ];
        why(app.restore(&args, &live).await, &words);
        assert_eq!(everything(&live).await, before);
    }
    assert_eq!(everything(&app.archive()).await, archive);
}

/// The target has another data key of the same number: history of both cannot
/// be in one app. Its own stays as it was.
#[tokio::test]
async fn an_app_encrypted_under_other_data_keys_is_refused() {
    let app = App::new(Use::Sealed).await;
    for in_place in [true, false] {
        let live = if in_place {
            let live = dynamic(&app.plain);
            set_floor(&live, STATE_SEALING_RELEASE).await;
            live
        } else {
            empty()
        };
        // Drawn there, under the same secrets key.
        seal_app(&live, &root(""), &app.key, Use::Sealed).await;
        let before = everything(&live).await;
        let refused = app.restore(&app.args(&app.run, in_place), &live).await;
        why(refused, &["data key 0 is another key", "another prefix"]);
        assert_eq!(everything(&live).await, before);
    }
}

/// A run with plain history does not go into an app that takes none: in place,
/// and into the empty root of one that was deleted. It says which run. Where
/// plain history is still read, it does, and the output says so.
#[tokio::test]
async fn plain_history_is_not_restored_into_an_app_that_takes_none() {
    let app = App::new(Use::SealedOnly).await;
    let live = app.moved_on(Use::SealedOnly).await;
    let deleted: Store = empty();
    for (tail, meta) in list_bounded(&app.source(), FORMATS).await.unwrap() {
        let bytes = body(&app.source(), &meta.location).await;
        put(&deleted, &format!("{FORMATS}{tail}"), bytes, false)
            .await
            .unwrap();
    }
    for (target, in_place) in [(&live, true), (&deleted, false)] {
        let before = everything(target).await;
        let refused = app.restore(&app.args(&app.app.run, in_place), target).await;
        why(
            refused,
            &["sealed-only", &app.app.run, "Nothing was changed"],
        );
        assert_eq!(everything(target).await, before);
    }
    // The encrypted run goes to both.
    for (target, in_place) in [(&live, true), (&deleted, false)] {
        let args = app.args(&app.run, in_place);
        app.restore(&args, target).await.unwrap();
        assert_eq!(app.state(target, "", &app.key).await, run_state());
        let now = keys_in(target, "").current().await.unwrap();
        assert_eq!(now, Some(line(0, 0, Use::SealedOnly)));
    }

    let app = App::new(Use::Sealed).await;
    let live = app.moved_on(Use::Sealed).await;
    app.restore(&app.args(&app.app.run, true), &live)
        .await
        .unwrap();
    assert_eq!(app.state(&live, "", &app.key).await, run_state());
    assert_eq!(forms(&live, "").await.1, BTreeMap::new());
}

/// In place, an app that was not encrypted is from then on; one restored from
/// a run that took no plain history takes it again, as the run that undoes this
/// may hold some.
#[tokio::test]
async fn an_encrypted_run_encrypts_the_app_it_replaces() {
    let app = App::new(Use::SealedOnly).await;
    let live = dynamic(&app.plain);
    app.restore(&app.args(&app.run, true), &live).await.unwrap();
    assert_eq!(app.state(&live, "", &app.key).await, run_state());
    let keys = keys_in(&live, "");
    let sealed = Some(line(0, 0, Use::Sealed));
    assert_eq!(keys.current().await.unwrap(), sealed);
    // The run it left, of the plain app, undoes it, and the app stays encrypted.
    let undo = latest(&app.archive(), "").await.unwrap().unwrap();
    app.restore(&app.args(&undo, true), &live).await.unwrap();
    assert_eq!(app.state(&live, "", &app.key).await, run_state());
    assert_eq!(forms(&live, "").await.1, BTreeMap::new());
    assert_eq!(keys.current().await.unwrap(), sealed);
}

/// A run from before a rotation that ended: its objects are encrypted again
/// under the current data key, and the line does not go back. One from before a
/// rotation that has not ended keeps its bytes. Both runs, and the one made
/// between, still verify.
#[tokio::test]
async fn runs_under_a_rotated_data_key_are_restored() {
    let app = App::new(Use::SealedOnly).await;
    let live = app.moved_on(Use::SealedOnly).await;
    let keys = keys_in(&live, "");
    keys.rotate(app.own(), 0).await.unwrap();
    // Some of it under each number.
    reseal_all(&live, &app.key, 1, |path| path.contains("/alice/")).await;
    let both = app.back_up(&live, &[&app.file]).await.unwrap();
    assert_eq!(forms(&live, "").await.1.len(), 2);

    let begun: Store = Arc::new(fork(&live).await);
    app.restore(&app.args(&app.run, true), &begun)
        .await
        .unwrap();
    assert_eq!(app.state(&begun, "", &app.key).await, run_state());
    assert_eq!(forms(&begun, "").await, (0, BTreeMap::from([(0, 12)])));
    let now = keys_in(&begun, "").current().await.unwrap();
    assert_eq!(now, Some(line(1, 0, Use::SealedOnly)));

    rotate_all(&live, &app.key, 1).await;
    let after = keys.current().await.unwrap().unwrap();
    assert_eq!(after, line(2, 2, Use::SealedOnly));
    for (run, state) in [(&app.run, run_state()), (&both, live_state())] {
        app.restore(&app.args(run, true), &live).await.unwrap();
        assert_eq!(app.state(&live, "", &app.key).await, state);
        let (plain, sealed) = forms(&live, "").await;
        assert_eq!((plain, sealed.into_keys().collect()), (0, vec![2]));
        assert_eq!(keys.current().await.unwrap(), Some(after));
    }
    // Into an empty root, its own keys are enough: nothing there is newer.
    let target = empty();
    app.restore(&app.args(&both, false), &target).await.unwrap();
    assert_eq!(app.state(&target, "", &app.key).await, live_state());
    assert_eq!(forms(&target, "").await, forms_of(&[(0, 9), (1, 5)]));
    let secrets = app.own();
    for run in [&app.run, &both] {
        let keys = reading::Keys {
            secrets,
            ..Default::default()
        };
        let lanes = Lanes::one();
        verify(&app.archive(), "", run, None, false, &keys, &lanes)
            .await
            .unwrap();
    }
}

fn forms_of(sealed: &[(u64, u64)]) -> (u64, BTreeMap<u64, u64>) {
    (0, sealed.iter().copied().collect())
}

async fn fork(store: &Store) -> InMemory {
    let fork = InMemory::new();
    for meta in list_bounded(store, "").await.unwrap().into_values() {
        let bytes = body(store, &meta.location).await;
        fork.put(&meta.location, bytes.into()).await.unwrap();
    }
    fork
}

/// A run from before the secrets key was changed. The app that still has the
/// data keys opens it under the new one; elsewhere the old one is needed, and
/// is not left there. A key that was given up is refused as the target's.
#[tokio::test]
async fn a_run_from_before_the_secrets_key_was_changed() {
    let app = App::new(Use::Sealed).await;
    let live = app.moved_on(Use::Sealed).await;
    let (new, new_file) = &app.other;
    let keys = keys_in(&live, "");
    keys.wrap_again(app.own(), new).await.unwrap();
    // While both are there, both are needed: the target's nodes hold either.
    let mut args = app.args(&app.run, true);
    args.secrets = given(&[new_file]);
    let refused = app.restore(&args, &live).await;
    why(refused, &[app.key.id(), "rotate-key --finish"]);

    let retired = keys.retire_other_keys(new, app.own()).await.unwrap();
    assert_eq!(retired.deleted, 1);
    app.restore(&args, &live).await.unwrap();
    assert_eq!(app.state(&live, "", new).await, run_state());
    let under = |id: &str| BTreeSet::from([id.to_owned()]);
    assert_eq!(keys.list().await.unwrap()[&0].under, under(new.id()));

    // Both given: the one that was given up is not brought back.
    let before = everything(&live).await;
    args.secrets = given(&[new_file, &app.file]);
    why(app.restore(&args, &live).await, &["given up", app.key.id()]);
    assert_eq!(everything(&live).await, before);

    let target = empty();
    let mut args = app.args(&app.run, false);
    args.secrets = given(&[new_file]);
    why(app.restore(&args, &target).await, &[app.key.id()]);
    assert_eq!(everything(&target).await, []);
    args.from_secrets = vec![app.file.clone()];
    app.restore(&args, &target).await.unwrap();
    assert_eq!(app.state(&target, "", new).await, run_state());
    let listed = keys_in(&target, "").list().await.unwrap();
    assert_eq!(listed[&0].under, under(new.id()));
}

/// The target must be served by nodes that read encrypted history: the floor
/// that such an app has is part of its run, and one without is refused.
#[tokio::test]
async fn an_encrypted_run_is_not_restored_below_the_release_that_reads_it() {
    let app = App::new(Use::Sealed).await;
    let source = app.source();
    set_floor(&source, TEN).await;
    let run = app.back_up(&source, &[&app.file]).await.unwrap();
    for in_place in [false, true] {
        let target = if in_place { source.clone() } else { empty() };
        let before = everything(&target).await;
        let refused = app.restore(&app.args(&run, in_place), &target).await;
        why(refused, &["cannot serve that", "upgrade floor"]);
        assert_eq!(everything(&target).await, before);
    }
    // With its floor, by a version from before that release.
    let target = empty();
    let mut args = app.args(&app.run, false);
    args.writer = Some(TEN);
    why(app.restore(&args, &target).await, &["older than the app"]);
    assert_eq!(everything(&target).await, []);
}

/// Data keys that are gone, of a target whose state would be backed up first;
/// and an answer that did not come, which is not an app that is not encrypted.
#[tokio::test]
async fn a_restore_over_an_app_whose_keys_are_lost_is_refused() {
    use super::sealed::{Failing, denied, unavailable};
    let app = App::new(Use::Sealed).await;
    let live = app.moved_on(Use::Sealed).await;
    let refused = async |target: &Store, words: &[&str]| {
        for (run, secrets) in [
            (&app.run, true),
            (&app.app.run, true),
            (&app.app.run, false),
        ] {
            let before = everything(&live).await;
            let archive = everything(&app.archive()).await;
            let mut args = app.args(run, true);
            args.force = true;
            if !secrets {
                args.secrets = given(&[]);
            }
            let said = why(app.restore(&args, target).await, words);
            assert!(said.contains("Nothing was changed"), "{said}");
            assert_eq!(everything(&live).await, before);
            assert_eq!(everything(&app.archive()).await, archive);
        }
    };
    for (error, word) in [
        (denied as fn() -> object_store::Error, "may not read"),
        (unavailable, "provider request failed"),
    ] {
        let silent = Failing::of(&live, "state-keys", error);
        refused(&silent, &["not known", word]).await;
    }
    live.delete(&Key::from(format!("{FORMATS}state-keys/current")))
        .await
        .unwrap();
    refused(&live, &["current is missing"]).await;
    delete_under(&live, &format!("{FORMATS}state-keys/")).await;
    refused(&live, &["nothing says so", ACTORS]).await;
}

/// The other apps of a run are checked by their digests, where their key is not
/// at hand; the one that is restored must open.
#[tokio::test]
async fn one_app_of_a_run_is_restored_without_the_keys_of_the_others() {
    let app = App::new(Use::Sealed).await;
    let source = app.source();
    let blog = StateRoot::new("", "acme", "blog");
    let mut copied = Vec::new();
    for family in ["apps/acme/shop/", "state/acme/shop/actors/"] {
        for (tail, meta) in list_bounded(&dynamic(&app.plain), family).await.unwrap() {
            let bytes = body(&dynamic(&app.plain), &meta.location).await;
            copied.push((format!("{}{tail}", family.replace("shop", "blog")), bytes));
        }
    }
    for (path, bytes) in copied {
        put(&source, &path, bytes, false).await.unwrap();
    }
    seal_app(&source, &blog, &app.other.0, Use::Sealed).await;
    let args = Create {
        bucket: "s3://source".into(),
        to: "s3://destination".into(),
        app: None,
        all: true,
        history: History::Head,
        require_continuous: None,
        history_retention_secs: 3600,
        cache: None,
        to_env: None,
        secrets: given(&[&app.file, &app.other.1]),
    };
    let run = create(&args, &source, "", &app.archive(), "")
        .await
        .unwrap();
    let target = empty();
    app.restore(&app.args(&run, false), &target).await.unwrap();
    assert_eq!(app.state(&target, "", &app.key).await, run_state());
    // Not even of the other can an object be damaged.
    let loaded = load(&app.archive(), "", &run).await.unwrap();
    let actors = loaded.actors.iter().map(|path| disk_actor(path).unwrap());
    let object = actors
        .filter(|actor| text(actor, "prefix").unwrap().contains("/blog/"))
        .map(|actor| actor["objects"].as_object().unwrap().clone())
        .find_map(|objects| objects.into_values().next())
        .unwrap();
    let object = Key::from(format!("data/{}", text(&object, "sha256").unwrap()));
    super::sealed::flip(&app.archive(), &object, 90).await;
    let target = empty();
    let refused = app.restore(&app.args(&run, false), &target).await;
    why(refused, &["/blog/"]);
    assert_eq!(everything(&target).await, []);
}

/// An actor whose alarm is found in its database alone, which its history
/// opens.
#[tokio::test]
async fn the_alarm_of_an_encrypted_actor_with_a_long_name_comes_back() {
    let mut f = Fixture::new().await;
    let name = "z".repeat(250);
    let encoded = wasmkeep_storage::encode_segment(&name);
    let address = format!("acme/counter/{name}");
    f.db.set_meta("address", &address).unwrap();
    f.db.take_changes().unwrap();
    let bytes = f.db.snapshot().unwrap().to_ltx(1, 1, 100).unwrap();
    delete_under(&f.source, ACTORS).await;
    let id = SegmentId {
        generation: 1,
        txid: 1,
    };
    let path = format!("{ACTORS}counter/{encoded}/{}", snapshot_key(id));
    put(&f.source, &path, bytes, false).await.unwrap();
    set_floor(&f.source, STATE_SEALING_RELEASE).await;
    let (key, file) = secrets_key(f._dir.path(), "key");
    seal_app(&f.source, &root(""), &key, Use::SealedOnly).await;
    let mut args = f.args();
    args.secrets = given(&[&file]);
    let run = create(&args, &f.source, "", &f.dest, "").await.unwrap();
    let target = empty();
    let mut args = restore_args(&run, false);
    args.writer = Some(STATE_SEALING_RELEASE);
    args.secrets = given(&[&file]);
    restore_now(&args, &f.dest, &target).await.unwrap();
    let alarms = list_bounded(&target, "state/acme/shop/alarms/")
        .await
        .unwrap();
    let alarm = alarms.keys().next().unwrap();
    let alarm = wasmkeep_cluster::alarm_index::parse_listed(alarm).unwrap();
    assert_eq!(alarm.name, name);
}

/// A restore, and what must be there before it and after.
struct Case {
    name: &'static str,
    target: Store,
    run: String,
    bucket: &'static str,
    /// What an undo brings back; `None`: into an empty root.
    before: Option<State>,
    /// How the app stands at the end.
    ends: Current,
}

impl App {
    /// Into an empty root, the app's own place and another; and in place, over
    /// the app after a rotation that ended, over one that is not encrypted, and
    /// a plain run over one that is.
    async fn cases(&self) -> Vec<Case> {
        let rotated = self.moved_on(Use::SealedOnly).await;
        keys_in(&rotated, "").rotate(self.own(), 0).await.unwrap();
        rotate_all(&rotated, &self.key, 1).await;
        let plain = {
            let live = Arc::new(self.plain.fork());
            let store = dynamic(&live);
            let gone = format!("{ACTORS}counter/dave/{}", parallel::segment(1));
            store.delete(&Key::from(gone)).await.unwrap();
            store
        };
        let mut sealed = run_state();
        sealed.remove("dave");
        vec![
            Case {
                name: "the same place",
                target: empty(),
                run: self.run.clone(),
                bucket: "s3://source",
                before: None,
                ends: line(0, 0, Use::SealedOnly),
            },
            Case {
                name: "a copy",
                target: empty(),
                run: self.run.clone(),
                bucket: "s3://elsewhere",
                before: None,
                ends: line(1, 0, Use::SealedOnly),
            },
            Case {
                name: "over a rotated app",
                target: rotated,
                run: self.run.clone(),
                bucket: "s3://source",
                before: Some(live_state()),
                ends: line(2, 2, Use::SealedOnly),
            },
            Case {
                name: "over a plain app",
                target: plain,
                run: self.run.clone(),
                bucket: "s3://source",
                before: Some(sealed),
                ends: line(0, 0, Use::Sealed),
            },
        ]
    }
}

/// Where a restore stopped: nothing of its history is there without what opens
/// it, under a line that says so, and nothing is in the clear that was not in
/// the run.
async fn sound(app: &App, case: &Case, target: &Store, at: &str) {
    let phase = journal(target).await;
    let phase = phase.as_ref().map(|j| text(j, "phase").unwrap());
    let keys = keys_in(target, "");
    // Behind nothing it said before, and never `none` over encrypted history.
    let stands = match keys.read_current(app.own()).await {
        Ok(stands) => stands.map(|(now, _)| now),
        Err(e) => panic!("{at}: {e}"),
    };
    let began = keys_in(&case.target, "").current().await.unwrap();
    if let Some(began) = began {
        assert!(!stands.unwrap().is_behind(&began), "{at}: {stands:?}");
    }
    let (plain, sealed) = forms(target, "").await;
    if !sealed.is_empty() {
        let stands = stands.unwrap_or_else(|| panic!("{at}: no line"));
        assert!(stands.used > Use::Unused, "{at}: {stands:?}");
        assert!(*sealed.keys().next_back().unwrap() <= stands.number, "{at}");
    }
    if phase != Some("copy") {
        return;
    }
    assert_eq!(plain, 0, "{at}: in the clear");
    let opener = history::Opener::new(target, &root(""), app.own().to_vec());
    for (tail, meta) in list_bounded(target, ACTORS).await.unwrap() {
        let parts: Vec<_> = tail.splitn(3, '/').collect();
        let of = (parts[0], parts[1], parts[2]);
        let bytes = body(target, &meta.location).await.into();
        let read = opener.open_read(of, bytes, MAX, history::Place::Live).await;
        assert!(read.is_ok(), "{at}: {tail}: {:?}", read.err());
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Then {
    Resume,
    /// `--abort` where that is allowed.
    Abort,
    /// The run that the restore made of what it replaced.
    Undo,
}

/// Stops the restore of `case` at every `stride`th request from `first`, or
/// makes that one fail, lands it or not, and goes on as told.
async fn stopped_everywhere(app: &App, case: &Case, then: Then, first: usize, stride: usize) {
    let in_place = case.before.is_some();
    let mut args = app.args(&case.run, in_place);
    args.bucket = case.bucket.into();
    let mut went_on = 0;
    for stop in (first..).step_by(stride) {
        let at = format!("{}, {then:?}, stopped at {stop}", case.name);
        let archive = dynamic(&Arc::new(app.app.archive.fork()));
        let target: Store = Arc::new(fork(&case.target).await);
        let traffic = Traffic::new(stop as u64, Some(stop), None, false);
        let ended = killed(&args, &archive, &target, &traffic).await;
        if !ended.unwrap_or_else(|e| panic!("{at}: {e:#}")) {
            break;
        }
        sound(app, case, &target, &at).await;
        clear_locks(&archive, &target).await;
        let begun = journal(&target).await;
        let phase = begun.as_ref().map(|j| text(j, "phase").unwrap().to_owned());
        let undo = begun.as_ref().map(|j| j["before_restore"].clone());
        let run = |args: Restore| {
            let (archive, target, at) = (archive.clone(), target.clone(), at.clone());
            async move {
                let done = restore_now(&args, &archive, &target).await;
                done.unwrap_or_else(|e| panic!("{at}: {e:#}"));
            }
        };
        let restored = optional(&target, "apps/acme/shop/restored").await.unwrap();
        let mut next = args.clone();
        let want = match (then, phase.as_deref()) {
            // It was over.
            (_, None) if restored.is_some() => run_state(),
            (Then::Resume, _) => {
                run(next).await;
                run_state()
            }
            (Then::Abort | Then::Undo, None) | (Then::Undo, Some("prepare")) => continue,
            (Then::Abort, Some(phase)) if in_place && phase != "prepare" => continue,
            (Then::Abort, _) => {
                let copied = keys_of(&target).await;
                let copied = copied.iter().filter(|key| key.starts_with(ACTORS));
                let whole = copied.count() == 12;
                (next.abort, next.run) = (true, None);
                run(next).await;
                let state = app.state(&target, "", &app.key).await;
                assert_eq!(state, case.before.clone().unwrap_or_default(), "{at}");
                // At most `sealed`, but if all was restored and read back.
                let now = keys_in(&target, "").current().await.unwrap();
                let only = now.is_some_and(|now| now.used == Use::SealedOnly);
                assert!(in_place || whole || !only, "{at}");
                // And from the beginning.
                run(args.clone()).await;
                run_state()
            }
            (Then::Undo, _) => {
                next.run = Some(undo.unwrap().as_str().unwrap().into());
                run(next).await;
                case.before.clone().unwrap()
            }
        };
        went_on += 1;
        assert_eq!(app.state(&target, "", &app.key).await, want, "{at}");
        assert!(journal(&target).await.is_none(), "{at}");
        let now = keys_in(&target, "").current().await.unwrap();
        let Some(now) = now else {
            // Undone before a data key was brought: it never was encrypted.
            assert!(then == Then::Undo && forms(&target, "").await.1.is_empty());
            continue;
        };
        // One stopped while it drew a number may have left it unused.
        let least = Current {
            number: now.number.min(case.ends.number),
            ..now
        };
        assert_eq!(least, case.ends, "{at}: {now:?}");
        assert!(now.number <= case.ends.number + 1, "{at}: {now:?}");
    }
    assert!(went_on > 3, "{}, {then:?}: {went_on}", case.name);
}

/// One request in `some` is looked at: all of them take minutes, so only with
/// `WASMKEEP_TEST_EVERY_REQUEST` set.
fn one_in(some: usize) -> usize {
    if std::env::var_os("WASMKEEP_TEST_EVERY_REQUEST").is_some() {
        1
    } else {
        some
    }
}

#[tokio::test(start_paused = true)]
async fn a_restore_stopped_at_any_request_goes_on() {
    let app = App::new(Use::SealedOnly).await;
    for case in app.cases().await {
        stopped_everywhere(&app, &case, Then::Resume, 0, one_in(13)).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_restore_stopped_at_any_request_is_given_up() {
    let app = App::new(Use::SealedOnly).await;
    for case in app.cases().await {
        stopped_everywhere(&app, &case, Then::Abort, 1, one_in(11)).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_restore_in_place_stopped_at_any_request_is_undone() {
    let app = App::new(Use::SealedOnly).await;
    for case in app.cases().await {
        if case.before.is_some() {
            stopped_everywhere(&app, &case, Then::Undo, 0, one_in(11)).await;
        }
    }
}

/// A request that fails, applied or not, among others in flight: the restore
/// fails or goes on, and run again it ends.
#[tokio::test(start_paused = true)]
async fn a_request_that_fails_leaves_a_restore_to_resume() {
    let app = App::new(Use::SealedOnly).await;
    for case in app.cases().await {
        let mut args = app.args(&case.run, case.before.is_some());
        args.bucket = case.bucket.into();
        let mut failed = 0;
        let some = one_in(34);
        let each = |n| [(n, false), (n + some / 2, true)];
        for (nth, lost) in (0..600).step_by(some).flat_map(each) {
            let at = format!("{}, request {nth} failed, lost {lost}", case.name);
            let archive = dynamic(&Arc::new(app.app.archive.fork()));
            let target: Store = Arc::new(fork(&case.target).await);
            let traffic = Traffic::new(nth as u64, None, Some(nth), lost);
            let ended = killed(&args, &archive, &target, &traffic).await;
            sound(&app, &case, &target, &at).await;
            if ended.is_err() {
                failed += 1;
                clear_locks(&archive, &target).await;
                let begun = journal(&target).await.is_some();
                let restored = optional(&target, "apps/acme/shop/restored").await.unwrap();
                if begun || restored.is_none() {
                    restore_now(&args, &archive, &target)
                        .await
                        .unwrap_or_else(|e| panic!("{at}: {e:#}"));
                }
            }
            assert_eq!(app.state(&target, "", &app.key).await, run_state(), "{at}");
        }
        assert!(failed > 3, "{}: {failed}", case.name);
    }
}

/// Credentials that may not write the data keys: found out before anything of
/// the state it replaces is removed, or of the run's history is there.
#[tokio::test]
async fn a_bucket_that_refuses_the_data_keys_loses_nothing() {
    use super::sealed::{Failing, denied};
    let app = App::new(Use::Sealed).await;
    for in_place in [true, false] {
        let live = if in_place {
            dynamic(&app.plain)
        } else {
            empty()
        };
        let state = async || {
            let mut state = everything(&live).await;
            state.retain(|(key, _)| key.starts_with("state/"));
            state
        };
        let before = state().await;
        let target = Failing::of_writes(&live, "state-keys/", denied);
        let refused = app.restore(&app.args(&app.run, in_place), &target).await;
        why(refused, &["permission denied", "state-keys"]);
        assert_eq!(state().await, before);
    }
}

/// The lost key of a number that the target's line names is an error, not a
/// line to write over.
#[tokio::test]
async fn a_target_whose_line_does_not_check_out_is_left_alone() {
    let app = App::new(Use::Sealed).await;
    let live = app.moved_on(Use::Sealed).await;
    let current = Key::from(format!("{FORMATS}state-keys/current"));
    let mut bytes = body(&live, &current).await;
    let last = bytes.len() - 2;
    bytes[last] = if bytes[last] == b'0' { b'1' } else { b'0' };
    live.put(&current, bytes.into()).await.unwrap();
    let before = everything(&live).await;
    let refused = app.restore(&app.args(&app.run, true), &live).await;
    why(refused, &["not authentic"]);
    assert_eq!(everything(&live).await, before);
    let read = keys_in(&live, "").read_current(app.own()).await;
    assert_eq!(read.map(drop), Err(StateKeyError::Forged));
}
