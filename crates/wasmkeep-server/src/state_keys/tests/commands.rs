//! What the commands do with an app's data keys: `wasmkeep state status`,
//! `seal` and `rotate-key`, and the end of a change of secrets key.

use wasmkeep_cluster::app_format::{
    self,
    floor::{self, Minor},
};
use wasmkeep_cluster::sealed_state::{SealedState, Seen};
use wasmkeep_cluster::state_root::{Family, StateRoot};
use wasmkeep_cluster::upgrade::STATE_SEALING_RELEASE;

use super::*;
use crate::sealed::{ObjectName, seal};

pub(super) const NEXT: Minor = STATE_SEALING_RELEASE;
const FORMAT: &str = "prod/formats/acme/shop/recorded-head";

pub(super) fn root() -> StateRoot {
    StateRoot::new("prod", "acme", "shop")
}

pub(super) async fn put_at(app: &StateKeys, key: &str, body: &[u8]) {
    let body = PutPayload::from(body.to_vec());
    app.store.put(&StorePath::from(key), body).await.unwrap();
}

/// The name of the segment at transaction `n + 1`.
pub(super) fn object(n: u64) -> String {
    format!("wal/{:016x}-{:016x}-{:016x}.ltx", n + 1, 1, 1)
}

/// A history object, sealed under `key` or plain. Its name in the bucket.
pub(super) async fn history_object(app: &StateKeys, n: u64, key: Option<&DataKey>) -> String {
    let object = object(n);
    let ltx = b"LTX1 and a file".to_vec();
    let name = ObjectName::history(&root(), "cart", "78", &object);
    let body = key.map_or_else(|| ltx.clone(), |key| seal(key, &name, ltx.clone()).unwrap());
    let at = root().bucket_key(Family::History, &format!("cart/78/{object}"));
    put_at(app, &at, &body).await;
    at
}

/// Everything in the bucket but the probes, to see that nothing changed.
pub(super) async fn all(app: &StateKeys) -> BTreeMap<String, Vec<u8>> {
    let metas: Vec<_> = app.store.list(None).try_collect().await.unwrap();
    let mut out = BTreeMap::new();
    for meta in metas {
        let body = app.store.get(&meta.location).await.unwrap();
        let body = body.bytes().await.unwrap().to_vec();
        out.insert(meta.location.to_string(), body);
    }
    out
}

/// An app whose floor is at the release that seals state, and its operator, as
/// a `wasmkeep` of that release.
pub(super) async fn next_release() -> (Arc<Bucket>, StateKeys, Operator) {
    let (bucket, app) = new_app();
    put_at(&app, FLOOR, &floor::encode(NEXT)).await;
    put_at(&app, FORMAT, app_format::ENABLED_BODY).await;
    let operator = Operator::new(bucket.clone(), "/prod/", "acme", "shop").with_built(NEXT);
    (bucket, app, operator)
}

/// The text and the JSON of a report hold no 4 bytes in a row of a data key,
/// of a secrets key or of a wrapped copy, in hex or as numbers.
async fn assert_no_key(app: &StateKeys, keys: &[SecretsKey], shown: &str) {
    let mut secret: Vec<Vec<u8>> = Vec::new();
    for number in app.list().await.unwrap().into_keys() {
        if let Ok(plain) = app.open(keys, number).await {
            secret.push(plain[..KEY_LEN].to_vec());
        }
    }
    secret.push(vec![0x11; 4]);
    secret.push(vec![0x22; 4]);
    for bytes in secret {
        for part in bytes.windows(4) {
            assert!(!shown.contains(&hex(part)), "{shown}");
            assert!(!shown.contains(&format!("{part:?}")), "{shown}");
        }
    }
}

const DAY: u64 = 24 * 60 * 60 * 1000;

#[tokio::test]
async fn a_status_says_what_it_can_with_and_without_a_key() {
    let (bucket, app) = new_app();
    let keys = two_keys();
    let now = crate::alarm::now_ms();
    let none = app.report(&[], None, now).await.unwrap();
    assert_eq!(
        (none.sealed(), &none.standing),
        (Some(false), &Standing::NoKeys)
    );
    // Nothing there: so says the bucket, and the history was not read.
    assert!(none.problems.is_empty() && none.not_checked.len() == 1);
    assert!(!none.is_checked() && none.to_text().contains("NOT READ"));
    let read = app.history(None).await.unwrap();
    let none = app.report(&[], Some(read), now).await.unwrap();
    assert!(none.is_checked() && none.not_checked.is_empty());
    assert!(!none.to_text().contains("NOT READ"));

    app.first(&keys[..1]).await.unwrap();
    let unused = app.report(&keys, None, now).await.unwrap();
    assert_eq!(unused.sealed(), Some(false));
    assert_eq!(unused.to_json()["state"], "unused");
    app.advance(
        &keys,
        current(0, 0, Use::Unused),
        current(0, 0, Use::Sealed),
    )
    .await
    .unwrap();
    app.rotate(&keys, 0).await.unwrap();
    app.wrap_again(&keys, &keys[1]).await.unwrap();
    for key in &keys {
        app.try_copy(key).await.unwrap();
    }

    // With both keys: nothing left to check but the history.
    let later = crate::alarm::now_ms() + 41 * DAY + DAY / 8;
    let whole = app.report(&keys, None, later).await.unwrap();
    assert_eq!(whole.sealed(), Some(true));
    assert!(whole.problems.is_empty(), "{:?}", whole.problems);
    assert_eq!(whole.not_checked.len(), 1, "{:?}", whole.not_checked);
    let text = whole.to_text();
    for part in [
        "acme/shop: sealed; plain history is still read",
        "data key 1, oldest accepted 0, use sealed (authentic)",
        "data key 0: age 41 d 3 h",
        "data key 1 (current): age 41 d 3 h",
        &format!("under secrets key {}: opens", keys[1].id()),
    ] {
        assert!(text.contains(part), "{part}: {text}");
    }
    let json = whole.to_json();
    assert_eq!(json["current"]["authentic"], true);
    assert_eq!(
        (&json["sealed"], &json["checked"]),
        (&true.into(), &true.into())
    );
    assert!(!text.contains("NOT CHECKED") && text.contains("static assets"));
    assert_eq!(
        json["data_keys"][1]["age_secs"],
        (41 * DAY + DAY / 8) / 1000
    );

    // Without a key: the numbers and who wraps them, no age, and no claim.
    let blind = app.report(&[], None, later).await.unwrap();
    assert_eq!(blind.sealed(), Some(true));
    assert!(blind.problems.is_empty(), "{:?}", blind.problems);
    let blind_text = blind.to_text();
    assert!(
        blind_text.contains("use sealed (not checked)"),
        "{blind_text}"
    );
    assert!(blind_text.contains("age unknown"), "{blind_text}");
    assert!(
        blind_text.contains("no secrets key was given"),
        "{blind_text}"
    );
    // The line, four copies, the history.
    assert_eq!(blind.not_checked.len(), 6, "{blind_text}");
    let blind_json = blind.to_json();
    assert!(blind_json["current"]["authentic"].is_null());
    assert_eq!(blind_json["checked"], false);
    let headline = blind_text.lines().next().unwrap();
    assert!(headline.contains("As written, NOT CHECKED"), "{headline}");
    assert!(blind_json["data_keys"][0]["age_secs"].is_null());

    // With a key that wraps none of them: named, and not taken for a damage.
    let third = [secrets_key("33")];
    let other = app.report(&third, None, later).await.unwrap();
    assert!(other.problems.is_empty(), "{:?}", other.problems);
    assert!(other.to_text().contains(keys[0].id()));

    // A clock that is behind, or was: unknown, not zero and not negative.
    let behind = app.report(&keys, None, now - DAY).await.unwrap();
    assert_eq!(behind.age(0), None);
    let behind_text = behind.to_text();
    assert!(
        behind_text.contains("data key 0: age unknown"),
        "{behind_text}"
    );
    // Of the current one, which no rotation by age would come for: to act on.
    assert_eq!(behind.to_do.len(), 1, "{behind_text}");
    assert!(behind.to_do[0].contains("age of data key 1, the current one"));
    assert!(behind_text.contains("To do:") && behind.problems.is_empty());
    assert!(whole.to_do.is_empty() && blind.to_do.is_empty());

    for report in [&whole, &blind, &other, &behind] {
        let shown = format!("{report:?} {} {:#}", report.to_text(), report.to_json());
        assert_no_key(&app, &keys, &shown).await;
    }
    check(&bucket, &keys, &[], "reports").await;
}

type Damage = (&'static str, String, Option<Vec<u8>>, bool, &'static str);

/// An app that was restored elsewhere from a backup of after a rotation's end has nothing of
/// the data keys before: nothing needs them there, so nothing is wrong. It is if the app
/// still takes what is under one, or if something is.
#[tokio::test]
async fn a_data_key_that_the_app_takes_no_more_may_be_gone() {
    let keys = two_keys();
    let (_, app) = new_app();
    app.first(&keys).await.unwrap();
    let (unused, sealed) = (current(0, 0, Use::Unused), current(0, 0, Use::Sealed));
    app.advance(&keys, unused, sealed).await.unwrap();
    let first = app.read(&keys, 0).await.unwrap();
    app.rotate(&keys, 0).await.unwrap();
    app.rotate(&keys, 1).await.unwrap();
    for (at, _) in all(&app).await {
        if at.contains("/0000000000000000.") {
            app.store.delete(&StorePath::from(at)).await.unwrap();
        }
    }
    let gone = "data key 0: nothing is left of it";
    let says = async |history: bool| {
        let history = match history {
            true => Some(app.history(None).await.unwrap()),
            false => None,
        };
        let report = app.report(&keys, history, 0).await.unwrap();
        let has = |all: &[String]| all.iter().any(|one| one.contains(gone));
        (has(&report.problems), has(&report.notes))
    };
    assert_eq!(says(false).await, (true, false), "still taken");
    let (from, to) = (current(2, 0, Use::Sealed), current(2, 1, Use::Sealed));
    app.advance(&keys, from, to).await.unwrap();
    assert_eq!(says(false).await, (false, true));
    assert_eq!(says(true).await, (false, true));
    history_object(&app, 0, Some(&first)).await;
    assert_eq!(says(true).await, (true, false), "something is under it");
}

/// Each way in which something is missing or damaged is named, with a key and,
/// where names and forms are enough, without.
#[tokio::test]
async fn a_status_names_what_is_missing_or_damaged() {
    let keys = two_keys();
    let id = |n: usize| keys[n].id().to_owned();
    let damages: Vec<Damage> = vec![
        // What, the object, what is put there (`None`: deleted), whether it
        // is seen without a key, what is said.
        ("the line", CURRENT.into(), None, true, "current is missing"),
        (
            "the line's form",
            CURRENT.into(),
            Some(b"x\n".into()),
            true,
            "corrupt",
        ),
        (
            "the line's MAC",
            CURRENT.into(),
            Some(
                format!(
                    "{} {}\n",
                    current(1, 0, Use::Sealed).shown(),
                    "00".repeat(32)
                )
                .into(),
            ),
            false,
            "not authentic",
        ),
        (
            "a reservation",
            copy_name(0, RESERVATION),
            None,
            true,
            "its reservation",
        ),
        (
            "a reservation's form",
            copy_name(0, RESERVATION),
            Some(b"x\n".into()),
            true,
            "corrupt state-keys/0000000000000000.id",
        ),
        (
            "a reservation of another key",
            copy_name(0, RESERVATION),
            Some(format!("{}\n", "ab".repeat(16)).into()),
            false,
            "copies that differ",
        ),
        (
            "a copy's form",
            copy_name(0, &id(0)),
            Some(b"wasmkeep-state-key 1\n".into()),
            true,
            "data key 0, under secrets key",
        ),
        (
            "a copy too long to be one",
            copy_name(0, &id(0)),
            Some(vec![b'x'; MAX_OBJECT + 1]),
            true,
            "data key 0, under secrets key",
        ),
        (
            "a copy of a later form",
            copy_name(0, &id(0)),
            Some(b"wasmkeep-state-key 2\nx\n".into()),
            true,
            "later form",
        ),
        (
            "a copy of another number",
            copy_name(0, &id(0)),
            Some(wrap(&keys[0], &place(), 1, &plain(9)).unwrap()),
            false,
            "does not open",
        ),
        (
            "a copy of another key",
            copy_name(0, &id(0)),
            Some(wrap(&keys[0], &place(), 0, &plain(9)).unwrap()),
            false,
            "copies that differ",
        ),
    ];
    for (what, name, body, seen_blind, said) in damages {
        let (_, app) = new_app();
        app.first(&keys).await.unwrap();
        let (unused, sealed) = (current(0, 0, Use::Unused), current(0, 0, Use::Sealed));
        app.advance(&keys, unused, sealed).await.unwrap();
        app.rotate(&keys, 0).await.unwrap();
        match body {
            Some(body) => put_raw(&app, &name, &body).await,
            None => app.store.delete(&app.path(&name)).await.unwrap(),
        }
        let before = all(&app).await;
        for (given, seen) in [(&keys[..], true), (&[][..], seen_blind)] {
            let report = app.report(given, None, 0).await.unwrap();
            let problems = report.problems.join("\n");
            assert_eq!(problems.contains(said), seen, "{what}: {problems}");
            assert_eq!(report.problems.is_empty(), !seen, "{what}: {problems}");
            assert!(report.to_text().contains("Missing or damaged:") == seen);
        }
        assert_eq!(all(&app).await, before, "{what}: a status wrote");
    }
}

/// A number is only ever taken after all the others: one that is skipped was
/// there. One that has no copy is told by what is sealed under it.
#[tokio::test(start_paused = true)]
async fn a_status_tells_a_lost_number_from_one_never_used() {
    let (_, app) = new_app();
    let keys = two_keys();
    app.first(&keys).await.unwrap();
    let second = app.rotate(&keys, 0).await.unwrap();
    let reserved = format!("{}\n", "ab".repeat(16));
    put_raw(&app, &copy_name(2, RESERVATION), reserved.as_bytes()).await;
    app.rotate(&keys, 1).await.unwrap();
    let (from, to) = (current(3, 0, Use::Unused), current(3, 0, Use::Sealed));
    app.advance(&keys, from, to).await.unwrap();
    let report = async |history| app.report(&keys, history, 0).await.unwrap();
    let blind = report(None).await;
    assert!(blind.problems.is_empty(), "{:?}", blind.problems);
    let note = blind.notes.join("\n");
    assert!(note.contains("data key 2") && note.contains("--history"));

    history_object(&app, 1, Some(&second)).await;
    let clear = report(Some(app.history(None).await.unwrap())).await;
    assert!(clear.problems.is_empty(), "{:?}", clear.problems);
    assert!(
        clear
            .notes
            .join(" ")
            .contains("No object of the history names it")
    );

    let gone = DataKey::new(2, DataKeyId::new([0xab; ID_LEN]), &[7; KEY_LEN]);
    history_object(&app, 2, Some(&gone)).await;
    let lost = report(Some(app.history(None).await.unwrap())).await;
    assert!(
        lost.problems[0].contains("data key 2"),
        "{:?}",
        lost.problems
    );
    assert!(
        lost.problems[0].contains("cannot be read"),
        "{:?}",
        lost.problems
    );

    // Nothing left of 0 and 1, and of what `current` names.
    for number in [0, 1, 3] {
        for suffix in [RESERVATION, keys[0].id(), keys[1].id()] {
            let at = app.path(&copy_name(number, suffix));
            app.store.delete(&at).await.unwrap();
        }
    }
    let lost = report(None).await.problems.join("\n");
    assert!(lost.contains("data keys 0 to 1: nothing is left"), "{lost}");
    assert!(lost.contains("data key 3: nothing is left"), "{lost}");
    assert!(lost.contains("data key 3 is missing"), "{lost}");
}

/// The history is counted by first bytes: segments, snapshots and staged
/// databases, not the requests beside them.
#[tokio::test]
async fn a_history_is_counted_by_first_bytes() {
    let (_, app) = new_app();
    let keys = two_keys();
    let first = app.first(&keys).await.unwrap();
    let second = app.rotate(&keys, 0).await.unwrap();
    assert_eq!(app.history(None).await.unwrap(), History::default());
    history_object(&app, 0, None).await;
    let example = history_object(&app, 1, Some(&first)).await;
    history_object(&app, 2, Some(&first)).await;
    history_object(&app, 3, Some(&second)).await;
    let staged = root().bucket_key(Family::Restores, "cart/78/00");
    put_at(&app, &staged, b"a request").await;
    put_at(&app, &format!("{staged}.ltx"), b"LTX1").await;
    // Another app's, and what is no history.
    put_at(&app, "prod/state/acme/shop2/actors/cart/78/wal/1", b"LTX1").await;
    put_at(&app, "prod/state/acme/shop/owners/cart/78", b"x").await;
    let found = app.history(None).await.unwrap();
    assert_eq!((found.plain, found.unreadable, found.total()), (2, 0, 5));
    let under = &found.sealed[&0];
    assert_eq!((under.count(), found.sealed[&1].count()), (2, 1));
    assert_eq!(under.by_id[&first.id().to_string()], 2);
    assert!(under.example.starts_with(&example[..example.len() - 1]));
    assert_eq!((found.below(0), found.below(1), found.below(2)), (0, 2, 3));
    assert_eq!(app.history(Some(3)).await.unwrap().total(), 3);

    let base = root().bucket_base(Family::History);
    let named = |n| format!("{base}/cart/78/{}", object(n));
    put_at(&app, &named(8), b"").await;
    put_at(&app, &named(9), b"WKSEAL\x00\x02 and more").await;
    // What no reader takes for history is named, and not looked at.
    for other in ["cart/78/wal/notes", "cart/notes", "notes"] {
        put_at(&app, &format!("{base}/{other}"), b"LTX1").await;
    }
    let found = app.history(None).await.unwrap();
    assert_eq!((found.unreadable, found.total()), (2, 7));
    assert_eq!((found.other, found.other_named.len()), (3, 3));
    let report = app.report(&keys, Some(found), 0).await.unwrap();
    let problems = report.problems.join("\n");
    assert!(problems.contains(".ltx (empty)"), "{problems}");
    let notes = report.notes.join("\n");
    assert!(notes.contains("cart/78/wal/notes"), "{notes}");
    // The app has data keys that nothing uses, and sealed history.
    assert!(
        problems.contains("does not say that the app is sealed"),
        "{problems}"
    );
}

/// What readers refuse is a problem in a status that read the history.
#[tokio::test]
async fn a_status_names_history_that_readers_refuse() {
    let (_, app) = new_app();
    let keys = two_keys();
    let first = app.first(&keys).await.unwrap();
    let steps = [current(0, 0, Use::Unused), current(0, 0, Use::SealedOnly)];
    app.advance(&keys, steps[0], steps[1]).await.unwrap();
    app.rotate(&keys, 0).await.unwrap();
    let (from, to) = (
        current(1, 0, Use::SealedOnly),
        current(1, 1, Use::SealedOnly),
    );
    app.advance(&keys, from, to).await.unwrap();
    history_object(&app, 0, None).await;
    history_object(&app, 1, Some(&first)).await;
    let foreign = DataKey::new(1, DataKeyId::new([1; ID_LEN]), &[7; KEY_LEN]);
    history_object(&app, 2, Some(&foreign)).await;
    let beyond = DataKey::new(9, DataKeyId::new([1; ID_LEN]), &[7; KEY_LEN]);
    history_object(&app, 3, Some(&beyond)).await;
    let history = app.history(None).await.unwrap();
    let report = app.report(&keys, Some(history), 0).await.unwrap();
    let problems = report.problems.join("\n");
    for said in [
        "1 object(s) are sealed under a number below the oldest accepted, 1",
        "1 object(s) are plain, in an app that is sealed-only",
        "1 object(s) name data key 1 with an id it does not have",
        "1 object(s) are sealed under data key 9, of which nothing is here",
    ] {
        assert!(problems.contains(said), "{said}: {problems}");
    }
    assert_eq!(report.problems.len(), 4, "{problems}");
}

/// Every app with anything under `state-keys/` is found, without its secrets,
/// its `current` or the app itself; one with only a floor is not.
#[tokio::test]
async fn apps_with_data_keys_are_found_whatever_else_they_have() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    for prefix in ["", "p/q"] {
        assert!(
            apps_with_data_keys(&store, prefix)
                .await
                .unwrap()
                .is_empty()
        );
        let slash = if prefix.is_empty() { "" } else { "/" };
        for key in [
            "formats/b/whole/state-keys/current",
            "formats/a/no-line/state-keys/0000000000000000.id",
            "formats/a/no-line/floor",
            "formats/a/floor-only/floor",
            "formats/a/state-keys/floor",
            "apps/a/secrets-only/secrets/current",
        ] {
            let at = StorePath::from(format!("{prefix}{slash}{key}"));
            store.put(&at, "x".into()).await.unwrap();
        }
        let found = apps_with_data_keys(&store, &format!("/{prefix}/")).await;
        let expected = [("a", "no-line"), ("b", "whole")].map(|(t, a)| (t.into(), a.into()));
        assert_eq!(found.unwrap(), expected, "{prefix:?}");
    }
}

/// What a command that holds `key` alone writes when it draws `number`, in
/// order: the reservation, the copy, and `current`.
fn drawn_by(key: &SecretsKey, line: Current) -> [Raw; 3] {
    let drawn = plain(9);
    let number = line.number;
    let line = line.sign(&data_key(number, &drawn), &place()).unwrap();
    [
        (
            copy_name(number, RESERVATION),
            format!("{}\n", id_of(&drawn)).into_bytes(),
        ),
        (
            copy_name(number, key.id()),
            wrap(key, &place(), number, &drawn).unwrap(),
        ),
        (CURRENT.into(), line.encode()),
    ]
}

/// The names of the wrapped copies there are.
async fn copies(app: &StateKeys) -> Vec<(u64, Vec<String>)> {
    let listed = app.list().await.unwrap().into_iter();
    listed
        .map(|(n, l)| (n, l.under.into_iter().collect()))
        .collect()
}

/// The old copies go once every data key opens under the key that is kept,
/// and not one before: with one that does not, nothing is deleted.
#[tokio::test(start_paused = true)]
async fn copies_are_retired_only_once_every_data_key_is_kept() {
    let (_, app) = new_app();
    let keys = two_keys();
    let [old, new] = [&keys[..1], &keys[1..]];
    app.first(old).await.unwrap();
    let given = app.open(old, 0).await.unwrap();
    app.wrap_again(old, &new[0]).await.unwrap();
    // One more, that the change of key did not see.
    for (name, body) in drawn_by(&old[0], current(1, 0, Use::Unused)) {
        put_raw(&app, &name, &body).await;
    }
    let before = all(&app).await;
    let retired = app.retire_other_keys(&new[0], &[]).await.unwrap();
    let under = vec![old[0].id().to_owned()];
    let lacking = StateKeyError::OtherSecretsKeys { number: 1, under };
    assert_eq!(retired.kept.lacking, [(1, lacking)]);
    assert_eq!((retired.deleted, all(&app).await), (0, before));

    app.wrap_again(old, &new[0]).await.unwrap();
    // A damaged copy under the kept key is none.
    let name = copy_name(0, new[0].id());
    let good = body_of(&app, &name).await.unwrap();
    put_raw(&app, &name, b"damaged").await;
    let before = all(&app).await;
    let retired = app.retire_other_keys(&new[0], &[]).await.unwrap();
    assert_eq!(
        retired.kept.lacking,
        [(0, StateKeyError::Corrupt(name.clone()))]
    );
    assert_eq!((retired.deleted, all(&app).await), (0, before));
    put_raw(&app, &name, &good).await;

    let retired = app.retire_other_keys(&new[0], &[]).await.unwrap();
    assert_eq!((retired.deleted, retired.kept.is_whole()), (2, true));
    assert_eq!(retired.kept.open, BTreeSet::from([0, 1]));
    let kept = vec![new[0].id().to_owned()];
    assert_eq!(copies(&app).await, [(0, kept.clone()), (1, kept)]);
    assert!(app.open(new, 0).await.unwrap() == given);
    assert_eq!(app.read_current(new).await.unwrap().unwrap().0.number, 1);
    let again = app.retire_other_keys(&new[0], &[]).await.unwrap();
    assert_eq!((again.deleted, again.kept.is_whole()), (0, true));
}

/// A number that is reserved and has no copy may be about to be wrapped under
/// the key that goes. Below `current` it cannot, and it counts only if an
/// object names it, or may.
#[tokio::test(start_paused = true)]
async fn a_number_without_a_copy_holds_the_old_key_unless_it_cannot_matter() {
    let (_, app) = new_app();
    let keys = two_keys();
    let new = &keys[1];
    app.first(&keys).await.unwrap();
    let id = format!("{}\n", "ab".repeat(16));
    put_raw(&app, &copy_name(1, RESERVATION), id.as_bytes()).await;
    let lacking = [(1, StateKeyError::Unwrapped(1))];
    let above = app.retire_other_keys(new, &[]).await.unwrap();
    assert_eq!((above.deleted, &above.kept.lacking[..]), (0, &lacking[..]));

    let second = app.rotate(&keys, 0).await.unwrap();
    assert_eq!(second.number(), 2, "the reserved number is not taken again");
    // Named by an object: its copies were deleted.
    let gone = DataKey::new(1, DataKeyId::new([0xab; ID_LEN]), &[7; KEY_LEN]);
    let object = history_object(&app, 0, Some(&gone)).await;
    let named = app.retire_other_keys(new, &[]).await.unwrap();
    assert_eq!((named.deleted, &named.kept.lacking[..]), (0, &lacking[..]));
    // One that cannot be read may name it.
    put_at(&app, &object, b"junk").await;
    let unclear = app.retire_other_keys(new, &[]).await.unwrap();
    assert_eq!(
        (unclear.deleted, &unclear.kept.lacking[..]),
        (0, &lacking[..])
    );
    // `current` that is not authentic does not say what is below it.
    history_object(&app, 0, Some(&second)).await;
    let line = body_of(&app, CURRENT).await.unwrap();
    let forged = format!(
        "{} {}\n",
        current(2, 0, Use::Unused).shown(),
        "00".repeat(32)
    );
    put_raw(&app, CURRENT, forged.as_bytes()).await;
    let unproven = app.retire_other_keys(new, &[]).await.unwrap();
    assert_eq!(
        (unproven.deleted, &unproven.kept.lacking[..]),
        (0, &lacking[..])
    );

    put_raw(&app, CURRENT, &line).await;
    let retired = app.retire_other_keys(new, &[]).await.unwrap();
    assert_eq!((retired.deleted, retired.kept.is_whole()), (2, true));
    assert_eq!(retired.kept.unused, BTreeSet::from([1]));
}

/// A command that died after its reservation does not hold a change of key up
/// for ever: after a while, by the bucket's clock, its number counts no more.
/// Not while an object names it, nor while the line does not tell what is in
/// use.
#[tokio::test(start_paused = true)]
async fn a_reservation_counts_no_more_once_its_command_is_dead() {
    let (_, app) = new_app();
    let keys = two_keys();
    let new = &keys[1];
    app.first(&keys).await.unwrap();
    let id = format!("{}\n", "ab".repeat(16));
    put_raw(&app, &copy_name(1, RESERVATION), id.as_bytes()).await;
    let lacking = [(1, StateKeyError::Unwrapped(1))];
    let young = app.kept_under(new, &[]).await.unwrap();
    assert_eq!(young.lacking, lacking);
    let mut later = app.clone();
    later.dead_after = Duration::ZERO;
    let dead = later.kept_under(new, &[]).await.unwrap();
    assert_eq!((dead.is_whole(), dead.unused), (true, BTreeSet::from([1])));

    let line = body_of(&app, CURRENT).await.unwrap();
    damage(&app, None).await;
    assert_eq!(later.kept_under(new, &[]).await.unwrap().lacking, lacking);
    put_raw(&app, CURRENT, &line).await;
    let gone = DataKey::new(1, DataKeyId::new([0xab; ID_LEN]), &[7; KEY_LEN]);
    history_object(&app, 0, Some(&gone)).await;
    assert_eq!(later.kept_under(new, &[]).await.unwrap().lacking, lacking);
}

/// With the old key at hand, two copies that differ are seen, though each opens
/// and no reservation is there to tell which is right.
#[tokio::test]
async fn copies_that_differ_are_not_retired() {
    let (_, app) = new_app();
    let keys = two_keys();
    app.first(&keys).await.unwrap();
    let other = wrap(&keys[1], &place(), 0, &plain(9)).unwrap();
    put_raw(&app, &copy_name(0, keys[1].id()), &other).await;
    let reservation = app.path(&copy_name(0, RESERVATION));
    app.store.delete(&reservation).await.unwrap();
    // Neither the line, made with the other key, is authentic to it.
    let before = all(&app).await;
    let differ = [(0, StateKeyError::Differ(0))];
    let retired = app.retire_other_keys(&keys[1], &keys[..1]).await.unwrap();
    assert_eq!(
        (retired.deleted, &retired.kept.lacking[..]),
        (0, &differ[..])
    );
    assert_eq!(all(&app).await, before);
}

/// The keys are what must not be lost: they are wrapped again, and the old
/// copies retired, with a `current` that is damaged or gone.
#[tokio::test]
async fn a_change_of_key_does_not_need_the_line() {
    for damage in [None, Some(&b"damaged"[..]), Some(&[b'x'; MAX_OBJECT + 1])] {
        let (_, app) = new_app();
        let keys = two_keys();
        app.first(&keys[..1]).await.unwrap();
        match damage {
            Some(body) => put_raw(&app, CURRENT, body).await,
            None => app.store.delete(&app.path(CURRENT)).await.unwrap(),
        }
        let done = app.wrap_again(&keys[..1], &keys[1]).await.unwrap();
        assert_eq!((done.wrapped, done.lacking), (vec![0], vec![]));
        let retired = app.retire_other_keys(&keys[1], &[]).await.unwrap();
        assert_eq!((retired.deleted, retired.kept.is_whole()), (1, true));
        assert!(app.open(&keys[1..], 0).await.is_ok());
    }
}

/// Writes some objects right before the nth request of any kind.
#[derive(Debug)]
struct Raced {
    inner: Arc<InMemory>,
    requests: std::sync::atomic::AtomicUsize,
    at: usize,
    objects: Vec<(StorePath, Vec<u8>)>,
    /// Deleted right before that request too.
    removed: Vec<StorePath>,
    /// Which requests were deletes.
    deletes: Mutex<Vec<usize>>,
    /// Deletes are answered and do nothing.
    keeps: bool,
    /// This request is denied, and no other.
    denies: Option<usize>,
    /// This write is done and gets no answer, and the request after it none either.
    loses: Option<usize>,
    /// This write is done at once, and answered after longer than a command has.
    slow: Option<usize>,
    remark: Option<Arc<StalledRemark>>,
    /// These are denied, each time: a kind of request, in a folder.
    forbids: Option<(&'static str, &'static str)>,
    /// What was denied last: "GET key".
    denied: Mutex<Option<String>>,
    /// What was asked for and absent, if the store goes on saying so.
    absent: Option<Mutex<BTreeSet<StorePath>>>,
}

/// Complete sealing after unmark, then stall selected restoration answers.
#[derive(Debug)]
struct StalledRemark {
    sealed: Vec<u8>,
    attempts: std::sync::atomic::AtomicUsize,
    hang_count: usize,
    landed: bool,
    slow_unmark: bool,
}

impl Raced {
    fn sent(&self) -> usize {
        self.requests.load(std::sync::atomic::Ordering::Relaxed)
    }

    async fn request(&self, what: &str, of: &str) -> object_store::Result<()> {
        if self.slow.is_some() {
            // No bucket answers at once.
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let nth = self
            .requests
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if nth == self.at {
            for (at, body) in &self.objects {
                self.inner.put(at, body.clone().into()).await.unwrap();
            }
            for at in &self.removed {
                self.inner.delete(at).await.unwrap();
            }
        }
        let forbidden =
            |(kind, folder): (&str, &str)| what == kind && format!("{of}/").starts_with(folder);
        let after = self.loses.is_some_and(|lost| nth == lost + 1);
        if after || Some(nth) == self.denies || self.forbids.is_some_and(forbidden) {
            *self.denied.lock().unwrap() = Some(format!("{what} {of}"));
            return Err(object_store::Error::PermissionDenied {
                path: of.into(),
                source: "403".into(),
            });
        }
        Ok(())
    }
}

/// A copy of the bucket of `app`, whose requests `of` says more of.
async fn copy_of(app: &StateKeys, of: impl FnOnce(&mut Raced)) -> Arc<dyn ObjectStore> {
    Arc::new(Meanwhile(raced(app, of).await))
}

async fn raced(app: &StateKeys, of: impl FnOnce(&mut Raced)) -> Arc<Raced> {
    let inner = Arc::new(InMemory::new());
    for (at, body) in all(app).await {
        let at = StorePath::from(at);
        inner.put(&at, body.into()).await.unwrap();
    }
    let mut raced = Raced {
        inner,
        requests: 0.into(),
        at: usize::MAX,
        objects: Vec::new(),
        removed: Vec::new(),
        deletes: Mutex::default(),
        keeps: false,
        denies: None,
        loses: None,
        slow: None,
        remark: None,
        forbids: None,
        denied: Mutex::default(),
        absent: None,
    };
    of(&mut raced);
    Arc::new(raced)
}

/// One in which each request of that kind in that folder is denied.
pub(super) async fn forbidding(
    app: &StateKeys,
    forbids: (&'static str, &'static str),
) -> Arc<dyn ObjectStore> {
    copy_of(app, |raced| raced.forbids = Some(forbids)).await
}

/// One in which `body` comes to `at` right before the nth request; `None`: it goes.
pub(super) async fn meanwhile(
    app: &StateKeys,
    nth: usize,
    at: StorePath,
    body: Option<Vec<u8>>,
) -> Arc<dyn ObjectStore> {
    copy_of(app, |raced| {
        raced.at = nth;
        match body {
            Some(body) => raced.objects.push((at, body)),
            None => raced.removed.push(at),
        }
    })
    .await
}

async fn body_of_at(app: &StateKeys, at: &str) -> Vec<u8> {
    let found = app.store.get(&StorePath::from(at)).await.unwrap();
    found.bytes().await.unwrap().to_vec()
}

#[derive(Debug, Clone)]
struct Meanwhile(Arc<Raced>);

impl std::fmt::Display for Meanwhile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("meanwhile")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Meanwhile {
    async fn put_opts(
        &self,
        at: &StorePath,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        let lost = Some(self.0.sent()) == self.0.loses;
        self.0.request("PUT", at.as_ref()).await?;
        if at.as_ref() == FLOOR
            && let Some(remark) = &self.0.remark
        {
            let body: Vec<u8> = payload.iter().flatten().copied().collect();
            let marking = floor::decode_record(Some(&body)).unwrap().unwrap().sealed;
            if marking {
                let attempt = remark
                    .attempts
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if attempt < remark.hang_count {
                    if remark.landed {
                        self.0.inner.put_opts(at, payload, options).await?;
                    }
                    return std::future::pending().await;
                }
            } else {
                let done = self.0.inner.put_opts(at, payload, options).await;
                let app = app_in(self.0.inner.clone());
                put_raw(&app, CURRENT, &remark.sealed).await;
                if remark.slow_unmark {
                    tokio::time::sleep(2 * operate::MARK_BACK_WITHIN).await;
                }
                return done;
            }
        }
        let done = self.0.inner.put_opts(at, payload, options).await;
        if lost {
            return Err(super::failure());
        }
        if Some(self.0.sent() - 1) == self.0.slow {
            tokio::time::sleep(2 * operate::MARK_BACK_WITHIN).await;
        }
        done
    }
    async fn put_multipart_opts(
        &self,
        at: &StorePath,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.0.inner.put_multipart_opts(at, options).await
    }
    async fn get_opts(&self, at: &StorePath, o: GetOptions) -> object_store::Result<GetResult> {
        self.0.request("GET", at.as_ref()).await?;
        let answer = self.0.inner.get_opts(at, o).await;
        let Some(absent) = &self.0.absent else {
            return answer;
        };
        let mut absent = absent.lock().unwrap();
        if answer.is_err() || absent.contains(at) {
            absent.insert(at.clone());
            return Err(object_store::Error::NotFound {
                path: at.to_string(),
                source: "remembered".into(),
            });
        }
        answer
    }
    fn delete_stream(&self, locations: Stream<StorePath>) -> Stream<StorePath> {
        let this = Arc::clone(&self.0);
        futures_util::stream::once(async move {
            let locations: Vec<_> = locations.collect().await;
            // The probe aside.
            let ours = |at: &StorePath| at.as_ref().starts_with(FOLDER);
            if locations.iter().any(|at| at.as_ref().is_ok_and(ours)) {
                this.deletes.lock().unwrap().push(this.sent());
            }
            let first = locations.first().and_then(|at| at.as_ref().ok());
            let first = first.map_or(String::new(), ToString::to_string);
            if let Err(e) = this.request("DELETE", &first).await {
                return futures_util::stream::iter([Err(e)]).boxed();
            }
            let locations = futures_util::stream::iter(locations).boxed();
            if this.keeps {
                locations
            } else {
                this.inner.delete_stream(locations)
            }
        })
        .flatten()
        .boxed()
    }
    fn list(&self, prefix: Option<&StorePath>) -> Stream<ObjectMeta> {
        let (this, prefix) = (Arc::clone(&self.0), prefix.cloned());
        futures_util::stream::once(async move {
            match this
                .request("LIST", prefix.as_ref().map_or("", |p| p.as_ref()))
                .await
            {
                Ok(()) => this.inner.list(prefix.as_ref()),
                Err(e) => futures_util::stream::iter([Err(e)]).boxed(),
            }
        })
        .flatten()
        .boxed()
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<ListResult> {
        self.0.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.0.inner.copy_opts(from, to, options).await
    }
}

/// A command that holds the old key alone rotates while its copies are being
/// retired: at every request, and stopped after each of its own writes. The old
/// key is never let go while it is all that opens a data key, and no copy that
/// was the last one is deleted. With the old key given, the new data key is
/// wrapped too, and the change of key ends.
#[tokio::test(start_paused = true)]
async fn a_data_key_drawn_while_the_old_key_is_retired_is_not_lost() {
    let keys = two_keys();
    let [old, new] = [&keys[..1], &keys[1..]];
    let writes = drawn_by(&old[0], current(2, 0, Use::Unused));
    for given in [&[][..], old] {
        // The last: `current` alone, naming a number of which nothing is there.
        // No command leaves that, since a copy comes before the line that names
        // it. So when it comes between the two reads of one look, `current` and
        // then the listing, it is the next look that sees it, if there is one.
        let cases = [&writes[..1], &writes[..2], &writes[..], &writes[2..]];
        for (case, objects) in cases.into_iter().enumerate() {
            let has_copy = case == 1 || case == 2;
            let mut met = 0;
            for at in 0.. {
                let when = format!("{} key(s), case {case} at {at}", given.len());
                let inner = Arc::new(InMemory::new());
                let app = app_in(inner.clone());
                app.first(&keys).await.unwrap();
                app.rotate(&keys, 0).await.unwrap();
                let objects = objects.iter().cloned();
                let store = Arc::new(Raced {
                    inner,
                    requests: 0.into(),
                    at,
                    objects: objects.map(|(n, body)| (app.path(&n), body)).collect(),
                    removed: Vec::new(),
                    deletes: Mutex::default(),
                    keeps: false,
                    denies: None,
                    loses: None,
                    slow: None,
                    remark: None,
                    forbids: None,
                    denied: Mutex::default(),
                    absent: None,
                });
                let racing = app_in(Arc::new(Meanwhile(Arc::clone(&store))));
                let retired = racing.retire_other_keys(&new[0], given).await.unwrap();
                assert!(app.open(new, 0).await.is_ok(), "{when}");
                assert!(app.open(new, 1).await.is_ok(), "{when}");
                if store.sent() <= at {
                    assert!(retired.kept.is_whole() && retired.deleted == 2, "{when}");
                    break;
                }
                if given.is_empty() {
                    // Seen before the next delete: none is sent after it came.
                    let deletes = store.deletes.lock().unwrap();
                    let seen_by = at + usize::from(case == 3);
                    let late = deletes.iter().any(|n| *n > seen_by);
                    assert!(!late, "{when}: {deletes:?}");
                }
                met += 1;
                if case == 3 && store.sent() == at + 1 {
                    continue; // at the last request of all
                }
                let opens = app.open(new, 2).await.is_ok();
                assert!(
                    opens || app.open(old, 2).await.is_ok() || !has_copy,
                    "{when}"
                );
                assert!(opens || !retired.kept.is_whole(), "{when}: {retired:?}");
                // It cannot be wrapped before its command did, nor without
                // the old key.
                let ends = has_copy && !given.is_empty();
                // Found at the first look, it is `rotate-key`'s to wrap.
                let at_first = retired.deleted == 0 && !retired.kept.is_whole();
                assert!(
                    at_first || retired.kept.is_whole() == ends,
                    "{when}: {retired:?}"
                );
                if retired.kept.is_whole() {
                    assert_eq!(retired.wrapped, [2], "{when}");
                    let left = vec![new[0].id().to_owned()];
                    let left = [0, 1, 2].map(|n| (n, left.clone()));
                    assert_eq!(copies(&app).await, left, "{when}");
                }
            }
            assert!(met >= 8, "{met}");
        }
    }
}

/// The copy under the kept key goes away while the others are being retired,
/// by a hand or a rule of the bucket: the one that is left is not deleted, but
/// if its delete was the very next request.
#[tokio::test]
async fn a_kept_copy_that_goes_away_is_missed_before_the_next_delete() {
    let keys = two_keys();
    let [old, new] = [&keys[..1], &keys[1..]];
    for number in [0, 1] {
        let mut saved = 0;
        for at in 0.. {
            let inner = Arc::new(InMemory::new());
            let app = app_in(inner.clone());
            app.first(&keys).await.unwrap();
            app.rotate(&keys, 0).await.unwrap();
            let store = Arc::new(Raced {
                inner,
                requests: 0.into(),
                at,
                objects: Vec::new(),
                removed: vec![app.path(&copy_name(number, new[0].id()))],
                deletes: Mutex::default(),
                keeps: false,
                denies: None,
                loses: None,
                slow: None,
                remark: None,
                forbids: None,
                denied: Mutex::default(),
                absent: None,
            });
            let racing = app_in(Arc::new(Meanwhile(Arc::clone(&store))));
            let retired = racing.retire_other_keys(&new[0], &[]).await.unwrap();
            if store.sent() <= at {
                break;
            }
            let when = format!("data key {number}, at {at}: {retired:?}");
            let deletes = store.deletes.lock().unwrap().clone();
            assert!(deletes.iter().all(|n| *n <= at), "{when}");
            assert!(!retired.kept.is_whole(), "{when}");
            let left = app.open(old, number).await.is_ok();
            saved += usize::from(left);
            assert!(left || !deletes.is_empty(), "{when}");
        }
        assert!(saved >= 8, "{saved}");
    }
}

/// A store of this bucket where the request `at` alone is denied.
fn denying(inner: &Arc<InMemory>, at: usize) -> (Arc<Raced>, StateKeys) {
    denying_and_drawn(inner, at, usize::MAX, Vec::new())
}

/// The same, with these objects written right before the request `drawn`.
fn denying_and_drawn(
    inner: &Arc<InMemory>,
    at: usize,
    drawn: usize,
    objects: Vec<(StorePath, Vec<u8>)>,
) -> (Arc<Raced>, StateKeys) {
    let store = Arc::new(Raced {
        inner: Arc::clone(inner),
        requests: 0.into(),
        at: drawn,
        objects,
        removed: Vec::new(),
        deletes: Mutex::default(),
        keeps: false,
        denies: Some(at),
        loses: None,
        slow: None,
        remark: None,
        forbids: None,
        denied: Mutex::default(),
        absent: None,
    });
    let app = app_in(Arc::new(Meanwhile(Arc::clone(&store))));
    (store, app)
}

/// An app with data keys 0 and 2 under both secrets keys, an object sealed
/// under each, and two numbers that were only reserved: 1, below `current`, and
/// 3, above it. Finding out that they do not matter reads times and history.
async fn worn_twice(keys: &[SecretsKey]) -> (Arc<InMemory>, StateKeys) {
    let inner = Arc::new(InMemory::new());
    let app = app_in(inner.clone());
    let id = format!("{}\n", "ab".repeat(16));
    app.first(keys).await.unwrap();
    put_raw(&app, &copy_name(1, RESERVATION), id.as_bytes()).await;
    assert_eq!(app.rotate(keys, 0).await.unwrap().number(), 2);
    put_raw(&app, &copy_name(3, RESERVATION), id.as_bytes()).await;
    for number in [0, 2] {
        let key = app.read(keys, number).await.unwrap();
        history_object(&app, number, Some(&key)).await;
    }
    (inner, app)
}

/// Whether a command may go on after this request was denied: a write is sent
/// again, and what a probe leaves is cleaned later. Never a read of what the
/// app holds.
fn may_go_on(denied: &str) -> bool {
    denied.starts_with("PUT ")
        || ["DELETE prod/probe/", "LIST prod/probe/"]
            .iter()
            .any(|start| denied.starts_with(start))
}

/// That `e` says what was denied, and in which folder, and that the secrets
/// keys it marked are named, if it marked any.
async fn assert_says(e: &StateKeyError, denied: &str, app: &StateKeys, old: &SecretsKey) {
    let when = format!("{denied} denied: {e:?}");
    let marked = app.is_retired(old).await.unwrap();
    let (why, given_up) = match e {
        StateKeyError::Bucket(why) => (why, false),
        StateKeyError::Stopped { why, given_up, .. } => {
            assert_eq!(*given_up, [old.id()], "{when}");
            (why, true)
        }
        _ => panic!("{when}"),
    };
    // A mark that was sent may have landed, whatever was answered.
    let sent = denied.starts_with("PUT prod/formats/acme/shop/state-keys-retired/");
    assert!(
        given_up || !(marked || sent),
        "not said that it is marked: {when}"
    );
    let NoAnswer::Denied { doing, at } = why else {
        // One request of the check of conditional writes, which then answered.
        assert!(
            e.to_string().contains("conditional writes did not pass ("),
            "{when}"
        );
        assert!(denied.contains(" prod/probe/"), "{when}");
        return;
    };
    let (asked, of) = denied.split_once(' ').unwrap();
    let kind = ["GET", "LIST", "PUT", "DELETE"]
        .into_iter()
        .zip(["read", "list", "write", "delete"])
        .find(|(kind, _)| *kind == asked);
    assert_eq!(kind.unwrap().1, *doing, "{when}");
    // The folder ends with its slash: `state-keys/` is not `state-keys-retired/`.
    assert!(at.ends_with('/'), "{when}");
    assert!(format!("{of}/").starts_with(at.as_str()), "{when}");
}

/// The last step of a change of key, denied one request, at each in turn: it
/// deletes nothing after that, says what it may not do and where, and every
/// data key still opens with the key that is kept. A data key that the old key
/// alone opens is there from the start, or drawn at each request, or not at
/// all: it is never lost, and a denied read is never reported as a key that is
/// lacking.
#[tokio::test(start_paused = true)]
async fn a_denied_request_stops_the_end_of_a_change_of_key() {
    let keys = two_keys();
    let [old, new] = [&keys[..1], &keys[1..]];
    let mut asked_for = BTreeSet::new();
    for drawn in std::iter::once(usize::MAX).chain(0..60) {
        for at in 0.. {
            let (inner, app) = worn_twice(&keys).await;
            let objects = drawn_by(&old[0], current(4, 0, Use::Unused)).into_iter();
            let objects = objects.map(|(n, body)| (app.path(&n), body)).collect();
            let (store, mut asked) = denying_and_drawn(&inner, at, drawn, objects);
            asked.dead_after = Duration::ZERO;
            let said = asked.retire_other_keys(&new[0], &[]).await;
            let denied = store.denied.lock().unwrap().clone();
            let when = format!("drawn at {drawn}, {denied:?} denied at {at}: {said:?}");
            let deletes = store.deletes.lock().unwrap().clone();
            for number in [0, 2] {
                assert!(app.open(new, number).await.is_ok(), "{when}");
            }
            if store.sent() > drawn {
                assert!(app.open(old, 4).await.is_ok(), "{when}");
            }
            let Some(denied) = denied else {
                assert!(said.is_ok(), "{when}");
                break;
            };
            match said {
                Err(e) => {
                    assert!(deletes.iter().all(|n| *n <= at), "{when}");
                    assert_says(&e, &denied, &app, &old[0]).await;
                    let (kind, of) = denied.split_once(' ').unwrap();
                    let folder = of.split('/').take(5).last().unwrap_or_default();
                    asked_for.insert(format!("{kind} {folder}"));
                }
                Ok(done) => {
                    assert!(may_go_on(&denied), "{when}");
                    assert!(done.kept.lacking.iter().all(|(_, e)| !e.is_no_answer()));
                }
            }
        }
    }
    // Every kind of request was denied: the times and the history too.
    for request in [
        "GET state-keys",
        "LIST state-keys",
        "DELETE state-keys",
        "GET state-keys-retired",
        "GET actors",
        "LIST actors",
        "LIST restores",
    ] {
        assert!(asked_for.contains(request), "{request}: {asked_for:?}");
    }
}

/// The same with a permission that is missing for the whole run, as a policy
/// has it: it stops, says which, and no data key is lost. A delete that is not
/// allowed leaves every copy, and says that the old key is marked all the same.
#[tokio::test(start_paused = true)]
async fn a_missing_permission_stops_the_end_of_a_change_of_key() {
    let keys = two_keys();
    let [old, new] = [&keys[..1], &keys[1..]];
    let folders = [
        "prod/formats/acme/shop/state-keys/",
        "prod/formats/acme/shop/state-keys-retired/",
        "prod/state/acme/shop/",
        "prod/probe/state-keys/",
    ];
    let mut stopped = [0, 0];
    let kinds = ["GET", "LIST", "PUT", "DELETE"];
    let all = folders
        .iter()
        .flat_map(|folder| kinds.map(|kind| (kind, *folder)));
    for (kind, folder) in all {
        // Without a number that was only reserved, the first to need the probe
        // is the check of conditional writes, and nobody reads the history.
        for reserved in [false, true] {
            let (inner, app) = worn_twice(&keys).await;
            if !reserved {
                for number in [1, 3] {
                    let at = app.path(&copy_name(number, RESERVATION));
                    inner.delete(&at).await.unwrap();
                }
            }
            let store = Arc::new(Raced {
                inner: Arc::clone(&inner),
                requests: 0.into(),
                at: usize::MAX,
                objects: Vec::new(),
                removed: Vec::new(),
                deletes: Mutex::default(),
                keeps: false,
                denies: None,
                loses: None,
                slow: None,
                remark: None,
                forbids: Some((kind, folder)),
                denied: Mutex::default(),
                absent: None,
            });
            let mut asked = app_in(Arc::new(Meanwhile(Arc::clone(&store))));
            asked.dead_after = Duration::ZERO;
            let said = asked.retire_other_keys(&new[0], &[]).await;
            let denied = store.denied.lock().unwrap().clone();
            let when = format!("no {kind} in {folder}, reserved {reserved}: {said:?}");
            for number in [0, 2] {
                assert!(app.open(new, number).await.is_ok(), "{when}");
            }
            match (said, denied) {
                (Ok(done), None) => assert_eq!(done.deleted, 2, "{when}"),
                (Ok(done), Some(denied)) => {
                    assert!(may_go_on(&denied) && kind != "PUT", "{when}");
                    assert_eq!(done.deleted, 2, "{when}");
                }
                (Err(e), Some(denied)) => {
                    stopped[usize::from(reserved)] += 1;
                    // Not the step of a check: the permission.
                    assert!(e.to_string().contains("permission denied"), "{when}");
                    assert_says(&e, &denied, &app, &old[0]).await;
                    for number in [0, 2] {
                        assert!(app.open(old, number).await.is_ok(), "{when}");
                    }
                    let delete = matches!(e, StateKeyError::Stopped { deleted: 0, .. });
                    assert!(kind != "DELETE" || delete, "{when}");
                }
                (Err(e), None) => panic!("{when}: {e}"),
            }
        }
    }
    // GET, LIST and DELETE of the keys, GET and PUT of the marks and of the
    // probe; and GET and LIST of the history.
    assert_eq!(stopped, [7, 9]);
}

/// The other commands that go on after an error of what is there: denied at
/// each request, they say so, and never that a line or a key is damaged or
/// missing.
#[tokio::test(start_paused = true)]
async fn a_denied_request_is_never_read_as_damage() {
    let denied = |e: &StateKeyError| e.is_no_answer();
    for at in 0.. {
        let (bucket, app, _, keys) = worn().await;
        let (store, asked) = denying(&bucket.inner, at);
        let said = asked.report(&keys, None, 0).await;
        if store.sent() <= at {
            assert!(said.unwrap().problems.is_empty());
            assert!(at >= 10, "{at}");
            break;
        }
        let of = store.denied.lock().unwrap().clone().unwrap();
        // Not rights that a status needs: it says what it could not see.
        let beside = [
            ("state-keys-tried/", "was last tried"),
            ("control/asks", "what maps were asked"),
            ("shop/floor", "upgrade floor"),
        ];
        if let Some((_, says)) = beside.iter().find(|(folder, _)| of.contains(folder)) {
            let not = said.unwrap().not_checked.join(" ");
            assert!(not.contains(says), "at {at}: {not}");
            continue;
        }
        assert!(denied(said.as_ref().unwrap_err()), "at {at}: {said:?}");
        drop(app);
    }
    for at in 0.. {
        let (bucket, _, _, keys) = worn().await;
        let (store, asked) = denying(&bucket.inner, at);
        let said = asked.wrap_again(&keys[..1], &keys[1]).await;
        match &said {
            Ok(done) => {
                let denied = store.denied.lock().unwrap().clone();
                let when = format!("{denied:?} at {at}: {said:?}");
                assert!(done.lacking.is_empty(), "{when}");
                // The copy it makes is read back once more if that is denied.
                let made = |denied: &String| denied.ends_with(keys[1].id());
                assert!(denied.is_none_or(|d| may_go_on(&d) || made(&d)), "{when}");
            }
            Err(e) => assert!(denied(e), "at {at}: {said:?}"),
        }
        if store.sent() <= at {
            assert!(said.is_ok() && at >= 10, "{at}");
            break;
        }
    }
    for at in 0.. {
        let (bucket, app, _, keys) = worn().await;
        damage(&app, None).await;
        let (store, _) = denying(&bucket.inner, at);
        let asked: Arc<dyn ObjectStore> = Arc::new(Meanwhile(Arc::clone(&store)));
        let operator = Operator::new(asked, "prod", "acme", "shop").with_built(NEXT);
        let said = operator.plan_rewrite(&keys, 0).await;
        if store.sent() <= at {
            assert_eq!(said.unwrap().number, 2);
            assert!(at >= 10, "{at}");
            break;
        }
        // The probe of the bucket's clock is removed as well as may be: it is outside the app.
        let probe = |denied: &Option<String>| {
            let denied = denied.as_deref().unwrap_or_default();
            denied.starts_with("DELETE prod/probe/clock/")
        };
        match said {
            Ok(_) if probe(&store.denied.lock().unwrap()) => {}
            Ok(_) => panic!("went on after {:?}", store.denied.lock().unwrap()),
            Err(OperateError::App(_)) => {}
            Err(OperateError::Keys(e)) => assert!(denied(&e), "at {at}: {e}"),
            Err(e) => panic!("at {at}: {e}"),
        }
    }
}

/// Two runs, by turns: the first up to its request `first`, then the second up
/// to its request `second`, then the first to its end, then the second.
#[derive(Debug, Default)]
struct Turns {
    sent: [std::sync::atomic::AtomicUsize; 2],
    over: [std::sync::atomic::AtomicBool; 2],
    first: usize,
    second: usize,
}

impl Turns {
    fn reached(&self, run: usize, request: usize) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        self.over[run].load(Relaxed) || self.sent[run].load(Relaxed) >= request
    }

    /// Waits for the turn of `run`'s next request.
    async fn wait(&self, run: usize) {
        use std::sync::atomic::Ordering::Relaxed;
        let nth = self.sent[run].load(Relaxed);
        let mine = |nth: usize| match run {
            0 => nth < self.first || self.reached(1, self.second),
            _ => self.reached(0, self.first) && (nth < self.second || self.reached(0, usize::MAX)),
        };
        while !mine(nth) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    fn done(&self, run: usize) {
        self.sent[run].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// The bucket as one of the two runs sees it.
#[derive(Debug, Clone)]
struct ByTurns {
    inner: Arc<InMemory>,
    turns: Arc<Turns>,
    run: usize,
}

impl std::fmt::Display for ByTurns {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("by turns")
    }
}

#[async_trait::async_trait]
impl ObjectStore for ByTurns {
    async fn put_opts(
        &self,
        at: &StorePath,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.turns.wait(self.run).await;
        let answer = self.inner.put_opts(at, payload, options).await;
        self.turns.done(self.run);
        answer
    }
    async fn put_multipart_opts(
        &self,
        at: &StorePath,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(at, options).await
    }
    async fn get_opts(&self, at: &StorePath, o: GetOptions) -> object_store::Result<GetResult> {
        self.turns.wait(self.run).await;
        let answer = self.inner.get_opts(at, o).await;
        self.turns.done(self.run);
        answer
    }
    fn delete_stream(&self, locations: Stream<StorePath>) -> Stream<StorePath> {
        let this = self.clone();
        futures_util::stream::once(async move {
            this.turns.wait(this.run).await;
            let answers: Vec<_> = this.inner.delete_stream(locations).collect().await;
            this.turns.done(this.run);
            futures_util::stream::iter(answers)
        })
        .flatten()
        .boxed()
    }
    fn list(&self, prefix: Option<&StorePath>) -> Stream<ObjectMeta> {
        let (this, prefix) = (self.clone(), prefix.cloned());
        futures_util::stream::once(async move {
            this.turns.wait(this.run).await;
            let listed: Vec<_> = this.inner.list(prefix.as_ref()).collect().await;
            this.turns.done(this.run);
            futures_util::stream::iter(listed)
        })
        .flatten()
        .boxed()
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Two `--finish` at once, each keeping the key that the other gives up. At
/// whatever requests they pass each other, every data key still opens, and with
/// the key that a run which ended says to keep. At most one of them ends.
#[tokio::test(start_paused = true)]
async fn two_runs_in_opposite_directions_never_delete_both_copies() {
    let keys = two_keys();
    for numbers in [1, 2] {
        for given in [false, true] {
            let mut requests = 0;
            let (mut ended, mut both_refused, mut passed) = ([0, 0], 0, 0);
            let mut first = 0;
            while first <= requests {
                let mut second = 0;
                while second <= requests {
                    let when = format!("{numbers} data key(s), {given}, at {first} and {second}");
                    let inner = Arc::new(InMemory::new());
                    let app = app_in(inner.clone());
                    app.first(&keys).await.unwrap();
                    if numbers == 2 {
                        app.rotate(&keys, 0).await.unwrap();
                    }
                    let turns = Arc::new(Turns {
                        first,
                        second,
                        ..Turns::default()
                    });
                    let run = async |run: usize| {
                        let store = ByTurns {
                            inner: inner.clone(),
                            turns: Arc::clone(&turns),
                            run,
                        };
                        let old = if given {
                            std::slice::from_ref(&keys[1 - run])
                        } else {
                            &[]
                        };
                        let app = app_in(Arc::new(store));
                        let said = app.retire_other_keys(&keys[run], old).await;
                        turns.over[run].store(true, std::sync::atomic::Ordering::Relaxed);
                        said
                    };
                    let (one, two) = tokio::join!(run(0), run(1));
                    let said = [one, two].map(|said| match said {
                        Ok(retired) => retired.kept.is_whole(),
                        // The other run made the copy again: this one stops.
                        Err(StateKeyError::Retired(_) | StateKeyError::StillThere(_)) => false,
                        Err(e) => panic!("{when}: {e}"),
                    });
                    for number in 0..numbers {
                        assert!(app.open(&keys, number).await.is_ok(), "{when}: lost");
                        for (key, ended) in keys.iter().zip(said) {
                            let opens = app.open(std::slice::from_ref(key), number).await;
                            assert!(!ended || opens.is_ok(), "{when}: {said:?}");
                        }
                    }
                    assert!(said != [true, true], "{when}");
                    ended[0] += usize::from(said[0]);
                    ended[1] += usize::from(said[1]);
                    both_refused += usize::from(said == [false, false]);
                    passed += 1;
                    let sent =
                        |run: usize| turns.sent[run].load(std::sync::atomic::Ordering::Relaxed);
                    requests = requests.max(sent(0)).max(sent(1));
                    second += 1;
                }
                first += 1;
            }
            println!(
                "{numbers} data key(s), old key given: {given}: {passed} ways to pass each other, \
                 up to {requests} requests; ended: {ended:?}; both refused: {both_refused}"
            );
            assert!(requests >= 12 && ended[0] > 0 && ended[1] > 0 && both_refused > 0);
        }
    }
}

/// A bucket that answers a delete and does not do it, or a listing that is
/// behind: the run ends, and says so.
#[tokio::test]
async fn a_copy_that_stays_after_its_delete_ends_the_run() {
    let inner = Arc::new(InMemory::new());
    let app = app_in(inner.clone());
    let keys = two_keys();
    app.first(&keys).await.unwrap();
    let store = Arc::new(Raced {
        inner,
        requests: 0.into(),
        at: usize::MAX,
        objects: Vec::new(),
        removed: Vec::new(),
        deletes: Mutex::default(),
        keeps: true,
        denies: None,
        loses: None,
        slow: None,
        remark: None,
        forbids: None,
        denied: Mutex::default(),
        absent: None,
    });
    let kept = app_in(Arc::new(Meanwhile(store)));
    let ended = kept.retire_other_keys(&keys[1], &[]).await;
    let copy = copy_name(0, keys[0].id());
    assert_eq!(ended, Err(StateKeyError::StillThere(copy)));
}

/// A store that remembers that an object was absent, as a cache of 404s does,
/// would hide one run's mark from the other: nothing is marked, deleted,
/// wrapped or drawn there.
#[tokio::test]
async fn a_bucket_that_remembers_what_was_absent_is_refused() {
    let inner = Arc::new(InMemory::new());
    let app = app_in(inner.clone());
    let keys = two_keys();
    app.first(&keys).await.unwrap();
    let before = all(&app).await;
    let store = Arc::new(Raced {
        inner,
        requests: 0.into(),
        at: usize::MAX,
        objects: Vec::new(),
        removed: Vec::new(),
        deletes: Mutex::default(),
        keeps: false,
        denies: None,
        loses: None,
        slow: None,
        remark: None,
        forbids: None,
        denied: Mutex::default(),
        absent: Some(Mutex::default()),
    });
    let cached = app_in(Arc::new(Meanwhile(store)));
    for refused in [
        cached.retire_other_keys(&keys[1], &[]).await.map(drop),
        cached.wrap_again(&keys, &secrets_key("33")).await.map(drop),
        cached.rotate(&keys, 0).await.map(drop),
    ] {
        let said = refused.unwrap_err();
        assert!(
            matches!(&said, StateKeyError::Unsafe(why) if why.contains("HEAD")),
            "{said}"
        );
    }
    assert_eq!(all(&app).await, before);
}

/// A probe whose delete failed goes with a later command, once it is older than
/// any command runs: another's may be at work.
#[tokio::test]
async fn a_probe_that_was_left_behind_is_cleaned_later() {
    let (_, app) = new_app();
    app.store.delete(&StorePath::from(FLOOR)).await.unwrap();
    let left = app.under_prefix(&probe_key());
    put_at(&app, left.as_ref(), b"probe\n").await;
    app.check_bucket().await.unwrap();
    assert_eq!(
        all(&app).await.len(),
        1,
        "another command's, for all it knows"
    );
    let mut later = app.clone();
    later.dead_after = Duration::ZERO;
    later.check_bucket().await.unwrap();
    assert!(all(&app).await.is_empty());
}

/// A run whose requests fail anywhere, in every way, then the same again, then
/// the other way: the first direction goes on to its end, the other is refused
/// from the first mark on.
#[tokio::test(start_paused = true)]
async fn a_run_that_stopped_goes_on_and_the_other_way_is_refused() {
    let keys = two_keys();
    let mut refused_early = 0;
    for fault in FAULTS {
        for nth in 0.. {
            let when = format!("{fault:?} at {nth}");
            let (bucket, app) = new_app();
            app.first(&keys).await.unwrap();
            *bucket.plan() = Plan {
                fault: Some((nth, fault)),
                ..Plan::default()
            };
            let stopped = app.retire_other_keys(&keys[1], &[]).await;
            if !bucket.heal().await {
                assert!(stopped.unwrap().kept.is_whole(), "{when}");
                break;
            }
            let copies_left = copies(&app).await[0].1.len();
            let marked = app.is_retired(&keys[0]).await.unwrap();
            assert!(
                marked || copies_left == 2,
                "{when}: deleted before the mark"
            );
            let other = app.kept_under(&keys[0], &[]).await;
            let refused = matches!(other, Err(StateKeyError::Retired(_)));
            assert_eq!(refused, marked, "{when}");
            refused_early += usize::from(marked && copies_left == 2);
            let again = app.retire_other_keys(&keys[1], &[]).await.unwrap();
            assert!(again.kept.is_whole(), "{when}");
            assert!(app.open(&keys[1..], 0).await.is_ok(), "{when}");
            let other = app.retire_other_keys(&keys[0], &[]).await;
            let id = keys[0].id().to_owned();
            assert_eq!(other, Err(StateKeyError::Retired(id)), "{when}");
        }
    }
    assert!(refused_early > 0);
}

/// The mark is written for good and is no data key: nothing that lists the
/// app's data keys sees it.
#[tokio::test]
async fn a_mark_is_no_data_key() {
    let (_, app) = new_app();
    let keys = two_keys();
    app.mark_retired(keys[0].id()).await.unwrap();
    app.mark_retired(keys[0].id()).await.unwrap();
    assert!(app.is_retired(&keys[0]).await.unwrap());
    assert!(!app.is_retired(&keys[1]).await.unwrap());
    assert!(!app.any().await.unwrap());
    assert_eq!(app.current().await, Ok(None));
    assert!(app.list().await.unwrap().is_empty());
    let store = Arc::clone(&app.store);
    assert!(
        apps_with_data_keys(&store, "prod")
            .await
            .unwrap()
            .is_empty()
    );
}

/// This build's operator, and an app that is not finalized at the release that seals state:
/// a node from before could still start on it. Refused, naming that release and what to do,
/// and nothing is written.
#[tokio::test]
async fn nothing_is_sealed_or_rotated_below_its_release() {
    let (bucket, app) = new_app();
    let keys = two_keys();
    app.first(&keys).await.unwrap();
    let before_it = Minor {
        minor: STATE_SEALING_RELEASE.minor - 1,
        ..STATE_SEALING_RELEASE
    };
    put_at(&app, FLOOR, &floor::encode(before_it)).await;
    put_at(&app, FORMAT, app_format::ENABLED_BODY).await;
    let before = all(&app).await;
    let operator = Operator::new(bucket, "prod", "acme", "shop");
    assert_eq!(operator.check_built(), Ok(()));
    for refused in [
        operator.seal(&keys, &keys[0], Wait::none()).await.map(drop),
        operator.rotate(&keys, None, Wait::none()).await.map(drop),
        operator.plan_rewrite(&keys, 0).await.map(drop),
    ] {
        let said = refused.unwrap_err().to_string();
        for part in [&STATE_SEALING_RELEASE.to_string(), "finalize"] {
            assert!(said.contains(part), "{part}: {said}");
        }
    }
    assert_eq!(all(&app).await, before);
}

pub(super) async fn live_node(app: &StateKeys, id: &str, version: &str) {
    live_node_saying(app, id, version, "take sealed-state").await;
}

pub(super) async fn live_node_saying(app: &StateKeys, id: &str, version: &str, words: &str) {
    let body = node_saying(id, version, words);
    put_at(app, &format!("prod/nodes/{id}"), &body).await;
}

pub(super) fn node_saying(id: &str, version: &str, words: &str) -> Vec<u8> {
    let now = crate::alarm::now_ms();
    format!(
        "wasmkeep-node 3\nlive test\n{now}\n{id}\nhttp://10.0.0.9:8080\n{version}\nacme/shop\n\n\n\
         serving\nsecrets\n{words}\n"
    )
    .into_bytes()
}

/// An app on `store` at the release that seals state, with one node of it whose
/// heartbeat is dated `at_ms`, and which announces no secrets key.
async fn beside_a_node_without_a_key(store: Arc<dyn ObjectStore>, at_ms: u64) -> Operator {
    let app = StateKeys::new(Arc::clone(&store), "prod", "acme", "shop");
    put_at(&app, FLOOR, &floor::encode(NEXT)).await;
    put_at(&app, FORMAT, app_format::ENABLED_BODY).await;
    let heartbeat = format!(
        "wasmkeep-node 3\nlive test\n{at_ms}\nn1\nhttp://10.0.0.9:8080\n{NEXT}.0\nacme/shop\n\n\n\
         serving\nsecrets\ntake sealed-state\n"
    );
    put_at(&app, "prod/nodes/n1", heartbeat.as_bytes()).await;
    Operator::new(store, "/prod/", "acme", "shop").with_built(NEXT)
}

/// Which nodes are live is told by the bucket's clock, not by the clock of the
/// machine that the command runs on. With that one 11 s ahead, a node that wrote
/// its heartbeat this second was taken for stopped, and the app was encrypted
/// beside a node that has no secrets key. With it a minute behind, a node that
/// stopped half a minute ago was taken for live.
#[tokio::test]
async fn the_nodes_beside_a_seal_are_live_by_the_buckets_clock() {
    use crate::apps::skewed::Skewed;
    let keys = two_keys();
    let here = crate::alarm::now_ms();
    // This machine is 11 s ahead: the bucket, and the node, say 11 s less.
    let operator = beside_a_node_without_a_key(Skewed::behind(11_000), here - 11_000).await;
    let sealed = operator.seal(&keys, &keys[0], Wait::none()).await;
    let Err(OperateError::NodesNotReady(nodes)) = sealed else {
        panic!("{sealed:?}");
    };
    assert!(nodes[0].contains("n1"), "{nodes:?}");
    // This machine is a minute behind, and the node stopped 30 s ago.
    let operator = beside_a_node_without_a_key(Skewed::ahead(60_000), here + 30_000).await;
    let sealed = operator.seal(&keys, &keys[0], Wait::none()).await;
    assert!(sealed.is_ok(), "{sealed:?}");
}

/// `state seal` as the release that has it will run it: one line, forward, and
/// again without harm. Refused, with nothing written, for an app that cannot be
/// read by every node of it.
#[tokio::test]
async fn an_app_is_sealed_once_and_for_good() {
    let (bucket, app, operator) = next_release().await;
    let keys = two_keys();
    history_object(&app, 0, None).await;
    let refused = async |said: &str| {
        let before = all(&app).await;
        for refused in [
            operator.seal(&keys, &keys[0], Wait::none()).await.map(drop),
            operator.rotate(&keys, None, Wait::none()).await.map(drop),
        ] {
            let refused = refused.unwrap_err().to_string();
            assert!(refused.contains(said), "{said}: {refused}");
        }
        assert_eq!(all(&app).await, before, "{said}");
    };
    // A node that does not say what it holds; one of the version before.
    live_node(&app, "n1", &format!("{NEXT}.0")).await;
    refused("n1 does not say which secrets keys it holds").await;
    // One that has no secrets key, or whose version seals nothing.
    live_node_saying(&app, "n1", &format!("{NEXT}.0"), "take").await;
    refused("`sealed-state`").await;
    live_node(&app, "n1", &format!("{}.5", NEXT.previous().unwrap())).await;
    refused("needs every live node at").await;
    let node = StorePath::from("prod/nodes/n1");
    app.store.delete(&node).await.unwrap();
    // The app's upgrade is not finalized, or is ahead of this `wasmkeep`.
    let floor = "prod/formats/acme/shop/floor";
    for (at, said) in [
        (NEXT.previous().unwrap(), "upgrade finalize"),
        (NEXT.next(), "older than the cluster"),
    ] {
        put_at(&app, floor, &floor::encode(at)).await;
        refused(said).await;
    }
    put_at(&app, floor, &floor::encode(NEXT)).await;
    for (marker, said) in [("deleted", "deleted"), ("restoring", "restoring")] {
        let at = format!("prod/apps/acme/shop/{marker}");
        put_at(&app, &at, b"x").await;
        refused(said).await;
        app.store.delete(&StorePath::from(at)).await.unwrap();
    }
    assert_eq!(
        operator.rotate(&keys, None, Wait::none()).await,
        Err(OperateError::NotSealed)
    );
    // Records that would not say where an actor's acknowledged writes ended.
    app.store.delete(&StorePath::from(FORMAT)).await.unwrap();
    let before = all(&app).await;
    let not = operator.seal(&keys, &keys[0], Wait::none()).await;
    assert_eq!(not, Err(OperateError::NoRecordedHead("acme/shop".into())));
    assert_eq!(all(&app).await, before);
    put_at(&app, FORMAT, app_format::ENABLED_BODY).await;

    let sealed = current(0, 0, Use::Sealed);
    let done = operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
    assert_eq!((done.current, done.already), (sealed, false));
    for key in &keys {
        let key = std::slice::from_ref(key);
        assert_eq!(app.read_current(key).await.unwrap().unwrap().0, sealed);
    }
    let done = operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
    assert_eq!((done.current, done.already), (sealed, true));
    bucket.broken.lock().unwrap().clear(); // the objects this test placed
    check(&bucket, &keys, &[], "sealed").await;
}

/// The command was stopped between the mark and the line, and every node of the app started
/// again: they refuse it, and that is not in the way of the command, which goes on.
#[tokio::test]
async fn an_app_that_is_half_way_is_encrypted_by_the_next_run() {
    let (_, app, operator) = next_release().await;
    let keys = two_keys();
    app.first(&keys).await.unwrap();
    let older = body_of(&app, CURRENT).await.unwrap();
    app.mark().await.unwrap();
    let half_way = SealedState {
        refused: Some(wasmkeep_cluster::sealed_state::HALF_WAY.into()),
        keys: vec![0],
        ..serving(&keys, None)
    };
    node_with(&app, "n1", half_way).await;
    let done = operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
    assert_eq!(done.current, current(0, 0, Use::Sealed));

    // An older line was put back, and all nodes began since: it looks the same. The history
    // tells, wherever the encrypted object is.
    let under = app.read(&keys, 0).await.unwrap();
    for n in 0..5 {
        history_object(&app, n, None).await;
    }
    let object = history_object(&app, 9, Some(&under)).await;
    put_raw(&app, CURRENT, &older).await;
    let refused = operator.seal(&keys, &keys[0], Wait::none()).await;
    let refused = refused.unwrap_err();
    assert!(matches!(&refused, OperateError::PutBack { object: o, .. } if *o == object));
    // As it says.
    let plan = operator.plan_rewrite(&keys, 0).await.unwrap();
    assert_eq!(plan.number, 0);
}

/// Encrypting it was begun and is given up: the mark goes, the floor stays, and the next
/// `state seal` goes on as if nothing had been.
#[tokio::test]
async fn encrypting_an_app_is_given_up_while_nothing_is_encrypted() {
    let (_, app, operator) = next_release().await;
    let keys = two_keys();
    assert!(!operator.give_up().await.unwrap(), "nothing was begun");
    app.first(&keys).await.unwrap();
    for n in 0..5 {
        history_object(&app, n, None).await;
    }
    let floor = body_of_at(&app, FLOOR).await;
    assert!(!operator.give_up().await.unwrap(), "nothing is marked");
    app.mark().await.unwrap();
    // A node that could never serve it encrypted is why it is given up: not in the way.
    let words = "take\nload actors=0 sockets=0\nsealed-state unread=denied";
    put_at(
        &app,
        "prod/nodes/n1",
        &node_saying("n1", &format!("{NEXT}.0"), words),
    )
    .await;
    assert!(operator.can_give_up().await.unwrap());
    assert_eq!(app.marked().await, Ok(Marked::Sealed), "that only looks");
    assert!(operator.give_up().await.unwrap());
    assert_eq!(app.marked().await, Ok(Marked::Never));
    assert_eq!(body_of_at(&app, FLOOR).await, floor);

    let node = StorePath::from("prod/nodes/n1");
    app.store.delete(&node).await.unwrap();
    let done = operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
    assert_eq!(done.current, current(0, 0, Use::Sealed));
    assert_eq!(app.marked().await, Ok(Marked::Sealed));
}

/// Not of an app that is encrypted, or that something says it of: the line, a live node, its
/// history alone, or a floor beside which there is no data key.
#[tokio::test]
async fn an_app_that_may_be_encrypted_is_not_given_up() {
    let keys = two_keys();
    let refused = async |app: &StateKeys, operator: &Operator, says: &str| {
        let before = all(app).await;
        let refused = operator.give_up().await.unwrap_err();
        assert!(matches!(refused, OperateError::Encrypted(_)), "{refused}");
        assert!(refused.to_string().contains(says), "{says}: {refused}");
        assert_eq!(all(app).await, before);
    };
    let (_, app, operator) = next_release().await;
    app.first(&keys).await.unwrap();
    let older = body_of(&app, CURRENT).await.unwrap();
    operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
    refused(&app, &operator, " sealed`").await;
    // An older line put back.
    let under = app.read(&keys, 0).await.unwrap();
    put_raw(&app, CURRENT, &older).await;
    let saw = serving(&keys, Some(current(0, 0, Use::Sealed)));
    node_with(&app, "n1", saw).await;
    refused(&app, &operator, "live node n1").await;
    let node = StorePath::from("prod/nodes/n1");
    app.store.delete(&node).await.unwrap();
    for n in 0..5 {
        history_object(&app, n, None).await;
    }
    let object = history_object(&app, 9, Some(&under)).await;
    refused(&app, &operator, &object).await;

    let (_, app, operator) = next_release().await;
    app.mark().await.unwrap();
    refused(&app, &operator, "no data key").await;
}

/// An app that `state seal` was stopped over, and its line once it had gone on.
async fn half_way() -> (StateKeys, Vec<u8>) {
    let (_, app, operator) = next_release().await;
    let keys = two_keys();
    app.first(&keys).await.unwrap();
    let older = body_of(&app, CURRENT).await.unwrap();
    operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
    let sealed = body_of(&app, CURRENT).await.unwrap();
    put_raw(&app, CURRENT, &older).await;
    for n in 0..3 {
        history_object(&app, n, None).await;
    }
    (app, sealed)
}

/// `state seal` goes to its end between any two requests of the one that gives up, and then
/// any one request of that gets no answer, or a write is done that is told as failed: an app
/// whose line says `sealed` never stays without its mark.
#[tokio::test(start_paused = true)]
async fn nothing_that_gives_up_leaves_an_encrypted_app_without_its_mark() {
    let (app, sealed) = half_way().await;
    let mut back = 0;
    for nth in 0..40 {
        for fails in 0..40 {
            for lost in [false, true] {
                let mut raced = None;
                let store = copy_of(&app, |plan| {
                    plan.at = nth;
                    plan.objects.push((app.path(CURRENT), sealed.clone()));
                    match lost {
                        true => plan.loses = Some(fails),
                        false => plan.denies = Some(fails),
                    }
                    raced = Some(Arc::clone(&plan.inner));
                })
                .await;
                let operator = Operator::new(store, "prod", "acme", "shop").with_built(NEXT);
                let said = operator.give_up().await;
                let after = app_in(raced.unwrap());
                let when = format!("sealed at {nth}, {fails} fails, lost: {lost}: {said:?}");
                let line = body_of(&after, CURRENT).await.unwrap();
                if line == sealed {
                    assert_eq!(after.marked().await, Ok(Marked::Sealed), "{when}");
                    back += usize::from(said.is_err());
                }
            }
        }
    }
    assert!(back > 0);
}

/// One that went to its end while the history was read is seen before anything is written.
#[tokio::test(start_paused = true)]
async fn giving_up_looks_once_more_after_it_read_the_history() {
    let (app, sealed) = half_way().await;
    let mut seen = 0;
    for nth in 0..40 {
        let raced = raced(&app, |plan| {
            plan.at = nth;
            plan.objects.push((app.path(CURRENT), sealed.clone()));
            plan.forbids = Some(("PUT", "prod/formats/"));
        })
        .await;
        let store = Arc::new(Meanwhile(Arc::clone(&raced)));
        let operator = Operator::new(store, "prod", "acme", "shop").with_built(NEXT);
        let said = operator.give_up().await.unwrap_err().to_string();
        let wrote = raced.denied.lock().unwrap().is_some();
        seen += usize::from(said.contains("another command") && !wrote);
    }
    // The history is four requests at least: its list, and each object.
    assert!(seen >= 4, "{seen}");
}

/// The write that takes the mark off fails, and may still be on its way: whatever is there
/// by then, it says so. And a restore that is asked for while the history is read is seen
/// before that write.
#[tokio::test(start_paused = true)]
async fn a_write_that_failed_may_still_take_the_mark_off() {
    let (app, sealed) = half_way().await;
    let root = StateRoot::new("prod", "acme", "shop");
    let request = root.bucket_key(
        wasmkeep_cluster::state_root::Family::Restores,
        "cart/78/0123456789abcdef",
    );
    let (mut unsure, mut pending) = (0, 0);
    for nth in 0..40 {
        for restore in [false, true] {
            let raced = raced(&app, |plan| {
                plan.at = nth;
                plan.objects.push(match restore {
                    true => (StorePath::from(request.as_str()), b"x".to_vec()),
                    false => (app.path(CURRENT), sealed.clone()),
                });
                plan.forbids = Some(("PUT", "prod/formats/"));
            })
            .await;
            let store = Arc::new(Meanwhile(Arc::clone(&raced)));
            let operator = Operator::new(store, "prod", "acme", "shop").with_built(NEXT);
            let said = operator.give_up().await.unwrap_err();
            if raced.denied.lock().unwrap().is_some() {
                assert!(
                    matches!(said, OperateError::MarkMayBeOff(_)),
                    "{nth}: {said}"
                );
                unsure += 1;
            } else if restore {
                assert!(matches!(said, OperateError::RestoresPending(_)), "{said}");
                pending += 1;
            }
        }
    }
    // Before the history is read, and while it is: its list, and each of its objects.
    assert!(unsure > 0 && pending >= 8, "{unsure}, {pending}");
}

/// The write that takes the mark off is done, and its answer takes longer than the command has
/// for putting it back; meanwhile `state seal` went to its end. It is put back all the same.
#[tokio::test(start_paused = true)]
async fn a_slow_answer_does_not_keep_the_mark_from_going_back() {
    let (app, sealed) = half_way().await;
    let mut back = 0;
    for nth in 0..40 {
        let raced = raced(&app, |plan| {
            plan.slow = Some(nth);
            plan.at = nth + 1;
            plan.objects.push((app.path(CURRENT), sealed.clone()));
        })
        .await;
        let after = app_in(raced.inner.clone());
        let store = Arc::new(Meanwhile(raced));
        let operator = Operator::new(store, "prod", "acme", "shop").with_built(NEXT);
        let said = operator.give_up().await;
        if body_of(&after, CURRENT).await.unwrap() == sealed {
            assert_eq!(after.marked().await, Ok(Marked::Sealed), "{nth}: {said:?}");
            back += 1;
        }
    }
    assert!(back > 5, "{back}");
}

#[tokio::test(start_paused = true)]
async fn sealing_an_encrypted_app_bounds_a_stalled_mark_repair() {
    let (_, app, operator) = next_release().await;
    let keys = two_keys();
    operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
    put_at(&app, FLOOR, &floor::encode(NEXT)).await;
    let remark = Arc::new(StalledRemark {
        sealed: body_of(&app, CURRENT).await.unwrap(),
        attempts: 0.into(),
        hang_count: usize::MAX,
        landed: false,
        slow_unmark: false,
    });
    let raced = raced(&app, |plan| plan.remark = Some(remark.clone())).await;
    let operator =
        Operator::new(Arc::new(Meanwhile(raced)), "prod", "acme", "shop").with_built(NEXT);
    let err = tokio::time::timeout(
        Duration::from_secs(36),
        operator.seal(&keys, &keys[0], Wait::none()),
    )
    .await
    .expect("the repair must have its own timeout")
    .unwrap_err();
    assert!(matches!(err, OperateError::MarkMayBeOff(_)), "{err}");
    assert!(err.to_string().contains("state status"));
    assert!(err.to_string().contains("state seal"));
    assert!(remark.attempts.load(std::sync::atomic::Ordering::Relaxed) > 0);
}

/// A store with no request timeout must not hide the recovery outcome forever.
#[tokio::test(start_paused = true)]
async fn stalled_mark_restoration_is_bounded_and_reports_uncertainty() {
    for (hang_count, landed, slow_unmark) in [
        (usize::MAX, false, false),
        (usize::MAX, true, false),
        (1, false, false),
        (usize::MAX, false, true),
    ] {
        let (app, sealed) = half_way().await;
        let remark = Arc::new(StalledRemark {
            sealed,
            attempts: 0.into(),
            hang_count,
            landed,
            slow_unmark,
        });
        let raced = raced(&app, |plan| plan.remark = Some(remark.clone())).await;
        let after = app_in(raced.inner.clone());
        let operator =
            Operator::new(Arc::new(Meanwhile(raced)), "prod", "acme", "shop").with_built(NEXT);
        let started = tokio::time::Instant::now();
        let result = tokio::time::timeout(Duration::from_secs(100), operator.give_up())
            .await
            .expect("restoring the mark must have its own timeout")
            .unwrap_err();
        let attempts = remark.attempts.load(std::sync::atomic::Ordering::Relaxed);
        assert!(attempts > 0);
        if hang_count == 1 || landed {
            // A fresh read can confirm a write whose answer was lost.
            assert_eq!(attempts, if landed { 1 } else { 2 });
            assert!(matches!(result, OperateError::Encrypted(_)), "{result}");
            assert_eq!(after.marked().await, Ok(Marked::Sealed));
        } else {
            assert!(matches!(result, OperateError::MarkMayBeOff(_)), "{result}");
            assert!(result.to_string().contains("mark may be off"), "{result}");
            assert!(!result.to_string().contains("Nothing written"), "{result}");
            assert!(result.to_string().contains("state status"));
            assert!(result.to_string().contains("`wasmkeep state seal` again"));
            assert_eq!(after.marked().await, Ok(Marked::Never));
        }
        let max = if slow_unmark {
            assert_eq!(attempts, 1, "still try once after the retry window");
            Duration::from_secs(65)
        } else {
            Duration::from_secs(35)
        };
        assert!(started.elapsed() <= max, "{:?}", started.elapsed());
    }
}

/// It cannot say what became of the mark: then it says so, and what to run.
#[tokio::test(start_paused = true)]
async fn giving_up_without_an_answer_says_that_the_mark_may_be_gone() {
    let (app, _) = half_way().await;
    let mut said_so = 0;
    for nth in 0..40 {
        let inner = app_in(copy_of(&app, |_| {}).await);
        // From the nth write on, nothing answers any more.
        let bucket = Bucket::default();
        for (at, body) in all(&inner).await {
            let at = StorePath::from(at);
            bucket.inner.put(&at, body.into()).await.unwrap();
        }
        bucket.plan().fault = Some((nth, Fault::LostThenDown));
        let bucket = Arc::new(bucket);
        let operator = Operator::new(bucket.clone(), "prod", "acme", "shop").with_built(NEXT);
        let said = operator.give_up().await;
        if !bucket.heal().await {
            assert!(said.unwrap());
            break;
        }
        let said = said.unwrap_err();
        // The probe of the bucket's clock comes first: nothing was begun.
        if !matches!(said, OperateError::MarkMayBeOff(_)) {
            assert!(said.to_string().contains("nothing written"), "{said}");
            assert_eq!(app_in(bucket.clone()).marked().await, Ok(Marked::Sealed));
            continue;
        }
        for part in ["state status", "`wasmkeep state seal` again"] {
            assert!(said.to_string().contains(part), "{said}");
        }
        said_so += 1;
    }
    assert_eq!(said_so, 1, "one write is made");
}

/// From a floor of 0.27 the mark carries a count, and an app that was given up says so. Both
/// are read as the older lines were, and each command writes a line that was never there:
/// one that got no answer cannot land on a later one that says the same.
#[tokio::test]
async fn from_a_floor_of_0_27_each_mark_is_a_new_line() {
    let (app, _) = half_way().await;
    let marked = floor::Record {
        sealed: true,
        ..floor::Record::plain(floor::COUNTED)
    };
    put_at(&app, FLOOR, &floor::encode_record(marked)).await;
    let operator =
        Operator::new(app.store.clone(), "prod", "acme", "shop").with_built(floor::COUNTED);
    let line = async || {
        let body = String::from_utf8(body_of_at(&app, FLOOR).await).unwrap();
        body.lines().nth(2).map(str::to_owned)
    };
    assert_eq!(app.marked().await, Ok(Marked::Sealed));
    assert!(operator.give_up().await.unwrap());
    assert_eq!(line().await.as_deref(), Some("state-unsealed 1"));
    assert_eq!(app.marked().await, Ok(Marked::Never));
    assert!(!operator.give_up().await.unwrap());
    assert_eq!(line().await.as_deref(), Some("state-unsealed 1"));
    for count in 2..4 {
        app.mark_for_tests().await;
        assert_eq!(line().await, Some(format!("state-sealed {count}")));
        assert_eq!(app.marked().await, Ok(Marked::Sealed));
    }
    assert!(operator.give_up().await.unwrap());
    assert_eq!(line().await.as_deref(), Some("state-unsealed 4"));
}

/// Not beside a restore, of an actor or of the app; nor if something else than the history
/// was ever encrypted: a staged restore, or what a map was asked.
#[tokio::test]
async fn an_app_is_not_given_up_beside_a_restore_or_what_else_is_encrypted() {
    let (app, _) = half_way().await;
    let operator = Operator::new(app.store.clone(), "prod", "acme", "shop").with_built(NEXT);
    let not = async |at: &str, body: &[u8], says: &str| {
        put_at(&app, at, body).await;
        let refused = operator.give_up().await.unwrap_err().to_string();
        assert!(refused.contains(says), "{says}: {refused}");
        assert_eq!(app.marked().await, Ok(Marked::Sealed));
        app.store.delete(&StorePath::from(at)).await.unwrap();
    };
    let root = StateRoot::new("prod", "acme", "shop");
    let request = root.bucket_key(
        wasmkeep_cluster::state_root::Family::Restores,
        "cart/78/0123456789abcdef",
    );
    not(&request, b"x", "a restore of cart/x is asked").await;
    not("prod/apps/acme/shop/restoring", b"x", "restoring").await;
    let under = app.read(&two_keys(), 0).await.unwrap();
    let staged = crate::sealed::ObjectName::staged(&root, "cart/78/0123456789abcdef.ltx");
    let staged = crate::sealed::seal(&under, &staged, b"LTX1 and a file".to_vec()).unwrap();
    not(&format!("{request}.ltx"), &staged, "encrypted object").await;
    let ask = r#"{"call":{"sealed":"HEX"}}"#;
    let object: String = staged.iter().map(|b| format!("{b:02x}")).collect();
    let ask = ask.replace("HEX", &object);
    not(
        "prod/control/asks/acme/shop/0123456789abcdef",
        ask.as_bytes(),
        "control/asks/",
    )
    .await;
    // Nobody can say what that is.
    let ask = "prod/control/asks/acme/shop/0123456789abcdef";
    not(ask, b"{", "cannot be read").await;
    assert!(operator.give_up().await.unwrap());
}

/// The line says that the app is encrypted, and its floor does not.
#[tokio::test]
async fn a_status_names_an_encrypted_app_without_its_mark() {
    let (_, app, operator) = next_release().await;
    let keys = two_keys();
    let unmarked = body_of_at(&app, FLOOR).await;
    operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
    let names = async || {
        let report = app.report(&keys, None, 0).await.unwrap();
        report.to_do.iter().any(|one| one.contains("upgrade floor"))
    };
    assert!(!names().await);
    put_at(&app, FLOOR, &unmarked).await;
    assert!(names().await);
    // As it says.
    operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
    assert!(!names().await);
}

/// `state seal` and giving it up at once: whichever way they fall, a line that says `sealed`
/// has its mark in the end.
#[tokio::test]
async fn a_line_that_comes_while_it_is_given_up_keeps_its_mark() {
    let keys = two_keys();
    // The line comes right after the mark went.
    let (bucket, app, operator) = next_release().await;
    app.first(&keys).await.unwrap();
    let older = body_of(&app, CURRENT).await.unwrap();
    operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
    let sealed = body_of(&app, CURRENT).await.unwrap();
    put_raw(&app, CURRENT, &older).await;
    let line = (app.path(CURRENT).to_string(), sealed);
    *bucket.follows.lock().unwrap() = Some(("floor".into(), vec![line]));
    let refused = operator.give_up().await.unwrap_err();
    assert!(refused.to_string().contains("another command"), "{refused}");
    assert_eq!(app.marked().await, Ok(Marked::Sealed));

    // The mark goes right after the line came.
    let (bucket, app, operator) = next_release().await;
    let unmarked = body_of_at(&app, FLOOR).await;
    app.first(&keys).await.unwrap();
    app.mark().await.unwrap();
    let gone = vec![(FLOOR.to_owned(), unmarked)];
    *bucket.follows.lock().unwrap() = Some((CURRENT.into(), gone));
    operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
    assert!(bucket.follows.lock().unwrap().is_none(), "it went");
    assert_eq!(app.marked().await, Ok(Marked::Sealed));
}

/// The mark is in the app's floor before the line says `sealed`, and the nodes
/// are listed after it: one that came meanwhile, and may not read the line,
/// stops the command. It says which node, what it lacks and what the mark does,
/// and it goes on from there when it is run again.
#[tokio::test]
async fn the_floor_is_marked_before_the_nodes_are_asked_again() {
    let (bucket, app, operator) = next_release().await;
    let keys = two_keys();
    // The node's lease, right after the mark is written.
    let words = "take\nload actors=0 sockets=0\nsealed-state unread=denied";
    let body = node_saying("n1", &format!("{NEXT}.0"), words);
    let node = "prod/nodes/n1".to_owned();
    *bucket.follows.lock().unwrap() = Some(("floor".into(), vec![(node.clone(), body)]));
    let stopped = operator
        .seal(&keys, &keys[0], Wait::none())
        .await
        .unwrap_err();
    assert!(matches!(&stopped, OperateError::Marked { .. }), "{stopped}");
    let said = stopped.to_string();
    for named in [
        "n1",
        "GET and LIST on prod/formats/acme/shop/state-keys/",
        FLOOR,
        "`wasmkeep state seal` again",
    ] {
        assert!(said.contains(named), "{named}: {said}");
    }
    assert!(!said.contains("othing written"), "{said}");
    assert_eq!(app.marked().await, Ok(Marked::Sealed));
    let line = app.read_current(&keys).await.unwrap().unwrap().0;
    assert_eq!(line, current(0, 0, Use::Unused));

    // Before it marks anything, it says the same without the rest.
    let again = operator
        .seal(&keys, &keys[0], Wait::none())
        .await
        .unwrap_err();
    assert!(matches!(&again, OperateError::NodesDenied { nodes, .. } if nodes == &["n1"]));
    app.store.delete(&StorePath::from(node)).await.unwrap();
    let done = operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
    assert_eq!(done.current, current(0, 0, Use::Sealed));
    // The floor itself is as it was, and a mark that is lost is put back.
    let marked = app.store.get(&StorePath::from(FLOOR)).await.unwrap();
    let marked = marked.bytes().await.unwrap();
    assert_eq!(floor::decode(Some(&marked)), Ok(Some(NEXT)));
    put_at(&app, FLOOR, &floor::encode(NEXT)).await;
    assert_eq!(app.marked().await, Ok(Marked::Never));
    assert!(
        operator
            .seal(&keys, &keys[0], Wait::none())
            .await
            .unwrap()
            .already
    );
    assert_eq!(app.marked().await, Ok(Marked::Sealed));
}

/// The app that the mark is for, once it is lost: sealed, and served in the clear
/// by a node that may not read its line. That node does not stop the repair, and
/// is told to look again. Nothing else changes, and only a line that is
/// authentic says that the app is sealed.
#[tokio::test]
async fn a_lost_mark_is_put_back_beside_the_node_that_needs_it() {
    let (_, app, operator) = next_release().await;
    let keys = two_keys();
    operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
    put_at(&app, FLOOR, &floor::encode(NEXT)).await;
    let words = "take\nload actors=0 sockets=0\nsealed-state unread=denied";
    live_node_saying(&app, "n1", &format!("{NEXT}.0"), words).await;
    let changed = "prod/apps/acme/shop/changed";
    let before = all(&app).await;
    let done = operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
    assert!(done.already);
    assert_eq!(app.marked().await, Ok(Marked::Sealed));
    let mut after = all(&app).await;
    assert_ne!(
        after.insert(changed.into(), Vec::new()),
        before.get(changed).cloned()
    );
    for at in [changed, FLOOR] {
        after.insert(at.into(), before[at].clone());
    }
    assert_eq!(after, before);

    put_at(&app, FLOOR, &floor::encode(NEXT)).await;
    let forged = format!(
        "{} {}\n",
        current(0, 0, Use::Sealed).shown(),
        "00".repeat(32)
    );
    put_raw(&app, CURRENT, forged.as_bytes()).await;
    let refused = operator
        .seal(&keys, &keys[0], Wait::none())
        .await
        .unwrap_err();
    assert!(
        matches!(refused, OperateError::NodesDenied { .. }),
        "{refused}"
    );
    assert_eq!(app.marked().await, Ok(Marked::Never));
}

/// No floor, though every command asked for one: an error, not a floor made up.
#[tokio::test]
async fn no_line_says_sealed_without_a_floor() {
    let (_, app) = new_app();
    let keys = two_keys();
    app.first(&keys).await.unwrap();
    app.store.delete(&StorePath::from(FLOOR)).await.unwrap();
    let (unused, sealed) = (current(0, 0, Use::Unused), current(0, 0, Use::Sealed));
    let refused = app.advance(&keys, unused, sealed).await.unwrap_err();
    assert!(
        refused.to_string().contains("no upgrade floor"),
        "{refused}"
    );
    let line = app.read_current(&keys).await.unwrap().unwrap().0;
    assert_eq!(line, unused);
    assert!(!all(&app).await.contains_key(FLOOR));
}

/// Nothing says `sealed` while the floor cannot be marked: a record that this
/// version does not read is left alone.
#[tokio::test]
async fn no_line_says_sealed_without_the_mark() {
    let (_, app) = new_app();
    let keys = two_keys();
    app.first(&keys).await.unwrap();
    let later = b"wasmkeep-floor 2\n0.99\n";
    put_at(&app, FLOOR, later).await;
    let (unused, sealed) = (current(0, 0, Use::Unused), current(0, 0, Use::Sealed));
    let refused = app.advance(&keys, unused, sealed).await.unwrap_err();
    assert!(refused.to_string().contains("unreadable"), "{refused}");
    let line = app.read_current(&keys).await.unwrap().unwrap().0;
    assert_eq!(line, unused);
    assert_eq!(app.marked().await, Ok(Marked::Unclear));
    let floor = app.store.get(&StorePath::from(FLOOR)).await.unwrap();
    assert_eq!(floor.bytes().await.unwrap().as_ref(), later);
}

/// A command that died after it drew the first key: the next goes on with it.
#[tokio::test]
async fn sealing_goes_on_from_the_line_it_finds() {
    let (_, app, operator) = next_release().await;
    let keys = two_keys();
    let first = app.first(&keys).await.unwrap();
    let done = operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
    assert_eq!(done.current, current(0, 0, Use::Sealed));
    assert_eq!(app.read(&keys, 0).await.unwrap().id(), first.id());
}

/// An app that lost all of `state-keys/`: a key drawn now would take the
/// number of one that a backup still holds.
#[tokio::test]
async fn an_app_that_lost_its_data_keys_gets_no_others() {
    let (_, app, operator) = next_release().await;
    let keys = two_keys();
    let lost = DataKey::new(0, DataKeyId::new([1; ID_LEN]), &[7; KEY_LEN]);
    let object = history_object(&app, 0, Some(&lost)).await;
    let before = all(&app).await;
    let expected = OperateError::KeysLost(object);
    assert_eq!(
        operator.seal(&keys, &keys[0], Wait::none()).await,
        Err(expected.clone())
    );
    let rewritten = operator.plan_rewrite(&keys, 0).await.map(drop);
    assert_eq!(rewritten, Err(expected));
    assert_eq!(all(&app).await, before);
}

/// A rotation takes no terminal: a caller says from which number, and of
/// several one rotates.
#[tokio::test]
async fn a_rotation_is_for_any_caller() {
    let (_, app, operator) = next_release().await;
    let keys = two_keys();
    operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
    let racing = futures_util::future::join_all(
        (0..4).map(|_| operator.rotate(&keys, Some(0), Wait::none())),
    );
    let mut done = Vec::new();
    for one in racing.await {
        match one {
            Ok(rotated) => done.push(rotated),
            Err(e) => assert!(
                matches!(e, OperateError::Keys(StateKeyError::Moved(Some(1)))),
                "{e}"
            ),
        }
    }
    let rotated = |from: u64| Rotated {
        from: Some(from),
        to: from + 1,
        waiting: Vec::new(),
    };
    assert_eq!(done, [rotated(0)]);
    // While the secrets key is being changed, it takes both, and says so.
    let one = operator
        .rotate(&keys[..1], None, Wait::none())
        .await
        .unwrap_err();
    assert_eq!(
        one,
        OperateError::EverySecretsKey(vec![keys[1].id().into()])
    );
    let said = one.to_string();
    assert!(said.contains(keys[1].id()) && said.contains("give both key files"));
    // Decided on what is not current any more: nothing is drawn.
    let late = operator.rotate(&keys, Some(0), Wait::none()).await;
    let moved = StateKeyError::Moved(Some(1));
    assert_eq!(late, Err(OperateError::Keys(moved)));
    assert_eq!(app.list().await.unwrap().len(), 2);
    let next = operator.rotate(&keys, None, Wait::none()).await.unwrap();
    assert_eq!(next, rotated(1));
    let line = app.read_current(&keys).await.unwrap().unwrap().0;
    assert_eq!(line, current(2, 0, Use::Sealed));
}

fn lost(oldest: u64, give_up_older: bool) -> Lost {
    Lost {
        oldest,
        give_up_older,
        sealed_only: false,
        files: None,
    }
}

/// An app sealed, rotated twice and sealed-only, whose oldest number is 1.
async fn worn() -> (Arc<Bucket>, StateKeys, Operator, [SecretsKey; 2]) {
    let (bucket, app, operator) = next_release().await;
    let keys = two_keys();
    operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
    operator.rotate(&keys, None, Wait::none()).await.unwrap();
    let (from, to) = (current(1, 0, Use::Sealed), current(1, 1, Use::SealedOnly));
    app.advance(&keys, from, to).await.unwrap();
    operator.rotate(&keys, None, Wait::none()).await.unwrap();
    for number in [1, 2] {
        let key = app.read(&keys, number).await.unwrap();
        history_object(&app, number, Some(&key)).await;
    }
    (bucket, app, operator, keys)
}

const DAMAGES: [Option<&[u8]>; 4] = [None, Some(b"damaged"), Some(b"none\n"), Some(b"")];

async fn damage(app: &StateKeys, body: Option<&[u8]>) {
    match body {
        Some(body) => put_raw(app, CURRENT, body).await,
        None => app.store.delete(&app.path(CURRENT)).await.unwrap(),
    }
}

#[tokio::test]
async fn a_lost_line_is_written_again_as_the_operator_says() {
    let too_long = vec![b'x'; MAX_OBJECT + 1];
    for body in DAMAGES.into_iter().chain([Some(&too_long[..])]) {
        let (bucket, app, operator, keys) = worn().await;
        damage(&app, body).await;
        put_at(&app, FLOOR, &floor::encode(NEXT)).await;
        let before = all(&app).await;
        let plan = operator.plan_rewrite(&keys, 0).await.unwrap();
        assert_eq!((plan.number, plan.never_used.len()), (2, 0));
        // It lists what there is, and never says which oldest number to give.
        let help = plan.oldest_help();
        for said in ["does not guess", "data keys 0, 1, 2", "sealed under is 1"] {
            assert!(help.contains(said), "{said}: {help}");
        }
        assert_eq!(all(&app).await, before, "a plan wrote");
        // What cannot be, and what would give up history unless told.
        let high = operator.rewrite(&keys, &plan, lost(3, true)).await;
        let error = OperateError::OldestTooHigh {
            oldest: 3,
            number: 2,
        };
        assert_eq!(high, Err(error));
        let error = OperateError::OlderObjects {
            oldest: 2,
            objects: 1,
        };
        assert_eq!(
            operator.rewrite(&keys, &plan, lost(2, false)).await,
            Err(error)
        );
        assert_eq!(all(&app).await, before);

        let line = operator
            .rewrite(&keys, &plan, lost(1, false))
            .await
            .unwrap();
        // `sealed`, though it was sealed-only: the command cannot know.
        assert_eq!(line, current(2, 1, Use::Sealed));
        assert_eq!(app.marked().await, Ok(Marked::Sealed));
        for key in &keys {
            let key = std::slice::from_ref(key);
            assert_eq!(app.read_current(key).await.unwrap().unwrap().0, line);
        }
        assert!(plan.to_text().contains("It will say `sealed`"));
        let again = operator.plan_rewrite(&keys, 0).await.map(drop);
        assert_eq!(again, Err(OperateError::LineIsRight(line)));
        // Written on what was read: not over a line that came since.
        let late = operator.rewrite(&keys, &plan, lost(0, true)).await;
        let moved = StateKeyError::Moved(Some(2));
        assert_eq!(late, Err(OperateError::Keys(moved)));
        drop(bucket);
    }
    let (_, app, operator, keys) = worn().await;
    damage(&app, None).await;
    // The key it names is under each secrets key given before it is named.
    let copy = app.path(&copy_name(2, keys[1].id()));
    app.store.delete(&copy).await.unwrap();
    let plan = operator.plan_rewrite(&keys, 0).await.unwrap();
    let told = operator.rewrite(&keys, &plan, lost(2, true)).await.unwrap();
    assert_eq!(told, current(2, 2, Use::Sealed));
    assert_eq!(app.read_current(&keys[1..]).await.unwrap().unwrap().0, told);
}

/// A line that says something, and is not authentic: shown, not believed.
#[tokio::test]
async fn a_forged_line_is_shown_and_not_believed() {
    let (_, app, operator, keys) = worn().await;
    let forged = format!(
        "{} {}\n",
        current(2, 2, Use::Unused).shown(),
        "00".repeat(32)
    );
    put_raw(&app, CURRENT, forged.as_bytes()).await;
    let plan = operator.plan_rewrite(&keys, 0).await.unwrap();
    let text = plan.to_text();
    assert!(text.contains("not authentic, says: data key 2, oldest accepted 2, use unused"));
    let line = operator
        .rewrite(&keys, &plan, lost(1, false))
        .await
        .unwrap();
    assert_eq!(line, current(2, 1, Use::Sealed));
}

/// A higher data key that was in use and does not open is one the operator
/// lacks. One that was only reserved was never in use.
#[tokio::test]
async fn a_line_is_not_written_below_a_key_that_was_used() {
    let third = secrets_key("33");
    let refused = async |app: &StateKeys, operator: &Operator, keys: &[SecretsKey], said: &str| {
        let before = all(app).await;
        match operator.plan_rewrite(keys, 0).await {
            Err(OperateError::HigherKey {
                number: 3,
                highest: 2,
                why,
            }) => assert!(why.contains(said), "{said}: {why}"),
            other => panic!("{said}: {:?}", other.map(drop)),
        }
        assert_eq!(all(app).await, before);
    };
    // Under a secrets key that was not given: named.
    let (_, app, operator, keys) = worn().await;
    let every = [keys[0].clone(), keys[1].clone(), third.clone()];
    for (name, body) in drawn_by(&third, current(3, 1, Use::SealedOnly)) {
        put_raw(&app, &name, &body).await;
    }
    refused(&app, &operator, &keys, third.id()).await; // `current` is right, but not checked
    damage(&app, None).await;
    refused(&app, &operator, &keys, third.id()).await;
    // Given, it opens, and is the one to name.
    let plan = operator.plan_rewrite(&every, 0).await.unwrap();
    assert_eq!(plan.number, 3);

    // Damaged under a key that was given.
    let (_, app, operator, keys) = worn().await;
    put_raw(&app, &copy_name(3, keys[0].id()), b"damaged").await;
    damage(&app, None).await;
    refused(&app, &operator, &keys, "corrupt").await;

    // Only reserved: said, and passed over, until an object names it.
    let (_, app, operator, keys) = worn().await;
    let id = format!("{}\n", "ab".repeat(16));
    put_raw(&app, &copy_name(3, RESERVATION), id.as_bytes()).await;
    damage(&app, None).await;
    let plan = operator.plan_rewrite(&keys, 0).await.unwrap();
    assert_eq!((plan.number, &plan.never_used[..]), (2, &[3][..]));
    assert!(
        plan.to_text()
            .contains("Data key 3 is higher and was only reserved")
    );
    let beyond = DataKey::new(3, DataKeyId::new([0xab; ID_LEN]), &[7; KEY_LEN]);
    let object = history_object(&app, 3, Some(&beyond)).await;
    refused(&app, &operator, &keys, &object).await;
}

#[tokio::test]
async fn a_line_is_not_written_for_an_app_that_never_was_sealed() {
    let (_, app, operator) = next_release().await;
    let keys = two_keys();
    let plan = async |keys: &[SecretsKey]| operator.plan_rewrite(keys, 0).await.map(drop);
    assert_eq!(plan(&keys).await, Err(OperateError::NotSealed));
    put_raw(&app, CURRENT, NONE).await;
    assert_eq!(plan(&keys).await, Err(OperateError::NeverSealed));
    app.first(&keys).await.unwrap();
    let unused = OperateError::LineIsRight(current(0, 0, Use::Unused));
    assert_eq!(plan(&keys).await, Err(unused));
    damage(&app, None).await;
    let other = plan(&[secrets_key("33")]).await.unwrap_err();
    assert!(matches!(&other, OperateError::NoKeyOpens(why) if why.contains(keys[0].id())));
}

/// A live node with the line that `said` holds.
pub(super) async fn node_with(app: &StateKeys, id: &str, said: SealedState) {
    let words = format!(
        "take sealed-state\nload actors=0 sockets=0\n{}",
        said.line()
    );
    live_node_saying(app, id, &format!("{NEXT}.0"), &words).await;
}

/// What a node that serves the app with the first of `keys` says of `line`.
pub(super) fn serving(keys: &[SecretsKey], line: Option<Current>) -> SealedState {
    SealedState {
        secrets: vec![keys[0].id().into()],
        keys: line.map(|line| line.number).into_iter().collect(),
        seen: line.map(|line| Seen {
            files: None,
            number: line.number,
            oldest: line.oldest,
            used: line.used.word().into(),
        }),
        seals: line
            .filter(|line| line.used > Use::Unused)
            .map(|line| line.number),
        ..SealedState::default()
    }
}

/// Beside live nodes the lost line is the furthest of each field that they saw,
/// also over one that is authentic and behind it. The operator may only be
/// stricter. A node that says nothing, or says it otherwise by the time of the
/// write, stops it.
#[tokio::test]
async fn a_lost_line_is_what_live_nodes_saw() {
    let (_, app, operator, keys) = worn().await;
    let right = app.read_current(&keys).await.unwrap().unwrap().0;
    assert_eq!(right, current(2, 1, Use::SealedOnly));
    let old = app.fetch(CURRENT).await.unwrap().unwrap().0;
    node_with(&app, "n1", serving(&keys, Some(right))).await;
    let planned = operator.plan_rewrite(&keys, 0).await.map(drop);
    assert_eq!(planned, Err(OperateError::LineIsRight(right)));

    // Two nodes, each with a part of it.
    app.rotate(&keys, 2).await.unwrap();
    put_raw(&app, CURRENT, &old).await;
    let (ahead, only) = (current(3, 0, Use::Sealed), current(1, 1, Use::SealedOnly));
    let mut refusing = serving(&keys, Some(ahead));
    refusing.refused = Some("went-back".into());
    node_with(&app, "n1", refusing).await;
    node_with(&app, "n2", serving(&keys, Some(only))).await;
    for keys in [&keys[..], &keys[..1]] {
        let refused = operator.rotate(keys, None, Wait::none()).await.unwrap_err();
        let said = refused.to_string();
        assert!(matches!(refused, OperateError::Behind { .. }), "{said}");
        assert!(said.contains("n1") && !said.contains("n2"), "{said}");
    }
    for damaged in [Some(&old[..]), None, Some(b"damaged")] {
        damage(&app, damaged).await;
        let plan = operator.plan_rewrite(&keys, 0).await.unwrap();
        assert_eq!(plan.seen, Some(current(3, 1, Use::SealedOnly)));
        let text = plan.to_text();
        assert!(text.contains("Live nodes saw it say: data key 3"), "{text}");
        assert_no_key(&app, &keys, &text).await;
        let low = operator.rewrite(&keys, &plan, lost(0, true)).await;
        assert_eq!(low, Err(OperateError::OldestTooLow { oldest: 0, seen: 1 }));
        // A node that comes between, and saw more.
        let later = current(3, 2, Use::Sealed);
        node_with(&app, "n3", serving(&keys, Some(later))).await;
        let before = all(&app).await;
        let moved = operator.rewrite(&keys, &plan, lost(1, false)).await;
        assert!(matches!(
            moved,
            Err(OperateError::Keys(StateKeyError::Moved(_)))
        ));
        live_node(&app, "n3", &format!("{NEXT}.0")).await;
        let silent = operator.plan_rewrite(&keys, 0).await.unwrap_err();
        assert!(matches!(silent, OperateError::NodesNotReady(_)), "{silent}");
        let node = StorePath::from("prod/nodes/n3");
        app.store.delete(&node).await.unwrap();
        let mut after = all(&app).await;
        after.insert(node.to_string(), before[&node.to_string()].clone());
        assert_eq!(after, before);
        let written = operator.rewrite(&keys, &plan, lost(1, false)).await;
        let line = current(3, 1, Use::SealedOnly);
        assert_eq!(written, Ok(line));
        assert_eq!(app.read_current(&keys).await.unwrap().unwrap().0, line);
    }
}

/// The nodes saw an app that has a key and is not sealed: writing its line again
/// does not seal it.
#[tokio::test]
async fn a_line_that_nodes_saw_unused_stays_unused() {
    let (_, app, operator) = next_release().await;
    let keys = two_keys();
    app.first(&keys).await.unwrap();
    let unused = current(0, 0, Use::Unused);
    node_with(&app, "n1", serving(&keys, Some(unused))).await;
    damage(&app, None).await;
    let plan = operator.plan_rewrite(&keys, 0).await.unwrap();
    let written = operator.rewrite(&keys, &plan, lost(0, false)).await;
    assert_eq!(written, Ok(unused));
}

/// Nor does it say on the floor that the app is encrypted: its nodes would refuse it.
#[tokio::test]
async fn a_line_written_again_as_unused_does_not_mark_the_floor() {
    let (_, app, operator) = next_release().await;
    let keys = two_keys();
    app.first(&keys).await.unwrap();
    let unused = current(0, 0, Use::Unused);
    node_with(&app, "n1", serving(&keys, Some(unused))).await;
    damage(&app, None).await;
    assert!(matches!(app.marked().await, Ok(Marked::Never)));
    let plan = operator.plan_rewrite(&keys, 0).await.unwrap();
    assert_eq!(
        operator.rewrite(&keys, &plan, lost(0, false)).await,
        Ok(unused)
    );
    assert!(matches!(app.marked().await, Ok(Marked::Never)));
    // One that says `sealed` does.
    damage(&app, None).await;
    let plan = operator.plan_rewrite(&keys, 0).await.unwrap();
    let only = Lost {
        sealed_only: true,
        ..lost(0, false)
    };
    let written = operator.rewrite(&keys, &plan, only).await.unwrap();
    assert_eq!(written.used, Use::SealedOnly);
    assert!(matches!(app.marked().await, Ok(Marked::Sealed)));
}

/// Every live node must be able to serve the app encrypted, and is named with
/// what it lacks: before anything is written, and again after the mark.
#[tokio::test]
async fn an_app_is_not_sealed_beside_a_node_that_could_not_serve_it() {
    let (_, app, operator) = next_release().await;
    let keys = two_keys();
    let good = serving(&keys, None);
    let other = secrets_key("99");
    let refusing = SealedState {
        refused: Some("keys-gone".into()),
        ..good.clone()
    };
    let without = SealedState {
        secrets: Vec::new(),
        ..good.clone()
    };
    let another = SealedState {
        secrets: vec![other.id().into()],
        ..good.clone()
    };
    let later = SealedState {
        seen: Some(Seen {
            files: None,
            number: 0,
            oldest: 0,
            used: "of-tomorrow".into(),
        }),
        ..good.clone()
    };
    let saw = serving(&keys, Some(current(0, 0, Use::Sealed)));
    node_with(&app, "n1", good.clone()).await;
    let before = all(&app).await;
    for (said, named) in [
        (refusing, "refuses the app already (keys-gone)"),
        (without, "has no secrets key"),
        (another, other.id()),
        (later, "of a later version"),
        (saw, "--rewrite-current"),
    ] {
        node_with(&app, "n2", said).await;
        for refused in [
            operator.seal(&keys, &keys[0], Wait::none()).await.map(drop),
            operator.rotate(&keys, None, Wait::none()).await.map(drop),
        ] {
            let refused = refused.unwrap_err().to_string();
            assert!(refused.contains(named), "{named}: {refused}");
            assert!(
                refused.contains("n2") && !refused.contains("n1"),
                "{refused}"
            );
        }
    }
    app.store
        .delete(&StorePath::from("prod/nodes/n2"))
        .await
        .unwrap();
    assert_eq!(all(&app).await, before);
}

/// `state seal` stops at each of its waits with what is true then, and goes on
/// from there when it is run again. No node writes in the clear once it says that
/// all of them seal.
#[tokio::test]
async fn sealing_waits_for_the_nodes_and_goes_on() {
    let (_, app, operator) = next_release().await;
    let keys = two_keys();
    node_with(&app, "n1", serving(&keys, None)).await;
    for _ in 0..2 {
        let slow = operator
            .seal(&keys, &keys[0], Wait::none())
            .await
            .unwrap_err();
        assert_eq!(slow, OperateError::NodesNotOpened(vec!["n1".into()]));
        assert!(slow.to_string().contains("is NOT encrypted"));
        let line = app.read_current(&keys).await.unwrap().unwrap().0;
        assert_eq!(line, current(0, 0, Use::Unused));
        assert_eq!(app.marked().await, Ok(Marked::Never));
    }
    let unused = current(0, 0, Use::Unused);
    node_with(&app, "n1", serving(&keys, Some(unused))).await;
    for already in [false, true] {
        let done = operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
        assert_eq!(
            (done.already, &done.waiting[..]),
            (already, &["n1".to_owned()][..])
        );
        assert_eq!(done.current, current(0, 0, Use::Sealed));
    }
    // It says so while the command waits, which says whom it waits for.
    let said = Mutex::new(Vec::new());
    let say = |line: &str| said.lock().unwrap().push(line.to_owned());
    let wait = Wait {
        most: Duration::from_secs(60),
        say: &say,
    };
    let follow = async {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        node_with(&app, "n1", serving(&keys, Some(current(0, 0, Use::Sealed)))).await;
    };
    let (done, ()) = tokio::join!(operator.seal(&keys, &keys[0], wait), follow);
    assert_eq!(done.unwrap().waiting, [""; 0]);
    let said = said.lock().unwrap().clone();
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].contains("n1") && said[0].contains("data key 0"));
}

/// A rotation that nodes do not follow yet is waited for by the next command: a
/// second key drawn on top would leave the first in use for nothing.
#[tokio::test]
async fn a_rotation_run_again_waits_for_the_first() {
    let (_, app, operator) = next_release().await;
    let keys = two_keys();
    operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
    let behind = serving(&keys, Some(current(0, 0, Use::Sealed)));
    node_with(&app, "n1", behind).await;
    let waiting = vec!["n1".to_owned()];
    let expected = |from| Rotated {
        from,
        to: 1,
        waiting: waiting.clone(),
    };
    for from in [Some(0), None, None] {
        let done = operator.rotate(&keys, None, Wait::none()).await.unwrap();
        assert_eq!(done, expected(from));
    }
    let after = serving(&keys, Some(current(1, 0, Use::Sealed)));
    node_with(&app, "n1", after).await;
    let done = operator.rotate(&keys, None, Wait::none()).await.unwrap();
    assert_eq!((done.from, done.to), (Some(1), 2));
}

/// What is said before: the actors with a history, their newest snapshots, and
/// the settings of the live nodes. Nothing is written.
#[tokio::test]
async fn an_estimate_counts_actors_and_what_is_written_again() {
    let (_, app, operator) = next_release().await;
    let keys = two_keys();
    let at = |object: &str| root().bucket_key(Family::History, object);
    let id = |n: u64| format!("{n:016x}-{:016x}", 1);
    for (object, size) in [
        (format!("cart/a/wal/{}-{:016x}.ltx", id(1), 0), 100),
        (format!("cart/a/wal/{}-{:016x}.ltx", id(2), 1), 100),
        (format!("cart/a/snapshot/{}.ltx", id(1)), 5_000),
        (format!("cart/a/snapshot/{}.ltx", id(2)), 6_000),
        (format!("cart/b/wal/{}-{:016x}.ltx", id(1), 0), 70),
        ("cart/b/notes.txt".to_owned(), 9_999),
        (format!("room/a/snapshot/{}.ltx", id(3)), 20_000),
    ] {
        put_at(&app, &at(&object), &vec![0; size]).await;
    }
    let window = |seconds, keeps_idle| SealedState {
        window: Some(seconds),
        keeps_idle,
        ..serving(&keys, None)
    };
    node_with(&app, "n1", window(3_600, false)).await;
    node_with(&app, "n2", window(172_800, true)).await;
    let before = all(&app).await;
    let found = operator.estimate().await.unwrap();
    let expected = Estimate {
        actors: 3,
        objects: 6,
        bytes: 31_270,
        again: 26_070,
        window: Some(Duration::from_secs(172_800)),
        keep_idle: vec!["n2".into()],
    };
    assert_eq!(found, expected);
    assert_eq!(all(&app).await, before);
    let text = found.to_text(true);
    for part in [
        "3 actors, 6 objects, 30 KiB",
        "25 KiB more",
        "2 days",
        "n2",
        "resealing = false",
        "old data keys",
    ] {
        assert!(text.contains(part), "{part}: {text}");
    }
    let none = Estimate::default().to_text(false);
    assert!(none.contains("an hour unless you set it") && !none.contains("old data keys"));
}

/// An operator who is sure that the lost line said `sealed-only` says so, and
/// cannot while that would refuse history that is there.
#[tokio::test]
async fn a_line_is_sealed_only_when_the_operator_is_sure() {
    let sure = Lost {
        sealed_only: true,
        ..lost(1, false)
    };
    let (_, app, operator, keys) = worn().await;
    damage(&app, None).await;
    let plan = operator.plan_rewrite(&keys, 0).await.unwrap();
    let line = operator.rewrite(&keys, &plan, sure).await.unwrap();
    assert_eq!(line, current(2, 1, Use::SealedOnly));

    let (_, app, operator, keys) = worn().await;
    history_object(&app, 7, None).await;
    damage(&app, None).await;
    let plan = operator.plan_rewrite(&keys, 0).await.unwrap();
    let refused = operator.rewrite(&keys, &plan, sure).await;
    assert_eq!(refused, Err(OperateError::PlainObjects(1)));
}

/// All of `state-keys/` wiped under a sealed history: a status that did not read
/// the history says so, and one that did does not call the app not sealed.
#[tokio::test]
async fn an_app_whose_keys_were_wiped_is_not_called_plain() {
    let (_, app, _, keys) = worn().await;
    let folder = StorePath::from(FOLDER);
    let listed: Vec<_> = app.store.list(Some(&folder)).try_collect().await.unwrap();
    for one in listed {
        app.store.delete(&one.location).await.unwrap();
    }
    let blind = app.report(&keys, None, 0).await.unwrap();
    assert!(!blind.is_checked());
    assert!(blind.to_text().contains("Its history was NOT READ"));
    assert!(blind.not_checked[0].contains("lost its data keys"));
    let history = app.history(None).await.unwrap();
    let read = app.report(&keys, Some(history), 0).await.unwrap();
    assert_eq!((read.sealed(), read.is_checked()), (None, false));
    assert!(
        read.to_text()
            .contains("BROKEN: it says that it is not sealed")
    );
    assert!(read.to_json()["sealed"].is_null());
    assert!(
        read.problems[0].contains("are missing"),
        "{:?}",
        read.problems
    );
}

/// Every write and read of a rewrite fails in every way: the line is the one
/// asked for or is still lost, no key is lost, and run again it ends.
#[tokio::test(start_paused = true)]
async fn no_failure_of_a_rewrite_leaves_another_line() {
    for body in [None, Some(&b"damaged"[..])] {
        for fault in FAULTS {
            for nth in 0.. {
                let when = format!("{body:?}, {fault:?} at {nth}");
                let (bucket, app, operator, keys) = worn().await;
                let mut given = Vec::new();
                for number in 0..3 {
                    given.push((number, app.open(&keys, number).await.unwrap()));
                }
                damage(&app, body).await;
                let plan = operator.plan_rewrite(&keys, 0).await.unwrap();
                bucket.broken.lock().unwrap().clear();
                *bucket.plan() = Plan {
                    fault: Some((nth, fault)),
                    ..Plan::default()
                };
                let said = operator.rewrite(&keys, &plan, lost(1, false)).await;
                let met = bucket.heal().await;
                let wanted = current(2, 1, Use::Sealed);
                let stands = app.read_current(&keys).await.map(|now| now.unwrap().0);
                match (&said, &stands) {
                    (_, Ok(line)) => assert_eq!(*line, wanted, "{when}"),
                    (Err(_), Err(_)) => {}
                    (Ok(_), Err(e)) => panic!("{when}: {e}"),
                }
                if stands.is_err() {
                    let plan = operator.plan_rewrite(&keys, 0).await.unwrap();
                    operator
                        .rewrite(&keys, &plan, lost(1, false))
                        .await
                        .unwrap();
                }
                check(&bucket, &keys, &given, &when).await;
                if !met {
                    assert!(said.is_ok(), "{when}: {said:?}");
                    assert!(nth >= 3, "{when}");
                    break;
                }
            }
        }
    }
}
