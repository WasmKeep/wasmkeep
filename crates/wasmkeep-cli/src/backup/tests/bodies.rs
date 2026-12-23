//! What a verification and a restore make of a file damaged in the archive.
use super::*;
use wasmkeep_server::settle::Settle;

const BIG: usize = (16 << 20) + 4096;

/// A run of three files, the middle one of two parts; their bodies in the
/// order the manifest names them.
async fn three_files() -> (Fixture, String, [Vec<u8>; 3]) {
    let f = Fixture::new().await;
    let big = (0..BIG).map(|i| (i % 251) as u8).collect();
    let bodies = [b"first".to_vec(), big, b"third".to_vec()];
    for (name, body) in ["a", "m", "z"].into_iter().zip(&bodies) {
        let epoch = fresh_epoch();
        put_file(&f.source, &epoch, "_front/main/0", name, body, "a/b").await;
    }
    let id = f.create().await;
    (f, id, bodies)
}

async fn verify_with(
    store: &Store,
    id: &str,
    sample: Option<u64>,
    skip: bool,
) -> anyhow::Result<()> {
    verify(store, "", id, sample, skip, &Lanes::many(Settle::new())).await
}

async fn report(store: &Store, id: &str) -> (Value, Value) {
    let path = format!("runs/{id}/verified");
    let report: Value = serde_json::from_slice(&read(store, &path, MAX).await.unwrap()).unwrap();
    (report["files"].clone(), report["file_bodies"].clone())
}

/// The first, the middle and the last file, each damaged in seven ways.
#[tokio::test]
async fn a_damaged_file_is_refused_wherever_it_is() {
    let (f, id, bodies) = three_files().await;
    verify_with(&f.dest, &id, None, false).await.unwrap();
    assert_eq!(report(&f.dest, &id).await, (json!(3), json!(3)));
    for (n, body) in bodies.iter().enumerate() {
        let path = Key::from(format!("data/{}", digest(body)));
        let flipped = |at: usize| {
            let mut bytes = body.clone();
            bytes[at] ^= 1;
            Some(bytes)
        };
        let damages = [
            ("first byte", flipped(0), true),
            ("last byte", flipped(body.len() - 1), true),
            // Another content of the same length: the other small file's, or
            // the large one turned round.
            (
                "swapped",
                Some(if n == 1 {
                    body.iter().rev().copied().collect()
                } else {
                    bodies[2 - n].clone()
                }),
                true,
            ),
            ("cut short", Some(body[..body.len() - 1].to_vec()), false),
            ("longer", Some([&body[..], b"x"].concat()), false),
            ("empty", Some(Vec::new()), false),
            ("gone", None, false),
        ];
        for (how, damaged, same_size) in damages {
            let at = format!("file {n}, {how}");
            f.dest.delete(&path).await.unwrap();
            if let Some(bytes) = damaged {
                f.dest.put(&path, bytes.into()).await.unwrap();
            }
            let why = verify_with(&f.dest, &id, None, false).await.expect_err(&at);
            assert!(format!("{why:#}").contains(&digest(body)), "{at}: {why:#}");
            // By size alone the first three pass, and the report says that
            // nothing was read.
            let skipped = verify_with(&f.dest, &id, None, true).await;
            assert_eq!(skipped.is_ok(), same_size, "{at}: {skipped:?}");
            if same_size {
                assert_eq!(report(&f.dest, &id).await, (json!(3), json!(0)));
            }
            // A restore refuses it too, as it copies it: the app stays shut.
            let target: Store = Arc::new(object_store::memory::InMemory::new());
            let args = restore_args(&id, false);
            let late = std::time::Duration::ZERO;
            let restored = restore::execute(&args, &f.dest, "", &target, "", late).await;
            assert!(restored.is_err(), "{at}: restored");
            let fence = optional(&target, "apps/acme/shop/restoring").await.unwrap();
            assert_eq!(fence.is_some(), same_size, "{at}: refused before any write");
            for key in keys_of(&target)
                .await
                .iter()
                .filter(|k| k.contains("/blobs/"))
            {
                let copied = read(&target, key, MAX).await.unwrap();
                assert!(bodies.contains(&copied), "{at}: {key} is damaged");
            }
        }
        f.dest.put(&path, body.clone().into()).await.unwrap();
    }
    verify_with(&f.dest, &id, None, false).await.unwrap();
}

/// A sample reads so many files, finds the others by size, and says it.
#[tokio::test]
async fn a_sample_reads_a_sample_of_the_files() {
    let (f, id, bodies) = three_files().await;
    verify_with(&f.dest, &id, Some(2), false).await.unwrap();
    assert_eq!(report(&f.dest, &id).await, (json!(3), json!(2)));
    verify_with(&f.dest, &id, Some(9), false).await.unwrap();
    assert_eq!(report(&f.dest, &id).await, (json!(3), json!(3)));
    let path = Key::from(format!("data/{}", digest(&bodies[0])));
    f.dest.put(&path, b"FIRST".to_vec().into()).await.unwrap();
    // Three files, one drawn each time: damaged one drawn, then not.
    let (mut refused, mut passed) = (false, false);
    for _ in 0..200 {
        let ok = verify_with(&f.dest, &id, Some(1), false).await.is_ok();
        (refused, passed) = (refused || !ok, passed || ok);
        if refused && passed {
            return;
        }
    }
    panic!("refused {refused}, passed {passed}");
}

/// The last line names what was not read.
#[test]
fn the_last_line_says_what_was_read_of_the_files() {
    let note = |files, read, verifying| file_note(files::Checked { files, read }, verifying);
    assert_eq!(note(0, 0, true), "");
    assert_eq!(note(3, 3, true), "; content of 3 files checked");
    assert!(note(3, 2, true).contains("2/3 files checked, the others by size only"));
    assert!(note(3, 0, true).contains("content NOT read"));
    assert!(note(3, 0, false).contains("as it is copied"));
}

/// An abort run again once it is over, or with no restore begun.
#[tokio::test]
async fn an_abort_without_a_restore_says_there_is_none() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    let late = std::time::Duration::ZERO;
    let mut abort = restore_args(&id, false);
    abort.run = None;
    abort.abort = true;
    json_put(
        &target,
        "apps/acme/shop/restoring",
        &json!({"phase": "copy", "run": id, "binding": {"in_place": false, "deploy": "Backup"}}),
        false,
    )
    .await
    .unwrap();
    restore::execute(&abort, &f.dest, "", &target, "", late)
        .await
        .unwrap();
    let before = keys_of(&target).await;
    for _ in 0..2 {
        let why = restore::execute(&abort, &f.dest, "", &target, "", late)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            why.starts_with("no restore of acme/shop is in progress"),
            "{why}"
        );
        assert_eq!(keys_of(&target).await, before);
    }
}

/// An in-place restore cancelled while nothing is removed leaves the app its
/// files: they are kept under an epoch that the restore's marker moves.
#[tokio::test]
async fn an_aborted_restore_in_place_leaves_the_app_its_files() {
    let late = std::time::Duration::ZERO;
    // Never restored before, then once: no marker to put back, then one.
    for restored_before in [false, true] {
        let (f, id, bodies) = three_files().await;
        let args = restore_args(&id, true);
        if restored_before {
            restore::execute(&args, &f.dest, "", &f.source, "", late)
                .await
                .unwrap();
        }
        let marker = optional(&f.source, "apps/acme/shop/restored")
            .await
            .unwrap();
        assert_eq!(marker.is_some(), restored_before);
        let epoch = restored_epoch(&f.source).await;
        let before = keys_of(&f.source).await;
        // Refused in prepare: a per-actor lease no version reads any more.
        let bad = "state/acme/shop/leases/counter/absent";
        put(
            &f.source,
            bad,
            b"wasmkeep-lease 1\na\n42\n0\n".to_vec(),
            false,
        )
        .await
        .unwrap();
        restore::execute(&args, &f.dest, "", &f.source, "", late)
            .await
            .unwrap_err();
        f.source.delete(&Key::from(bad)).await.unwrap();
        let journal = read(&f.source, "apps/acme/shop/restoring", MAX)
            .await
            .unwrap();
        let journal: Value = serde_json::from_slice(&journal).unwrap();
        let mut abort = restore_args(&id, true);
        abort.run = None;
        abort.abort = true;
        // A journal of 0.17: put back if there was no marker, else refused.
        let mut old = journal.clone();
        old.as_object_mut()
            .unwrap()
            .remove("restored_before")
            .unwrap();
        json_put(&f.source, "apps/acme/shop/restoring", &old, true)
            .await
            .unwrap();
        let aborted = restore::execute(&abort, &f.dest, "", &f.source, "", late).await;
        if restored_before {
            let why = format!("{:#}", aborted.unwrap_err());
            assert!(why.contains("would lose its 3 files"), "{why}");
            json_put(&f.source, "apps/acme/shop/restoring", &journal, true)
                .await
                .unwrap();
            restore::execute(&abort, &f.dest, "", &f.source, "", late)
                .await
                .unwrap();
        } else {
            aborted.unwrap();
        }
        assert_eq!(
            optional(&f.source, "apps/acme/shop/restored")
                .await
                .unwrap(),
            marker
        );
        assert_eq!(restored_epoch(&f.source).await, epoch);
        for (name, body) in ["a", "m", "z"].into_iter().zip(&bodies) {
            let path = format!("state/acme/shop/blobs/{epoch}/_front/main/0/{name}");
            assert_eq!(&read(&f.source, &path, MAX).await.unwrap(), body);
        }
        let own = |keys: Vec<String>| -> Vec<String> {
            keys.into_iter()
                .filter(|k| !k.ends_with("/restore-lock") && !k.ends_with("/changed"))
                .collect()
        };
        assert_eq!(own(keys_of(&f.source).await), own(before));
    }
}
