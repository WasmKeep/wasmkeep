//! The steps by which the files of an app that is there already are encrypted.

use futures_util::FutureExt as _;
use wasmkeep_cluster::lease::LeaseConfig;

use super::commands::{next_release, put_at, root};
use super::*;
use crate::sealed::ObjectName;
use crate::sealed::file::seal_file;
use crate::state_keys::Turn;

const HOUR: Duration = Duration::from_secs(60 * 60);

/// An app at the first step, whose state is encrypted under a data key wrapped under both secrets
/// keys. No node serves it.
async fn at_links(quiet: Duration) -> (Arc<Bucket>, StateKeys, Operator, [SecretsKey; 2]) {
    let (bucket, app, operator) = next_release().await;
    let keys = two_keys();
    operator.seal(&keys, &keys[0], Wait::none()).await.unwrap();
    let lease = LeaseConfig::new(300, 100, 50, 20).unwrap();
    let operator = operator
        .beside_this_version()
        .with_pace(lease, Duration::ZERO, Duration::from_millis(20))
        .with_files_quiet(quiet);
    let step = operator.links(&keys, waits(5, &|_| {})).await.unwrap();
    assert!(step.waiting.is_empty() && step.current.turn.since.is_some());
    (bucket, app, operator, keys)
}

fn waits(secs: u64, say: &(dyn Fn(&str) + Send + Sync)) -> Wait<'_> {
    Wait {
        most: Duration::from_secs(secs),
        say,
    }
}

async fn line(app: &StateKeys, keys: &[SecretsKey]) -> Current {
    app.read_current(keys).await.unwrap().unwrap().0
}

/// A link to the bucket that a node signed ends an hour later by that node's clock, which may be
/// ahead: the hour between two steps is longer by as much.
#[tokio::test]
async fn an_hour_between_two_steps_allows_for_a_nodes_clock() {
    let (_, app, operator, keys) = at_links(HOUR).await;
    let lease = LeaseConfig::default_safe();
    let skew = Duration::from_millis(lease.max_skew_ms());
    let operator = operator.with_pace(lease, Duration::ZERO, Duration::from_millis(20));
    let from = line(&app, &keys).await;
    let since = Some(crate::alarm::now_ms() - 60 * 60 * 1000);
    let turn = Turn { since, ..from.turn };
    app.advance(&keys, from, Current { turn, ..from })
        .await
        .unwrap();
    // As much as two clocks may differ, and the test's own time.
    let step = operator.links(&keys, Wait::none()).await.unwrap();
    assert!(
        step.next_in <= skew && step.next_in > Duration::ZERO,
        "{:?}",
        step.next_in
    );
}

/// Step 1 can be taken back and made again. Then a command that stood still meanwhile does not
/// note of the second time what it had found of the first: nodes signed links to the bucket in
/// between.
#[tokio::test]
async fn what_was_found_of_a_step_is_not_said_of_the_same_step_made_again() {
    let (_, app, operator, keys) = at_links(Duration::ZERO).await;
    let noted = line(&app, &keys).await;
    let turn = Turn {
        since: None,
        ..noted.turn
    };
    let first = Current { turn, ..noted };
    assert!(operator.give_links_up(&keys).await.unwrap());
    let plain = line(&app, &keys).await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    let now = crate::alarm::now_ms();
    let second = plain.next_of_files(now).unwrap();
    app.advance(&keys, plain, second).await.unwrap();
    let late = app.advance(&keys, first, noted).await;
    assert!(matches!(late, Err(StateKeyError::Moved(_))), "{late:?}");
    assert_eq!(line(&app, &keys).await, second);
}

/// The copy of the secrets key that was kept has to open the data key when the first file is
/// encrypted, not only when the command began to wait.
#[tokio::test]
async fn a_secrets_key_that_changes_during_the_wait_is_found_out() {
    let (bucket, app, operator, keys) = at_links(Duration::from_secs(1)).await;
    let before = line(&app, &keys).await;
    // `secrets rotate-key` gives up the first secrets key meanwhile.
    let copy = StorePath::from(format!("{FOLDER}/{}", copy_name(0, keys[0].id())));
    let gives_up = |said: &str| {
        if said.starts_with("Waiting for") {
            let gone = bucket.inner.delete(&copy);
            gone.now_or_never().unwrap().unwrap();
        }
    };
    let step = operator
        .seal_files(&keys, &keys[0], waits(30, &gives_up))
        .await;
    assert!(
        matches!(step, Err(OperateError::CopyDoesNotOpen(_))),
        "{step:?}"
    );
    assert_eq!(line(&app, &keys).await, before);
    operator
        .seal_files(&keys, &keys[1], waits(30, &|_| {}))
        .await
        .unwrap();
}

/// The whole app is restored while the files are looked at, before a step that cannot be taken back.
/// What it brought was not looked at: nothing is written.
#[tokio::test]
async fn a_whole_app_restore_beside_a_step_of_the_files_is_seen() {
    use wasmkeep_cluster::restored_to::{self, RestoredTo};
    use wasmkeep_cluster::state_root::StateRoot;
    let restored = RestoredTo {
        generation: 1,
        at_ms: 5,
        id: "0123456789abcdef".into(),
    };
    let ended = restored_to::key(&StateRoot::new("", "acme", "shop"));
    let ended = (format!("prod/{ended}"), restored.encode());
    let fence = ("prod/apps/acme/shop/restoring".to_owned(), b"{}".to_vec());
    for brings in [&fence, &ended] {
        let (bucket, app, operator, keys) = at_links(Duration::ZERO).await;
        for used in [FilesUse::Sealed, FilesUse::SealedOnly] {
            let step = async |wait: Wait<'_>| match used {
                FilesUse::Sealed => operator.seal_files(&keys, &keys[0], wait).await,
                FilesUse::SealedOnly => operator.finish_files(&keys, wait).await,
            };
            let before = line(&app, &keys).await;
            // It comes while the files are looked at: nothing is written.
            let comes = |said: &str| {
                if said.starts_with("Looking at") {
                    let (at, body) = brings.clone();
                    let at = StorePath::from(at);
                    let put = bucket.inner.put(&at, body.into());
                    put.now_or_never().unwrap().unwrap();
                }
            };
            let refused = step(waits(5, &comes)).await.unwrap_err();
            assert_eq!(line(&app, &keys).await, before, "{refused}");
            let gone = StorePath::from(brings.0.as_str());
            bucket.inner.delete(&gone).await.unwrap();

            step(waits(5, &|_| {})).await.unwrap();
        }
    }
}

/// The end looks at the app's files as they are now. What lies beside them, from before the app was
/// restored or created again, it counts.
#[tokio::test]
async fn the_end_counts_what_it_did_not_look_at() {
    let (_, app, operator, keys) = at_links(Duration::ZERO).await;
    let step = operator.seal_files(&keys, &keys[0], waits(5, &|_| {}));
    step.await.unwrap();
    let first = app.read(&keys, 0).await.unwrap();
    let name = ObjectName::file(&root(), "_front/main/0", "new");
    let sealed = seal_file(&first, &name, "a/b", b"new").unwrap();
    let at = |epoch: &str, name: &str| {
        format!("prod/state/acme/shop/blobs/{epoch}/_front/main/0/{name}")
    };
    let now = crate::blobs::epoch(None, None);
    put_at(&app, &at(&now, "new"), &sealed).await;
    put_at(&app, &at("00112233445566aa", "old"), b"in the clear").await;
    let ended = operator.finish_files(&keys, waits(5, &|_| {})).await;
    let ended = ended.unwrap();
    assert!(!ended.already);
    assert_eq!(ended.elsewhere, 1);
}
