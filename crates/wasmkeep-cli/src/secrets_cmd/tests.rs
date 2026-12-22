#![allow(clippy::unwrap_used)] // test code

use super::{refuse_front, value_from};
use wasmkeep_server::secrets::SecretSet;

#[test]
fn rotate_all_attempts_every_app_before_reporting_failures() {
    let apps = ["deleted", "restoring", "ready"].map(|app| ("acme".to_owned(), app.to_owned()));
    let mut attempted = Vec::new();
    let err = super::rotate_apps(&apps, |_, app| {
        attempted.push(app.to_owned());
        anyhow::ensure!(app == "ready", "refused");
        Ok(())
    })
    .unwrap_err();
    assert_eq!(attempted, ["deleted", "restoring", "ready"]);
    assert!(err.to_string().contains("2 of 3"));
}

mod finish {
    use std::sync::Arc;

    use object_store::memory::InMemory;
    use object_store::{ObjectStore, ObjectStoreExt as _};
    use wasmkeep_server::secret_store::SecretStore;
    use wasmkeep_server::secrets::{SecretSet, SecretsKey};

    use super::super::finish;

    async fn seal(store: &Arc<dyn ObjectStore>, app: &str, keys: &[SecretsKey]) {
        let one = SecretStore::new(Arc::clone(store), "p", "acme", app);
        for with in keys {
            let opens = [keys[0].clone(), with.clone()];
            one.change(&opens, with, |s: &mut SecretSet| s.set("api", "A", "v"))
                .await
                .unwrap()
                .unwrap();
        }
    }

    fn ids(store: &Arc<dyn ObjectStore>, app: &str) -> impl Future<Output = Vec<String>> {
        let one = SecretStore::new(Arc::clone(store), "p", "acme", app);
        let store = Arc::clone(store);
        async move {
            let mut out = Vec::new();
            for l in one.list().await.unwrap() {
                let path = object_store::path::Path::from(format!(
                    "p/apps/acme/{app}/secrets/{}",
                    wasmkeep_server::secrets::object_name(l.seq)
                ));
                let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
                out.push(wasmkeep_server::secrets::sealed_with(&bytes).unwrap());
            }
            out
        }
    }

    const LATER: u64 = 60_000;

    fn now() -> u64 {
        super::super::now_ms() + LATER
    }

    /// `--all`: an app sealed with another key is refused, the others
    /// still finish, and the run fails at the end.
    #[tokio::test]
    async fn all_goes_on_past_a_refused_app_and_fails_at_the_end() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (old, new, other) = (
            SecretsKey::generate().unwrap(),
            SecretsKey::generate().unwrap(),
            SecretsKey::generate().unwrap(),
        );
        seal(&store, "a-other", std::slice::from_ref(&other)).await;
        seal(&store, "b-rotated", &[old.clone(), new.clone()]).await;
        let e = finish(&store, "p", None, &new, now()).await.unwrap_err();
        assert!(e.to_string().contains("1 of 2"), "{e}");
        assert_eq!(ids(&store, "b-rotated").await, [new.id()]);
        assert_eq!(ids(&store, "a-other").await, [other.id()]);
        let one = Some(("acme".to_owned(), "b-rotated".to_owned()));
        finish(&store, "p", one, &new, now()).await.unwrap();
    }

    /// An object left in place fails the run.
    #[tokio::test]
    async fn objects_left_fail_the_run() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (old, new) = (
            SecretsKey::generate().unwrap(),
            SecretsKey::generate().unwrap(),
        );
        seal(&store, "shop", &[old.clone(), new.clone()]).await;
        let junk = object_store::path::Path::from(format!(
            "p/apps/acme/shop/secrets/{}",
            wasmkeep_server::secrets::object_name(9)
        ));
        store.put(&junk, b"junk\n".to_vec().into()).await.unwrap();
        let app = Some(("acme".to_owned(), "shop".to_owned()));
        let e = finish(&store, "p", app, &new, now()).await.unwrap_err();
        assert!(e.to_string().contains("1 of 1"), "{e}");
        assert_eq!(ids_count(&store).await, 2);
    }

    async fn ids_count(store: &Arc<dyn ObjectStore>) -> usize {
        SecretStore::new(Arc::clone(store), "p", "acme", "shop")
            .list()
            .await
            .unwrap()
            .len()
    }
}

#[test]
fn a_set_with_the_front_is_refused_while_a_node_cannot_read_it() {
    let mut classes = SecretSet::default();
    classes.set("api", "KEY", "v").unwrap();
    let mut front = classes.clone();
    front.set("_front", "SESSION_KEY", "v").unwrap();
    let old = vec!["old-1".to_owned()];
    // Classes only: an older node reads it, whatever is live.
    assert!(refuse_front(false, &classes, &old, "acme", "shop").is_ok());
    // A `_front` entry: refused while such a node is live, naming it.
    let e = refuse_front(false, &front, &old, "acme", "shop")
        .unwrap_err()
        .to_string();
    assert!(e.contains("old-1") && e.contains("no --force"), "{e}");
    assert!(refuse_front(false, &front, &[], "acme", "shop").is_ok());
    // Already there: such a node opens nothing already; refusing would
    // only block a fix.
    assert!(refuse_front(true, &front, &old, "acme", "shop").is_ok());
}

#[test]
fn secret_inputs_stop_one_byte_after_the_limit() {
    struct Endless(usize);
    impl std::io::Read for Endless {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            self.0 += buf.len();
            buf.fill(b'x');
            Ok(buf.len())
        }
    }
    let limit = wasmkeep_server::secrets::MAX_PLAINTEXT;
    let mut input = Endless(0);
    assert!(value_from(&mut input).is_err());
    assert_eq!(input.0, limit + 1);
    assert_eq!(
        value_from(vec![b'x'; limit].as_slice()).unwrap().len(),
        limit
    );
    assert!(value_from(&b"\xff"[..]).is_err());
    let file = tempfile::NamedTempFile::new().unwrap();
    file.as_file().set_len(limit as u64 + 1).unwrap();
    let error = super::read_set(&file.path().to_owned()).unwrap_err();
    assert!(error.to_string().contains("too large"));
    std::fs::write(file.path(), b"api KEY 1\nv\n").unwrap();
    assert_eq!(
        super::read_set(&file.path().to_owned())
            .unwrap()
            .class("api")
            .unwrap()["KEY"],
        "v"
    );
}

#[test]
fn secrets_list_has_no_mutation_flags() {
    use clap::{CommandFactory as _, Parser as _};
    let parse = |extra: &[&str]| {
        crate::Cli::try_parse_from(
            [
                "wasmkeep", "secrets", "list", "--bucket", "s3://b", "--app", "t/a", "--key", "k",
            ]
            .into_iter()
            .chain(extra.iter().copied()),
        )
    };
    assert!(parse(&[]).is_ok());
    assert!(parse(&["--force"]).is_err());
    assert!(parse(&["--nodes-have-new-key"]).is_err());
    let mut command = crate::Cli::command();
    let help = command
        .find_subcommand_mut("secrets")
        .unwrap()
        .find_subcommand_mut("list")
        .unwrap()
        .render_long_help()
        .to_string();
    assert!(!help.contains("--force"));
    assert!(!help.contains("--nodes-have-new-key"));
    for action in ["set", "unset"] {
        assert!(
            crate::Cli::try_parse_from([
                "wasmkeep",
                "secrets",
                action,
                "--bucket",
                "s3://b",
                "--app",
                "t/a",
                "--key",
                "k",
                "--class",
                "api",
                "KEY",
                "--force",
                "--nodes-have-new-key"
            ])
            .is_ok()
        );
    }
}

#[test]
fn secrets_flags_take_the_front() {
    use clap::Parser as _;
    let parse = |args: &[&str]| {
        crate::Cli::try_parse_from(
            ["wasmkeep", "secrets"]
                .iter()
                .chain(args)
                .chain(&["--bucket", "s3://b", "--app", "t/a", "--key", "k"]),
        )
    };
    assert!(parse(&["set", "--front", "SESSION_KEY"]).is_ok());
    assert!(parse(&["set", "--class", "api", "KEY"]).is_ok());
    assert!(parse(&["set", "--front", "--class", "api", "KEY"]).is_err());
    assert!(parse(&["set", "--front", "--file", "f"]).is_err());
    assert!(parse(&["set", "--front"]).is_err(), "a name is needed");
    assert!(parse(&["unset", "--front", "SESSION_KEY"]).is_ok());
    assert!(parse(&["unset", "--class", "api", "KEY"]).is_ok());
    assert!(parse(&["unset", "KEY"]).is_err(), "--class or --front");
    assert!(parse(&["unset", "--front", "--class", "api", "KEY"]).is_err());
}

#[test]
fn one_trailing_newline_is_removed_from_stdin() {
    assert_eq!(value_from(&b"sk_123\n"[..]).unwrap(), "sk_123");
    assert_eq!(value_from(&b"sk_123\r\n"[..]).unwrap(), "sk_123");
    assert_eq!(value_from(&b"sk_123"[..]).unwrap(), "sk_123");
    assert_eq!(value_from(&b"two\n\n"[..]).unwrap(), "two\n");
    assert!(value_from(&b"\xff"[..]).is_err());
}
