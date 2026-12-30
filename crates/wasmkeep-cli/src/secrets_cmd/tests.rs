#![allow(clippy::unwrap_used)] // test code

use super::value_from;

#[test]
fn rotate_all_attempts_every_app_before_reporting_failures() {
    let apps = ["deleted", "restoring", "ready"].map(|app| super::Visited {
        tenant: "acme".into(),
        app: app.into(),
        secrets: true,
        data_keys: false,
    });
    let mut attempted = Vec::new();
    let err = super::rotate_apps(&apps, |one| {
        attempted.push(one.app.clone());
        anyhow::ensure!(one.app == "ready", "refused");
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

    use super::super::{
        CertificateStore, Finish, StateKeyError, StateKeys, Visited, all_kept, certificates_again,
        finish, finish_one, finish_with_this, told, visited, wrap_data_keys,
    };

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

    fn keeping(keep: &SecretsKey) -> Finish<'_> {
        let file = std::path::Path::new("new.key");
        Finish {
            recording: wasmkeep_cli::changes::Recording::Operator(None),
            keep,
            file,
            old: &[],
        }
    }

    const LATER: u64 = 60_000;

    /// How far past the bucket's clock: beyond the grace.
    fn now() -> u64 {
        LATER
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
        let e = finish(&store, "p", None, keeping(&new), now())
            .await
            .unwrap_err();
        assert!(e.to_string().contains("1 of 2"), "{e}");
        assert_eq!(ids(&store, "b-rotated").await, [new.id()]);
        assert_eq!(ids(&store, "a-other").await, [other.id()]);
        let one = Some(("acme".to_owned(), "b-rotated".to_owned()));
        finish(&store, "p", one, keeping(&new), now())
            .await
            .unwrap();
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
        let e = finish(&store, "p", app, keeping(&new), now())
            .await
            .unwrap_err();
        assert!(e.to_string().contains("1 of 1"), "{e}");
        assert_eq!(ids_count(&store).await, 2);
    }

    /// An app sealed under `old`, with secrets or not: its data keys.
    async fn data_key(store: &Arc<dyn ObjectStore>, app: &str, old: &SecretsKey) -> StateKeys {
        let keys = StateKeys::new(Arc::clone(store), "p", "acme", app);
        keys.first(std::slice::from_ref(old)).await.unwrap();
        keys
    }

    async fn all(store: &Arc<dyn ObjectStore>) -> Vec<String> {
        use futures_util::TryStreamExt as _;
        let metas: Vec<_> = store.list(None).try_collect().await.unwrap();
        let mut names: Vec<_> = metas.iter().map(|m| m.location.to_string()).collect();
        names.sort();
        names
    }

    /// Every app with data keys is visited, one without secrets and one
    /// that was deleted included: with the listing of secrets alone, the
    /// old key would be destroyed while it is all that opens them.
    #[tokio::test]
    async fn an_app_with_data_keys_and_no_secrets_is_visited() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let old = SecretsKey::generate().unwrap();
        seal(&store, "both", std::slice::from_ref(&old)).await;
        seal(&store, "secrets", std::slice::from_ref(&old)).await;
        for app in ["both", "bare", "gone"] {
            data_key(&store, app, &old).await;
        }
        let tombstone = object_store::path::Path::from("p/apps/acme/gone/deleted");
        store.put(&tombstone, "x".into()).await.unwrap();
        let one = |app: &str, secrets, data_keys| Visited {
            tenant: "acme".into(),
            app: app.into(),
            secrets,
            data_keys,
        };
        let expected = [
            one("bare", false, true),
            one("both", true, true),
            one("gone", false, true),
            one("secrets", true, false),
        ];
        assert_eq!(visited(&store, "p", None).await.unwrap(), expected);
        for want in expected.into_iter().chain([one("none", false, false)]) {
            let app = (want.tenant.clone(), want.app.clone());
            assert_eq!(visited(&store, "p", Some(&app)).await.unwrap(), [want]);
        }
    }

    /// Certificates of `app`, their account sealed with `with`.
    async fn certificates(store: &Arc<dyn ObjectStore>, app: &str, with: &SecretsKey) {
        use wasmkeep_server::https::bucket::{Account, PrivateKey};
        let account = Account {
            directory: "https://authority.test/directory".into(),
            key: PrivateKey::new(b"a key".to_vec().into()),
        };
        let of = CertificateStore::new(Arc::clone(store), "p", "acme", app, vec![with.clone()]);
        let there = of.account().await.unwrap().map(|(_, version)| version);
        let put = of.write_account(with, &account, there).await.unwrap();
        assert!(put.is_some());
    }

    async fn opens(store: &Arc<dyn ObjectStore>, app: &str, with: &SecretsKey) -> bool {
        let keys = vec![with.clone()];
        let of = CertificateStore::new(Arc::clone(store), "p", "acme", app, keys);
        matches!(of.account().await, Ok(Some(_)))
    }

    /// An app with certificates and no secrets, which `--all` looks at too; and a node that
    /// sealed with the old key after `rotate-key`: `--finish` refuses, with nothing deleted
    /// and the object's name, and seals it again once it is given that key.
    #[tokio::test]
    async fn a_certificate_under_the_old_key_stops_the_finish() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let [old, new] = [(); 2].map(|()| SecretsKey::generate().unwrap());
        let both = [old.clone(), new.clone()];
        seal(&store, "shop", &both).await;
        certificates(&store, "shop", &old).await;
        certificates(&store, "bare", &old).await;
        let named = |all: Vec<Visited>| -> Vec<_> { all.into_iter().map(|v| v.app).collect() };
        let apps = named(visited(&store, "p", None).await.unwrap());
        assert_eq!(apps, ["bare", "shop"]);
        for app in ["bare", "shop"] {
            let done = certificates_again(&store, "p", ("acme", app), &both, &new, None).await;
            assert_eq!(done.unwrap().unwrap().again, 1);
        }
        assert!(opens(&store, "shop", &new).await);

        let node =
            CertificateStore::new(Arc::clone(&store), "p", "acme", "shop", vec![new.clone()]);
        let (account, version) = node.account().await.unwrap().unwrap();
        let put = node.write_account(&old, &account, Some(version)).await;
        assert!(put.unwrap().is_some());
        let before = all(&store).await;
        let one = &visited(&store, "p", Some(&("acme".into(), "shop".into())))
            .await
            .unwrap()[0];
        let e = finish_one(&store, "p", one, keeping(&new), now(), None).await;
        let e = e.unwrap_err().to_string();
        for part in ["KEEP THE OLD KEY", "tls/account", old.id(), "--key"] {
            assert!(e.contains(part), "{part}: {e}");
        }
        assert_eq!(all(&store).await, before);
        let e = finish(&store, "p", None, keeping(&new), now()).await;
        assert!(e.unwrap_err().to_string().contains("1 of 2"));

        let with_old = Finish {
            old: std::slice::from_ref(&old),
            ..keeping(&new)
        };
        finish(&store, "p", None, with_old, now()).await.unwrap();
        for app in ["bare", "shop"] {
            assert!(opens(&store, app, &new).await && !opens(&store, app, &old).await);
        }
        assert_eq!(ids(&store, "shop").await, [new.id()]);
        // Nor were secrets made for the app that has none.
        assert!(ids(&store, "bare").await.is_empty());
    }

    /// A node with the old key orders certificates while `--finish --all` runs, after both
    /// looked: for an app that had none, and for one that nobody had listed. It is looked
    /// for them again at the end.
    #[tokio::test]
    async fn certificates_that_came_while_it_ran_are_looked_for_at_the_end() {
        use super::super::hooked_bucket::{Op, Shared, When};
        for given in [false, true] {
            let shared = Shared::new(0);
            let store = shared.plain();
            let [old, new] = [(); 2].map(|()| SecretsKey::generate().unwrap());
            seal(&store, "shop", &[old.clone(), new.clone()]).await;
            let came = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let (node, with) = (Arc::clone(&store), old.clone());
            let hooked = shared.hooked(move |op, at, when| {
                let deletes = op == Op::Delete && when == When::After && at.contains("/secrets/");
                let begins = deletes && !came.swap(true, std::sync::atomic::Ordering::SeqCst);
                let (node, with) = (Arc::clone(&node), with.clone());
                Box::pin(async move {
                    if begins {
                        certificates(&node, "shop", &with).await;
                        certificates(&node, "late", &with).await;
                    }
                    Ok(())
                })
            });
            let keys = Finish {
                old: if given {
                    std::slice::from_ref(&old)
                } else {
                    &[]
                },
                ..keeping(&new)
            };
            let done = finish(&hooked, "p", None, keys, now()).await;
            if given {
                done.unwrap();
            } else {
                let e = done.unwrap_err().to_string();
                assert!(e.contains("2 of 2") && e.contains("the old one too"), "{e}");
            }
            for app in ["shop", "late"] {
                assert_eq!(opens(&store, app, &new).await, given, "{app}");
                assert_eq!(opens(&store, app, &old).await, !given, "{app}");
            }
        }
    }

    #[tokio::test]
    async fn an_app_without_certificates_has_nothing_sealed_again() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let key = SecretsKey::generate().unwrap();
        seal(&store, "shop", std::slice::from_ref(&key)).await;
        let before = all(&store).await;
        let keys = std::slice::from_ref(&key);
        let done = certificates_again(&store, "p", ("acme", "shop"), keys, &key, None).await;
        assert_eq!(done.unwrap(), None);
        assert_eq!(all(&store).await, before);
    }

    /// `--finish` on what an older `rotate-key` left, which wraps no data
    /// key: refused, with nothing of the app deleted, its secrets included.
    /// Once each is wrapped, it goes to its end.
    #[tokio::test]
    async fn a_data_key_under_the_old_key_alone_stops_the_finish() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let [old, new] = [(); 2].map(|()| SecretsKey::generate().unwrap());
        let both = [old.clone(), new.clone()];
        seal(&store, "both", &both).await;
        seal(&store, "secrets", &both).await;
        let apps = [
            data_key(&store, "bare", &old).await,
            data_key(&store, "both", &old).await,
        ];
        let before = all(&store).await;
        for app in ["bare", "both"] {
            let one = Some(("acme".to_owned(), app.to_owned()));
            let e = finish(&store, "p", one, keeping(&new), now())
                .await
                .unwrap_err();
            assert!(e.to_string().contains("Keep every key file"), "{e}");
        }
        assert_eq!(all(&store).await, before);
        // With `--all`, the app that has none still finishes.
        let e = finish(&store, "p", None, keeping(&new), now())
            .await
            .unwrap_err();
        assert!(e.to_string().contains("2 of 3"), "{e}");
        assert_eq!(ids(&store, "secrets").await, [new.id()]);
        assert_eq!(ids(&store, "both").await, [old.id(), new.id()]);

        for (keys, name) in apps.iter().zip(["bare", "both"]) {
            let at = ("acme", name);
            wrap_data_keys(&store, "p", at, &both, &new).await.unwrap();
            keys.read(std::slice::from_ref(&new), 0).await.unwrap();
        }
        finish(&store, "p", None, keeping(&new), now())
            .await
            .unwrap();
        assert_eq!(ids(&store, "both").await, [new.id()]);
        for keys in &apps {
            assert!(keys.read(std::slice::from_ref(&new), 0).await.is_ok());
            let with_old = keys.read(std::slice::from_ref(&old), 0).await;
            assert!(matches!(
                with_old,
                Err(StateKeyError::OtherSecretsKeys { .. })
            ));
        }
    }

    /// What cannot be wrapped is an error, that says to keep the old key
    /// and what to do about a damaged copy; the refusal names each key.
    #[tokio::test]
    async fn a_data_key_that_cannot_be_wrapped_is_an_error() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let [old, new, third] = [(); 3].map(|()| SecretsKey::generate().unwrap());
        let keys = data_key(&store, "bare", &third).await;
        let both = [old.clone(), new.clone()];
        let at = ("acme", "bare");
        let e = wrap_data_keys(&store, "p", at, &both, &new).await;
        let e = e.unwrap_err().to_string();
        assert!(
            e.contains("1 data key(s)") && e.contains("keep the old key"),
            "{e}"
        );
        let refused = all_kept(at, &keys.kept_under(&new, &[]).await.unwrap(), &new);
        let refused = refused.unwrap_err().to_string();
        assert!(
            refused.contains("KEEP THE OLD KEY") && refused.contains(third.id()),
            "{refused}"
        );

        let name = format!("0000000000000000.{}", new.id());
        let object = format!("formats/acme/bare/state-keys/{name}");
        let path = object_store::path::Path::from(format!("p/{object}"));
        store.put(&path, "damaged".into()).await.unwrap();
        let refused = all_kept(at, &keys.kept_under(&new, &[]).await.unwrap(), &new);
        let refused = refused.unwrap_err().to_string();
        assert!(
            refused.contains(&format!("delete this one object by hand, {object}")),
            "{refused}"
        );

        // The other dead end: a number whose command died.
        let path =
            object_store::path::Path::from("p/formats/acme/bare/state-keys/0000000000000001.id");
        store.put(&path, "x".into()).await.unwrap();
        let refused = all_kept(at, &keys.kept_under(&new, &[]).await.unwrap(), &new);
        let refused = refused.unwrap_err().to_string();
        assert!(refused.contains("15 minutes after it began"), "{refused}");
    }

    /// A `--finish` that keeps the key an earlier one gave up: refused, with
    /// the one object that says so, before the app's secrets are touched.
    #[tokio::test]
    async fn a_finish_the_other_way_is_refused_and_says_what_to_do() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let [old, new] = [(); 2].map(|()| SecretsKey::generate().unwrap());
        let both = [old.clone(), new.clone()];
        seal(&store, "shop", &both).await;
        let keys = data_key(&store, "shop", &old).await;
        let at = ("acme", "shop");
        wrap_data_keys(&store, "p", at, &both, &new).await.unwrap();
        let app = || Some(("acme".to_owned(), "shop".to_owned()));
        finish(&store, "p", app(), keeping(&new), now())
            .await
            .unwrap();

        // Back to the old key: it may be wrapped, not finished.
        seal(&store, "shop", &[new.clone(), old.clone()]).await;
        wrap_data_keys(&store, "p", at, &both, &old).await.unwrap();
        let before = all(&store).await;
        finish(&store, "p", app(), keeping(&old), now())
            .await
            .unwrap_err();
        assert_eq!(all(&store).await, before);
        let e = keys.kept_under(&old, &[]).await.unwrap_err();
        let said = told(at, &e, &old).to_string();
        let mark = format!("formats/acme/shop/state-keys-retired/{}", old.id());
        for part in [
            &*mark,
            "KEEP BOTH KEY FILES",
            "no other --finish runs, none paused or stuck",
        ] {
            assert!(said.contains(part), "{part}: {said}");
        }
        // What it says to do ends it.
        let mark = object_store::path::Path::from(format!("p/{mark}"));
        store.delete(&mark).await.unwrap();
        finish(&store, "p", app(), keeping(&old), now())
            .await
            .unwrap();
        assert!(keys.read(std::slice::from_ref(&old), 0).await.is_ok());
    }

    /// An app that had no data key when the run listed the apps, and has one
    /// at its end.
    #[tokio::test]
    async fn a_first_data_key_drawn_while_it_runs_is_seen() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let [old, new] = [(); 2].map(|()| SecretsKey::generate().unwrap());
        seal(&store, "shop", &[old.clone(), new.clone()]).await;
        let listed = Visited {
            tenant: "acme".into(),
            app: "shop".into(),
            secrets: true,
            data_keys: false,
        };
        let run = async || finish_one(&store, "p", &listed, keeping(&new), now(), None).await;
        run().await.unwrap();
        data_key(&store, "shop", &old).await;
        let e = run().await.unwrap_err().to_string();
        assert!(e.contains("KEEP THE OLD KEY"), "{e}");
    }

    /// ADR 0043, section 3: a `wasmkeep` older than the app deletes nothing.
    #[tokio::test]
    async fn a_wasmkeep_older_than_the_app_does_not_finish() {
        use wasmkeep_cluster::app_format::floor;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let [old, new] = [(); 2].map(|()| SecretsKey::generate().unwrap());
        let both = [old.clone(), new.clone()];
        seal(&store, "shop", &both).await;
        let keys = data_key(&store, "shop", &old).await;
        keys.wrap_again(&both, &new).await.unwrap();
        let at = object_store::path::Path::from("p/formats/acme/shop/floor");
        let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
        let raise = async |to| store.put(&at, floor::encode(to).into()).await.unwrap();
        raise(this.next()).await;
        let before = all(&store).await;
        let app = || Some(("acme".to_owned(), "shop".to_owned()));
        finish(&store, "p", app(), keeping(&new), now())
            .await
            .unwrap_err();
        assert_eq!(all(&store).await, before);
        raise(this).await;
        finish(&store, "p", app(), keeping(&new), now())
            .await
            .unwrap();
        let after = all(&store).await;
        let records = after
            .iter()
            .filter(|p| p.starts_with("p/changes/acme/shop/"))
            .count();
        assert_eq!(records, 2);
        assert!(after.len() - records < before.len());
    }

    /// The step before says how to end, whatever version is at hand.
    #[test]
    fn rotating_says_to_finish_with_the_same_version() {
        for data_keys in [false, true] {
            let said = finish_with_this(data_keys);
            assert!(said.contains("this same version of wasmkeep"), "{said}");
            assert_eq!(said.contains("Do not destroy the old key"), data_keys);
        }
    }

    async fn ids_count(store: &Arc<dyn ObjectStore>) -> usize {
        SecretStore::new(Arc::clone(store), "p", "acme", "shop")
            .list()
            .await
            .unwrap()
            .len()
    }
}

/// A file of secrets that others can open is read, with one warning that
/// names it and the fix and holds nothing of it.
#[cfg(unix)]
#[test]
fn a_file_of_secrets_others_can_open_is_read_with_a_warning() {
    use std::os::unix::fs::PermissionsExt as _;
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), b"api KEY 6\nhidden\n").unwrap();
    for (mode, warned) in [(0o600, false), (0o400, false), (0o644, true), (0o604, true)] {
        std::fs::set_permissions(file.path(), std::fs::Permissions::from_mode(mode)).unwrap();
        let mut said = Vec::new();
        let set = super::read_set(file.path(), |w| said.push(w.to_owned())).unwrap();
        assert_eq!(set.class("api").unwrap()["KEY"], "hidden");
        assert_eq!(said.len(), usize::from(warned), "{mode:o}: {said:?}");
        for text in said {
            assert!(
                text.contains(&format!("chmod 600 {}", file.path().display())),
                "{text}"
            );
            assert!(!text.contains("hidden") && !text.contains("KEY"), "{text}");
        }
    }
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
    let error = super::read_set(file.path(), |w| panic!("{w}")).unwrap_err();
    assert!(error.to_string().contains("too large"));
    std::fs::write(file.path(), b"api KEY 1\nv\n").unwrap();
    assert_eq!(
        super::read_set(file.path(), |w| panic!("{w}"))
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
