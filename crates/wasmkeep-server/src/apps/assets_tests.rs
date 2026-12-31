use super::*;
use crate::assets::{Bundle, Change, Content, File, Index, digest};
use futures_util::TryStreamExt;

fn bundle(body: &[u8]) -> Bundle {
    let hash = digest(body);
    Bundle {
        index: Index {
            files: BTreeMap::from([(
                "a.bin".into(),
                File {
                    content_type: "application/octet-stream".into(),
                    identity: Content {
                        digest: hash.clone(),
                        size: body.len() as u64,
                    },
                    br: None,
                    gzip: None,
                },
            )]),
            ..Index::default()
        },
        contents: BTreeMap::from([(hash, body.to_vec())]),
    }
}
fn changes(body: &[u8]) -> Changes {
    Changes {
        classes: Some(vec![]),
        assets: Change::Set(bundle(body)),
        ..Changes::default()
    }
}
fn runtime() -> Runtime {
    crate::test_runtime()
}
async fn keys(store: &Arc<dyn ObjectStore>) -> Vec<object_store::ObjectMeta> {
    store.list(None).try_collect().await.unwrap()
}
#[tokio::test]
async fn assets_first_unchanged_repair_size_and_verify() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(store.clone(), "", "default", "shop");
    let runtime = runtime();
    let first = app.deploy_changes(&runtime, changes(b"abc")).await.unwrap();
    assert!(!first.unchanged);
    let m = app.manifest(&first.current.version).await.unwrap();
    assert_eq!(m.format_number(), 7);
    let before = keys(&store).await;
    assert!(
        !before
            .iter()
            .any(|m| m.location.as_ref().contains("deploying/"))
    );
    let second = app
        .deploy_changes_with(&runtime, changes(b"abc"), |_| {
            panic!("unchanged asks nothing")
        })
        .await
        .unwrap();
    assert!(second.unchanged);
    assert_eq!(second.repaired, 0);
    assert_eq!(before, keys(&store).await, "no persistent object rewritten");
    let content = app.path(&format!("_assets/content/{}", digest(b"abc")));
    let index = app.path(&format!("_assets/index/{}", m.assets.unwrap()));
    store.delete(&content).await.unwrap();
    store.delete(&index).await.unwrap();
    let repaired = app.deploy_changes(&runtime, changes(b"abc")).await.unwrap();
    assert!(repaired.unchanged);
    assert_eq!(repaired.repaired, 2);
    store
        .put(&content, b"wrong size".to_vec().into())
        .await
        .unwrap();
    assert_eq!(
        app.deploy_changes(&runtime, changes(b"abc"))
            .await
            .unwrap()
            .repaired,
        1
    );
    store.put(&content, b"bad".to_vec().into()).await.unwrap();
    assert_eq!(
        app.deploy_changes(&runtime, changes(b"abc"))
            .await
            .unwrap()
            .repaired,
        0
    );
    let mut verify = changes(b"abc");
    verify.assets_verify = true;
    assert_eq!(
        app.deploy_changes(&runtime, verify).await.unwrap().repaired,
        1
    );
    assert_eq!(
        store
            .get(&content)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .as_ref(),
        b"abc"
    );
    let next = app.deploy_changes(&runtime, changes(b"def")).await.unwrap();
    assert_ne!(first.current.version, next.current.version);
    assert_eq!(
        keys(&store)
            .await
            .iter()
            .filter(|m| m.location.as_ref().contains("_assets/content/"))
            .count(),
        2
    );
    assert!(
        app.version(&next.current.version).await.is_ok(),
        "node loads format 7 with its index"
    );
}

#[tokio::test]
async fn assets_kept_missing_refuses_and_marker_is_cleaned() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(store.clone(), "", "default", "shop");
    let runtime = runtime();
    app.deploy_changes(&runtime, changes(b"abc")).await.unwrap();
    store
        .delete(&app.path(&format!("_assets/content/{}", digest(b"abc"))))
        .await
        .unwrap();
    let error = app
        .deploy_changes(&runtime, Changes::default())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("--assets"), "{error}");
    assert!(
        !keys(&store)
            .await
            .iter()
            .any(|m| m.location.as_ref().contains("deploying/"))
    );
}

#[tokio::test(start_paused = true)]
async fn assets_marker_wait_refresh_kill_and_stale_collection() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(store.clone(), "", "default", "shop");
    let collecting = app.path("_assets/collecting/0123456789abcdef");
    store.put(&collecting, vec![].into()).await.unwrap();
    let task_app = app.clone();
    let task =
        tokio::spawn(async move { task_app.deploy_changes(&runtime(), changes(b"abc")).await });
    let mut attempts = 0;
    let marker = loop {
        attempts += 1;
        assert!(attempts < 1000, "deploy did not write a marker");
        tokio::task::yield_now().await;
        if let Some(meta) = keys(&store)
            .await
            .into_iter()
            .find(|m| m.location.as_ref().contains("deploying/"))
        {
            break meta;
        }
    };
    assert!(!task.is_finished());
    tokio::time::advance(Duration::from_secs(601)).await;
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    assert_ne!(
        store.head(&marker.location).await.unwrap().e_tag,
        marker.e_tag,
        "marker refreshed during wait"
    );
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(
        store.head(&marker.location).await.is_ok(),
        "killed deploy leaves marker"
    );
    // A normal deploy waits until a collector releases its marker.
    let task_app = app.clone();
    let task =
        tokio::spawn(async move { task_app.deploy_changes(&runtime(), changes(b"abc")).await });
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    store.delete(&collecting).await.unwrap();
    tokio::time::advance(Duration::from_secs(2)).await;
    task.await.unwrap().unwrap();
    assert_eq!(
        keys(&store)
            .await
            .iter()
            .filter(|m| m.location.as_ref().contains("deploying/"))
            .count(),
        1,
        "only killed deploy's marker remains"
    );
    // With the bucket timestamp fixed, monotonic elapsed time expires a stale collection.
    store.put(&collecting, vec![].into()).await.unwrap();
    let task = tokio::spawn(async move { app.deploy_changes(&runtime(), changes(b"xyz")).await });
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    tokio::time::advance(Duration::from_secs(901)).await;
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn assets_immutable_refusal_no_assets_and_plan_cancel() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(store.clone(), "", "default", "shop");
    let runtime = runtime();
    let mut b = bundle(b"abc");
    let file = b.index.files.remove("a.bin").unwrap();
    b.index.files.insert("static/a.bin".into(), file);
    b.index.immutable.insert("static/".into());
    let change = |bundle| Changes {
        assets: Change::Set(bundle),
        ..Changes::default()
    };
    let before = keys(&store).await;
    assert!(matches!(
        app.deploy_changes_with(&runtime, change(b.clone()), |_| false)
            .await,
        Err(DeployError::Stopped)
    ));
    assert_eq!(before, keys(&store).await);
    app.deploy_changes(&runtime, change(b.clone()))
        .await
        .unwrap();
    let before = keys(&store).await;
    let mut other = bundle(b"def");
    b.index.files.insert(
        "static/a.bin".into(),
        other.index.files.remove("a.bin").unwrap(),
    );
    b.contents = other.contents;
    let error = app.deploy_changes(&runtime, change(b)).await.unwrap_err();
    assert!(error.to_string().contains("immutable"));
    assert_eq!(before, keys(&store).await);
    let removed = app
        .deploy_changes(
            &runtime,
            Changes {
                assets: Change::Remove,
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    assert!(
        app.manifest(&removed.current.version)
            .await
            .unwrap()
            .assets
            .is_none()
    );
    assert!(
        keys(&store)
            .await
            .iter()
            .any(|m| m.location.as_ref().contains("_assets/content/")),
        "removal does not collect assets in A2"
    );
}

/// Names the preceding version declared immutable keep their bytes even
/// when the new version drops or narrows the prefix: browsers still hold
/// the old bytes for a year.
#[tokio::test]
async fn removing_or_narrowing_an_immutable_prefix_keeps_its_names() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(store.clone(), "", "default", "shop");
    let runtime = runtime();
    let at = |name: &str, body: &[u8], immutable: &[&str]| {
        let mut b = bundle(body);
        let file = b.index.files.remove("a.bin").unwrap();
        b.index.files.insert(name.into(), file);
        b.index.immutable = immutable.iter().map(|p| (*p).to_owned()).collect();
        Changes {
            assets: Change::Set(b),
            ..Changes::default()
        }
    };
    app.deploy_changes(&runtime, at("static/js/a.bin", b"abc", &["static/"]))
        .await
        .unwrap();
    let before = keys(&store).await;
    for prefixes in [&[][..], &["static/css/"][..]] {
        let error = app
            .deploy_changes(&runtime, at("static/js/a.bin", b"def", prefixes))
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("immutable"),
            "{prefixes:?}: {error}"
        );
        assert_eq!(before, keys(&store).await, "{prefixes:?}");
    }
    // A new name for the new bytes is the way through.
    app.deploy_changes(&runtime, at("static/js/b.bin", b"def", &[]))
        .await
        .unwrap();
}

/// A deploy of the assets file `static/a.bin` (or `name`) holding `body`,
/// with these immutable prefixes.
fn at_name(name: &str, body: &[u8], immutable: &[&str]) -> Changes {
    let mut b = bundle(body);
    let file = b.index.files.remove("a.bin").unwrap();
    b.index.files.insert(name.into(), file);
    b.index.immutable = immutable.iter().map(|p| (*p).to_owned()).collect();
    Changes {
        assets: Change::Set(b),
        ..Changes::default()
    }
}
fn at(body: &[u8], immutable: &[&str]) -> Changes {
    at_name("static/a.bin", body, immutable)
}
async fn index_of(app: &AppRef, version: &str) -> Index {
    let hash = app.manifest(version).await.unwrap().assets.unwrap();
    app.read_assets_index(&hash).await.unwrap()
}

/// The protection outlasts the deploy after it (#487): a deploy that
/// drops the prefix and keeps the bytes, then one that changes them, is
/// refused.
#[tokio::test]
async fn an_immutable_name_keeps_its_bytes_across_later_deploys() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(store.clone(), "", "default", "shop");
    let runtime = runtime();
    app.deploy_changes(&runtime, at(b"abc", &["static/"]))
        .await
        .unwrap();
    // The prefix goes, the bytes stay: accepted.
    app.deploy_changes(&runtime, at(b"abc", &[])).await.unwrap();
    // Browsers still hold the first version's bytes for a year.
    let before = keys(&store).await;
    let error = app
        .deploy_changes(&runtime, at(b"def", &[]))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("immutable"), "{error}");
    assert_eq!(before, keys(&store).await);
}

/// A name removed, then added again with other bytes, is refused (#487);
/// with its old bytes it is accepted. The set is carried in a
/// `wasmkeep-assets 2` index, and a deploy of the same files and rules
/// again changes nothing.
#[tokio::test]
async fn a_removed_immutable_name_keeps_its_bytes_when_added_again() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    // The last version that writes this form.
    let app = AppRef::new(store.clone(), "", "default", "shop").as_version(
        wasmkeep_cluster::app_format::floor::Minor {
            major: 0,
            minor: 29,
        },
    );
    let runtime = runtime();
    let first = app
        .deploy_changes(&runtime, at(b"abc", &["static/"]))
        .await
        .unwrap();
    assert!(
        index_of(&app, &first.current.version)
            .await
            .protected
            .is_empty(),
        "a first deploy carries nothing"
    );
    // The name goes.
    let gone = app
        .deploy_changes(&runtime, at_name("other/b.bin", b"xyz", &[]))
        .await
        .unwrap();
    let index = index_of(&app, &gone.current.version).await;
    assert_eq!(
        index.protected.get("static/a.bin"),
        Some(&crate::assets::Protected {
            seq: first.current.seq,
            digest: digest(b"abc"),
        })
    );
    assert!(index.bytes().starts_with(b"wasmkeep-assets 2\n"));
    // The same deploy again: unchanged, no object written.
    let before = keys(&store).await;
    let again = app
        .deploy_changes(&runtime, at_name("other/b.bin", b"xyz", &[]))
        .await
        .unwrap();
    assert!(again.unchanged);
    assert_eq!(again.current, gone.current);
    assert_eq!(before, keys(&store).await);
    // Another deploy that keeps the name away: still carried, with its seq.
    let later = app
        .deploy_changes(&runtime, at_name("other/c.bin", b"uvw", &[]))
        .await
        .unwrap();
    assert_eq!(
        index_of(&app, &later.current.version)
            .await
            .protected
            .get("static/a.bin")
            .map(|p| p.seq),
        Some(first.current.seq)
    );
    // Back with other bytes: refused, nothing written.
    let before = keys(&store).await;
    let error = app
        .deploy_changes(&runtime, at(b"def", &[]))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("immutable"), "{error}");
    assert_eq!(before, keys(&store).await);
    // Back with its old bytes, under the prefix again: accepted, and no
    // longer carried (the index serves it immutable itself).
    let back = app
        .deploy_changes(&runtime, at(b"abc", &["static/"]))
        .await
        .unwrap();
    assert!(
        !index_of(&app, &back.current.version)
            .await
            .protected
            .contains_key("static/a.bin")
    );
    let error = app
        .deploy_changes(&runtime, at(b"def", &[]))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("immutable"), "{error}");
}

#[tokio::test]
async fn assets_node_loads_format_seven_and_rejects_missing_index() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(store.clone(), "", "default", "shop");
    let first = app
        .deploy_changes(&runtime(), changes(b"abc"))
        .await
        .unwrap();
    assert!(
        app.version(&first.current.version).await.is_ok(),
        "node must load format 7"
    );
    let manifest = app.manifest(&first.current.version).await.unwrap();
    store
        .delete(&app.path(&format!("_assets/index/{}", manifest.assets.unwrap())))
        .await
        .unwrap();
    let error = app
        .version(&first.current.version)
        .await
        .expect_err("missing index");
    assert!(matches!(error, DeployError::Corrupt(_)), "{error}");
    assert!(error.to_string().contains("(missing)"), "{error}");
}

#[tokio::test]
async fn review_unchanged_format_six_skips_reader_checks() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(store.clone(), "", "default", "shop");
    let runtime = runtime();
    let first = app
        .deploy_changes(
            &runtime,
            Changes {
                classes: Some(vec![]),
                limits: Some(BTreeMap::from([(
                    "login".into(),
                    limits::Policy::parse("/login", "ip", None, "1/s", 1).unwrap(),
                )])),
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        app.manifest(&first.current.version)
            .await
            .unwrap()
            .format_number(),
        6
    );
    super::tests::heartbeat(&store, "old", "take front ends flush").await;
    let before = keys(&store).await;
    let next = app
        .deploy_changes_with(&runtime, Changes::default(), |_| {
            panic!("unchanged must not ask")
        })
        .await
        .unwrap();
    assert!(next.unchanged);
    assert_eq!(before, keys(&store).await);
}

#[tokio::test]
async fn review_changed_immutable_deploy_repairs_lost_old_index() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(store.clone(), "", "default", "shop");
    let runtime = runtime();
    let first = app.deploy_changes(&runtime, changes(b"abc")).await.unwrap();
    let hash = app
        .manifest(&first.current.version)
        .await
        .unwrap()
        .assets
        .unwrap();
    store
        .delete(&app.path(&format!("_assets/index/{hash}")))
        .await
        .unwrap();
    let mut b = bundle(b"different");
    b.index.immutable.insert("static/".into());
    let next = app
        .deploy_changes(
            &runtime,
            Changes {
                assets: Change::Set(b),
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    assert!(!next.unchanged);
    assert!(app.version(&next.current.version).await.is_ok());
}

/// ADR 0043, section 3: a fresh app is born finalized by its first
/// deploy, once accepted, at this build's minor version: the path of
/// every app served with `--app`, whose nodes wait for that deploy.
/// Secrets set before it do not make the app one that ran. A deploy that
/// is cancelled writes no floor, and a first deploy into an app that only
/// looks new, one with state or a registered node, is refused.
#[tokio::test]
async fn a_first_deploy_creates_the_floor_of_a_fresh_app_only() {
    use wasmkeep_cluster::app_format::floor;
    let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
    let runtime = runtime();
    let new_store = || -> Arc<dyn ObjectStore> { Arc::new(object_store::memory::InMemory::new()) };
    let floor_of = async |store: &Arc<dyn ObjectStore>| match store
        .get(&"formats/default/shop/floor".into())
        .await
    {
        Ok(got) => Some(got.bytes().await.unwrap().to_vec()),
        Err(_) => None,
    };
    let put = async |store: &Arc<dyn ObjectStore>, key: &str, body: String| {
        store
            .put(&key.into(), body.into_bytes().into())
            .await
            .unwrap();
    };
    let deploy = async |store: &Arc<dyn ObjectStore>, body: &[u8], accept: bool| {
        AppRef::new(Arc::clone(store), "", "default", "shop")
            .deploy_changes_with(&runtime, changes(body), |_| accept)
            .await
    };

    // Fresh, with secrets set before the first deploy.
    let fresh = new_store();
    put(&fresh, "apps/default/shop/secrets/current", "x".into()).await;
    assert!(matches!(
        deploy(&fresh, b"abc", false).await,
        Err(DeployError::Stopped)
    ));
    assert_eq!(
        floor_of(&fresh).await,
        None,
        "a cancelled deploy writes nothing"
    );
    deploy(&fresh, b"abc", true).await.unwrap();
    assert_eq!(floor_of(&fresh).await, Some(floor::encode(this)));

    // State without a node, and a registered node: an app that ran, below the
    // oldest floor this version takes over. Refused, and nothing is written.
    let with_state = new_store();
    put(&with_state, "state/default/shop/owners/c/x", "x".into()).await;
    let with_node = new_store();
    put(
        &with_node,
        "nodes/gone",
        format!(
            "wasmkeep-node 3\nreleased beef\n1\ngone\nhttp://gone\n{}\ndefault/shop\n\n\nserving\n\ntake\n",
            crate::VERSION
        ),
    )
    .await;
    for store in [&with_state, &with_node] {
        let e = deploy(store, b"abc", true).await.unwrap_err().to_string();
        assert!(e.contains("takes over an app from 0.19 on"), "{e}");
        assert_eq!(floor_of(store).await, None);
        let current = store.head(&"apps/default/shop/current".into()).await;
        assert!(current.is_err(), "nothing deployed");
    }
    // Live nodes of another app under the prefix, one minor version behind
    // this build: the deploy must not shut them out of the new app.
    let beside_older = new_store();
    put(
        &beside_older,
        "nodes/other",
        format!(
            "wasmkeep-node 3\nlive beef\n{}\nother\nhttp://other\n{}.0\ndefault/blog\n\n\nserving\n\ntake\n",
            crate::alarm::now_ms_i64(),
            this.previous().unwrap()
        ),
    )
    .await;
    deploy(&beside_older, b"abc", true).await.unwrap();
    let expected = wasmkeep_cluster::upgrade::deploy_floor(this, [&wasmkeep_cluster::membership::NodeInfo::decode(
        format!(
            "wasmkeep-node 3\nlive beef\n1\nother\nhttp://other\n{}.0\ndefault/blog\n\n\nserving\n\ntake\n",
            this.previous().unwrap()
        )
        .as_bytes(),
    )
    .unwrap()]);
    assert_eq!(floor_of(&beside_older).await, Some(floor::encode(expected)));
    // A later deploy leaves the floor.
    deploy(&beside_older, b"abcd", true).await.unwrap();
    assert_eq!(floor_of(&beside_older).await, Some(floor::encode(expected)));
}

fn site_change(rules: &str) -> Changes {
    let mut change = at_name("about.html", b"about", &[]);
    let Change::Set(b) = &mut change.assets else {
        unreachable!()
    };
    let text = String::from_utf8(b.index.bytes())
        .unwrap()
        .replace("assets 1", "assets 3")
        .replace("file about", &format!("{rules}file about"));
    b.index = Index::parse(text.as_bytes()).unwrap();
    change
}

#[tokio::test]
async fn assets_floor_default_explicit_options_and_protected_rollback() {
    use wasmkeep_cluster::app_format::floor::{self, Minor};
    let old_version = Minor {
        major: 0,
        minor: 29,
    };
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let old = AppRef::new(store.clone(), "", "default", "shop").as_version(old_version);
    let app = old.clone().as_version(old_version.next());
    let rt = runtime();
    old.deploy_changes(&rt, at(b"a", &["static/"]))
        .await
        .unwrap();
    let plain = || at_name("about.html", b"about", &[]);
    let two = app.deploy_changes(&rt, plain()).await.unwrap();
    let index = index_of(&app, &two.current.version).await;
    assert!(index.bytes().starts_with(b"wasmkeep-assets 2\n"));
    let before = keys(&store).await;
    for rules in [
        "html-extension true\n",
        "html-extension false\n",
        "html-extension true\nheader / x-page test\n",
        "html-extension true\nredirect /old /new 308\n",
    ] {
        let e = app
            .deploy_changes_with(&rt, site_change(rules), |_| panic!("refuse before review"))
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("finalize") && e.contains("0.30"), "{e}");
    }
    assert_eq!(before, keys(&store).await);
    store
        .put(
            &"formats/default/shop/floor".into(),
            floor::encode(old_version.next()).into(),
        )
        .await
        .unwrap();
    let three = app
        .deploy_changes_with(&rt, plain(), |d| {
            assert!(
                d.lines()
                    .iter()
                    .any(|s| s.contains("html-extension") && s.contains("false -> true"))
            );
            true
        })
        .await
        .unwrap();
    assert!(!three.unchanged);
    let upgraded = index_of(&app, &three.current.version).await;
    assert!(
        upgraded
            .bytes()
            .starts_with(b"wasmkeep-assets 3\nnot-found front\nhtml-extension true\n")
    );
    assert_eq!(index.protected, upgraded.protected);
    assert!(app.deploy_changes(&rt, plain()).await.unwrap().unchanged);
    assert!(
        app.deploy_changes(&rt, at(b"b", &[]))
            .await
            .unwrap_err()
            .to_string()
            .contains("immutable")
    );
    let back = app.rollback(false).await.unwrap();
    assert_eq!(index_of(&app, &back.current.version).await, index);
    // Another rollback follows the older lineage. Redeploy to go forward.
    let again = app.deploy_changes(&rt, plain()).await.unwrap();
    assert_eq!(index_of(&app, &again.current.version).await, upgraded);
    let off = app
        .deploy_changes(&rt, site_change("html-extension false\n"))
        .await
        .unwrap();
    assert!(
        off.diff
            .lines()
            .iter()
            .any(|s| s.contains("html-extension") && s.contains("true -> false"))
    );
    let restored = app.rollback(false).await.unwrap();
    assert_eq!(index_of(&app, &restored.current.version).await, upgraded);
}

#[tokio::test]
async fn assets_an_older_reader_names_the_unsupported_index() {
    use wasmkeep_cluster::app_format::floor::Minor;
    let store = Arc::new(object_store::memory::InMemory::new());
    let old = AppRef::new(store, "", "default", "shop").as_version(Minor {
        major: 0,
        minor: 29,
    });
    let app = old.clone().as_version(Minor {
        major: 0,
        minor: 30,
    });
    let rt = runtime();
    let change =
        site_change("html-extension true\nheader / x-page hello\nredirect /old /new 308\n");
    let first = app.deploy_changes(&rt, change).await.unwrap();
    app.version(&first.current.version).await.unwrap();
    let why = old
        .version(&first.current.version)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        why.contains("wasmkeep-assets 3") && why.contains("0.30"),
        "{why}"
    );
}

#[tokio::test]
async fn assets_first_deploy_rechecks_the_floor_after_review() {
    use wasmkeep_cluster::app_format::floor::{self, Minor};
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(store.clone(), "", "default", "shop").as_version(Minor {
        major: 0,
        minor: 30,
    });
    let floor_key = "formats/default/shop/floor".into();
    let (ready, mut reviewed) = tokio::sync::mpsc::unbounded_channel();
    let (resume, wait) = std::sync::mpsc::channel();
    let rt = runtime();
    let handle = tokio::runtime::Handle::current();
    let deploy = app.clone();
    let task = tokio::task::spawn_blocking(move || {
        handle.block_on(deploy.deploy_changes_with(&rt, changes(b"abc"), move |_| {
            ready.send(()).unwrap();
            wait.recv().unwrap();
            true
        }))
    });
    reviewed.recv().await.unwrap();
    store
        .put(
            &floor_key,
            floor::encode(Minor {
                major: 0,
                minor: 29,
            })
            .into(),
        )
        .await
        .unwrap();
    resume.send(()).unwrap();
    let why = task.await.unwrap().unwrap_err().to_string();
    assert!(why.contains("finalize"), "{why}");
    assert!(app.current().await.unwrap().is_none());
    assert!(
        !keys(&store)
            .await
            .iter()
            .any(|m| m.location.as_ref().contains("_assets/"))
    );
}

/// A bucket that takes no write at all.
#[derive(Debug)]
struct ReadOnly(Arc<dyn ObjectStore>);
impl std::fmt::Display for ReadOnly {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("read only")
    }
}
fn written<T>() -> object_store::Result<T> {
    Err(object_store::Error::Generic {
        store: "read only",
        source: "a write".into(),
    })
}
#[async_trait::async_trait]
impl ObjectStore for ReadOnly {
    async fn put_opts(
        &self,
        _: &object_store::path::Path,
        _: object_store::PutPayload,
        _: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        written()
    }
    async fn put_multipart_opts(
        &self,
        _: &object_store::path::Path,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        written()
    }
    async fn get_opts(
        &self,
        key: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.0.get_opts(key, options).await
    }
    fn delete_stream(
        &self,
        keys: futures_util::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        use futures_util::StreamExt as _;
        keys.map(|_| written()).boxed()
    }
    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.0.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.0.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        _: &object_store::path::Path,
        _: &object_store::path::Path,
        _: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        written()
    }
}

/// The preview of a rollback to a version with site rules asks for their
/// gate, which writes a clock probe, only once it is accepted.
#[tokio::test]
async fn assets_a_rollback_preview_writes_nothing() {
    use wasmkeep_cluster::app_format::floor::Minor;
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let at_30 = |store| {
        AppRef::new(store, "", "default", "shop").as_version(Minor {
            major: 0,
            minor: 30,
        })
    };
    let app = at_30(Arc::clone(&store));
    let rt = runtime();
    for rules in ["html-extension true\n", "html-extension false\n"] {
        app.deploy_changes(&rt, site_change(rules)).await.unwrap();
    }
    let reader = at_30(Arc::new(ReadOnly(Arc::clone(&store))));
    let plan = reader.preview_rollback().await.unwrap();
    assert_eq!(plan.diff.html_extension, Some((false, true)));
    assert!(reader.rollback_if(&plan).await.is_err());
    // A node that cannot read the form came after the preview.
    let node = format!(
        "wasmkeep-node 3\nlive beef\n{}\nold\nhttp://old\n0.29.0\ndefault/shop\n\n\nserving\n\ntake\n",
        crate::alarm::now_ms_i64()
    );
    let old = "nodes/old".into();
    store.put(&old, node.into_bytes().into()).await.unwrap();
    let why = app.rollback_if(&plan).await.unwrap_err().to_string();
    assert!(
        why.contains("wasmkeep-assets 3") && why.contains("0.30"),
        "{why}"
    );
    assert_eq!(app.current().await.unwrap().unwrap(), plan.current);
    store.delete(&old).await.unwrap();
    let back = app.rollback_if(&plan).await.unwrap();
    assert!(index_of(&app, &back.current.version).await.html_extension());
}

/// Whether the files, the redirects and the headers of a site change is told before the
/// switch, of a deploy and of a rollback: a rollback can bring an old redirect back.
#[tokio::test]
async fn assets_the_plan_tells_what_changes_of_the_site() {
    use wasmkeep_cluster::app_format::floor::Minor;
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(store, "", "default", "shop").as_version(Minor {
        major: 0,
        minor: 30,
    });
    let rt = runtime();
    let first = "html-extension true\nheader / x-page one\nheader / x-gone yes\n\
                 redirect /away /about 302\nredirect /old /about 308\n";
    let second = "html-extension true\nheader / x-page two\nredirect /away /about 308\n";
    let site = |rules: &str, more: bool| {
        let mut change = site_change(rules);
        if let (Change::Set(b), true) = (&mut change.assets, more) {
            let file = b.index.files["about.html"].clone();
            b.index.files.insert("more.html".into(), file);
        }
        change
    };
    let of_site = |diff: &Diff| {
        let lines = diff.lines().into_iter();
        lines
            .filter(|l| l.starts_with("assets"))
            .collect::<Vec<_>>()
    };
    let deploy = async |change| {
        let mut told = Vec::new();
        let review = |diff: &Diff| {
            told = of_site(diff);
            true
        };
        app.deploy_changes_with(&rt, change, review).await.unwrap();
        told
    };
    assert_eq!(
        deploy(site(first, true)).await,
        [
            "assets files: 2 added",
            "assets redirects: 2 added",
            "assets headers: 2 added",
        ]
    );
    assert_eq!(
        deploy(site(second, false)).await,
        [
            "assets files: 1 removed",
            "assets redirects: 1 changed, 1 removed",
            "assets headers: 1 changed, 1 removed",
        ]
    );
    let back = [
        "assets files: 1 added",
        "assets redirects: 1 added, 1 changed",
        "assets headers: 1 added, 1 changed",
    ];
    assert_eq!(of_site(&app.preview_rollback().await.unwrap().diff), back);
    // Rules that are neither.
    let mut rules = site(second, false);
    if let Change::Set(b) = &mut rules.assets {
        b.index.not_found = "404".into();
        b.index.front_first.insert("api/".into());
    }
    let other = "assets rules: not-found, front-first changed";
    assert_eq!(deploy(rules).await, [other]);
    // A version without a site.
    deploy(Changes {
        assets: Change::Remove,
        ..Changes::default()
    })
    .await;
    assert_eq!(
        of_site(&app.preview_rollback().await.unwrap().diff),
        [
            "assets files: 1 added",
            "assets redirects: 1 added",
            "assets headers: 1 added",
            other,
        ]
    );
}

/// Beside a live node from before the site index, on a floor that allows it,
/// files alone are written in the form that node reads.
#[tokio::test]
async fn assets_beside_an_older_node_keep_the_older_form() {
    use wasmkeep_cluster::app_format::floor::{self, Minor};
    let new = Minor {
        major: 0,
        minor: 30,
    };
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let app = AppRef::new(store.clone(), "", "default", "shop").as_version(new);
    let node = format!(
        "wasmkeep-node 3\nlive beef\n{}\nold\nhttp://old\n0.29.0\ndefault/shop\n\n\nserving\n\ntake\n",
        crate::alarm::now_ms_i64()
    );
    for (key, body) in [
        ("formats/default/shop/floor", floor::encode(new)),
        ("nodes/old", node.into_bytes()),
    ] {
        store.put(&key.into(), body.into()).await.unwrap();
    }
    let rt = runtime();
    let plain = at_name("about.html", b"about", &[]);
    let done = app.deploy_changes(&rt, plain).await.unwrap();
    let index = index_of(&app, &done.current.version).await;
    assert!(index.bytes().starts_with(b"wasmkeep-assets 1\n"));
    let why = app
        .deploy_changes(&rt, site_change("html-extension true\n"))
        .await
        .unwrap_err()
        .to_string();
    assert!(why.contains("old") && why.contains("0.30"), "{why}");
}
