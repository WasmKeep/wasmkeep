//! Deploys, versions, access rules and apps as every node sees them.

use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn existing_access_checks_the_bucket_and_leaves_nothing_for_unknown_names() {
    // Class t is `existing`, u is `internal`; v (open) creates and calls
    // them. Both nodes serve all three, with the same rules, under a bucket
    // prefix and with names the bucket keys must escape.
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let restrict = |config: &mut ActorConfig| {
        let mut rules = wasmkeep_server::AccessRules::default();
        rules.set("t", wasmkeep_server::Access::Existing);
        rules.set("u", wasmkeep_server::Access::Internal);
        config.access = rules;
    };
    let (idle, wall) = (Duration::from_millis(300), Duration::from_secs(30));
    let (wasm, classes, prefix) = (test_actor_wasm(), &["t", "u", "v"][..], "team~1/prod");
    let a = node_configured(
        "a",
        dirs.0.path(),
        &store,
        idle,
        classes,
        wasm,
        wall,
        prefix,
        restrict,
    )
    .await;
    let b = node_configured(
        "b",
        dirs.1.path(),
        &store,
        idle,
        classes,
        wasm,
        wall,
        prefix,
        restrict,
    )
    .await;
    settle().await;

    // Unknown: 404 from either node, over HTTP or WebSocket, and nothing in
    // the bucket for it, not even a lease (leases are never deleted).
    for node in [a.addr, b.addr] {
        let r = send(node, "GET", "/actor/t/Made%20It/durable", "").await;
        assert_eq!(r.status, 404, "{}", r.body);
        assert_eq!(upgrade_status(node, "/actor/t/Made%20It").await, 404);
    }
    let keys = bucket_keys(&store).await;
    assert!(
        !keys.iter().any(|k| k.contains("/t/") || k.contains("/u/")),
        "the bucket holds something for a name nobody created: {keys:?}"
    );

    // An actor on a creates t/"Made It".
    let r = send(
        a.addr,
        "POST",
        "/actor/v/maker/call?to=t/Made%20It&path=%2Fdurable",
        "",
    )
    .await;
    assert_eq!((r.status, r.body.trim()), (200, "200:1"));
    // b has never run it, but the bucket knows it: reachable through b,
    // over HTTP and WebSocket (b forwards while a holds it, and refuses to
    // when it has not heard from a for 400 ms: `send_reachable`).
    let r = send_reachable(b.addr, "GET", "/actor/t/Made%20It/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"));
    assert_eq!(upgrade_status(b.addr, "/actor/t/Made%20It").await, 101);
    // After it hibernates on a, b may take it over: still allowed, same data.
    tokio::time::sleep(Duration::from_millis(900)).await;
    let r = send_reachable(b.addr, "POST", "/actor/t/Made%20It/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "2"));

    // Internal: an actor on a creates u/x; an actor on b reaches it on a
    // (a call between nodes, proven by the cluster secret).
    let r = send(
        a.addr,
        "POST",
        "/actor/v/m1/call?to=u/x&path=%2Fdurable",
        "",
    )
    .await;
    assert_eq!((r.status, r.body.trim()), (200, "200:1"));
    let r = send_reachable(
        b.addr,
        "POST",
        "/actor/v/m2/call?to=u/x&path=%2Fdurable",
        "",
    )
    .await;
    assert_eq!((r.status, r.body.trim()), (200, "200:2"));
    // From outside, through either node, even posing as a node or an actor.
    for node in [a.addr, b.addr] {
        let forged = "x-wasmkeep-internal: guess\r\nx-wasmkeep-caller: default/v/m1\r\nx-wasmkeep-forwarded: 1\r\nx-wasmkeep-app: default/default\r\n";
        for extra in ["", forged] {
            let r = send(node, "GET", "/actor/u/x/durable", extra).await;
            assert_eq!(r.status, 403, "{extra:?}: {}", r.body);
        }
        assert_eq!(upgrade_status(node, "/actor/u/x").await, 403);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn two_apps_of_one_tenant_on_one_prefix_run_side_by_side() {
    // acme/shop and acme/admin on the same bucket prefix: each app's actor
    // state has its own root (ADR 0022), so neither is refused; only a
    // node of the version before the implicit app is.
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dirs = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let service = |id: &str, app: &str, dir: &Path| {
        let runtime = Runtime::new(&RuntimeConfig {
            max_instances: 4,
            ..RuntimeConfig::default()
        })
        .unwrap();
        let component = runtime.compile(counter_wasm()).unwrap();
        let mut config = ActorConfig::new(dir);
        config.tenant = "acme".into();
        let mut cluster = super::cluster_config(id, format!("http://{id}"), Arc::clone(&store));
        cluster.heartbeat = Duration::from_millis(100);
        cluster.lease = node_lease();
        cluster.failover_wait = Some(Duration::ZERO);
        cluster.app = app.into();
        config.cluster = Some(cluster);
        ActorService::new(
            runtime,
            config,
            vec![("c".into(), component, counter_wasm().to_vec())],
        )
        .unwrap()
    };
    let shop = service("shop-1", "acme/shop", dirs.0.path());
    // Its start check, then its first heartbeat.
    shop.node_id_checked().await.unwrap();
    // Another node of the same app: fine.
    let shop2 = service("shop-2", "acme/shop", dirs.1.path());
    assert_eq!(shop2.older_nodes().await.unwrap(), Vec::<String>::new());
    drop(shop2);
    // Another app of the tenant: fine too.
    let admin = service("admin-1", "acme/admin", dirs.1.path());
    admin.node_id_checked().await.unwrap();
    assert_eq!(admin.older_nodes().await.unwrap(), Vec::<String>::new());
    drop((shop, admin));
}

#[tokio::test(flavor = "multi_thread")]
async fn deploys_roll_out_and_roll_back() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    assert!(
        app.rollback(false).await.is_err(),
        "nothing to roll back yet"
    );

    let v1 = app
        .deploy(&rt, vec![("c".into(), counter_wasm().to_vec())])
        .await
        .unwrap();
    assert_eq!(v1.seq, 1);
    let again = app
        .deploy(&rt, vec![("c".into(), counter_wasm().to_vec())])
        .await
        .unwrap();
    assert_eq!(again, v1, "redeploying the same code changes nothing");

    let dir = tempfile::tempdir().unwrap();
    let (a, service) = node_app(
        "a",
        dir.path(),
        &store,
        Duration::from_secs(30),
        Duration::from_millis(100),
    )
    .await;
    settle().await;
    let r = send(a.addr, "POST", "/actor/c/x", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "v1 is the counter");

    let v2 = app
        .deploy(
            &rt,
            vec![
                ("c".into(), test_actor_wasm().to_vec()),
                ("d".into(), counter_wasm().to_vec()),
            ],
        )
        .await
        .unwrap();
    assert_eq!(v2.seq, 2);
    runs_deploy(&service, 2).await;
    let r = send(a.addr, "POST", "/actor/d/y", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "v2 added class d");
    let r = send(a.addr, "POST", "/actor/c/x/durable", "").await;
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "1"),
        "v2 is the test actor, same actor"
    );

    // A copy of v1, under an id of its own (#578).
    let back = app.rollback(false).await.unwrap();
    assert_eq!(back.copy_of.as_ref(), Some(&v1.version));
    assert_eq!(back.current.seq, 3);
    assert_ne!(back.current.version, v1.version);
    runs_deploy(&service, 3).await;
    let r = send(a.addr, "POST", "/actor/d/y", "").await;
    assert_eq!(r.status, 404, "a class the current version lacks is gone");
    let r = send(a.addr, "POST", "/actor/c/x", "").await;
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "2"),
        "the counter again, data kept"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn old_deploy_versions_are_collected_while_a_node_follows() {
    // ADR 0012 (deploy artifacts): eight versions in a line; the current
    // one and the five before it are kept, the two oldest go (no
    // retention window here). The node following the app keeps serving,
    // the next deploy lands, and a rollback still finds the version before.
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    let code = |i: usize| {
        if i.is_multiple_of(2) {
            counter_wasm().to_vec()
        } else {
            test_actor_wasm().to_vec()
        }
    };
    let first = app.deploy(&rt, vec![("c".into(), code(0))]).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (a, service) = node_app(
        "a",
        dir.path(),
        &store,
        Duration::from_secs(30),
        Duration::from_millis(100),
    )
    .await;
    settle().await;
    let mut lineage = vec![first.version.clone()];
    for i in 1..8 {
        let v = app.deploy(&rt, vec![("c".into(), code(i))]).await.unwrap();
        assert_eq!(v.seq, u64::try_from(i + 1).unwrap());
        lineage.push(v.version);
    }
    runs_deploy(&service, 8).await;

    let files_of = |version: String| {
        let store = Arc::clone(&store);
        async move {
            use futures_util::TryStreamExt as _;
            store
                .list(Some(&object_store::path::Path::from(format!(
                    "apps/default/shop/{version}"
                ))))
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .len()
        }
    };
    assert_eq!(
        app.collect_versions(wasmkeep_server::apps::KEEP_PREVIOUS, Duration::ZERO)
            .await
            .unwrap(),
        2
    );
    for (i, version) in lineage.iter().enumerate() {
        let n = files_of(version.clone()).await;
        if i < 2 {
            assert_eq!(n, 0, "version {i} was collected");
        } else {
            assert!(n >= 2, "version {i} (manifest and component) kept: {n}");
        }
    }

    // The node serves the current version (v8 is the test actor), takes
    // the next deploy, and a rollback goes back to the one before.
    let r = send(a.addr, "POST", "/actor/c/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"));
    let ninth = app.deploy(&rt, vec![("c".into(), code(8))]).await.unwrap();
    runs_deploy(&service, 9).await;
    let back = app.rollback(false).await.unwrap();
    assert_eq!(back.copy_of.as_ref(), Some(&lineage[7]));
    assert_eq!(back.previous, Some(ninth.version));
    runs_deploy(&service, 10).await;
    let r = send(a.addr, "POST", "/actor/c/x/durable", "").await;
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "2"),
        "the test actor again, data kept"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_invalid_component_is_refused_before_anything_is_uploaded() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    let v1 = app
        .deploy(&rt, vec![("c".into(), counter_wasm().to_vec())])
        .await
        .unwrap();
    let bad = app
        .deploy(&rt, vec![("c".into(), b"not wasm".to_vec())])
        .await;
    assert!(
        matches!(bad, Err(wasmkeep_server::apps::DeployError::Invalid(..))),
        "{bad:?}"
    );
    assert_eq!(app.current().await.unwrap(), Some(v1));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_event_runs_on_the_class_it_was_admitted_with() {
    // ADR 0013: B is admitted (outside, class c open), then waits for the
    // actor's lease; a deploy changing c's code and making it `internal`
    // lands meanwhile. B must run the code it was admitted under (the
    // counter answers any GET with its value), never the new code from
    // outside (the test actor answers /inits with its count).
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let flaky = Arc::new(Flaky::new(shared, Arc::new(AtomicBool::new(false))));
    let store: Arc<dyn ObjectStore> = Arc::clone(&flaky) as Arc<dyn ObjectStore>;
    let dir = tempfile::tempdir().unwrap();
    let wall = Duration::from_secs(30);
    let a = node_configured(
        "a",
        dir.path(),
        &store,
        Duration::from_secs(30),
        &["c"],
        counter_wasm(),
        wall,
        "",
        |_| {},
    )
    .await;
    settle().await;
    // The second lease read from now: the front door's owner lookup is the
    // first, the event's lease acquisition (after admission) the second.
    let seen = flaky.lease_gets.load(Ordering::SeqCst);
    flaky.hold_lease_get_at.store(seen + 2, Ordering::SeqCst);
    let b = tokio::spawn(async move { send(a.addr, "GET", "/actor/c/fresh/inits", "").await });
    let started = std::time::Instant::now();
    while !flaky.lease_held.load(Ordering::SeqCst) {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "B never asked for the lease"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let mut rules = wasmkeep_server::AccessRules::default();
    rules.set("c", wasmkeep_server::Access::Internal);
    let runtime = a.service.runtime().clone();
    let v2 = test_actor_wasm().to_vec();
    let component = runtime.compile(&v2).unwrap();
    a.service
        .apply_version(
            2,
            &[("c".into(), component, v2)],
            &rules,
            &std::collections::BTreeMap::new(),
        )
        .unwrap();
    let r = b.await.unwrap();
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "0"),
        "B ran other code than it was admitted with"
    );
    let r = send(a.addr, "GET", "/actor/c/fresh/inits", "").await;
    assert_eq!(r.status, 403, "{}", r.body);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_cannot_apply_the_deployed_version_is_not_ready() {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    let v1 = app
        .deploy(&rt, vec![("c".into(), counter_wasm().to_vec())])
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (_a, service) = node_app(
        "a",
        dir.path(),
        &store,
        Duration::from_secs(30),
        Duration::from_millis(200),
    )
    .await;
    settle().await;
    let wait_for = |want: Option<&'static str>| {
        let service = service.clone();
        async move {
            let started = std::time::Instant::now();
            while service.not_ready() != want {
                assert!(
                    started.elapsed() < Duration::from_secs(10),
                    "readiness stayed {:?}",
                    service.not_ready()
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    };
    wait_for(None).await;
    // A version whose component is missing: the node reads it and cannot
    // apply it.
    let bad = "badbadbadbadbad0";
    let put = |key: String, body: String| {
        let store = Arc::clone(&store);
        async move {
            store
                .put(&key.as_str().into(), body.into_bytes().into())
                .await
                .unwrap();
        }
    };
    put(
        format!("apps/default/shop/{bad}/manifest"),
        format!(
            "wasmkeep-manifest 1\nprevious {}\nclass c {}\n",
            v1.version,
            "0".repeat(64)
        ),
    )
    .await;
    put("apps/default/shop/current".into(), format!("{bad} 2\n")).await;
    // Then the app's change marker, as every writer of `current` does:
    // nodes read `current` when it changed.
    app.announce_change().await.unwrap();
    wait_for(Some("cannot apply the deployed version")).await;
    // A version it can apply: ready again.
    let v3 = app
        .deploy(&rt, vec![("c".into(), counter_wasm().to_vec())])
        .await
        .unwrap();
    runs_deploy(&service, v3.seq).await;
    wait_for(None).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_version_carries_its_access_rules_and_configuration() {
    use object_store::ObjectStoreExt as _;
    use std::collections::BTreeMap;
    use wasmkeep_server::apps::DeployError;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    let vars = |text: &str| wasmkeep_server::env::parse(text).unwrap();
    let classes = || {
        vec![
            ("c".to_owned(), counter_wasm().to_vec()),
            ("d".to_owned(), counter_wasm().to_vec()),
        ]
    };
    let read = |key: String| {
        let store = Arc::clone(&store);
        async move {
            let bytes = store.get(&key.as_str().into()).await.unwrap();
            bytes.bytes().await.unwrap().to_vec()
        }
    };
    let plain = app.deploy(&rt, classes()).await.unwrap();
    // Every `current` of this version is rooted (token 3, ADR 0022), which
    // marks the app (ADR 0013) from its first deploy.
    assert!(plain.marked && plain.rooted);
    let mut rules = wasmkeep_server::AccessRules::default();
    rules.apply("c", "existing:main,room 1").unwrap();
    let config = BTreeMap::from([(
        "d".to_owned(),
        vars("# TOKEN=commented-out\nURL=https://example.test\n"),
    )]);
    let v2 = app
        .deploy_version(&rt, classes(), &rules, config.clone())
        .await
        .unwrap();
    assert_eq!(v2.seq, 2);
    assert!(v2.marked);
    assert_ne!(v2.version, plain.version, "rules and config make a version");
    let again = app
        .deploy_version(&rt, classes(), &rules, config.clone())
        .await
        .unwrap();
    assert_eq!(again, v2, "the same version again changes nothing");

    let version = app.version(&v2.version).await.unwrap();
    assert_eq!(
        version.access.spec("c").as_deref(),
        Some("existing:main,room 1")
    );
    assert_eq!(version.access.spec("d"), None);
    assert_eq!(
        version
            .config
            .get("d")
            .and_then(|v| v.get("URL"))
            .map(String::as_str),
        Some("https://example.test")
    );
    assert!(!version.config.contains_key("c"));
    let manifest =
        String::from_utf8(read(format!("apps/default/shop/{}/manifest", v2.version)).await)
            .unwrap();
    assert!(manifest.starts_with("wasmkeep-manifest 2\n"), "{manifest}");
    assert!(
        !manifest.contains("example.test"),
        "a value in the manifest"
    );
    let stored = read(format!("apps/default/shop/{}/d.config", v2.version)).await;
    assert_eq!(
        &stored[..],
        b"URL='https://example.test'\n",
        "stored as parsed"
    );

    // Rules and configuration must name classes of the version; nothing
    // changes otherwise.
    let mut typo = wasmkeep_server::AccessRules::default();
    typo.apply("monitr", "existing").unwrap();
    let bad = app
        .deploy_version(&rt, classes(), &typo, BTreeMap::new())
        .await;
    assert!(matches!(bad, Err(DeployError::Invalid(..))), "{bad:?}");
    let elsewhere = BTreeMap::from([("x".to_owned(), vars("A=1"))]);
    let bad = app
        .deploy_version(
            &rt,
            classes(),
            &wasmkeep_server::AccessRules::default(),
            elsewhere,
        )
        .await;
    assert!(matches!(bad, Err(DeployError::Invalid(..))), "{bad:?}");
    assert_eq!(app.current().await.unwrap(), Some(v2.clone()));

    // A configuration object that does not match its digest is refused
    // whole, without showing what it holds.
    store
        .put(
            &format!("apps/default/shop/{}/d.config", v2.version).into(),
            b"URL=https://attacker.test secret\n".to_vec().into(),
        )
        .await
        .unwrap();
    let e = app.version(&v2.version).await.unwrap_err().to_string();
    assert!(e.contains("d.config (digest)"), "{e}");
    assert!(!e.contains("attacker"), "{e}");

    // The marker stays once set: a later version without rules, and a
    // rollback to it, keep it, so tools from before ADR 0013 cannot write
    // over them.
    let v3 = app
        .deploy(&rt, vec![("c".into(), counter_wasm().to_vec())])
        .await
        .unwrap();
    assert!(v3.marked);
    let raw = String::from_utf8(read("apps/default/shop/current".into()).await).unwrap();
    // Token 3 (ADR 0022): marked and rooted.
    assert_eq!(raw, format!("{} {} 3\n", v3.version, v3.seq));
}

/// A version's manifest that no node would read is refused before anything is written:
/// published, it would leave the app without a version that loads.
#[tokio::test(flavor = "multi_thread")]
async fn a_manifest_that_no_node_reads_is_never_written() {
    use futures_util::TryStreamExt as _;
    use wasmkeep_server::apps::Changes;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    let names = |from: usize, to: usize| -> std::collections::BTreeSet<String> {
        (from..to).map(|n| format!("N{n:0>99}")).collect()
    };
    let deploy = async |requires| {
        let changes = Changes {
            classes: Some(vec![("c".into(), counter_wasm().to_vec())]),
            requires: vec![("c".into(), requires)],
            ..Changes::default()
        };
        app.deploy_changes(&rt, changes).await
    };
    let keys = async || {
        let listed = store.list(None).map_ok(|o| o.location.to_string());
        listed.try_collect::<Vec<_>>().await.unwrap()
    };
    let refused = deploy(names(0, 11_000)).await.unwrap_err().to_string();
    assert!(refused.contains("1 MiB"), "{refused}");
    assert_eq!(keys().await, Vec::<String>::new());
    // One that a node reads, and then too many again.
    let first = deploy(names(0, 9_000)).await.unwrap().current;
    let before = keys().await;
    assert!(deploy(names(0, 11_000)).await.is_err());
    assert_eq!(keys().await, before);
    assert_eq!(app.current().await.unwrap(), Some(first));
}

/// ADR 0016: the names a class requires travel with its version, are kept
/// by a deploy that does not name them, removed with `CLASS=`, and listed
/// in what a deploy changed.
#[tokio::test(flavor = "multi_thread")]
async fn required_names_travel_with_deploys() {
    use std::collections::BTreeSet;
    use wasmkeep_server::apps::Changes;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    let names = |n: &[&str]| {
        n.iter()
            .map(|s| (*s).to_owned())
            .collect::<BTreeSet<String>>()
    };
    let v1 = app
        .deploy_changes(
            &rt,
            Changes {
                classes: Some(vec![("c".into(), counter_wasm().to_vec())]),
                requires: vec![("c".into(), names(&["TOKEN"]))],
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    assert!(
        v1.diff
            .lines()
            .contains(&"requires c: TOKEN now required".to_owned()),
        "{:?}",
        v1.diff.lines()
    );
    // Every deploy of this version marks the app (token 3 implies it, ADR
    // 0022): its nodes take their rules from deploys.
    assert!(v1.current.marked && v1.current.rooted);
    let read = |v: &str| {
        let (app, v) = (app.clone(), v.to_owned());
        async move { app.version(&v).await.unwrap().requires }
    };
    assert_eq!(
        read(&v1.current.version).await.get("c"),
        Some(&names(&["TOKEN"]))
    );
    // New code only: kept.
    let v2 = app
        .deploy_changes(
            &rt,
            Changes {
                classes: Some(vec![("c".into(), test_actor_wasm().to_vec())]),
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        read(&v2.current.version).await.get("c"),
        Some(&names(&["TOKEN"]))
    );
    // `c=` removes them.
    let v3 = app
        .deploy_changes(
            &rt,
            Changes {
                requires: vec![("c".into(), BTreeSet::new())],
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    assert!(read(&v3.current.version).await.is_empty());
    assert!(
        v3.diff
            .lines()
            .contains(&"requires c: TOKEN no longer required".to_owned())
    );
    // A class the version does not have.
    let refused = app
        .deploy_changes(
            &rt,
            Changes {
                requires: vec![("nope".into(), names(&["X"]))],
                ..Changes::default()
            },
        )
        .await;
    assert!(refused.is_err());
}

/// The note that rules now come with deploys is news only for an app
/// deployed before they did (a `current` with no third token): never for
/// a new app, and once.
#[tokio::test(flavor = "multi_thread")]
async fn only_an_app_from_before_deployed_rules_is_told_they_now_come_with_deploys() {
    use object_store::ObjectStoreExt as _;
    use wasmkeep_server::apps::Changes;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    let classes = |wasm: &[u8]| Changes {
        classes: Some(vec![("c".into(), wasm.to_vec())]),
        ..Changes::default()
    };
    let first = app
        .deploy_changes(&rt, classes(counter_wasm()))
        .await
        .unwrap();
    assert!(!first.newly_marked, "a new app");
    // `current` as a version before deployed rules wrote it.
    let unmarked = format!("{} {}\n", first.current.version, first.current.seq);
    store
        .put(
            &"apps/default/shop/current".into(),
            unmarked.into_bytes().into(),
        )
        .await
        .unwrap();
    let marking = app
        .deploy_changes(&rt, classes(test_actor_wasm()))
        .await
        .unwrap();
    assert!(marking.newly_marked, "an app deployed before rules were");
    let after = app
        .deploy_changes(&rt, classes(counter_wasm()))
        .await
        .unwrap();
    assert!(!after.newly_marked, "told once");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_deploy_changes_what_it_names_and_keeps_the_rest() {
    use object_store::ObjectStoreExt as _;
    use wasmkeep_server::apps::{Changes, DeployError};
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    let vars = |t: &str| Some(wasmkeep_server::env::parse(t).unwrap());
    let nothing = app
        .deploy_changes(
            &rt,
            Changes {
                access: vec![("c".into(), "existing".into())],
                ..Changes::default()
            },
        )
        .await;
    assert!(
        matches!(nothing, Err(DeployError::Nothing(_))),
        "{nothing:?}"
    );

    let v1 = app
        .deploy_changes(
            &rt,
            Changes {
                classes: Some(vec![
                    ("c".into(), counter_wasm().to_vec()),
                    ("d".into(), counter_wasm().to_vec()),
                ]),
                access: vec![("c".into(), "existing".into())],
                config: vec![("d".into(), vars("URL=one"))],
                requires: Vec::new(),
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    // A new app: rules came with deploys from its first one, nothing to
    // announce.
    assert!(!v1.newly_marked);
    // New code only, as a CI job would deploy it: rules and values kept.
    let v2 = app
        .deploy_changes(
            &rt,
            Changes {
                classes: Some(vec![
                    ("c".into(), test_actor_wasm().to_vec()),
                    ("d".into(), counter_wasm().to_vec()),
                ]),
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    assert!(!v2.newly_marked);
    assert_eq!(v2.diff.lines(), vec!["class c: new code".to_owned()]);
    let read = app.version(&v2.current.version).await.unwrap();
    assert_eq!(read.access.spec("c").as_deref(), Some("existing"));
    assert_eq!(read.config["d"]["URL"], "one");

    // Rules and values only: the components are copied inside the bucket.
    let v3 = app
        .deploy_changes(
            &rt,
            Changes {
                access: vec![("c".into(), "open".into()), ("d".into(), "internal".into())],
                config: vec![("d".into(), vars("URL=two\nMODE=x"))],
                requires: Vec::new(),
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        v3.diff.lines(),
        vec![
            "access c: existing -> open".to_owned(),
            "access d: open -> internal".to_owned(),
            "config d: MODE added".to_owned(),
            "config d: URL changed".to_owned(),
        ]
    );
    let read = app.version(&v3.current.version).await.unwrap();
    assert_eq!(read.access.spec("c"), None);
    assert_eq!(read.classes[0].1, test_actor_wasm(), "copied as it was");
    let copied = store
        .get(&format!("apps/default/shop/{}/c.wasm", v3.current.version).into())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(&copied[..], test_actor_wasm());
    // Removing a class's configuration; a rule for a class not there.
    let v4 = app
        .deploy_changes(
            &rt,
            Changes {
                config: vec![("d".into(), None)],
                requires: Vec::new(),
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    assert!(
        app.version(&v4.current.version)
            .await
            .unwrap()
            .config
            .is_empty()
    );
    let typo = app
        .deploy_changes(
            &rt,
            Changes {
                access: vec![("monitr".into(), "existing".into())],
                ..Changes::default()
            },
        )
        .await;
    assert!(matches!(typo, Err(DeployError::Invalid(..))), "{typo:?}");
    // Removing a class takes its rule with it.
    let v5 = app
        .deploy_changes(
            &rt,
            Changes {
                classes: Some(vec![("c".into(), test_actor_wasm().to_vec())]),
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        v5.diff.removed,
        vec![("d".to_owned(), Some("internal".to_owned()))]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rollback_that_reopens_a_class_needs_allow_reopen() {
    use wasmkeep_server::apps::{Changes, DeployError};
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    // Before rules existed (format 1), then the migration's rules deploy.
    app.deploy(&rt, vec![("c".into(), counter_wasm().to_vec())])
        .await
        .unwrap();
    let ruled = app
        .deploy_changes(
            &rt,
            Changes {
                access: vec![("c".into(), "existing:main".into())],
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    let refused = app.rollback(false).await;
    let Err(DeployError::Reopens(what)) = &refused else {
        panic!("{refused:?}");
    };
    assert_eq!(what, "c (existing:main -> open)");
    assert_eq!(app.current().await.unwrap(), Some(ruled.current.clone()));
    let back = app.rollback(true).await.unwrap();
    assert_eq!(
        back.diff.lines(),
        vec!["access c: existing:main -> open".to_owned()]
    );
    assert!(back.current.marked, "the marker stays");

    // Hardening, then rolling it back: refused too; tightening is not.
    let hard = app
        .deploy_changes(
            &rt,
            Changes {
                access: vec![("c".into(), "internal".into())],
                ..Changes::default()
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        app.rollback(false).await,
        Err(DeployError::Reopens(_))
    ));
    app.deploy_changes(
        &rt,
        Changes {
            access: vec![("c".into(), "existing:a,b".into())],
            ..Changes::default()
        },
    )
    .await
    .unwrap();
    // existing:a,b -> internal is stricter.
    let back = app.rollback(false).await.unwrap();
    assert_eq!(back.copy_of, Some(hard.current.version));
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_deploys_never_lose_a_rule() {
    use wasmkeep_server::apps::{Changes, DeployError};
    for round in 0..10 {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
        let rt = deploy_runtime();
        app.deploy(&rt, vec![("c".into(), counter_wasm().to_vec())])
            .await
            .unwrap();
        let rules = app.deploy_changes(
            &rt,
            Changes {
                access: vec![("c".into(), "existing".into())],
                ..Changes::default()
            },
        );
        let code = app.deploy_changes(
            &rt,
            Changes {
                classes: Some(vec![("c".into(), test_actor_wasm().to_vec())]),
                ..Changes::default()
            },
        );
        let (rules, code) = tokio::join!(rules, code);
        let ok = |r: &Result<_, DeployError>| match r {
            Ok(_) => true,
            Err(DeployError::Conflict) => false,
            Err(e) => panic!("round {round}: {e}"),
        };
        let current = app.current().await.unwrap().unwrap();
        let version = app.version(&current.version).await.unwrap();
        if ok(&rules) {
            assert_eq!(
                version.access.spec("c").as_deref(),
                Some("existing"),
                "round {round}: the rule was lost (code deployed: {})",
                ok(&code)
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_version_deployed_again_later_records_what_it_replaced() {
    // ADR 0013: X, then Y, then X again. The third is a new directory
    // whose `previous` is Y, so a rollback goes to Y, then to the first X.
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    let x = || vec![("c".to_owned(), counter_wasm().to_vec())];
    let y = || vec![("c".to_owned(), test_actor_wasm().to_vec())];
    let first = app.deploy(&rt, x()).await.unwrap();
    let mid = app.deploy(&rt, y()).await.unwrap();
    let again = app.deploy(&rt, x()).await.unwrap();
    assert_ne!(again.version, first.version, "the directory was reused");
    assert_eq!(
        app.manifest(&again.version).await.unwrap().previous,
        Some(mid.version.clone())
    );
    assert_eq!(
        app.deploy(&rt, x()).await.unwrap(),
        again,
        "current: a no-op"
    );
    assert_eq!(
        app.rollback(false).await.unwrap().copy_of,
        Some(mid.version)
    );
    assert_eq!(
        app.rollback(false).await.unwrap().copy_of,
        Some(first.version)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn deployed_rules_and_configuration_reach_nodes_started_without_any() {
    // ADR 0013: neither node is given rules or values. Class m is
    // deployed `existing` with a URL; v (open) creates m's actors.
    use std::collections::BTreeMap;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    let classes = || {
        vec![
            ("m".to_owned(), test_actor_wasm().to_vec()),
            ("v".to_owned(), test_actor_wasm().to_vec()),
        ]
    };
    let mut rules = wasmkeep_server::AccessRules::default();
    rules.set("m", wasmkeep_server::Access::Existing);
    let config = BTreeMap::from([(
        "m".to_owned(),
        wasmkeep_server::env::parse("URL=https://one.test").unwrap(),
    )]);
    app.deploy_version(&rt, classes(), &rules, config)
        .await
        .unwrap();
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let idle = Duration::from_millis(300);
    let follow = Duration::from_millis(100);
    let (a, a_service) = node_app("a", da.path(), &store, idle, follow).await;
    let (b, b_service) = node_app("b", db.path(), &store, idle, follow).await;
    settle().await;

    for node in [a.addr, b.addr] {
        let r = send_reachable(node, "GET", "/actor/m/nobody/inits", "").await;
        assert_eq!(r.status, 404, "{}", r.body);
        assert_eq!(upgrade_status_reachable(node, "/actor/m/nobody").await, 404);
    }
    let keys = bucket_keys(&store).await;
    assert!(
        !keys.iter().any(|k| k.contains("/m/")),
        "the bucket holds something for a name nobody created: {keys:?}"
    );

    let r = send_reachable(
        a.addr,
        "POST",
        "/actor/v/maker/call?to=m/made&path=%2Fdurable",
        "",
    )
    .await;
    assert_eq!((r.status, r.body.trim()), (200, "200:1"));
    for node in [a.addr, b.addr] {
        let r = send_reachable(node, "GET", "/actor/m/made/env?name=URL", "").await;
        assert_eq!(
            (r.status, r.body.trim()),
            (200, "https://one.test wasi=unset")
        );
    }

    // A rules-and-values deploy (same code) reaches both nodes.
    let mut rules = wasmkeep_server::AccessRules::default();
    rules.set("m", wasmkeep_server::Access::Internal);
    let config = BTreeMap::from([(
        "m".to_owned(),
        wasmkeep_server::env::parse("URL=https://two.test").unwrap(),
    )]);
    let v2 = app
        .deploy_version(&rt, classes(), &rules, config)
        .await
        .unwrap();
    runs_deploy(&a_service, v2.seq).await;
    runs_deploy(&b_service, v2.seq).await;
    for node in [a.addr, b.addr] {
        let r = send_reachable(node, "GET", "/actor/m/made/env?name=URL", "").await;
        assert_eq!(r.status, 403, "{}", r.body);
    }
    let r = send_reachable(
        a.addr,
        "POST",
        "/actor/v/maker/call?to=m/made&path=%2Fdurable",
        "",
    )
    .await;
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "200:2"),
        "calls still reach it"
    );
    let r = send_reachable(
        b.addr,
        "POST",
        "/actor/v/other/call?to=m/made&path=%2Fdurable",
        "",
    )
    .await;
    assert_eq!(
        (r.status, r.body.trim()),
        (200, "200:3"),
        "from either node"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_actor_never_runs_older_code_than_it_already_ran() {
    never_runs_older_code(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_deploy_sequence_that_failed_to_record_is_recorded_on_the_next_event() {
    // Recording the deploy sequence fails once: the next event must record
    // it, or a node on the older deploy later runs old code on this data.
    never_runs_older_code(true).await;
}

/// Copies every object of app `from` to app `to` (both `tenant/app`) in
/// the same bucket: an app deployed before a check refused it.
async fn copy_app(store: &Arc<dyn ObjectStore>, from: &str, to: &str) {
    for key in bucket_keys(store).await {
        if let Some(rest) = key.strip_prefix(&format!("apps/{from}/")) {
            object_store::ObjectStoreExt::copy(
                store.as_ref(),
                &object_store::path::Path::from(key.as_str()),
                &object_store::path::Path::from(format!("apps/{to}/{rest}")),
            )
            .await
            .unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn new_apps_need_tenant_and_app_names_of_the_class_grammar() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let rt = deploy_runtime();
    let code = || vec![("c".into(), counter_wasm().to_vec())];
    for (tenant, name) in [
        ("Acme", "shop"),
        ("acme", "Shop"),
        ("acme", "shop_1"),
        ("1acme", "shop"),
        ("acme", "-shop"),
        ("acme", &"s".repeat(65)),
    ] {
        let app = AppRef::new(Arc::clone(&store), "", tenant, name);
        let e = app.deploy(&rt, code()).await.unwrap_err().to_string();
        assert!(e.contains("[a-z][a-z0-9-]{0,63}"), "{tenant}/{name}: {e}");
        assert_eq!(app.current().await.unwrap(), None, "{tenant}/{name}");
    }
    assert!(bucket_keys(&store).await.is_empty(), "nothing was written");

    // An app that already has such a name keeps deploying and rolling back.
    AppRef::new(Arc::clone(&store), "", "default", "seed")
        .deploy(&rt, code())
        .await
        .unwrap();
    copy_app(&store, "default/seed", "Old_Tenant/My~App").await;
    let old = AppRef::new(Arc::clone(&store), "", "Old_Tenant", "My~App");
    let v2 = old
        .deploy_changes(&rt, changes(vec![("c".into(), test_actor_wasm().to_vec())]))
        .await
        .unwrap();
    assert_eq!(v2.current.seq, 2);
    assert_eq!(old.rollback(false).await.unwrap().current.seq, 3);

    // The longest valid names are fine.
    let long = "a".repeat(64);
    AppRef::new(Arc::clone(&store), "", &long, &long)
        .deploy(&rt, code())
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn apps_of_one_tenant_on_one_prefix_all_deploy() {
    // Each app's actor state has its own root (ADR 0022): a second and a
    // third app of a tenant deploy next to the first, and every `current`
    // is rooted (token 3).
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let rt = deploy_runtime();
    let code = || vec![("c".into(), counter_wasm().to_vec())];
    for name in ["shop", "admin", "blog"] {
        let d = AppRef::new(Arc::clone(&store), "", "acme", name)
            .deploy_changes(&rt, changes(code()))
            .await
            .unwrap();
        assert!(d.current.rooted && d.current.marked, "{name}");
    }
    let shop = AppRef::new(Arc::clone(&store), "", "acme", "shop");
    let again = shop
        .deploy_changes(&rt, changes(vec![("c".into(), test_actor_wasm().to_vec())]))
        .await
        .unwrap();
    assert_eq!(again.current.seq, 2);
    let back = shop.rollback(false).await.unwrap();
    assert!(back.current.rooted, "a rollback writes token 3 too");
    let current = shop.current().await.unwrap().unwrap();
    assert!(current.rooted);
}

fn changes(classes: Vec<(String, Vec<u8>)>) -> wasmkeep_server::apps::Changes {
    wasmkeep_server::apps::Changes {
        classes: Some(classes),
        ..Default::default()
    }
}

/// What `wasmkeep deploy` says comes from these: the version a deploy or
/// rollback replaced, and whether a deploy changed nothing (no new version,
/// no new `seq`, nothing written).
#[tokio::test(flavor = "multi_thread")]
async fn a_deploy_says_what_it_replaced_and_an_unchanged_one_writes_nothing() {
    use wasmkeep_server::apps::Changes;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    let classes = |wasm: &[u8]| Changes {
        classes: Some(vec![("c".into(), wasm.to_vec())]),
        ..Changes::default()
    };
    let first = app
        .deploy_changes(&rt, classes(counter_wasm()))
        .await
        .unwrap();
    assert_eq!(first.previous, None, "a first deploy replaces nothing");
    assert!(!first.unchanged);
    let v1 = first.current.clone();

    let keys = bucket_keys(&store).await;
    let again = app
        .deploy_changes(&rt, classes(counter_wasm()))
        .await
        .unwrap();
    assert!(again.unchanged, "the same classes again");
    assert_eq!(again.current, v1, "no new version and no new seq");
    assert_eq!(again.previous.as_deref(), Some(v1.version.as_str()));
    assert_eq!(
        bucket_keys(&store).await,
        keys,
        "an unchanged deploy writes nothing"
    );

    let second = app
        .deploy_changes(&rt, classes(test_actor_wasm()))
        .await
        .unwrap();
    assert!(!second.unchanged);
    assert_eq!(second.previous.as_deref(), Some(v1.version.as_str()));
    assert_eq!(second.current.seq, 2);

    let back = app.rollback(false).await.unwrap();
    assert!(!back.unchanged);
    assert_eq!(
        back.previous.as_deref(),
        Some(second.current.version.as_str()),
        "a rollback says what it rolled back from"
    );
    assert_eq!((back.copy_of, back.current.seq), (Some(v1.version), 3));
}

/// A deploy whose components take seconds to compile (a JavaScript engine
/// inside, simulated by the follower's slow-compile hook) holds back no
/// event and no lease renewal while the node follows it: the follower
/// compiles off the async runtime. One runtime worker, so a compile on it
/// would stall everything; the 3 s lease would lapse within it. The compile is
/// far longer than a busy runner stands still: an event it held back takes about
/// as long as it does, one that a stop held back does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_slow_compile_holds_back_no_event_and_no_lease() {
    use wasmkeep_server::apps::Changes;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    let classes = |names: &[&str]| Changes {
        classes: Some(
            names
                .iter()
                .map(|n| ((*n).to_owned(), test_actor_wasm().to_vec()))
                .collect(),
        ),
        ..Changes::default()
    };
    app.deploy_changes(&rt, classes(&["t"])).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (node, service) = node_app(
        "a",
        dir.path(),
        &store,
        Duration::from_secs(30),
        Duration::from_millis(100),
    )
    .await;
    let r = send_runnable(node.addr, "POST", "/actor/t/x/plain", "").await;
    assert_eq!(r.status, 200, "{}", r.body);

    let compile = Duration::from_secs(6);
    let _slow = wasmkeep_server::apps::slow_follower_compiles("default/shop", compile);
    // The lease is read from a thread of its own, every 20 ms: the
    // runtime may be the one held back.
    let watching = Arc::new(AtomicBool::new(true));
    let lapsed = std::thread::spawn({
        let (service, watching) = (service.clone(), Arc::clone(&watching));
        move || {
            let mut lapsed = 0;
            while watching.load(Ordering::SeqCst) {
                if !service.lease_valid_now() {
                    lapsed += 1;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            lapsed
        }
    });
    let done = app.deploy_changes(&rt, classes(&["t", "u"])).await.unwrap();
    let started = std::time::Instant::now();
    let (mut slowest, mut events) = (Duration::ZERO, 0);
    while service.deploy_seq() < done.current.seq {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the node never followed the deploy"
        );
        let sent = std::time::Instant::now();
        let r = send(node.addr, "GET", "/actor/t/x/plain", "").await;
        assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
        slowest = slowest.max(sent.elapsed());
        events += 1;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    watching.store(false, Ordering::SeqCst);
    let lapsed = lapsed.join().unwrap();
    assert!(started.elapsed() >= compile, "the compile was not slow");
    assert!(events >= 10, "events kept running: {events}");
    assert!(
        slowest < compile / 2,
        "an event waited for the compile: {slowest:?}"
    );
    assert_eq!(lapsed, 0, "the node lease lapsed during the compile");
    let r = send(node.addr, "POST", "/actor/u/y/plain", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "1"), "{}", r.body);
}

/// What happens right after the next successful write of the app's
/// `current` once armed: `delete` writes the tombstone (`app delete`
/// landing while a rollback switches `current`); `fail_tombstone` makes
/// every later read of the tombstone fail (`tombstone_gets` counts them).
#[derive(Debug, Default)]
struct AtSwap {
    deny_end: Option<bool>,
    lose_answer: bool,
    repeat_secret: Option<bool>,
    replace_secret: bool,
    repeat_intent: bool,
    recreate_at_switch: bool,
    refuse: Option<&'static str>,
    switches: Option<tokio::sync::Barrier>,
    old_tombstone: bool,
    /// An actor of the app is there from when the deploy's intent is recorded.
    actor_at_intent: bool,
    inner: InMemory,
    delete: AtomicBool,
    fail_tombstone: AtomicBool,
    failing: AtomicBool,
    tombstone_gets: AtomicUsize,
}
impl std::fmt::Display for AtSwap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "deleted-at-swap")
    }
}
#[async_trait::async_trait]
impl ObjectStore for AtSwap {
    async fn put_opts(
        &self,
        p: &object_store::path::Path,
        b: object_store::PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        use object_store::ObjectStoreExt as _;
        if self.refuse == Some("put") && p.as_ref() == "apps/default/shop/recreated"
            || self.refuse == Some("marker") && p.as_ref() == "apps/default/shop/changed"
            || self.recreate_at_switch
                && self.failing.load(Ordering::SeqCst)
                && p.as_ref().ends_with("/manifest")
        {
            return Err(provider_error());
        }
        if p.as_ref().starts_with("changes/") {
            assert_eq!(o.mode, object_store::PutMode::Create);
            if self.deny_end == Some(p.as_ref().ends_with(".end")) {
                return Err(object_store::Error::PermissionDenied {
                    path: p.to_string(),
                    source: "planted-provider-token".into(),
                });
            }
        }
        if p.as_ref() == "apps/default/shop/current"
            && let Some(both) = &self.switches
        {
            both.wait().await;
        }
        let put = self.inner.put_opts(p, b, o).await?;
        if self.actor_at_intent && p.as_ref().starts_with("changes/") {
            let owner = "state/default/shop/owners/c/x".into();
            self.inner.put(&owner, "x".into()).await?;
        }
        if self.repeat_intent && p.as_ref().starts_with("changes/") && !p.as_ref().ends_with(".end")
        {
            return Err(object_store::Error::AlreadyExists {
                path: p.to_string(),
                source: "resent after a lost reply".into(),
            });
        }
        if self.recreate_at_switch && p.as_ref() == "apps/default/shop/current" {
            self.inner
                .put(&"apps/default/shop/recreated".into(), "again".into())
                .await?;
            self.failing.store(true, Ordering::SeqCst);
        }
        if let Some(read_fails) = self.repeat_secret
            && p.as_ref() == "apps/default/shop/secrets/current"
        {
            if self.replace_secret {
                self.inner.put(p, "0000000000000002\n".into()).await?;
            }
            self.failing.store(read_fails, Ordering::SeqCst);
            return Err(object_store::Error::Precondition {
                path: p.to_string(),
                source: "resent after a lost reply".into(),
            });
        }
        if self.lose_answer && p.as_ref() == "apps/default/shop/current" {
            self.failing.store(true, Ordering::SeqCst);
            return Err(object_store::Error::Generic {
                store: "test",
                source: "planted-provider-token".into(),
            });
        }
        if p.as_ref() == "apps/default/shop/current"
            && self.fail_tombstone.swap(false, Ordering::SeqCst)
        {
            self.failing.store(true, Ordering::SeqCst);
        }
        if p.as_ref() == "apps/default/shop/current" && self.delete.swap(false, Ordering::SeqCst) {
            self.inner
                .put(
                    &"apps/default/shop/deleted".into(),
                    b"deleted by a test".to_vec().into(),
                )
                .await?;
        }
        Ok(put)
    }
    async fn put_multipart_opts(
        &self,
        p: &object_store::path::Path,
        o: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(
        &self,
        p: &object_store::path::Path,
        o: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if p.as_ref() == "apps/default/shop/deleted" && o.head && self.refuse == Some("head") {
            return Err(provider_error());
        }
        if p.as_ref() == "apps/default/shop/deleted"
            && self.failing.load(Ordering::SeqCst)
            && !self.recreate_at_switch
        {
            self.tombstone_gets.fetch_add(1, Ordering::SeqCst);
            return Err(object_store::Error::Generic {
                store: "test",
                source: "tombstone read refused".into(),
            });
        }
        if self.failing.load(Ordering::SeqCst)
            && ((self.lose_answer && p.as_ref() == "apps/default/shop/current")
                || (self.repeat_secret.is_some()
                    && p.as_ref() == "apps/default/shop/secrets/current"))
        {
            return Err(object_store::Error::Generic {
                store: "test",
                source: "planted-provider-token".into(),
            });
        }
        let mut got = self.inner.get_opts(p, o).await?;
        // The whole delete was long ago: its tombstone, and its last round of deletes.
        let delete = ["apps/default/shop/deleted", "probe/delete/default/shop"];
        if self.old_tombstone && delete.contains(&p.as_ref()) {
            got.meta.last_modified -= Duration::from_secs(120);
        }
        Ok(got)
    }
    fn delete_stream(
        &self,
        p: futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        if self.refuse == Some("delete") {
            return Box::pin(futures_util::stream::once(async { Err(provider_error()) }));
        }
        self.inner.delete_stream(p)
    }
    fn list(
        &self,
        p: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        if self.refuse == Some("list") {
            return Box::pin(futures_util::stream::once(async { Err(provider_error()) }));
        }
        self.inner.list(p)
    }
    async fn list_with_delimiter(
        &self,
        p: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(
        &self,
        a: &object_store::path::Path,
        b: &object_store::path::Path,
        o: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        if self.refuse == Some("copy") {
            return Err(provider_error());
        }
        self.inner.copy_opts(a, b, o).await
    }
}

fn provider_error() -> object_store::Error {
    object_store::Error::Generic {
        store: "test",
        source: "planted-provider-token".into(),
    }
}

/// A rollback racing `app delete` (ADR 0028) is refused as a deploy is:
/// its `current` may land after the tombstone, and it never reports a
/// deleted app rolled back.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollback_racing_app_delete_is_refused() {
    use wasmkeep_server::apps::{Changes, DeployError};
    let racing = Arc::new(AtSwap::default());
    let store: Arc<dyn ObjectStore> = racing.clone();
    let app = AppRef::new(store, "", "default", "shop");
    let rt = deploy_runtime();
    app.deploy(&rt, vec![("c".into(), counter_wasm().to_vec())])
        .await
        .unwrap();
    app.deploy_changes(
        &rt,
        Changes {
            access: vec![("c".into(), "internal".into())],
            ..Changes::default()
        },
    )
    .await
    .unwrap();
    racing.delete.store(true, Ordering::SeqCst);
    let rolled = app.rollback(true).await;
    assert!(
        !racing.delete.load(Ordering::SeqCst),
        "the swap was reached"
    );
    assert!(
        matches!(&rolled, Err(DeployError::Refused(why)) if why.contains("deleted while")),
        "{rolled:?}"
    );
}

/// A rollback whose `current` was switched, but whose check for a delete
/// made meanwhile cannot read the tombstone: it retries, then says the
/// switch happened and not to roll back again (a second rollback would go
/// one more version back).
#[tokio::test(flavor = "multi_thread")]
async fn a_rollback_that_cannot_check_for_a_delete_says_it_switched() {
    use wasmkeep_server::apps::Changes;
    let bucket = Arc::new(AtSwap::default());
    let store: Arc<dyn ObjectStore> = bucket.clone();
    let app = AppRef::new(store, "", "default", "shop");
    let rt = deploy_runtime();
    let first = app
        .deploy(&rt, vec![("c".into(), counter_wasm().to_vec())])
        .await
        .unwrap();
    app.deploy_changes(
        &rt,
        Changes {
            access: vec![("c".into(), "internal".into())],
            ..Changes::default()
        },
    )
    .await
    .unwrap();
    bucket.fail_tombstone.store(true, Ordering::SeqCst);
    let e = app.rollback(true).await.unwrap_err().to_string();
    assert!(
        bucket.tombstone_gets.load(Ordering::SeqCst) >= 3,
        "retried: {}",
        bucket.tombstone_gets.load(Ordering::SeqCst)
    );
    let content = app.manifest(&first.version).await.unwrap();
    assert!(e.contains("(seq 3)"), "{e}");
    assert!(e.contains("do not run the rollback again"), "{e}");
    bucket.failing.store(false, Ordering::SeqCst);
    let now = app.current().await.unwrap().unwrap();
    assert!(e.contains(&format!("switched to {}", now.version)), "{e}");
    assert_eq!(now.seq, 3);
    assert_eq!(app.manifest(&now.version).await.unwrap(), content);
}

/// A local marker this node cannot read while it follows deploys: the app
/// is not stopped and its files stay; after a few failed checks in a row
/// the node is not ready, and ready again once the marker reads.
#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_local_marker_keeps_the_app_and_makes_the_node_not_ready() {
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    app.deploy(&rt, vec![("c".into(), counter_wasm().to_vec())])
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (watched, reads, _) = super::change_marker::Watched::over(&store);
    let (_a, service) = node_app(
        "a",
        dir.path(),
        &watched,
        Duration::from_secs(30),
        Duration::from_millis(100),
    )
    .await;
    let wait_for = |want: Option<&'static str>| {
        let service = service.clone();
        async move {
            let started = std::time::Instant::now();
            while service.not_ready() != want {
                assert!(
                    started.elapsed() < Duration::from_secs(15),
                    "readiness stayed {:?}",
                    service.not_ready()
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    };
    wait_for(None).await;
    // Finish the initial full read before changing either marker, so it
    // cannot incidentally discover the synthetic recreation below.
    tokio::time::timeout(Duration::from_secs(15), async {
        while super::change_marker::reads_of(&reads, "changed") < 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the deploy follower never completed its initial full read");
    // As after a `--recreate`: the local copy first, then the bucket's.
    let local = service.local_app_dir().to_path_buf();
    std::fs::create_dir_all(&local).unwrap();
    std::fs::write(local.join(".recreated"), b"r1").unwrap();
    store
        .put(&"apps/default/shop/recreated".into(), b"r1".to_vec().into())
        .await
        .unwrap();
    std::fs::write(local.join("kept"), b"state").unwrap();
    std::fs::remove_file(local.join(".recreated")).unwrap();
    std::fs::create_dir(local.join(".recreated")).unwrap();
    // A recreate announces its changed key. Do so after making the local
    // marker unreadable, so the follower cannot consume the announcement
    // while that marker still reads successfully.
    app.announce_change().await.unwrap();
    wait_for(Some("cannot apply the deployed version")).await;
    assert_eq!(std::fs::read(local.join("kept")).unwrap(), b"state");
    std::fs::remove_dir(local.join(".recreated")).unwrap();
    std::fs::write(local.join(".recreated"), b"r1").unwrap();
    wait_for(None).await;
    assert_eq!(std::fs::read(local.join("kept")).unwrap(), b"state");
}

/// A current version whose manifest is gone from the bucket (#578): its
/// node goes on serving it; no deploy and no rollback can start from it. A
/// deploy that gives the whole version takes its place: the app keeps its
/// actors, and the node follows. It is refused while it leaves unsaid a
/// class's rule or a part the app is known to have had, by a `wasmkeep`
/// older than the app's floor, and over a manifest that is there.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_current_version_is_replaced_and_the_actors_kept() {
    use object_store::ObjectStoreExt as _;
    use wasmkeep_server::apps::{Changes, DeployError};
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    let vars = |text: &str| Some(wasmkeep_server::env::parse(text).unwrap());
    let given = |classes: &[&str]| Changes {
        classes: Some(
            classes
                .iter()
                .map(|c| ((*c).to_owned(), counter_wasm().to_vec()))
                .collect(),
        ),
        ..Changes::default()
    };
    let first = app
        .deploy_changes(
            &rt,
            Changes {
                access: vec![("d".into(), "internal".into())],
                config: vec![("d".into(), vars("A=1"))],
                ..given(&["c", "d"])
            },
        )
        .await
        .unwrap()
        .current;
    let dir = tempfile::tempdir().unwrap();
    let (a, service) = node_app(
        "a",
        dir.path(),
        &store,
        Duration::from_secs(30),
        Duration::from_millis(100),
    )
    .await;
    settle().await;
    let count = |want: &'static str| async move {
        let r = send(a.addr, "POST", "/actor/c/x", "").await;
        assert_eq!((r.status, r.body.trim()), (200, want), "{}", r.body);
    };
    count("1").await;
    let key = |file: &str| {
        object_store::path::Path::from(format!("apps/default/shop/{}/{file}", first.version))
    };
    let lost = |changes: Changes, without: &[&str]| Changes {
        replace_lost: Some(without.iter().map(|s| (*s).to_owned()).collect()),
        ..changes
    };
    let ruled = |classes: &[&str]| Changes {
        access: classes
            .iter()
            .map(|c| {
                (
                    (*c).to_owned(),
                    if *c == "d" { "internal" } else { "open" }.to_owned(),
                )
            })
            .collect(),
        ..given(classes)
    };
    let refused = |done: Result<wasmkeep_server::apps::Deployed, DeployError>, why: &str| {
        let e = done.unwrap_err().to_string();
        assert!(e.contains(why), "{why}: {e}");
    };
    // Not while it can be read, nor while its manifest is there and cannot.
    refused(
        app.deploy_changes(&rt, lost(ruled(&["c", "d"]), &[])).await,
        "is not lost",
    );
    let manifest = store.get(&key("manifest")).await.unwrap();
    let manifest = manifest.bytes().await.unwrap();
    let put = |bytes: bytes::Bytes| {
        let (store, key) = (Arc::clone(&store), key("manifest"));
        async move { store.put(&key, bytes.into()).await }
    };
    put(bytes::Bytes::from_static(b"wasmkeep-manifest 99\n"))
        .await
        .unwrap();
    refused(
        app.deploy_changes(&rt, lost(ruled(&["c", "d"]), &[])).await,
        "unreadable",
    );
    // A configuration it names gone is a loss too, and so is the manifest.
    put(manifest.clone()).await.unwrap();
    let config = store.get(&key("d.config")).await.unwrap();
    let config = config.bytes().await.unwrap();
    store.delete(&key("d.config")).await.unwrap();
    refused(
        app.deploy_changes(&rt, ruled(&["c", "d"])).await,
        "--replace-lost-version",
    );
    store.put(&key("d.config"), config.into()).await.unwrap();
    store.delete(&key("manifest")).await.unwrap();
    refused(
        app.deploy_changes(&rt, ruled(&["c", "d"])).await,
        "--replace-lost-version",
    );
    refused(app.rollback(true).await, "--replace-lost-version");
    // The node serves what it runs.
    count("2").await;
    assert_eq!(service.not_ready(), None);

    // Said whole, or not at all.
    refused(
        app.deploy_changes(&rt, lost(given(&["c", "d"]), &[])).await,
        "access rule for each class",
    );
    refused(
        app.deploy_changes(&rt, lost(ruled(&["d"]), &[])).await,
        "does not give: c, d.config",
    );
    let floor = app
        .readers()
        .await
        .unwrap()
        .floor()
        .clone()
        .unwrap()
        .unwrap();
    let older = app.clone().as_version(floor.previous().unwrap());
    let whole = || {
        lost(
            Changes {
                config: vec![("d".into(), vars("A=2"))],
                ..ruled(&["c", "d"])
            },
            &[],
        )
    };
    refused(older.deploy_changes(&rt, whole()).await, "older than");
    assert_eq!(app.current().await.unwrap(), Some(first.clone()));
    // A pass beside it plans nothing: what it would keep is not known.
    let before = bucket_keys(&store).await;
    let _ = app
        .collect_versions(wasmkeep_server::apps::KEEP_PREVIOUS, Duration::ZERO)
        .await;
    assert_eq!(bucket_keys(&store).await, before);

    let mut said = Vec::new();
    let done = app
        .deploy_changes_with(&rt, whole(), |diff| {
            said = diff.lost.clone();
            true
        })
        .await
        .unwrap();
    assert!(said[0].contains("rate limits"), "{said:?}");
    assert_eq!(said.len(), 1, "no assets in the bucket: {said:?}");
    // What was left of the lost version is gone.
    let left = bucket_keys(&store).await;
    assert!(!left.iter().any(|k| k.contains(&first.version)), "{left:?}");
    assert_eq!(done.current.seq, first.seq + 1);
    assert_eq!(done.previous, Some(first.version.clone()));
    let written = app.manifest(&done.current.version).await.unwrap();
    assert_eq!(written.previous, None);
    runs_deploy(&service, done.current.seq).await;
    count("3").await;
    let r = send(a.addr, "POST", "/actor/d/x", "").await;
    assert_ne!(r.status, 200, "the rule given is in force: {}", r.body);
    // Nothing before it to go back to, until the next deploy.
    assert!(matches!(
        app.rollback(true).await,
        Err(DeployError::Nothing(_))
    ));
    app.deploy_changes(&rt, given(&["c"])).await.unwrap();
    let back = app.rollback(true).await.unwrap();
    assert_eq!(back.copy_of, Some(done.current.version));
    // A class left out by name; its actor stays in the bucket.
    let now = app.current().await.unwrap().unwrap();
    let key = format!("apps/default/shop/{}/manifest", now.version);
    store.delete(&key.into()).await.unwrap();
    let left = app.deploy_changes(&rt, lost(ruled(&["d"]), &["c"])).await;
    refused(left, "does not give: d.config");
    let without = lost(
        Changes {
            config: vec![("d".into(), None)],
            ..ruled(&["d"])
        },
        &["c"],
    );
    let left = app.deploy_changes(&rt, without).await.unwrap();
    runs_deploy(&service, left.current.seq).await;
    assert_eq!(send(a.addr, "POST", "/actor/c/x", "").await.status, 404);
}

/// The whole directory of the current version is gone: a class is still
/// known from the ownership records of its actors. And the flag is refused
/// on an app without a current version (a mistyped prefix looks like one).
/// Static assets the bucket holds, and the deploy does not give, are told
/// before the switch.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_version_is_known_from_its_actors_alone() {
    use object_store::ObjectStoreExt as _;
    use wasmkeep_server::apps::{Changes, DeployError};
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    let give = |class: &str, without: &[&str]| Changes {
        classes: Some(vec![(class.to_owned(), counter_wasm().to_vec())]),
        access: vec![(class.to_owned(), "open".to_owned())],
        replace_lost: Some(without.iter().map(|s| (*s).to_owned()).collect()),
        ..Changes::default()
    };
    let e = app.deploy_changes(&rt, give("d", &[])).await.unwrap_err();
    assert!(e.to_string().contains("no current version"), "{e}");
    assert!(bucket_keys(&store).await.is_empty());

    let first = app
        .deploy(&rt, vec![("c".into(), counter_wasm().to_vec())])
        .await
        .unwrap();
    for key in bucket_keys(&store).await {
        if key.contains(&first.version) {
            store.delete(&key.into()).await.unwrap();
        }
    }
    let root = wasmkeep_cluster::state_root::StateRoot::new("", "default", "shop");
    let record = root.bucket_key(wasmkeep_cluster::state_root::Family::Owners, "c/x");
    store
        .put(&record.into(), b"x".to_vec().into())
        .await
        .unwrap();
    let index = format!("apps/default/shop/_assets/index/{}", "a".repeat(64));
    store
        .put(&index.into(), b"x".to_vec().into())
        .await
        .unwrap();
    let e = app.deploy_changes(&rt, give("d", &[])).await.unwrap_err();
    assert!(e.to_string().contains("does not give: c."), "{e}");
    let mut said = Vec::new();
    let stopped = app
        .deploy_changes_with(&rt, give("d", &["c"]), |diff| {
            said = diff.lost.clone();
            false
        })
        .await;
    assert!(matches!(stopped, Err(DeployError::Stopped)), "{stopped:?}");
    assert!(said[1].contains("--assets"), "{said:?}");
    // A class with the shards of a map: whether one was held is lost too.
    let mut changes = give("d", &["c"]);
    changes.classes = Some(vec![("d".into(), with_shards(counter_wasm()))]);
    let stopped = app
        .deploy_changes_with(&rt, changes, |diff| {
            said = diff.lost.clone();
            false
        })
        .await;
    assert!(matches!(stopped, Err(DeployError::Stopped)), "{stopped:?}");
    assert!(said[2].contains("sharded maps of d were held"), "{said:?}");
    assert_eq!(app.current().await.unwrap(), Some(first));
}

/// The component, with what one that has the shards of a map has in it.
fn with_shards(wasm: &[u8]) -> Vec<u8> {
    let name = b"wasmkeep_shard_ranges";
    let len = u8::try_from(name.len()).unwrap();
    [wasm, &[0, len + 1, len], name].concat()
}

/// Only a configuration of the current version is gone, and its manifest
/// reads: the deploy starts from it. Its rules, required names, idle limits
/// and rate limits are kept, or shown as changed; the configuration is asked
/// for again. The same one repairs the version; another makes the next one,
/// from which a rollback goes past the lost version.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_configuration_is_given_again_and_the_rest_kept() {
    use object_store::ObjectStoreExt as _;
    use wasmkeep_server::apps::{Changes, DeployError};
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    let vars = |text: &str| Some(wasmkeep_server::env::parse(text).unwrap());
    let before = app
        .deploy(&rt, vec![("c".into(), counter_wasm().to_vec())])
        .await
        .unwrap();
    let limits = wasmkeep_server::apps::limits::Policies::from([(
        "api".to_owned(),
        wasmkeep_server::apps::limits::Policy::parse("/*", "ip", None, "5/s", 10).unwrap(),
    )]);
    let first = app
        .deploy_changes(
            &rt,
            Changes {
                classes: Some(vec![
                    ("c".into(), counter_wasm().to_vec()),
                    ("d".into(), counter_wasm().to_vec()),
                ]),
                access: vec![("c".into(), "internal".into())],
                config: vec![("c".into(), vars("A=1")), ("d".into(), vars("B=1"))],
                requires: vec![("c".into(), ["TOKEN".to_owned()].into())],
                expire: vec![("d".into(), Some(7200))],
                limits: Some(limits),
                ..Changes::default()
            },
        )
        .await
        .unwrap()
        .current;
    let was = app.manifest(&first.version).await.unwrap();
    let lose = || async {
        let key = format!("apps/default/shop/{}/c.config", first.version);
        store.delete(&key.into()).await.unwrap();
    };
    let replace =
        |config: Vec<(String, Option<wasmkeep_server::env::Vars>)>, without: &[&str]| Changes {
            config,
            replace_lost: Some(without.iter().map(|s| (*s).to_owned()).collect()),
            ..Changes::default()
        };
    lose().await;
    let e = app
        .deploy_changes(&rt, Changes::default())
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("has lost the configuration of c"), "{e}");
    let e = app
        .deploy_changes(&rt, replace(vec![], &[]))
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("the configuration of c is lost"), "{e}");
    // Whether maps of the class were held is lost with it, if it can have any (the
    // class that is kept below has none, and nothing is said of it).
    let mut said = Vec::new();
    let given = Changes {
        classes: Some(vec![("c".into(), with_shards(counter_wasm()))]),
        ..replace(vec![("c".into(), vars("A=1"))], &[])
    };
    let stopped = app
        .deploy_changes_with(&rt, given, |diff| {
            said = diff.lost.clone();
            false
        })
        .await;
    assert!(matches!(stopped, Err(DeployError::Stopped)), "{stopped:?}");
    assert!(
        matches!(&said[..], [line] if line.contains("sharded maps of c were held")),
        "{said:?}"
    );
    // The same again: the version is repaired, and stays.
    let same = app
        .deploy_changes(&rt, replace(vec![("c".into(), vars("A=1"))], &[]))
        .await
        .unwrap();
    assert!(same.unchanged && same.current == first);
    assert_eq!(app.deployed_config("c").await.unwrap(), vars("A=1"));

    lose().await;
    let next = app
        .deploy_changes(&rt, replace(vec![("c".into(), vars("A=2"))], &[]))
        .await
        .unwrap();
    assert!(next.diff.lost.is_empty(), "{:?}", next.diff.lost);
    assert!(next.diff.limits.is_empty() && next.diff.rules.is_empty());
    assert!(next.diff.requires.is_empty() && next.diff.expire.is_empty());
    let now = app.manifest(&next.current.version).await.unwrap();
    assert_eq!(
        (
            &now.classes,
            &now.access,
            &now.requires,
            &now.expire,
            &now.limits
        ),
        (
            &was.classes,
            &was.access,
            &was.requires,
            &was.expire,
            &was.limits
        )
    );
    assert_eq!(now.config["d"], was.config["d"]);
    assert_ne!(now.config["c"], was.config["c"]);
    assert_eq!(now.previous, Some(before.version.clone()));
    assert_eq!(
        app.rollback(true).await.unwrap().copy_of,
        Some(before.version)
    );
}

mod changes_recorded {
    use super::*;
    use futures_util::TryStreamExt as _;
    use object_store::ObjectStoreExt as _;
    use wasmkeep_cli::changes::{Change, Operation};
    use wasmkeep_server::apps::{DeleteApp, Deployed, delete_app};

    async fn publish(
        bucket: &Arc<dyn ObjectStore>,
        body: &[u8],
        recreate: bool,
        accept: bool,
    ) -> Result<Deployed, String> {
        let op = if recreate {
            Operation::Recreate
        } else {
            Operation::Deploy
        };
        let change = Change::new(bucket, "", Some(("default", "shop")), op, Some("release"));
        let app = AppRef::new(bucket.clone(), "", "default", "shop")
            .for_operator(change.clone(), recreate);
        let result = app
            .deploy_changes_with(&deploy_runtime(), assets::changes(body), |_| accept)
            .await
            .map_err(Into::into);
        change.finish(&result).await;
        result.map_err(|e| e.to_string())
    }

    async fn lines(bucket: &Arc<dyn ObjectStore>) -> Vec<String> {
        let mut listed = bucket.list(Some(&"changes/default/shop".into()));
        let mut records = Vec::new();
        while let Some(key) = listed.try_next().await.unwrap() {
            let body = bucket
                .get(&key.location)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            let text = String::from_utf8(body.to_vec()).unwrap();
            assert!(!text.contains("planted-provider-token"));
            records.push(text);
        }
        records.sort();
        records
    }

    async fn snapshot(
        bucket: &Arc<dyn ObjectStore>,
    ) -> std::collections::BTreeMap<String, Vec<u8>> {
        let mut all = std::collections::BTreeMap::new();
        let mut listed = bucket.list(None);
        while let Some(key) = listed.try_next().await.unwrap() {
            let bytes = bucket
                .get(&key.location)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            all.insert(key.location.to_string(), bytes.to_vec());
        }
        all
    }

    fn peer_held() -> wasmkeep_server::apps::Changes {
        let mut next = changes(vec![("counter".into(), counter_wasm().to_vec())]);
        next.writes = vec![("counter".into(), wasmkeep_server::apps::Writes::PeerHeld)];
        next
    }

    const HEADS: &str = "formats/default/shop/recorded-head";

    #[tokio::test]
    async fn a_deploy_checks_the_writer_again_after_confirmation() {
        use futures_util::FutureExt as _;
        use wasmkeep_cluster::app_format::floor;
        let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
        let next = this.next();
        for recreate in [true, false] {
            let bucket: Arc<dyn ObjectStore> = Arc::new(AtSwap {
                old_tombstone: true,
                ..Default::default()
            });
            let app = AppRef::new(bucket.clone(), "", "default", "shop");
            if recreate {
                app.write_tombstone("again").await.unwrap();
            } else {
                publish(&bucket, b"first", false, true).await.unwrap();
            }
            let op = if recreate {
                Operation::Recreate
            } else {
                Operation::Deploy
            };
            let change = Change::new(&bucket, "", Some(("default", "shop")), op, None);
            let app = app.for_operator(change, recreate);
            let mut expected = snapshot(&bucket).await;
            let key = "formats/default/shop/floor";
            expected.insert(key.into(), floor::encode(next));
            let result = app
                .deploy_changes_with(&deploy_runtime(), assets::changes(b"next"), |_| {
                    bucket
                        .put(&key.into(), floor::encode(next).into())
                        .now_or_never()
                        .unwrap()
                        .unwrap();
                    true
                })
                .await;
            let why = app.check_writer().await.unwrap_err().to_string();
            assert_eq!(result.unwrap_err().to_string(), why);
            assert_eq!(snapshot(&bucket).await, expected);
        }
    }

    #[tokio::test]
    async fn an_unchanged_deploy_checks_only_the_writer_before_repair() {
        let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let app = AppRef::new(bucket.clone(), "", "default", "shop");
        let rt = deploy_runtime();
        let first = app.deploy_changes(&rt, peer_held()).await.unwrap();
        let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
        let now = super::super::now_ms();
        // The running app already has a node without the witness word.
        let node =
            format!("wasmkeep-node 3\nlive test\n{now}\nn\nhttp://n\n{this}.0\ndefault/shop\n");
        bucket.put(&"nodes/n".into(), node.into()).await.unwrap();
        let key = format!("apps/default/shop/{}/counter.wasm", first.current.version);
        bucket.delete(&key.clone().into()).await.unwrap();
        let before = snapshot(&bucket).await;
        let older = app.clone().as_version(this.previous().unwrap());
        let why = older.check_writer().await.unwrap_err().to_string();
        let result = older.deploy_changes(&rt, peer_held()).await;
        assert_eq!(result.unwrap_err().to_string(), why);
        assert_eq!(snapshot(&bucket).await, before);
        assert!(
            app.deploy_changes(&rt, peer_held())
                .await
                .unwrap()
                .unchanged
        );
        assert!(snapshot(&bucket).await.contains_key(&key));
    }

    /// The first deploy of an app judges a `peer-held` class by the records that the app gets
    /// from it, which carry a head at a floor from which nodes go by them (ADR 0068, section
    /// 7). An app that is there is judged by what it has. A refusal, as a plan that is
    /// declined, writes nothing.
    #[tokio::test]
    async fn a_first_deploy_is_judged_by_the_records_that_it_gives_the_app() {
        use wasmkeep_cluster::app_format::floor;
        use wasmkeep_server::apps::DeployError;
        let since = wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;
        let below = since.previous().unwrap();
        let node = |served: &str, version: String, words: &str| {
            let now = super::super::now_ms();
            format!(
                "wasmkeep-node 3\nlive test\n{now}\nn\nhttp://10.0.0.9:8080\n{version}\n{served}\n\n\n\
                 serving\nsecrets\ntake front handoff ends flush rate_limits assets blobs apart \
                 recorded-head{words}\n"
            )
        };
        let own = |words| node("default/shop", format!("{since}.0"), words);
        let enable = Some("app format --enable");
        // The writer, the floor that is there, what else is, and why it is refused.
        for (case, writer, at, there, why) in [
            ("nothing there", since, None, None, None),
            ("a floor", since, Some(since), None, None),
            ("a lower floor", since, Some(below), None, enable),
            ("an older writer", below, None, None, enable),
            (
                "an older node beside it",
                since,
                None,
                Some((
                    "nodes/n",
                    node("default/other", format!("{below}.0"), " witness"),
                )),
                enable,
            ),
            (
                "actors",
                since,
                Some(since),
                Some(("state/default/shop/owners/c/x", "x".into())),
                enable,
            ),
            (
                "a node",
                since,
                Some(since),
                Some(("nodes/n", own(" witness"))),
                None,
            ),
            (
                "a node without a witness",
                since,
                Some(since),
                Some(("nodes/n", own(""))),
                Some("announce `witness`"),
            ),
        ] {
            let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            if let Some(at) = at {
                let key = "formats/default/shop/floor".into();
                bucket.put(&key, floor::encode(at).into()).await.unwrap();
            }
            if let Some((key, body)) = there {
                bucket.put(&key.into(), body.into()).await.unwrap();
            }
            let before = snapshot(&bucket).await;
            let app = AppRef::new(bucket.clone(), "", "default", "shop").as_version(writer);
            let Some(why) = why else {
                let rt = deploy_runtime();
                let declined = app.deploy_changes_with(&rt, peer_held(), |_| false).await;
                assert!(
                    matches!(declined, Err(DeployError::Stopped)),
                    "{case}: {declined:?}"
                );
                assert_eq!(snapshot(&bucket).await, before, "{case}");
                let done = app.deploy_changes(&rt, peer_held()).await;
                let done = done.unwrap_or_else(|e| panic!("{case}: {e}"));
                let manifest = app.manifest(&done.current.version).await.unwrap();
                assert_eq!(manifest.format_number(), 9, "{case}");
                assert!(snapshot(&bucket).await.contains_key(HEADS), "{case}");
                continue;
            };
            let refused = app.deploy_changes(&deploy_runtime(), peer_held()).await;
            let refused = refused.unwrap_err().to_string();
            assert!(refused.contains(why), "{case}: {refused}");
            assert_eq!(snapshot(&bucket).await, before, "{case}");
        }
    }

    /// An older node that comes while the plan is read makes the floor of the new app lower, so
    /// its records would get no head. Refuse before writing even the floor.
    #[tokio::test]
    async fn a_first_deploy_is_judged_again_after_confirmation() {
        use futures_util::FutureExt as _;
        let since = wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;
        let below = since.previous().unwrap();
        let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let app = AppRef::new(bucket.clone(), "", "default", "shop").as_version(since);
        let rt = deploy_runtime();
        let refused = app.deploy_changes_with(&rt, peer_held(), |_| {
            let now = super::super::now_ms();
            let node = format!(
                "wasmkeep-node 3\nlive test\n{now}\nn\nhttp://10.0.0.9:8080\n{below}.0\ndefault/other\n"
            );
            let at = "nodes/n".into();
            let put = bucket.put_opts(&at, node.into(), Default::default());
            put.now_or_never().unwrap().unwrap();
            true
        });
        let refused = refused.await.unwrap_err().to_string();
        assert!(refused.contains("app format --enable"), "{refused}");
        assert!(app.current().await.unwrap().is_none());
        let there: Vec<_> = snapshot(&bucket).await.into_keys().collect();
        assert_eq!(there, ["nodes/n"]);
    }

    /// The same of a `gated` class (ADR 0067): its first deploy gives the app records with a
    /// head, and it is judged by those. Once more when the app has what it gets: an actor that
    /// came meanwhile keeps its records at version 1, whose holds could not gate.
    #[tokio::test]
    async fn a_first_deploy_of_a_gated_class_needs_the_records_it_gives_the_app() {
        use wasmkeep_cluster::app_format::floor;
        let since = wasmkeep_cluster::upgrade::GATED_RELEASE;
        let gated = || {
            let mut next = changes(vec![("counter".into(), counter_wasm().to_vec())]);
            next.writes = vec![("counter".into(), wasmkeep_server::apps::Writes::Gated)];
            next
        };
        let rt = deploy_runtime();
        for (case, there, meanwhile) in [
            ("nothing there", false, false),
            ("actors", true, false),
            ("actors that come meanwhile", false, true),
        ] {
            let bucket: Arc<dyn ObjectStore> = Arc::new(AtSwap {
                actor_at_intent: meanwhile,
                ..Default::default()
            });
            if there || meanwhile {
                let key = "formats/default/shop/floor".into();
                bucket.put(&key, floor::encode(since).into()).await.unwrap();
            }
            if there {
                let owner = "state/default/shop/owners/c/x".into();
                bucket.put(&owner, "x".into()).await.unwrap();
            }
            let app = AppRef::new(bucket.clone(), "", "default", "shop").as_version(since);
            let scope = Some(("default", "shop"));
            let change = Change::new(&bucket, "", scope, Operation::Deploy, None);
            let app = app.for_operator(change, false);
            let done = app.deploy_changes(&rt, gated()).await;
            if !there && !meanwhile {
                let done = done.unwrap_or_else(|e| panic!("{case}: {e}"));
                let manifest = app.manifest(&done.current.version).await.unwrap();
                assert_eq!(manifest.format_number(), 12, "{case}");
                assert!(snapshot(&bucket).await.contains_key(HEADS), "{case}");
                continue;
            }
            let Err(refused) = done else {
                panic!("{case}: deployed over records of version 1")
            };
            let refused = refused.to_string();
            assert!(refused.contains("app format --enable"), "{case}: {refused}");
            assert!(app.current().await.unwrap().is_none(), "{case}");
        }
    }

    /// An app that is there and writes version 1 has to be switched first, also one that no
    /// node ever ran.
    #[tokio::test]
    async fn an_app_that_is_there_is_judged_by_the_records_that_it_has() {
        use wasmkeep_cluster::app_format::floor;
        let since = wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;
        let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let app = AppRef::new(bucket.clone(), "", "default", "shop");
        let first = changes(vec![("counter".into(), counter_wasm().to_vec())]);
        let older = app.clone().as_version(since.previous().unwrap());
        older
            .deploy_changes(&deploy_runtime(), first)
            .await
            .unwrap();
        let key = "formats/default/shop/floor".into();
        bucket.put(&key, floor::encode(since).into()).await.unwrap();
        let before = snapshot(&bucket).await;
        assert!(!before.contains_key(HEADS));
        let refused = app.deploy_changes(&deploy_runtime(), peer_held()).await;
        let refused = refused.unwrap_err().to_string();
        assert!(refused.contains("app format --enable"), "{refused}");
        assert_eq!(snapshot(&bucket).await, before);
        let enabled = wasmkeep_cluster::app_format::ENABLED_BODY.to_vec();
        bucket.put(&HEADS.into(), enabled.into()).await.unwrap();
        app.deploy_changes(&deploy_runtime(), peer_held())
            .await
            .unwrap();
    }

    /// A deleted app that is created again begins too. One whose floor is too low for that is
    /// refused while it is still deleted.
    #[tokio::test]
    async fn a_recreated_app_is_judged_before_its_tombstone_goes() {
        use wasmkeep_cluster::app_format::floor;
        let since = wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;
        // A later build raises a floor further below, to one that `since` may not serve.
        let writer = since.max(wasmkeep_cluster::upgrade::this_minor().unwrap());
        for (at, begins) in [(since, true), (since.previous().unwrap(), false)] {
            let bucket: Arc<dyn ObjectStore> = Arc::new(AtSwap {
                old_tombstone: true,
                ..Default::default()
            });
            let app = AppRef::new(bucket.clone(), "", "default", "shop").as_version(writer);
            app.write_tombstone("again").await.unwrap();
            let key = "formats/default/shop/floor".into();
            bucket.put(&key, floor::encode(at).into()).await.unwrap();
            let before = snapshot(&bucket).await;
            let scope = Some(("default", "shop"));
            let change = Change::new(&bucket, "", scope, Operation::Recreate, None);
            let app = app.for_operator(change, true);
            let done = app.deploy_changes(&deploy_runtime(), peer_held()).await;
            if begins {
                done.unwrap();
                assert!(snapshot(&bucket).await.contains_key(HEADS));
                continue;
            }
            // Later releases raise such a floor before the app begins.
            if wasmkeep_cluster::upgrade::lowest_floor().unwrap() >= since {
                done.unwrap();
                continue;
            }
            let refused = done.unwrap_err().to_string();
            assert!(refused.contains("app format --enable"), "{refused}");
            assert_eq!(snapshot(&bucket).await, before);
        }
    }

    #[tokio::test]
    async fn a_resent_intent_is_already_saved() {
        let bucket: Arc<dyn ObjectStore> = Arc::new(AtSwap {
            repeat_intent: true,
            ..Default::default()
        });
        publish(&bucket, b"first", false, true).await.unwrap();
        assert_eq!(lines(&bucket).await.len(), 2);
    }

    #[tokio::test]
    async fn too_early_restoring_and_newer_floor_stop_before_plan_and_intent() {
        use wasmkeep_cluster::app_format::floor;
        for reason in ["moments ago", "restoring", "older than the cluster"] {
            let bucket: Arc<dyn ObjectStore> = Arc::new(AtSwap {
                old_tombstone: reason != "moments ago",
                ..Default::default()
            });
            let app = AppRef::new(bucket.clone(), "", "default", "shop");
            app.write_tombstone("test").await.unwrap();
            if reason == "restoring" {
                bucket
                    .put(&"apps/default/shop/restoring".into(), "restore".into())
                    .await
                    .unwrap();
            } else if reason == "older than the cluster" {
                let mut above = wasmkeep_cluster::upgrade::this_minor().unwrap();
                above.minor += 1;
                bucket
                    .put(
                        &"formats/default/shop/floor".into(),
                        floor::encode(above).into(),
                    )
                    .await
                    .unwrap();
            }
            for accept in [true, false] {
                let why = publish(&bucket, b"next", true, accept).await.unwrap_err();
                assert!(why.contains(reason), "{reason}: {why}");
                assert!(lines(&bucket).await.is_empty(), "{reason}");
                assert!(app.tombstone().await.unwrap().is_some());
            }
        }
    }

    #[tokio::test]
    async fn recreation_without_jobs_can_decline_before_the_manifest_reader_check() {
        use wasmkeep_server::apps::{DeployError, Writes};
        let bucket: Arc<dyn ObjectStore> = Arc::new(AtSwap {
            old_tombstone: true,
            ..Default::default()
        });
        let app = AppRef::new(bucket.clone(), "", "default", "shop");
        app.write_tombstone("decline").await.unwrap();
        let change = Change::new(
            &bucket,
            "",
            Some(("default", "shop")),
            Operation::Recreate,
            None,
        );
        let app = app.for_operator(change, true);
        // Peer-held writes need recorded heads. A declined plan will never publish them.
        let mut next = changes(vec![("counter".into(), counter_wasm().to_vec())]);
        next.writes = vec![("counter".into(), Writes::PeerHeld)];
        let error = app
            .deploy_changes_with(&deploy_runtime(), next, |_| false)
            .await
            .unwrap_err();
        assert!(matches!(error, DeployError::Stopped), "{error}");
        assert!(app.tombstone().await.unwrap().is_some());
        assert!(lines(&bucket).await.is_empty());
    }

    #[tokio::test]
    async fn scheduled_recreation_below_jobs_floor_refuses_before_any_bucket_mutation() {
        use wasmkeep_cluster::app_format::floor;
        use wasmkeep_server::apps::{
            Changes,
            jobs::{Job, ScheduleSet},
        };

        let bucket: Arc<dyn ObjectStore> = Arc::new(AtSwap {
            old_tombstone: true,
            ..Default::default()
        });
        let minor = floor::Minor {
            major: 0,
            minor: 25,
        };
        let app = AppRef::new(bucket.clone(), "", "default", "shop").as_version(minor);
        app.write_tombstone("scheduled-recreate").await.unwrap();
        // This writer may recreate the name, but its real floor cannot admit
        // manifest 11. Refusal must precede the tombstone and intent writes.
        bucket
            .put(
                &"formats/default/shop/floor".into(),
                floor::encode(minor).into(),
            )
            .await
            .unwrap();
        let before = snapshot(&bucket).await;
        let tombstone = app.tombstone().await.unwrap();
        assert!(tombstone.is_some());
        let change = Change::new(
            &bucket,
            "",
            Some(("default", "shop")),
            Operation::Recreate,
            Some("schedule"),
        );
        let app = app.for_operator(change, true);
        let changes = Changes {
            classes: Some(vec![("counter".into(), counter_wasm().to_vec())]),
            access: vec![("counter".into(), "internal".into())],
            schedules: Some(ScheduleSet {
                jobs: std::collections::BTreeMap::from([(
                    "nightly".into(),
                    Job {
                        cron: "0 3 * * *".into(),
                        timezone: "UTC".into(),
                        class: "counter".into(),
                        actor: "main".into(),
                        path: "/daily".into(),
                        attempts: 1,
                        timeout_seconds: 1,
                    },
                )]),
                zones: Default::default(),
            }),
            ..Default::default()
        };
        let error = app
            .deploy_changes(&deploy_runtime(), changes)
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(
            app.tombstone().await.unwrap(),
            tombstone,
            "an unsupported deployment must leave the deleted app fenced: {error}"
        );
        assert_eq!(
            snapshot(&bucket).await,
            before,
            "refusal must precede every object creation, rewrite and deletion"
        );
        // A build of a later release takes no floor as low as that one.
        let lowest = wasmkeep_cluster::upgrade::lowest_floor().unwrap();
        let says = if lowest > minor {
            "is older than the cluster"
        } else {
            "wasmkeep-manifest 11"
        };
        assert!(error.contains(says), "{error}");
    }

    #[tokio::test]
    async fn a_removed_tombstone_survives_a_failed_announcement_in_the_record() {
        let bucket: Arc<dyn ObjectStore> = Arc::new(AtSwap {
            old_tombstone: true,
            refuse: Some("marker"),
            ..Default::default()
        });
        bucket
            .put(&"apps/default/shop/deleted".into(), "test".into())
            .await
            .unwrap();
        let why = publish(&bucket, b"next", true, true).await.unwrap_err();
        assert!(!why.contains("planted-provider-token"));
        let records = lines(&bucket).await;
        let end = records.iter().find(|s| s.contains("outcome ")).unwrap();
        assert!(
            end.contains("outcome failed\n") && end.contains("recreated yes\n"),
            "{end}"
        );
        let app = AppRef::new(bucket, "", "default", "shop");
        assert!(app.was_recreated().await.unwrap());
        assert!(app.current().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_second_proposal_after_recreation_has_its_own_id_and_step() {
        let bucket: Arc<dyn ObjectStore> = Arc::new(AtSwap {
            recreate_at_switch: true,
            ..Default::default()
        });
        let change = Change::new(
            &bucket,
            "",
            Some(("default", "shop")),
            Operation::Deploy,
            Some("release"),
        );
        let app =
            AppRef::new(bucket.clone(), "", "default", "shop").for_operator(change.clone(), false);
        let result = app
            .deploy_changes(
                &deploy_runtime(),
                changes(vec![("c".into(), counter_wasm().to_vec())]),
            )
            .await
            .map_err(Into::into);
        let report = change.finish_deploy(&result).await;
        // The earlier proposal did switch, even though history describes
        // only the second one, which failed before its own switch.
        let row: serde_json::Value =
            serde_json::from_str(&report.json(Some("default/shop"))).unwrap();
        assert_eq!(row["result"], "uncertain");
        let why = result.unwrap_err().to_string();
        let first = app.current().await.unwrap().unwrap();
        let records = lines(&bucket).await;
        let end = records.iter().find(|s| s.contains("outcome ")).unwrap();
        assert!(
            end.contains("outcome failed\n") && !end.contains("step "),
            "{end}"
        );
        assert!(end.contains(&format!("version_from {}\n", first.version)));
        assert!(!end.contains(&format!("version_to {}\n", first.version)));
        assert!(end.contains("sequence_to 2"));
        assert!(!why.contains("planted-provider-token"), "{why}");
    }

    #[tokio::test]
    async fn recreate_and_publish_keep_provider_words_out_of_errors() {
        for op in ["list", "head", "put", "delete", "copy"] {
            let bucket: Arc<dyn ObjectStore> = Arc::new(AtSwap {
                refuse: Some(op),
                ..Default::default()
            });
            let app = AppRef::new(bucket, "", "default", "shop");
            let e = match op {
                "list" => app.has_keys().await.unwrap_err(),
                "copy" => {
                    let rt = deploy_runtime();
                    app.deploy(&rt, vec![("c".into(), counter_wasm().to_vec())])
                        .await
                        .unwrap();
                    app.deploy(&rt, vec![("d".into(), counter_wasm().to_vec())])
                        .await
                        .unwrap();
                    app.rollback(false).await.unwrap_err()
                }
                _ => {
                    app.write_tombstone("test").await.unwrap();
                    app.recreate(Duration::ZERO).await.unwrap_err()
                }
            };
            let why = format!("{e} {e:?}");
            assert!(
                why.contains("provider request failed") && !why.contains("planted-provider-token"),
                "{op}: {why}"
            );
        }
    }

    #[tokio::test]
    async fn refused_intent_stops_every_write_but_refused_outcome_keeps_the_switch() {
        for end in [false, true] {
            let bucket: Arc<dyn ObjectStore> = Arc::new(AtSwap {
                deny_end: Some(end),
                ..Default::default()
            });
            let result = publish(&bucket, b"first", false, true).await;
            if end {
                let current = result.unwrap().current;
                let records = lines(&bucket).await;
                assert_eq!(records.len(), 1);
                assert!(records[0].contains(&current.version));
            } else {
                let why = result.unwrap_err();
                assert!(why.contains("PutObject") && !why.contains("planted-provider-token"));
                assert!(bucket.list(None).try_next().await.unwrap().is_none());
            }
        }
    }

    #[tokio::test]
    async fn only_a_refused_intent_stops_the_sealed_object() {
        use wasmkeep_server::secret_store::SecretStore;
        use wasmkeep_server::secrets::{SecretSet, SecretsKey};
        let key = SecretsKey::generate().unwrap();
        let mut set = SecretSet::default();
        set.set("cart", "TOKEN", "planted-provider-token").unwrap();
        for end in [false, true] {
            let bucket: Arc<dyn ObjectStore> = Arc::new(AtSwap {
                deny_end: Some(end),
                ..Default::default()
            });
            let change = Change::new(
                &bucket,
                "",
                Some(("default", "shop")),
                Operation::Reset(set.count()),
                Some("release"),
            );
            let store = SecretStore::new(bucket.clone(), "", "default", "shop")
                .for_operator(change.clone());
            let result = store.reset(&key, &set).await.map_err(Into::into);
            change.finish(&result).await;
            if end {
                assert_eq!(result.unwrap(), 1);
                let current = store
                    .read_current(std::slice::from_ref(&key))
                    .await
                    .unwrap();
                assert_eq!(current.0, Some(1));
                let records = lines(&bucket).await;
                assert_eq!(records.len(), 1);
                assert!(records[0].contains("\nsecrets 1\n"));
                assert!(!records[0].contains("cart"));
                assert!(!records[0].contains("TOKEN"));
            } else {
                let why = result.unwrap_err().to_string();
                assert!(why.contains("PutObject") && !why.contains("planted-provider-token"));
                assert!(bucket.list(None).try_next().await.unwrap().is_none());
            }
        }
    }

    #[tokio::test]
    async fn a_resent_secret_switch_is_unknown_if_the_read_fails() {
        resent_secret_switch(true, false).await;
    }

    #[tokio::test]
    async fn a_resent_secret_switch_is_unknown_if_replaced() {
        resent_secret_switch(false, true).await;
    }

    #[tokio::test]
    async fn a_resent_secret_switch_announces_the_first_set_once() {
        resent_secret_switch(false, false).await;
    }

    async fn resent_secret_switch(read_fails: bool, replaced: bool) {
        use wasmkeep_server::secret_store::SecretStore;
        use wasmkeep_server::secrets::SecretsKey;
        let fault = Arc::new(AtSwap {
            repeat_secret: Some(read_fails),
            replace_secret: replaced,
            ..Default::default()
        });
        let bucket: Arc<dyn ObjectStore> = fault.clone();
        let change = Change::new(
            &bucket,
            "",
            Some(("default", "shop")),
            Operation::Reset(0),
            Some("release"),
        );
        let store =
            SecretStore::new(bucket.clone(), "", "default", "shop").for_operator(change.clone());
        let key = SecretsKey::generate().unwrap();
        let result = store
            .change(&[], &key, |_| Ok::<_, ()>(()))
            .await
            .map(Result::unwrap)
            .map_err(Into::into);
        change.finish(&result).await;
        let records = lines(&bucket).await;
        let end = records.iter().find(|s| s.contains("outcome ")).unwrap();
        fault.failing.store(false, Ordering::SeqCst);
        assert_eq!(
            store.current().await.unwrap().unwrap().0,
            if replaced { 2 } else { 1 }
        );
        if read_fails || replaced {
            assert!(result.is_err());
            assert!(end.contains("outcome unknown"), "{end}");
        } else {
            assert_eq!(result.unwrap(), 1);
            assert!(end.contains("outcome ok"), "{end}");
            bucket
                .head(&"apps/default/shop/changed".into())
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn deploy_json_distinguishes_refusal_from_a_possible_switch() {
        for (store, expected) in [
            (
                AtSwap {
                    deny_end: Some(false),
                    ..Default::default()
                },
                "refused",
            ),
            (
                AtSwap {
                    deny_end: Some(true),
                    ..Default::default()
                },
                "uncertain",
            ),
            (
                AtSwap {
                    lose_answer: true,
                    ..Default::default()
                },
                "uncertain",
            ),
            (
                AtSwap {
                    fail_tombstone: AtomicBool::new(true),
                    ..Default::default()
                },
                "uncertain",
            ),
        ] {
            let fault = Arc::new(store);
            let bucket: Arc<dyn ObjectStore> = fault.clone();
            let change = Change::new(
                &bucket,
                "",
                Some(("default", "shop")),
                Operation::Deploy,
                Some("gh-42"),
            );
            let app = AppRef::new(bucket.clone(), "", "default", "shop")
                .for_operator(change.clone(), false);
            let result = app
                .deploy_changes(&deploy_runtime(), assets::changes(b"hello"))
                .await
                .map_err(Into::into);
            let report = change.finish_deploy(&result).await;
            let text = report.json(Some("default/shop"));
            let row: serde_json::Value = serde_json::from_str(&text).unwrap();
            assert!(!text.contains("planted-provider-token"));
            assert_eq!(row["result"], expected);
            assert!(report.exit_status(result.map(|_| ())).is_err());
            let switched = fault
                .inner
                .head(&"apps/default/shop/current".into())
                .await
                .is_ok();
            assert_eq!(switched, expected == "uncertain");
            if switched {
                assert_eq!(row["seq"], 1);
                let id = row["request_id"].as_str().unwrap();
                let version = row["version"].as_str().unwrap();
                assert!(
                    lines(&bucket)
                        .await
                        .iter()
                        .any(|s| s.contains(&format!("request {id}\n"))
                            && s.contains(&format!("version_to {version}\n")))
                );
            }
        }
    }

    #[tokio::test]
    async fn deploy_json_takes_an_unrecorded_change_that_was_allowed() {
        let bucket: Arc<dyn ObjectStore> = Arc::new(AtSwap {
            deny_end: Some(false),
            ..Default::default()
        });
        let warned = Arc::new(AtomicBool::new(false));
        let change = wasmkeep_cli::changes::Recording::AllowUnrecorded(Some("gh-42"), &warned)
            .change(&bucket, "", Some(("default", "shop")), Operation::Deploy);
        let app =
            AppRef::new(bucket.clone(), "", "default", "shop").for_operator(change.clone(), false);
        let result = app
            .deploy_changes(&deploy_runtime(), assets::changes(b"hello"))
            .await
            .map_err(Into::into);
        let report = change.finish_deploy(&result).await;
        let row: serde_json::Value =
            serde_json::from_str(&report.json(Some("default/shop"))).unwrap();
        assert!(warned.load(Ordering::Relaxed), "the intent was refused");
        assert_eq!(row["result"], "deployed");
        assert_eq!(row["request_id"], serde_json::Value::Null);
        report.exit_status(result.map(|_| ())).unwrap();
    }

    #[tokio::test]
    async fn lost_switch_answer_and_failure_after_switch_have_distinct_outcomes() {
        for lost in [true, false] {
            let fault = Arc::new(AtSwap {
                lose_answer: lost,
                fail_tombstone: AtomicBool::new(!lost),
                ..Default::default()
            });
            let bucket: Arc<dyn ObjectStore> = fault.clone();
            let why = publish(&bucket, b"first", false, true).await.unwrap_err();
            assert!(!why.contains("planted-provider-token"));
            assert!(
                fault
                    .inner
                    .head(&"apps/default/shop/current".into())
                    .await
                    .is_ok()
            );
            let records = lines(&bucket).await;
            assert_eq!(records.len(), 2);
            let end = records.iter().find(|s| s.contains("outcome ")).unwrap();
            assert!(
                end.contains(if lost {
                    "outcome unknown"
                } else {
                    "outcome switched-then-failed\nstep delete-check"
                }),
                "{end}"
            );
            assert!(end.contains("error bucket"));
        }
    }

    #[tokio::test]
    async fn racing_deploys_keep_both_intents_and_pair_the_winner() {
        let bucket: Arc<dyn ObjectStore> = Arc::new(AtSwap {
            switches: Some(tokio::sync::Barrier::new(2)),
            ..Default::default()
        });
        let (a, b) = tokio::join!(
            Box::pin(publish(&bucket, b"a", false, true)),
            Box::pin(publish(&bucket, b"b", false, true))
        );
        assert_ne!(a.is_ok(), b.is_ok());
        let won = a.or(b).unwrap().current.version;
        let records = lines(&bucket).await;
        assert_eq!(records.len(), 4);
        assert_eq!(records.iter().filter(|r| r.contains(&won)).count(), 2);
        assert!(
            records
                .iter()
                .any(|r| r.contains("outcome ok") && r.contains(&won))
        );
        assert!(
            records
                .iter()
                .any(|r| r.contains("error conflict") && !r.contains(&won))
        );
    }

    #[tokio::test]
    async fn deletion_and_recreation_keep_history_and_declining_keeps_the_tombstone() {
        let bucket: Arc<dyn ObjectStore> = Arc::new(AtSwap {
            old_tombstone: true,
            ..Default::default()
        });
        let first = publish(&bucket, b"first", false, true).await.unwrap();
        let before = lines(&bucket).await;
        let ask = DeleteApp {
            resume: None,
            wait: Duration::ZERO,
            force: false,
            who: "test".into(),
            late: Duration::ZERO,
        };
        delete_app(
            bucket.clone(),
            "",
            "default",
            "shop",
            &ask,
            &mut |_| {},
            Duration::ZERO,
            Duration::ZERO,
        )
        .await
        .unwrap();
        assert!(
            publish(&bucket, b"second", true, false)
                .await
                .unwrap_err()
                .contains("stopped")
        );
        assert!(
            bucket
                .head(&"apps/default/shop/deleted".into())
                .await
                .is_ok()
        );
        assert_eq!(lines(&bucket).await, before);
        let new = publish(&bucket, b"second", true, true).await.unwrap();
        assert_ne!(new.current.version, first.current.version);
        assert_eq!(new.current.seq, 1);
        let records = lines(&bucket).await;
        assert_eq!(records.len(), 4);
        assert!(before.iter().all(|old| records.contains(old)));
        assert!(records.iter().any(|r| r.contains("recreated yes")));
    }
}

// Install a complete, runnable counter under a newer manifest, without using
// a publisher. Its unsupported timeout must fail before startup or publication.
#[tokio::test(flavor = "multi_thread")]
async fn unsupported_job_timeout_is_refused_at_start_while_following_and_on_rollback() {
    use object_store::ObjectStoreExt as _;
    use wasmkeep_cluster::app_format::floor::{self, Minor};

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    let wasm = counter_wasm().to_vec();
    let old = app
        .deploy(&rt, vec![("counter".into(), wasm.clone())])
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (_node, service) = node_app(
        "a",
        dir.path(),
        &store,
        Duration::from_secs(30),
        Duration::from_millis(100),
    )
    .await;
    settle().await;
    assert_eq!(service.not_ready(), None);
    let fixture = include_str!("../../../../scripts/mixed-version/manifest-11");
    let body = fixture
        .replace("12 25", "12 26")
        .replace(&sha256_hex(b"\0asm\r\0\x01\0"), &sha256_hex(&wasm))
        .replace(
            "class counter",
            &format!("previous {}\nclass counter", old.version),
        );
    let put = async |key: &str, bytes: Vec<u8>| {
        store
            .put(
                &format!("apps/default/shop/{key}").as_str().into(),
                bytes.into(),
            )
            .await
            .unwrap();
    };
    put("v2/counter.wasm", wasm.clone()).await;
    put("v2/manifest", body.into_bytes()).await;
    put("current", b"v2 2 3\n".to_vec()).await;
    let current = app.current().await.unwrap().unwrap();
    let error = app.version(&current.version).await.unwrap_err().to_string();
    assert!(
        error.contains("nightly") && error.contains("timeout_seconds"),
        "{error}"
    );
    app.announce_change().await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while service.not_ready() != Some("cannot apply the deployed version") {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(service.deploy_seq(), old.seq);
    // No flag deploy or rollback may silently erase a schedule.
    let error = app
        .deploy(&rt, vec![("counter".into(), wasm.clone())])
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("nightly") && error.contains("timeout_seconds"),
        "{error}"
    );
    let error = app.rollback(true).await.unwrap_err().to_string();
    assert!(
        error.contains("nightly") && error.contains("timeout_seconds"),
        "{error}"
    );
    assert_eq!(app.current().await.unwrap(), Some(current));

    // A rollback to the unsupported job also stops on a finalized, empty cluster.
    drop(_node);
    after_stopped(dir.path()).await;
    let minor = Minor {
        major: 0,
        minor: 26,
    };
    store
        .put(
            &"formats/default/shop/floor".into(),
            floor::encode(minor).into(),
        )
        .await
        .unwrap();
    put(
        "v3/manifest",
        format!(
            "wasmkeep-manifest 2\nprevious v2\nclass counter {}\naccess counter internal\n",
            sha256_hex(&wasm)
        )
        .into_bytes(),
    )
    .await;
    put("v3/counter.wasm", wasm).await;
    put("current", b"v3 3 3\n".to_vec()).await;
    let error = app
        .clone()
        .as_version(minor)
        .rollback(true)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("nightly") && error.contains("timeout_seconds"),
        "{error}"
    );
    assert_eq!(app.current().await.unwrap().unwrap().version, "v3");
}

/// A second app needs space in the same cache after a version change.
/// Only the retired version is disposable, even if its timestamp is newer.
#[tokio::test]
async fn cache_pruning_follows_the_installed_version() {
    use std::time::SystemTime;
    let dir = tempfile::tempdir().unwrap();
    let runtime = deploy_runtime();
    let cache =
        wasmkeep_runtime::ComponentCache::new(runtime.clone(), dir.path().join("cache")).unwrap();
    let mut config = ActorConfig::new(dir.path().join("data"));
    config.no_alarms = true;
    config.component_cache = Some(cache.for_version());
    let service = ActorService::new(runtime.clone(), config, Vec::new()).unwrap();
    let app = AppRef::new(Arc::new(InMemory::new()), "", "default", "shop");
    for wasm in [counter_wasm(), test_actor_wasm()] {
        app.deploy(&runtime, vec![("c".into(), wasm.to_vec())])
            .await
            .unwrap();
        assert!(app.update(&service).await.unwrap());
        assert!(cache.path_for(wasm).exists());
    }
    let current = cache.path_for(test_actor_wasm());
    let old = cache.path_for(counter_wasm());
    let file = std::fs::File::options().write(true).open(&current).unwrap();
    file.set_modified(SystemTime::now() - Duration::from_secs(7200))
        .unwrap();
    let retired = std::fs::File::options().write(true).open(&old).unwrap();
    retired
        .set_len(1024 * 1024 * 1024 - file.metadata().unwrap().len())
        .unwrap();
    drop(retired);
    drop(file);
    let other = b"\0asm\x0d\0\x01\0";
    cache.for_version().get_or_compile(other).unwrap();
    assert!(cache.path_for(other).exists());
    assert!(current.exists());
    assert!(!old.exists());
    service.shutdown(Duration::from_secs(3)).await;
}

/// Until `service` may acquire actors: its check of the app is done.
async fn opened(service: &ActorService) {
    let started = std::time::Instant::now();
    while service.app_unchecked() {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the node never opened"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A node reads `current`, then compiles, which takes a while: a deploy that
/// lands meanwhile is taken before the node acquires its first actor, not a
/// period after. `map repair` holds a map by a deploy and counts on it.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_read_an_older_deploy_takes_the_current_one_before_it_serves() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    app.deploy(&rt, vec![("c".into(), counter_wasm().to_vec())])
        .await
        .unwrap();
    let read = app.current().await.unwrap().unwrap();
    app.deploy(&rt, vec![("c".into(), test_actor_wasm().to_vec())])
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    // It would look for a deploy again in a minute.
    let (a, service) = node_app_at(
        "a",
        dir.path(),
        &store,
        Duration::from_millis(200),
        Duration::from_secs(60),
        node_lease(),
        |config| config.cluster.as_mut().unwrap().follows_app = true,
        read,
        |_| {},
    )
    .await;
    opened(&service).await;
    assert_eq!(
        service.deploy_seq(),
        2,
        "the node may acquire actors under the deploy from before"
    );
    // Only the second version answers this.
    let r = send_runnable(a.addr, "GET", "/actor/c/x/durable", "").await;
    assert_eq!((r.status, r.body.trim()), (200, "0"), "{}", r.body);
}

/// A bucket whose reads of the app's `current` have no answer while `held`.
#[derive(Debug)]
struct NoCurrent {
    inner: Arc<dyn ObjectStore>,
    held: AtomicBool,
    asked: AtomicUsize,
    /// How long a read of `current` that is answered takes.
    slow: Duration,
    /// Each read of the app's `restored`, the last of a check of the app, takes one
    /// of these when given, and waits for it.
    restored: Option<tokio::sync::Semaphore>,
    waits: AtomicUsize,
    /// No write is answered.
    cut: AtomicBool,
}

impl NoCurrent {
    fn over(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            held: AtomicBool::new(false),
            asked: AtomicUsize::new(0),
            slow: Duration::ZERO,
            restored: None,
            waits: AtomicUsize::new(0),
            cut: AtomicBool::new(false),
        }
    }
}

impl std::fmt::Display for NoCurrent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "no-current")
    }
}

#[async_trait::async_trait]
impl ObjectStore for NoCurrent {
    async fn put_opts(
        &self,
        p: &object_store::path::Path,
        b: object_store::PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if self.cut.load(Ordering::SeqCst) {
            return Err(object_store::Error::Generic {
                store: "no-current",
                source: "cut".into(),
            });
        }
        self.inner.put_opts(p, b, o).await
    }
    async fn put_multipart_opts(
        &self,
        p: &object_store::path::Path,
        o: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(
        &self,
        p: &object_store::path::Path,
        o: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if p.as_ref() == "apps/default/shop/current" {
            if self.held.load(Ordering::SeqCst) {
                self.asked.fetch_add(1, Ordering::SeqCst);
                std::future::pending::<()>().await;
            }
            tokio::time::sleep(self.slow).await;
        }
        if let Some(restored) = &self.restored
            && p.as_ref() == "apps/default/shop/restored"
        {
            self.waits.fetch_add(1, Ordering::SeqCst);
            restored.acquire().await.unwrap().forget();
        }
        self.inner.get_opts(p, o).await
    }
    fn delete_stream(
        &self,
        p: futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        self.inner.delete_stream(p)
    }
    fn list(
        &self,
        p: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(p)
    }
    async fn list_with_delimiter(
        &self,
        p: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(
        &self,
        a: &object_store::path::Path,
        b: &object_store::path::Path,
        o: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(a, b, o).await
    }
}

/// The look for a newer deploy has a short time of its own and no more: a bucket
/// that has no answer for `current` does not hold a start back for ever.
#[tokio::test(flavor = "multi_thread")]
async fn a_start_does_not_wait_for_a_bucket_that_is_silent_about_current() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&inner), "", "default", "shop");
    app.deploy(
        &deploy_runtime(),
        vec![("c".into(), counter_wasm().to_vec())],
    )
    .await
    .unwrap();
    let read = app.current().await.unwrap().unwrap();
    let silent = Arc::new(NoCurrent {
        held: AtomicBool::new(true),
        ..NoCurrent::over(inner)
    });
    let store: Arc<dyn ObjectStore> = silent.clone();
    let dir = tempfile::tempdir().unwrap();
    let (a, service) = node_app_at(
        "a",
        dir.path(),
        &store,
        Duration::from_millis(200),
        Duration::from_secs(60),
        node_lease(),
        |config| config.cluster.as_mut().unwrap().follows_app = true,
        read,
        |_| {},
    )
    .await;
    opened(&service).await;
    assert!(
        silent.asked.load(Ordering::SeqCst) > 0,
        "the node did not look for a newer deploy at all"
    );
    assert_eq!(service.deploy_seq(), 1);
    let r = send_runnable(a.addr, "POST", "/actor/c/x", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
}

/// Until `what` holds, for at most `within`.
async fn until(within: Duration, why: &str, what: impl Fn() -> bool) {
    let started = std::time::Instant::now();
    while !what() {
        assert!(started.elapsed() < within, "{why}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A deploy that lands while the node builds the one before is taken too before
/// the node opens: it stays closed while it knows of a newer one that it did
/// not try.
#[tokio::test(flavor = "multi_thread")]
async fn a_deploy_that_lands_during_the_opening_build_is_taken_before_the_node_serves() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    app.deploy(&rt, vec![("c".into(), counter_wasm().to_vec())])
        .await
        .unwrap();
    let read = app.current().await.unwrap().unwrap();
    app.deploy(&rt, vec![("c".into(), test_actor_wasm().to_vec())])
        .await
        .unwrap();
    let _slow =
        wasmkeep_server::apps::slow_follower_compiles("default/shop", Duration::from_secs(3));
    let dir = tempfile::tempdir().unwrap();
    let (_a, service) = node_app_at(
        "a",
        dir.path(),
        &store,
        Duration::from_millis(200),
        Duration::from_secs(60),
        node_lease(),
        |config| config.cluster.as_mut().unwrap().follows_app = true,
        read,
        |_| {},
    )
    .await;
    // The node builds the second by now, or is about to.
    assert!(service.app_unchecked());
    tokio::time::sleep(Duration::from_millis(500)).await;
    app.deploy(&rt, vec![("c".into(), counter_wasm().to_vec())])
        .await
        .unwrap();
    assert!(service.app_unchecked(), "too slow to tell");
    opened(&service).await;
    assert_eq!(service.deploy_seq(), 3);
}

/// A read of `current` that is only later than the check of the app is waited
/// for, for a short time: the node does not open under the deploy before.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_answer_about_current_is_waited_for_before_the_node_serves() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&inner), "", "default", "shop");
    let rt = deploy_runtime();
    app.deploy(&rt, vec![("c".into(), counter_wasm().to_vec())])
        .await
        .unwrap();
    let read = app.current().await.unwrap().unwrap();
    app.deploy(&rt, vec![("c".into(), test_actor_wasm().to_vec())])
        .await
        .unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(NoCurrent {
        slow: Duration::from_millis(300),
        ..NoCurrent::over(inner)
    });
    let dir = tempfile::tempdir().unwrap();
    let (_a, service) = node_app_at(
        "a",
        dir.path(),
        &store,
        Duration::from_millis(200),
        Duration::from_secs(60),
        node_lease(),
        |config| config.cluster.as_mut().unwrap().follows_app = true,
        read,
        |_| {},
    )
    .await;
    opened(&service).await;
    assert_eq!(service.deploy_seq(), 2);
}

/// A check of the app that began under one lease does not open the node under
/// the next: the lease lapsed in between, and nothing was read since.
#[tokio::test(flavor = "multi_thread")]
async fn a_check_from_before_a_lapse_does_not_open_the_node() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&inner), "", "default", "shop");
    app.deploy(
        &deploy_runtime(),
        vec![("c".into(), counter_wasm().to_vec())],
    )
    .await
    .unwrap();
    let read = app.current().await.unwrap().unwrap();
    let held = Arc::new(NoCurrent {
        restored: Some(tokio::sync::Semaphore::new(0)),
        ..NoCurrent::over(inner)
    });
    let store: Arc<dyn ObjectStore> = held.clone();
    let dir = tempfile::tempdir().unwrap();
    let (a, service) = node_app_at(
        "a",
        dir.path(),
        &store,
        Duration::from_millis(200),
        Duration::from_secs(60),
        node_lease(),
        |config| config.cluster.as_mut().unwrap().follows_app = true,
        read,
        |_| {},
    )
    .await;
    let within = Duration::from_secs(20);
    until(within, "no check of the app began", || {
        held.waits.load(Ordering::SeqCst) == 1
    })
    .await;
    held.cut.store(true, Ordering::SeqCst);
    until(within, "the lease did not lapse", || {
        !service.lease_valid_now()
    })
    .await;
    held.cut.store(false, Ordering::SeqCst);
    until(within, "the lease did not come back", || {
        service.lease_valid_now()
    })
    .await;
    // The answer of the check from before the lapse, and only that one.
    held.restored.as_ref().unwrap().add_permits(1);
    until(within, "no check was made under the new lease", || {
        held.waits.load(Ordering::SeqCst) == 2
    })
    .await;
    assert!(
        service.app_unchecked(),
        "the check from before the lapse opened the node"
    );
    held.restored.as_ref().unwrap().add_permits(100);
    opened(&service).await;
    let r = send_runnable(a.addr, "POST", "/actor/c/x", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
}

/// The deploy that a node takes before it opens waits for the secrets as any
/// other: a value set before a deploy that requires it is there at the first
/// event.
#[tokio::test(flavor = "multi_thread")]
async fn a_deploy_taken_before_the_node_serves_has_its_secrets() {
    use wasmkeep_server::apps::Changes;
    use wasmkeep_server::secret_store::SecretStore;
    use wasmkeep_server::secrets::{SecretSet, SecretsKey};
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(Arc::clone(&store), "", "default", "shop");
    let rt = deploy_runtime();
    app.deploy(&rt, vec![("c".into(), test_actor_wasm().to_vec())])
        .await
        .unwrap();
    let read = app.current().await.unwrap().unwrap();
    let key = SecretsKey::generate().unwrap();
    SecretStore::new(Arc::clone(&store), "", "default", "shop")
        .change(std::slice::from_ref(&key), &key, |s: &mut SecretSet| {
            s.set("c", "TOKEN", "open")
        })
        .await
        .unwrap()
        .unwrap();
    app.deploy_changes(
        &rt,
        Changes {
            requires: vec![("c".into(), ["TOKEN".to_owned()].into())],
            ..Changes::default()
        },
    )
    .await
    .unwrap();
    // Its reads of `secrets/current` take longer than the build.
    let slow = super::change_marker::Watched::slow_secrets(&store, Duration::from_millis(1_000));
    let secrets = SecretStore::new(slow, "", "default", "shop");
    let dir = tempfile::tempdir().unwrap();
    let (a, service) = node_app_at(
        "a",
        dir.path(),
        &store,
        Duration::from_millis(200),
        Duration::from_secs(60),
        node_lease(),
        |config| config.cluster.as_mut().unwrap().follows_app = true,
        read,
        |service| {
            tokio::spawn(secrets.follow(
                service.clone(),
                vec![key.clone()],
                None,
                Duration::from_secs(60),
                wasmkeep_server::secret_store::STALE_AFTER,
            ));
        },
    )
    .await;
    opened(&service).await;
    assert_eq!(service.deploy_seq(), 2);
    let r = send_runnable(a.addr, "GET", "/actor/c/x/env?name=TOKEN", "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    assert!(r.body.starts_with("open"), "{}", r.body);
}

#[tokio::test]
async fn rollback_only_from_the_previewed_deploy() {
    use wasmkeep_server::apps::DeployError;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let app = AppRef::new(store.clone(), "", "default", "shop");
    let rt = deploy_runtime();
    for class in ["original", "second"] {
        app.deploy(&rt, vec![(class.into(), counter_wasm().to_vec())])
            .await
            .unwrap();
    }
    let plan = app.preview_rollback().await.unwrap();
    assert_eq!(plan.current.seq, 2);
    let third = app
        .deploy(&rt, vec![("third".into(), counter_wasm().to_vec())])
        .await
        .unwrap();
    let before = bucket_keys(&store).await;
    assert!(matches!(
        app.rollback_if(&plan).await,
        Err(DeployError::Conflict)
    ));
    assert_eq!(app.current().await.unwrap(), Some(third));
    assert_eq!(bucket_keys(&store).await, before);
}
