#![allow(clippy::unwrap_used)] // test code

use super::{load_env, move_target, move_target_warning, move_warnings, parse_bucket};

/// The front's slots by default: the whole pool for a node serving
/// only a component, a tenth beside actors; an actor-only node keeps
/// a tenth out of its residents as before.
#[test]
fn front_slots_by_default_follow_what_the_node_serves() {
    assert_eq!(
        super::front_requests(None, 1000, true, false).unwrap(),
        1000
    );
    assert_eq!(super::front_requests(None, 1, true, false).unwrap(), 1);
    assert_eq!(super::front_requests(None, 1000, true, true).unwrap(), 100);
    assert_eq!(super::front_requests(None, 1000, false, true).unwrap(), 100);
    // `--app --max-instances 1`: no room for the front's slot and an
    // actor.
    assert!(super::front_requests(None, 1, true, true).is_err());
    assert_eq!(
        super::front_requests(Some(7), 1000, true, false).unwrap(),
        7
    );
    assert!(super::front_requests(Some(1000), 1000, true, true).is_err());
}

/// `serve --app` follows only a rooted `current` (token 3).
#[test]
fn a_current_from_before_0_4_is_refused_at_start() {
    use wasmkeep_server::apps::Current;
    let old = Current::parse(b"v 3 2\n").unwrap();
    let e = super::require_rooted(&old, "acme", "shop", "s3://b/p")
        .unwrap_err()
        .to_string();
    assert!(e.contains("cluster migrate --bucket s3://b/p"), "{e}");
    assert!(e.contains("0.8.1"), "{e}");
    assert!(e.contains("acme/shop"), "{e}");
    let rooted = Current::parse(b"v 4 3\n").unwrap();
    super::require_rooted(&rooted, "acme", "shop", "s3://b/p").unwrap();
}

/// `cluster markers clean` was removed in 0.15: the command line no
/// longer has it (an app whose markers are not cleaned is cleaned with a
/// `wasmkeep` of 0.14, as every refusal says).
#[test]
fn cluster_markers_is_gone() {
    use clap::Parser as _;
    let e = super::Cli::try_parse_from([
        "wasmkeep", "cluster", "markers", "clean", "--bucket", "s3://b", "--app", "t/a",
    ])
    .expect_err("refused");
    assert_eq!(e.kind(), clap::error::ErrorKind::InvalidSubcommand, "{e}");
}

/// `serve --app` before the app's first deploy waits for one, reading
/// `current` as nodes read it for new versions, and goes on with the
/// version that lands; a stop signal while it waits ends it cleanly.
#[test]
fn a_node_started_before_the_first_deploy_waits_for_it() {
    use object_store::{ObjectStore, ObjectStoreExt as _, PutPayload, memory::InMemory};
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let store: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(InMemory::new());
    let app = super::AppRef::new(std::sync::Arc::clone(&store), "wk", "acme", "shop");
    let every = std::time::Duration::from_millis(20);
    rt.block_on(async {
        // Stopped while nothing is deployed: no version, no error.
        let stopped = super::first_deploy(
            &app,
            "acme/shop",
            "s3://b/wk",
            every,
            tokio::time::sleep(std::time::Duration::from_millis(100)),
        )
        .await
        .unwrap();
        assert!(stopped.is_none());
        // A deploy lands while it waits: that version.
        let deploy = async {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            store
                .put(
                    &"wk/apps/acme/shop/current".into(),
                    PutPayload::from("3313a78daa7324b0 1 3\n"),
                )
                .await
                .unwrap();
        };
        let (current, ()) = tokio::join!(
            super::first_deploy(
                &app,
                "acme/shop",
                "s3://b/wk",
                every,
                std::future::pending()
            ),
            deploy
        );
        let current = current.unwrap().unwrap();
        assert_eq!(
            (current.version.as_str(), current.seq),
            ("3313a78daa7324b0", 1)
        );
        // Already deployed: at once.
        let current = super::first_deploy(
            &app,
            "acme/shop",
            "s3://b/wk",
            every,
            std::future::pending(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(current.seq, 1);
    });
}

/// `serve`'s stop is latched: a SIGTERM that arrives once the wait for the
/// first deploy has ended, while the start goes on and nothing waits for a
/// signal, still stops the start's next step and the serving scope. A
/// fresh listener made after the signal would miss it (tokio drops a
/// signal no listener waits for once its handler is installed).
#[cfg(unix)]
#[test]
fn a_stop_signal_during_the_start_after_the_first_deploy_is_kept() {
    use std::time::Duration;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let stop = super::Stop::new();
        // Not listening yet: a step runs alone.
        assert_eq!(stop.or(async { 1 }).await, Some(1));
        // The wait for the first deploy listens, then ends: a deploy landed.
        assert!(
            tokio::time::timeout(Duration::from_millis(50), stop.wait())
                .await
                .is_err()
        );
        assert!(!stop.fired());
        // A SIGTERM during the start, nothing waiting for it.
        let killed = std::process::Command::new("kill")
            .args(["-TERM", &std::process::id().to_string()])
            .status()
            .unwrap();
        assert!(killed.success());
        // The start goes on meanwhile: the runtime takes the signal in.
        tokio::time::sleep(Duration::from_millis(200)).await;
        // The start's next step (the start check, say) is cut short.
        let step = stop.or(std::future::pending::<()>());
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), step)
                .await
                .expect("the start's step was not stopped"),
            None
        );
        assert!(stop.fired());
        // And the serving scope's stop resolves at once.
        tokio::time::timeout(Duration::from_secs(1), stop.wait())
            .await
            .expect("the serving scope's stop did not resolve");
    });
}

/// `actor move` runs the start check `serve` runs (ADR 0022): it
/// refuses a tenant whose state is still in the layout before 0.4.0,
/// naming the 0.8.1 migrate command, and writes nothing.
#[test]
fn actor_move_refuses_an_unmigrated_tenant() {
    use clap::Parser as _;
    use object_store::{
        ObjectStore, ObjectStoreExt as _, PutPayload, memory::InMemory, path::Path,
    };
    let store: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(InMemory::new());
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(store.put(&Path::from("wk/owners/acme/room/x"), PutPayload::from("x")))
        .unwrap();
    let super::Cli {
        command: super::Command::Actor(super::ActorCommand::Move(args)),
        ..
    } = super::Cli::try_parse_from([
        "wasmkeep",
        "actor",
        "move",
        "--app",
        "acme/shop",
        "room/x",
        "--to",
        "node-b",
        "--force",
        "--bucket",
        "s3://b/wk",
    ])
    .unwrap()
    else {
        unreachable!()
    };
    let e = super::actor_move_on(
        &args,
        || Ok((std::sync::Arc::clone(&store), "wk".into())),
        SETTLE,
    )
    .unwrap_err()
    .to_string();
    assert!(e.contains("layout from before 0.4.0"), "{e}");
    let listed: Vec<_> = rt.block_on(async {
        use futures_util::TryStreamExt as _;
        store.list(None).try_collect::<Vec<_>>().await.unwrap()
    });
    assert_eq!(listed.len(), 1, "{listed:?}");
}

/// The writer gate precedes both deleting an earlier move and writing its own,
/// even with --force, for a higher or unreadable floor, and for a missing one of an
/// app with state. A current floor remains writable.
#[test]
fn actor_move_checks_the_app_floor_before_any_mutation() {
    use clap::Parser as _;
    use object_store::{ObjectStore, ObjectStoreExt as _, memory::InMemory, path::Path};
    use wasmkeep_cluster::{
        app_format::floor,
        control::{self, Keys as _},
    };
    let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
    for (body, refused) in [
        (
            Some(floor::encode(floor::Minor {
                major: this.major,
                minor: this.minor + 1,
            })),
            true,
        ),
        (Some(b"unreadable floor".to_vec()), true),
        (Some(floor::encode(this)), false),
        (Some(floor::encode(floor::OLDEST)), false),
        (None, true),
    ] {
        let store: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(InMemory::new());
        let rt = tokio::runtime::Runtime::new().unwrap();
        let keys = wasmkeep_cluster::object_store::ObjectStoreBucket::new(store.clone(), "wk");
        let earlier = "state/acme/shop/moves/room/78/node-a";
        rt.block_on(async {
            keys.put_empty(earlier).await.unwrap();
            if let Some(body) = body {
                store
                    .put(&Path::from("wk/formats/acme/shop/floor"), body.into())
                    .await
                    .unwrap();
            }
        });
        let super::Cli {
            command: super::Command::Actor(super::ActorCommand::Move(args)),
            ..
        } = super::Cli::try_parse_from([
            "wasmkeep",
            "actor",
            "move",
            "--app",
            "acme/shop",
            "room/x",
            "--to",
            "node-b",
            "--force",
            "--bucket",
            "s3://b/wk",
        ])
        .unwrap()
        else {
            unreachable!()
        };
        let result = super::actor_move_on(&args, || Ok((store.clone(), "wk".into())), SETTLE);
        if refused {
            let error = result.unwrap_err().to_string();
            assert!(
                error.contains("older than the cluster")
                    || error.contains("unreadable")
                    || error.contains("from 0.19 on"),
                "{error}"
            );
            rt.block_on(async {
                assert!(keys.get_body(earlier).await.unwrap().is_some());
                assert!(
                    keys.get_body("state/acme/shop/moves/room/78/node-b")
                        .await
                        .unwrap()
                        .is_none()
                );
                assert!(keys.get_body(control::CHANGED).await.unwrap().is_none());
            });
        } else {
            result.unwrap();
        }
    }
}

/// `actor move` replaces the actor's request to another target (ADR 0017,
/// amendment of 2026-11-28): the bucket orders requests by whole seconds,
/// so two left side by side within one second could keep the earlier.
#[test]
fn actor_move_replaces_the_actors_earlier_request() {
    use clap::Parser as _;
    use object_store::{ObjectStore, memory::InMemory};
    let store: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(InMemory::new());
    let rt = tokio::runtime::Runtime::new().unwrap();
    finalized(&rt, &store);
    let mv = |actor: &str, to: &str| {
        let super::Cli {
            command: super::Command::Actor(super::ActorCommand::Move(args)),
            ..
        } = super::Cli::try_parse_from([
            "wasmkeep",
            "actor",
            "move",
            "--app",
            "acme/shop",
            actor,
            "--to",
            to,
            "--force",
            "--bucket",
            "s3://b/wk",
        ])
        .unwrap()
        else {
            unreachable!()
        };
        super::actor_move_on(
            &args,
            || Ok((std::sync::Arc::clone(&store), "wk".into())),
            SETTLE,
        )
        .unwrap();
    };
    mv("room/x", "node-a");
    mv("room/xy", "node-a");
    mv("room/x", "node-b");
    let mut listed: Vec<String> = rt.block_on(async {
        use futures_util::TryStreamExt as _;
        store
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .into_iter()
            .map(|m| m.location.to_string())
            .filter(|k| k.contains("/moves/"))
            // Each with an id of its own.
            .map(|k| k.rsplit_once('.').unwrap().0.to_owned())
            .collect()
    });
    listed.sort();
    assert_eq!(
        listed,
        [
            "wk/state/acme/shop/moves/room/78/node-b",
            "wk/state/acme/shop/moves/room/7879/node-a",
        ]
    );
}

/// How the move tests wait for the nodes: briefly.
const SETTLE: super::Settle = super::Settle {
    poll: std::time::Duration::from_millis(20),
    limit: std::time::Duration::from_millis(400),
};

/// Of two requests written at the same time, `actor move` waits for the
/// nodes to keep one and says which (ADR 0017, amendment of 2026-11-28),
/// or, past its wait, which one their rule keeps.
#[test]
fn a_concurrent_move_says_which_request_stands() {
    use object_store::{ObjectStore, ObjectStoreExt as _, memory::InMemory, path::Path};
    use wasmkeep_cluster::control;
    let store: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(InMemory::new());
    let keys =
        wasmkeep_cluster::object_store::ObjectStoreBucket::new(std::sync::Arc::clone(&store), "wk");
    let root = wasmkeep_cluster::state_root::StateRoot::new("", "acme", "shop");
    let mine = control::checked_move_key(&root, "room", "x", "node-b").unwrap();
    let theirs = control::checked_move_key(&root, "room", "x", "node-a").unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        for key in [&theirs, &mine] {
            store
                .put(&Path::from(format!("wk/{key}")), Vec::new().into())
                .await
                .unwrap();
            // Distinct times: mine is the newer.
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let listed = control::actor_moves(&keys, &mine).await.unwrap();
        assert_eq!(listed.len(), 2);
        // Nobody decides: the rule's pick (here the newest, mine).
        let said = super::settle_move(&keys, &mine, "node-b", listed.clone(), SETTLE).await;
        assert!(said.contains("keep the one to node-b"), "{said}");
        // A node deletes mine meanwhile.
        let (store2, gone) = (std::sync::Arc::clone(&store), format!("wk/{mine}"));
        let node = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            store2.delete(&Path::from(gone)).await.unwrap();
        });
        let said = super::settle_move(&keys, &mine, "node-b", listed, SETTLE).await;
        node.await.unwrap();
        assert!(
            said.contains("kept the one to node-a, and dropped this one"),
            "{said}"
        );
        let said = super::settle_move(&keys, &mine, "node-b", Vec::new(), SETTLE).await;
        assert!(
            said.contains("may have been carried out or replaced"),
            "{said}"
        );
    });
}

fn delete_args(extra: &[&str]) -> super::DeleteArgs {
    use clap::Parser as _;
    let mut argv = vec![
        "wasmkeep",
        "actor",
        "delete",
        "--app",
        "acme/shop",
        "room/x 1",
        "--bucket",
        "s3://b/wk",
    ];
    argv.extend_from_slice(extra);
    let super::Cli {
        command: super::Command::Actor(super::ActorCommand::Delete(args)),
        ..
    } = super::Cli::try_parse_from(argv).unwrap()
    else {
        unreachable!()
    };
    args
}

fn keys_of(store: &std::sync::Arc<dyn object_store::ObjectStore>) -> Vec<String> {
    use futures_util::TryStreamExt as _;
    let rt = tokio::runtime::Runtime::new().unwrap();
    let mut keys: Vec<String> = rt.block_on(async {
        store
            .list(None)
            .map_ok(|m| m.location.to_string())
            .try_collect()
            .await
            .unwrap()
    });
    keys.sort();
    keys
}

/// `actor delete` (ADR 0028) refuses an actor with nothing in the
/// bucket and writes nothing; otherwise it writes the request under the
/// app's root and waits for its key to be gone.
#[test]
fn actor_delete_writes_its_request_and_waits_for_it() {
    use clap::Parser as _;
    use object_store::{ObjectStore, ObjectStoreExt as _, PutPayload, memory::InMemory};
    let store: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(InMemory::new());
    let open = || Ok((std::sync::Arc::clone(&store), "wk".to_owned()));
    let poll = std::time::Duration::from_millis(20);
    let e = super::actor_delete_on(&delete_args(&["--no-wait"]), open, poll)
        .unwrap_err()
        .to_string();
    assert!(e.contains("no such actor"), "{e}");
    assert!(keys_of(&store).is_empty());
    // Its history: one segment.
    let rt = tokio::runtime::Runtime::new().unwrap();
    let segment = object_store::path::Path::from(format!(
        "wk/{}wal/1-1-0.ltx",
        wasmkeep_server::history_folder(
            &wasmkeep_cluster::state_root::StateRoot::new("", "acme", "shop"),
            "room",
            "x 1"
        )
    ));
    rt.block_on(store.put(&segment, PutPayload::from("x")))
        .unwrap();
    // That is no history that says what the actor is.
    let e = super::actor_delete_on(&delete_args(&["--no-wait"]), open, poll).unwrap_err();
    assert!(e.to_string().contains("could not be checked"), "{e}");
    assert_eq!(keys_of(&store).len(), 1);
    let delete_args = |more: &[&str]| delete_args(&[&["--accept-orphans"], more].concat());
    super::actor_delete_on(&delete_args(&["--no-wait"]), open, poll).unwrap();
    // The request, and `control/changed` rewritten after it, so nodes
    // list it within a period (ADR 0014, amendment of 2026-11-14).
    let all = keys_of(&store);
    assert!(all.contains(&"wk/control/changed".to_owned()), "{all:?}");
    assert_eq!(
        all.iter()
            .filter(|k| k.starts_with("wk/changes/acme/shop/"))
            .count(),
        2
    );
    let requests = |store: &std::sync::Arc<dyn ObjectStore>| -> Vec<String> {
        keys_of(store)
            .into_iter()
            .filter(|k| k != "wk/control/changed" && !k.starts_with("wk/changes/"))
            .collect()
    };
    let keys = requests(&store);
    assert_eq!(keys.len(), 2, "{keys:?}");
    assert_eq!(keys[0], segment.to_string());
    let request = keys[1].clone();
    let id = request
        .strip_prefix("wk/state/acme/shop/deletes/room/782031/")
        .unwrap_or_else(|| panic!("{request}"));
    assert_eq!(id.len(), 16, "{request}");
    // Nobody acts: it says so, and its request stays (a request of its
    // own, beside the first).
    let e = super::actor_delete_on(&delete_args(&["--wait", "0"]), open, poll)
        .unwrap_err()
        .to_string();
    assert!(e.contains("not deleted yet"), "{e}");
    assert_eq!(requests(&store).len(), 3);
    // Requests carried out as a node does: the outcome written, then
    // the request deleted.
    let carry_out = |store: &std::sync::Arc<dyn ObjectStore>, outcome: &str| {
        let rt = tokio::runtime::Runtime::new().unwrap();
        for k in keys_of(store)
            .into_iter()
            .filter(|k| k.contains("/deletes/") && !k.ends_with(".done") && !k.ends_with(".absent"))
        {
            for outcome in outcome.split_whitespace() {
                rt.block_on(store.put(
                    &object_store::path::Path::from(format!("{k}{outcome}")),
                    PutPayload::new(),
                ))
                .unwrap();
            }
            rt.block_on(store.delete(&object_store::path::Path::from(k)))
                .unwrap();
        }
    };
    carry_out(&store, "");
    let run_with = |outcome: &'static str| {
        let remover = std::sync::Arc::clone(&store);
        let node = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(200));
            carry_out(&remover, outcome);
        });
        let r = super::actor_delete_on(&delete_args(&["--wait", "10"]), open, poll)
            .map_err(|e| e.to_string());
        node.join().unwrap();
        r
    };
    // Dropped without an outcome (expired): not reported as deleted.
    let e = run_with("").unwrap_err();
    assert!(e.contains("dropped without an outcome"), "{e}");
    // No such actor, by the node's look.
    let e = run_with(".absent").unwrap_err();
    assert!(e.contains("no such actor"), "{e}");
    // One node carried it out, another that came later found nothing. In that
    // order: a look between the two writes sees the first alone.
    run_with(".done .absent").unwrap();
    // Carried out: done; outcomes remain readable for resumed waiters.
    run_with(".done").unwrap();
    assert!(requests(&store).iter().any(|key| key.ends_with(".done")));
    assert!(
        super::Cli::try_parse_from([
            "wasmkeep",
            "actor",
            "delete",
            "room/x",
            "--app",
            "acme/shop",
            "--bucket",
            "s3://b",
            "--wait",
            "3601",
        ])
        .is_err(),
        "a wait past the request's expiry"
    );
    assert!(
        super::Cli::try_parse_from([
            "wasmkeep",
            "actor",
            "delete",
            "room/x",
            "--app",
            "acme/shop",
            "--bucket",
            "s3://b",
            "--no-wait",
            "--wait",
            "5",
        ])
        .is_err(),
        "--no-wait with --wait"
    );
}

/// `actor move` names the actor's app with `--app`, or the implicit
/// app with `default/` in front (ADR 0022).
#[test]
fn a_moved_actor_is_named_within_its_app() {
    let shop = ("acme".to_owned(), "shop".to_owned());
    let owned = |t: &str, a: &str, c: &str, n: &str| {
        ((t.to_owned(), a.to_owned()), c.to_owned(), n.to_owned())
    };
    assert_eq!(
        move_target("room/lobby/1", Some(&shop)).unwrap(),
        owned("acme", "shop", "room", "lobby/1")
    );
    assert_eq!(
        move_target("default/room/x", None).unwrap(),
        owned("default", "default", "room", "x")
    );
    let e = move_target("acme/room/x", None).unwrap_err().to_string();
    assert!(e.contains("--app acme/APP room/x"), "{e}");
    assert!(move_target("room", Some(&shop)).is_err());
    assert!(move_target("room/", Some(&shop)).is_err());
    assert!(move_target("default/room", None).is_err());
}

/// The tenant kept in front with `--app` (the syntax before it) parses
/// as a class named like the tenant: allowed, with a warning.
#[test]
fn a_tenant_kept_in_front_with_app_gets_a_warning() {
    let shop = ("acme".to_owned(), "shop".to_owned());
    let w = move_target_warning("acme/room/lobby", Some(&shop)).expect("a warning");
    assert!(w.contains("room/lobby"), "{w}");
    assert!(move_target_warning("room/lobby", Some(&shop)).is_none());
    assert!(move_target_warning("default/room/x", None).is_none());
}

/// A move target that cannot take the actor gets a warning saying why.
#[test]
fn a_move_target_that_cannot_take_it_gets_a_warning() {
    use wasmkeep_cluster::membership::{DrainState, NodeInfo};
    let node = |drain| NodeInfo {
        clock_ms: None,
        id: "c".into(),
        address: "http://c:8080".into(),
        version: "0.0.0".into(),
        written_at_ms: 0,
        app: "acme/shop".into(),
        cluster_address: None,
        tls_pins: Vec::new(),
        drain,
        reads_secrets: true,
        instance: None,
        lease: None,
        load: None,
        can_place: false,
        can_witness: false,
        can_wasi3: false,
        can_run_jobs: false,
        can_gate: false,
        can_history_by_record: false,
        can_load_moves: false,
        can_sealed_state: false,
        sealed_state: None,
        pool_claims: Default::default(),
        witness_store: None,
        witness_says: Default::default(),
        https_ends: None,
        can_trace: false,
        process: None,
    };
    assert!(move_warnings(&node(Some(DrainState::Serving)), "acme/shop").is_empty());
    assert!(move_warnings(&node(None), "acme/shop").is_empty());
    // Another app's node, of the same tenant or not: it refuses the
    // hop (ADR 0022).
    for app in ["globex/shop", "acme/admin"] {
        let other = move_warnings(&node(None), app);
        assert!(
            other.len() == 1 && other[0].contains(&format!("not {app}")),
            "{other:?}"
        );
    }
    for state in [DrainState::Draining, DrainState::Drained] {
        let w = move_warnings(&node(Some(state)), "acme/shop");
        assert!(w.len() == 1 && w[0].contains("is draining"), "{w:?}");
    }
}

#[test]
fn bucket_urls_split_into_bucket_and_prefix() {
    assert_eq!(parse_bucket("s3://b").unwrap(), ("b", ""));
    assert_eq!(parse_bucket("s3://b/").unwrap(), ("b", ""));
    assert_eq!(parse_bucket("s3://b/prod/eu/").unwrap(), ("b", "prod/eu"));
    assert!(parse_bucket("b/prod").is_err());
    assert!(parse_bucket("s3:///prod").is_err());
}

#[test]
fn env_files_must_name_a_served_class() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("hub.env");
    std::fs::write(&file, "TOKEN=t\n").unwrap();
    #[cfg(unix)]
    std::fs::set_permissions(&file, std::os::unix::fs::PermissionsExt::from_mode(0o600)).unwrap();
    let env = load_env(&[("hub".into(), file.clone())], &["hub", "monitor"], true).unwrap();
    assert_eq!(env.for_class("hub").get("TOKEN").unwrap(), "t");
    let e = load_env(&[("hbu".into(), file.clone())], &["hub", "monitor"], true).unwrap_err();
    assert!(e.to_string().contains("no class hbu"), "{e}");
    let e = load_env(
        &[("hub".into(), dir.path().join("missing"))],
        &["hub"],
        true,
    )
    .unwrap_err();
    assert!(e.to_string().contains("missing"), "{e}");
    // With --app (not strict) a class the version lacks is only warned
    // about, and its values are kept for a deploy that brings it.
    let env = load_env(&[("gone".into(), file)], &["hub"], false).unwrap();
    assert_eq!(env.summary().len(), 1);
}

#[test]
fn secret_looking_configuration_is_named_without_its_value() {
    let vars = wasmkeep_server::env::parse(
        "URL=https://api.example.test/v1\n\
         DATABASE_URL=postgres://app:hunter2@db.internal/app\n\
         API_KEY=abc123\n\
         auth_header=xyz\n\
         PLAIN=https://user@example.test/\n\
         MODE=fast\n",
    )
    .unwrap();
    let warnings = super::secret_looking("hub", &vars);
    let named: Vec<&str> = ["API_KEY", "DATABASE_URL", "auth_header"].to_vec();
    assert_eq!(warnings.len(), named.len(), "{warnings:?}");
    for (w, name) in warnings.iter().zip(&named) {
        assert!(w.contains(&format!("hub: {name} ")), "{w}");
    }
    for value in ["hunter2", "abc123", "xyz", "postgres://"] {
        assert!(
            !warnings.concat().contains(value),
            "a value leaked: {value}"
        );
    }
}

#[test]
fn a_front_removed_beside_secrets_is_warned_about() {
    let removed = wasmkeep_server::apps::Diff {
        front: Some("removed"),
        ..Default::default()
    };
    // The set is sealed: whether it has `_front` entries is not
    // known without the key, so any set (or one not known) warns.
    let bucket = "s3://shop-bucket/prod";
    for secrets in [Some(true), None] {
        let w = super::front_secrets_warning(&removed, secrets, bucket, "acme", "shop").unwrap();
        assert!(w.contains("`_front`"), "{w}");
        // Both commands complete, as the secrets CLI parses them, once
        // the key file and the names are filled in.
        let commands: Vec<&str> = w.split('`').skip(1).step_by(2).collect();
        let runnable: Vec<&&str> = commands
            .iter()
            .filter(|c| c.starts_with("wasmkeep "))
            .collect();
        assert_eq!(runnable.len(), 2, "{w}");
        for (command, sub) in runnable.iter().zip(["list", "unset"]) {
            assert!(command.contains(&format!("secrets {sub} ")), "{command}");
            assert!(command.contains(&format!("--bucket {bucket}")), "{command}");
            assert!(command.contains("--app acme/shop"), "{command}");
            assert!(command.contains("--key KEY_FILE"), "{command}");
            let filled = command
                .replace("KEY_FILE", "/etc/wasmkeep/secrets.key")
                .replace("NAME...", "SESSION_KEY OTHER");
            let parsed = <super::Cli as clap::Parser>::try_parse_from(filled.split(' '));
            assert!(parsed.is_ok(), "{command}: {}", parsed.unwrap_err());
        }
        assert!(runnable[1].contains("--front NAME..."), "{w}");
        assert!(!w.contains(" if "), "plainly worded: {w}");
    }
    assert!(super::front_secrets_warning(&removed, Some(false), bucket, "acme", "shop").is_none());
    for front in [None, Some("added"), Some("changed"), Some("unchanged")] {
        let diff = wasmkeep_server::apps::Diff {
            front,
            ..Default::default()
        };
        assert!(super::front_secrets_warning(&diff, Some(true), bucket, "acme", "shop").is_none());
    }
}

/// The line a deploy ends with: a switch, a rollback (from which
/// version to which), or nothing changed (the sequence not bumped).
#[test]
fn a_deploy_says_whether_it_switched_rolled_back_or_changed_nothing() {
    let current = |version: &str, seq| wasmkeep_server::apps::Current {
        version: version.into(),
        seq,
        marked: true,
        rooted: true,
        trial: None,
    };
    let deployed =
        |version, seq, previous: Option<&str>, unchanged| wasmkeep_server::apps::Deployed {
            repaired: 0,
            current: current(version, seq),
            previous: previous.map(Into::into),
            copy_of: None,
            unchanged,
            diff: wasmkeep_server::apps::Diff::default(),
            newly_marked: false,
        };
    let (old, new) = ("3313a78daa7324b0", "8447609efdefe311");
    assert_eq!(
        super::deployed_line("acme", "shop", &deployed(new, 2, Some(old), false), false),
        "acme/shop: version 8447609efdefe311 is current (deploy 2)"
    );
    assert_eq!(
        super::deployed_line("acme", "shop", &deployed(new, 1, None, false), false),
        "acme/shop: version 8447609efdefe311 is current (deploy 1)"
    );
    let back = wasmkeep_server::apps::Deployed {
        copy_of: Some("b12d4cbcc397044d".into()),
        ..deployed(new, 3, Some(old), false)
    };
    assert_eq!(
        super::deployed_line("acme", "shop", &back, true),
        "rolled back acme/shop: 3313a78daa7324b0 -> b12d4cbcc397044d (deploy 3), as version \
         8447609efdefe311"
    );
    assert_eq!(
        super::deployed_line("acme", "shop", &deployed(new, 2, Some(new), true), false),
        "acme/shop: nothing changed: version 8447609efdefe311 is already current (deploy 2)"
    );
}

/// A rollback says which version it rolled back to above what changed,
/// and its note about the project file comes on the same stream, before
/// the line it ends with.
#[test]
fn a_rollback_names_its_version_above_its_changes() {
    let deployed = |unchanged| wasmkeep_server::apps::Deployed {
        repaired: 0,
        current: wasmkeep_server::apps::Current {
            version: "8447609efdefe311".into(),
            seq: 3,
            marked: true,
            rooted: true,
            trial: None,
        },
        previous: Some("3313a78daa7324b0".into()),
        copy_of: Some("b12d4cbcc397044d".into()),
        unchanged,
        diff: wasmkeep_server::apps::Diff {
            front: Some("changed"),
            ..Default::default()
        },
        newly_marked: false,
    };
    let note = "note: wasmkeep.toml may now describe another version than the one rolled \
                back to; the next deploy from it deploys the file again";
    assert_eq!(
        super::rollback_lines("acme", "shop", &deployed(false), Some("wasmkeep.toml")),
        [
            "rolling back acme/shop to b12d4cbcc397044d:",
            "  front: changed",
            note,
        ]
    );
    assert_eq!(
        super::rollback_lines("acme", "shop", &deployed(false), None),
        [
            "rolling back acme/shop to b12d4cbcc397044d:",
            "  front: changed"
        ]
    );
    // Nothing changed: no header over nothing.
    assert!(super::rollback_lines("acme", "shop", &deployed(true), None).is_empty());
}

/// Log lines carry colour codes only on a terminal, and not even there
/// under NO_COLOR (set and not empty).
#[test]
fn logs_are_coloured_only_on_a_terminal_without_no_color() {
    use std::ffi::OsString;
    assert!(super::log_colours(true, None));
    assert!(super::log_colours(true, Some(OsString::new())));
    assert!(!super::log_colours(true, Some(OsString::from("1"))));
    assert!(!super::log_colours(false, None));
    assert!(!super::log_colours(false, Some(OsString::from("1"))));
}

#[test]
fn a_rename_that_drops_a_rule_is_warned_about() {
    let diff = wasmkeep_server::apps::Diff {
        added: vec!["monitors".into()],
        removed: vec![("monitor".into(), Some("existing".into()))],
        ..Default::default()
    };
    let w = super::deploy_warnings(&diff, None);
    assert_eq!(w.len(), 1);
    assert!(w[0].contains("--access monitors="), "{}", w[0]);
    let ruled = wasmkeep_server::apps::Diff {
        added_rules: [("monitors".into(), "existing".into())].into(),
        ..diff.clone()
    };
    assert!(super::deploy_warnings(&ruled, None).is_empty());
    let open_removed = wasmkeep_server::apps::Diff {
        removed: vec![("old".into(), None)],
        ..diff
    };
    assert!(super::deploy_warnings(&open_removed, None).is_empty());
}

#[test]
fn requires_flags_parse_and_renames_are_warned_about() {
    let (class, names) = super::parse_requires("hub=TOKEN,URL").unwrap();
    assert_eq!(class, "hub");
    assert_eq!(names.into_iter().collect::<Vec<_>>(), ["TOKEN", "URL"]);
    assert!(
        super::parse_requires("hub=").unwrap().1.is_empty(),
        "removes"
    );
    for bad in ["hub", "=TOKEN", "hub=1BAD", "hub=A B"] {
        assert!(super::parse_requires(bad).is_err(), "{bad}");
    }
    let diff = wasmkeep_server::apps::Diff {
        added: vec!["hub2".into()],
        requires: vec![
            "hub: TOKEN no longer required (class removed)".into(),
            "hub: URL no longer required (class removed)".into(),
        ],
        ..Default::default()
    };
    let w = super::deploy_warnings(&diff, None);
    assert_eq!(w.len(), 1, "{w:?}");
    assert!(w[0].starts_with("hub had required values"), "{}", w[0]);
    assert!(w[0].contains("--requires"), "{}", w[0]);
    // From the file: what to set in it, never a flag it refuses.
    let w = super::deploy_warnings(&diff, Some("wasmkeep.toml"));
    assert_eq!(w.len(), 1, "{w:?}");
    assert!(
        w[0].contains("set requires in [classes.hub2] of wasmkeep.toml"),
        "{}",
        w[0]
    );
    assert!(!w[0].contains("--"), "{}", w[0]);
    // The added class has required names of its own: no warning.
    let given = wasmkeep_server::apps::Diff {
        requires: [
            diff.requires.clone(),
            vec!["hub2: TOKEN now required".into()],
        ]
        .concat(),
        ..diff.clone()
    };
    assert!(super::deploy_warnings(&given, None).is_empty());
    assert!(super::deploy_warnings(&given, Some("wasmkeep.toml")).is_empty());
    // Two added, one with names: the warning names the other.
    let one = wasmkeep_server::apps::Diff {
        added: vec!["hub2".into(), "other".into()],
        ..given
    };
    let w = super::deploy_warnings(&one, None);
    assert_eq!(w.len(), 1, "{w:?}");
    assert!(w[0].contains("while other was added"), "{}", w[0]);
}

#[test]
fn a_rename_from_the_file_says_what_to_set_in_it() {
    let diff = wasmkeep_server::apps::Diff {
        added: vec!["monitors".into()],
        added_rules: [("monitors".into(), "open".into())].into(),
        removed: vec![("monitor".into(), Some("existing".into()))],
        ..Default::default()
    };
    let w = super::deploy_warnings(&diff, Some("app/wasmkeep.toml"));
    assert_eq!(w.len(), 1, "{w:?}");
    assert!(
        w[0].contains("set access in [classes.monitors] of app/wasmkeep.toml"),
        "{}",
        w[0]
    );
    assert!(!w[0].contains("--access"), "{}", w[0]);
}

/// A deploy that changes nothing prints no change lines, from the
/// file or with flags: its last line says nothing changed.
#[test]
fn a_no_op_deploy_prints_no_changes() {
    let diff = wasmkeep_server::apps::Diff {
        front: Some("unchanged"),
        open_past_front: vec!["c".into()],
        ..Default::default()
    };
    let deployed = |unchanged| wasmkeep_server::apps::Deployed {
        repaired: 0,
        current: wasmkeep_server::apps::Current {
            version: "8447609efdefe311".into(),
            seq: 2,
            marked: true,
            rooted: true,
            trial: None,
        },
        previous: Some("8447609efdefe311".into()),
        copy_of: None,
        unchanged,
        diff: diff.clone(),
        newly_marked: false,
    };
    for from_file in [false, true] {
        assert!(super::change_lines(&deployed(true), from_file).is_empty());
    }
    // A change with flags prints its lines; from the file, the plan did.
    assert_eq!(
        super::change_lines(&deployed(false), false),
        [
            "  front: unchanged",
            "  class c: open, reachable at /actor/c/<name>, past the front"
        ]
    );
    assert!(super::change_lines(&deployed(false), true).is_empty());
}

#[test]
fn idle_limits_and_app_delete_parse() {
    use clap::Parser as _;
    // ADR 0028: --expire-after-idle CLASS=DURATION, CLASS= removes it.
    let deploy = |args: &[&str]| {
        super::Cli::try_parse_from(
            ["wasmkeep", "deploy", "--app", "t/a", "--bucket", "s3://b"]
                .iter()
                .chain(args),
        )
    };
    let limits = |args: &[&str]| match deploy(args).unwrap().command {
        super::Command::Deploy(d) => d.expire_after_idle,
        _ => unreachable!(),
    };
    assert_eq!(
        limits(&[
            "--expire-after-idle",
            "carts=7d",
            "--expire-after-idle",
            "rooms="
        ]),
        [
            ("carts".to_owned(), Some(7 * 86_400)),
            ("rooms".to_owned(), None)
        ]
    );
    for bad in [
        "carts=30m",
        "carts=7",
        "carts",
        "=7d",
        "_front=7d",
        "carts=7w",
    ] {
        assert!(deploy(&["--expire-after-idle", bad]).is_err(), "{bad}");
    }
    assert!(deploy(&["--rollback", "--expire-after-idle", "c=1h"]).is_err());
    // A rollback restores the previous version's write modes as they were
    // (issue #488): --writes beside it is refused, not ignored.
    assert!(deploy(&["--rollback", "--writes", "orders=strict"]).is_err());
    assert!(deploy(&["--recreate", "--actor", "c=c.wasm"]).is_ok());
    assert!(deploy(&["--recreate", "--rollback"]).is_err());
    // `app delete --app T/A --bucket ...`, with its wait and --force.
    let delete = |args: &[&str]| {
        super::Cli::try_parse_from(["wasmkeep", "app", "delete"].iter().chain(args))
    };
    match delete(&["--app", "acme/legacy", "--bucket", "s3://b/p"])
        .unwrap()
        .command
    {
        super::Command::App(super::AppCommand::Delete(d)) => {
            assert_eq!(d.app, ("acme".to_owned(), "legacy".to_owned()));
            assert_eq!((d.wait, d.force), (60, false));
        }
        _ => unreachable!(),
    }
    assert!(
        delete(&[
            "--app",
            "acme/legacy",
            "--bucket",
            "s3://b",
            "--wait",
            "5",
            "--force"
        ])
        .is_ok()
    );
    assert!(
        delete(&["--bucket", "s3://b"]).is_err(),
        "--app is required"
    );
    assert!(delete(&["--app", "acme", "--bucket", "s3://b"]).is_err());
}

/// `app delete` against a bucket with no node: the tombstone, every key
/// of the app but it removed, other apps untouched; run again, it
/// finishes; the implicit app is refused.
#[test]
fn app_delete_removes_both_prefixes_and_keeps_the_tombstone() {
    use object_store::ObjectStoreExt as _;
    let store: std::sync::Arc<dyn object_store::ObjectStore> =
        std::sync::Arc::new(object_store::memory::InMemory::new());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let keys = [
        "p/apps/acme/legacy/current",
        "p/apps/acme/legacy/0123/manifest",
        "p/apps/acme/legacy/secrets/0000000000000001",
        "p/state/acme/legacy/actors/c/n/wal/1",
        "p/state/acme/legacy/owners/c/n",
        "p/state/acme/other/owners/c/n",
        "p/apps/acme/legacy-two/current",
        "p/usage/acme/legacy/2026-12-27/n-00000000000000000000000000000001",
    ];
    rt.block_on(async {
        for k in keys {
            store
                .put(&object_store::path::Path::from(k), b"x".to_vec().into())
                .await
                .unwrap();
        }
    });
    let ask = wasmkeep_server::apps::DeleteApp {
        resume: None,
        wait: std::time::Duration::from_secs(1),
        force: false,
        who: "test".into(),
        late: std::time::Duration::from_millis(10),
    };
    let run = |tenant: &str, app: &str| {
        let mut said = Vec::new();
        let out = rt.block_on(wasmkeep_server::apps::delete_app(
            std::sync::Arc::clone(&store),
            "p",
            tenant,
            app,
            &ask,
            &mut |l| said.push(l),
            std::time::Duration::from_millis(10),
            std::time::Duration::from_millis(10),
        ));
        (out, said)
    };
    let (out, said) = run("acme", "legacy");
    assert!(
        out.as_ref().unwrap().contains("5 object(s) removed"),
        "{out:?}"
    );
    assert!(said[0].contains("tombstone written"), "{said:?}");
    let left: Vec<String> = rt.block_on(async {
        use futures_util::TryStreamExt as _;
        store
            .list(None)
            .map_ok(|m| m.location.to_string())
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
    });
    assert_eq!(
        left,
        [
            "p/apps/acme/legacy-two/current",
            // The change marker stays with the tombstone.
            "p/apps/acme/legacy/changed",
            "p/apps/acme/legacy/deleted",
            // When it last deleted: what `deploy --recreate` waits after.
            "p/probe/delete/acme/legacy",
            "p/state/acme/other/owners/c/n",
            "p/usage/acme/legacy/2026-12-27/n-00000000000000000000000000000001",
        ]
    );
    let (out, said) = run("acme", "legacy");
    assert!(out.unwrap().contains("0 object(s) removed"));
    assert!(said[0].contains("already deleted"), "{said:?}");
    assert!(run("acme", "none").0.is_err(), "no such app");
    assert!(run("default", "default").0.is_err(), "the implicit app");
}

#[test]
fn deploy_flags_parse() {
    use clap::Parser as _;
    let parse = |args: &[&str]| {
        super::Cli::try_parse_from(
            ["wasmkeep", "deploy", "--app", "t/a", "--bucket", "s3://b"]
                .iter()
                .chain(args),
        )
    };
    assert!(parse(&["--access", "monitor=existing"]).is_ok());
    assert!(parse(&["--config", "hub=hub.env", "--config", "old="]).is_ok());
    assert!(parse(&["--rollback", "--allow-reopen"]).is_ok());
    assert!(parse(&["--allow-reopen"]).is_err(), "only with --rollback");
    assert!(parse(&["--rollback", "--access", "c=open"]).is_err());
    assert!(parse(&["--rollback", "--config", "c=f"]).is_err());
    assert!(parse(&["--access", "c=closed"]).is_err());
    // The front's flags (ADR 0023).
    assert!(parse(&["--front", "front.wasm"]).is_ok());
    assert!(parse(&["--no-front"]).is_ok());
    assert!(parse(&["--front", "f.wasm", "--no-front"]).is_err());
    assert!(parse(&["--front-config", "front.env", "--front-requires", "A,B"]).is_ok());
    assert!(parse(&["--front-config", "", "--front-requires", ""]).is_ok());
    assert!(parse(&["--front-requires", "1BAD"]).is_err());
    assert!(parse(&["--front-requires", "A,A"]).is_err());
    for flag in [
        &["--front", "f.wasm"][..],
        &["--no-front"],
        &["--front-config", "f.env"],
        &["--front-requires", "A"],
    ] {
        let mut args = vec!["--rollback"];
        args.extend_from_slice(flag);
        assert!(parse(&args).is_err(), "{flag:?}");
    }
    let requires = |args: &[&str]| match parse(args).unwrap().command {
        super::Command::Deploy(d) => d.front_requires,
        _ => unreachable!(),
    };
    assert_eq!(
        requires(&["--front-requires", "B,A"]),
        Some(["A".to_owned(), "B".to_owned()].into())
    );
    assert_eq!(
        requires(&["--front-requires", ""]),
        Some(Default::default())
    );
    // The front's scope is not a class: its own flags give its values.
    let class_flags = |args: &[&str]| match parse(args).unwrap().command {
        super::Command::Deploy(d) => super::refuse_front_scope(&d).map_err(|e| e.to_string()),
        _ => unreachable!(),
    };
    assert!(class_flags(&["--config", "c=f.env", "--requires", "c=A"]).is_ok());
    for (args, flag, own) in [
        (
            &["--config", "_front=f.env"][..],
            "--config",
            "--front-config FILE",
        ),
        (&["--config", "_front="], "--config", "--front-config FILE"),
        (
            &["--requires", "_front=A"],
            "--requires",
            "--front-requires NAMES",
        ),
        (&["--access", "_front=open"], "--access", "no access rule"),
    ] {
        let e = class_flags(args).unwrap_err();
        assert!(
            e.starts_with(&format!("{flag} _front=...: {flag} takes classes")),
            "{e}"
        );
        assert!(e.contains(own), "{e}");
    }
    let retention = |args: &[&str]| match parse(args).unwrap().command {
        super::Command::Deploy(d) => d.version_retention_secs,
        _ => unreachable!(),
    };
    assert_eq!(retention(&["--rollback"]), 3600, "an hour by default");
    assert_eq!(
        retention(&["--rollback", "--version-retention-secs", "0"]),
        0
    );
}

#[test]
fn broken_pipes_are_told_from_other_failures() {
    assert!(super::is_broken_pipe_panic(
        "failed printing to stdout: Broken pipe (os error 32)"
    ));
    assert!(super::is_broken_pipe_panic(
        "failed printing to stderr: Broken pipe (os error 32)"
    ));
    assert!(!super::is_broken_pipe_panic(
        "failed printing to stdout: No space left on device (os error 28)"
    ));
    assert!(!super::is_broken_pipe_panic("Broken pipe somewhere else"));
}

#[test]
fn a_drain_request_names_both_states() {
    let said = super::drain_asked("a");
    assert!(said.starts_with("Asked a to drain; "), "{said}");
    assert!(
        said.contains("`draining`, then `drained` once its actors are handed over"),
        "{said}"
    );
    assert!(said.contains("straight to `drained`"), "{said}");
    assert!(!said.contains("within a few seconds"), "{said}");
}

#[test]
fn a_node_following_an_app_takes_its_rules_from_the_deploy() {
    let mut deployed = wasmkeep_server::AccessRules::default();
    deployed.apply("monitor", "existing").unwrap();
    let flags = vec![("monitor".to_owned(), "internal".to_owned())];
    let served = ["hub", "monitor"];
    // --access refused, with the command to run.
    let e = super::serve_app_rules(&flags, &served, deployed.clone(), "t", "a")
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("wasmkeep deploy --app t/a --bucket ... --access monitor=internal"),
        "{e}"
    );
    let rules = super::serve_app_rules(&[], &served, deployed, "t", "a").unwrap();
    assert_eq!(rules.of("monitor"), wasmkeep_server::Access::Existing);
}

/// The upgrade floor of `acme/shop` under `wk/`, at the oldest one this version
/// takes over.
fn finalized(rt: &tokio::runtime::Runtime, store: &std::sync::Arc<dyn object_store::ObjectStore>) {
    use object_store::{ObjectStoreExt as _, path::Path};
    use wasmkeep_cluster::app_format::floor;
    let body = floor::encode(floor::OLDEST);
    let at = Path::from("wk/formats/acme/shop/floor");
    rt.block_on(store.put(&at, body.into())).unwrap();
}

/// `wasmkeep serve` with the cluster flags and `extra`.
fn parse_serve(extra: &[&str]) -> Result<super::ServeArgs, String> {
    use clap::Parser as _;
    let mut argv = vec![
        "wasmkeep",
        "serve",
        "--actor",
        "counter=counter.wasm",
        "--node-id",
        "a",
        "--advertise",
        "http://10.0.0.11:8080",
        "--bucket",
        "s3://b",
    ];
    argv.extend_from_slice(extra);
    match super::Cli::try_parse_from(argv).map_err(|e| e.to_string())? {
        super::Cli {
            command: super::Command::Serve(args),
            ..
        } => Ok(*args),
        _ => unreachable!(),
    }
}

#[test]
fn cluster_listener_flags_come_together_and_need_a_cluster() {
    let args = parse_serve(&[
        "--cluster-listen",
        "0.0.0.0:7443",
        "--cluster-advertise",
        "https://10.0.0.11:7443",
    ])
    .unwrap();
    assert_eq!(args.cluster_listen, Some("0.0.0.0:7443".parse().unwrap()));
    assert_eq!(
        args.cluster_advertise.as_deref(),
        Some("https://10.0.0.11:7443")
    );
    assert!(parse_serve(&[]).unwrap().cluster_listen.is_none());

    let e = parse_serve(&["--cluster-advertise", "https://10.0.0.11:7443"]).unwrap_err();
    assert!(e.contains("--cluster-listen"), "{e}");
    let e = parse_serve(&["--cluster-listen", "0.0.0.0:7443"]).unwrap_err();
    assert!(e.contains("--cluster-advertise"), "{e}");
    for plain in [
        "http://10.0.0.11:7443",
        "10.0.0.11:7443",
        "https://",
        "https://:7443",
    ] {
        let e = parse_serve(&[
            "--cluster-listen",
            "0.0.0.0:7443",
            "--cluster-advertise",
            plain,
        ])
        .unwrap_err();
        assert!(e.contains("https://"), "{plain}: {e}");
    }

    // Without the cluster flags.
    use clap::Parser as _;
    let e = super::Cli::try_parse_from([
        "wasmkeep",
        "serve",
        "--actor",
        "counter=counter.wasm",
        "--cluster-listen",
        "0.0.0.0:7443",
        "--cluster-advertise",
        "https://10.0.0.11:7443",
    ])
    .unwrap_err()
    .to_string();
    assert!(e.contains("--node-id"), "{e}");
}

#[test]
fn plaintext_between_nodes_is_refused_by_default() {
    use super::ClusterPlaintext;
    let listen = [
        "--cluster-listen",
        "0.0.0.0:7443",
        "--cluster-advertise",
        "https://10.0.0.11:7443",
    ];
    assert_eq!(
        parse_serve(&[]).unwrap().cluster_plaintext,
        ClusterPlaintext::Refuse
    );
    assert_eq!(
        parse_serve(&listen).unwrap().cluster_plaintext,
        ClusterPlaintext::Refuse
    );
    let args = parse_serve(&[&listen[..], &["--cluster-plaintext", "refuse"]].concat()).unwrap();
    assert_eq!(args.cluster_plaintext, ClusterPlaintext::Refuse);
    let args = parse_serve(&["--cluster-plaintext", "accept"]).unwrap();
    assert_eq!(args.cluster_plaintext, ClusterPlaintext::Accept);

    // Whether a cluster node has a listener is checked when it starts
    // (tests/cluster_tls.rs): a single node has none and needs none.
    let e = parse_serve(&["--cluster-plaintext", "never"]).unwrap_err();
    assert!(e.contains("accept") && e.contains("refuse"), "{e}");
}

#[test]
fn access_rules_must_name_a_served_class() {
    let (class, mode) = super::parse_access("monitor=existing").unwrap();
    let rules = super::access_rules(&[(class, mode)], &["hub", "monitor"]).unwrap();
    assert_eq!(rules.of("monitor"), wasmkeep_server::Access::Existing);
    assert!(super::parse_access("monitor=closed").is_err());
    assert!(super::parse_access("monitor").is_err());
    assert!(super::parse_access("hub=internal:main").is_err());
    let (class, mode) = super::parse_access("hub=existing:main").unwrap();
    let rules = super::access_rules(&[(class, mode)], &["hub"]).unwrap();
    assert_eq!(
        rules.for_actor("hub", "main"),
        wasmkeep_server::Access::Open
    );
    let typo = vec![("monitr".to_owned(), "internal".to_owned())];
    assert!(super::access_rules(&typo, &["monitor"]).is_err());
}

/// `deploy --writes CLASS=MODE` (ADR 0034, section 15): a mode by its
/// name, for a class; anything else is refused when parsed.
#[test]
fn writes_flag_parses_a_class_and_a_mode() {
    use super::{Cli, Command, parse_writes};
    use wasmkeep_server::apps::Writes;
    assert_eq!(
        parse_writes("rooms=batched").unwrap(),
        ("rooms".to_owned(), Writes::Batched)
    );
    assert_eq!(
        parse_writes("rooms=strict").unwrap(),
        ("rooms".to_owned(), Writes::Strict)
    );
    assert_eq!(
        parse_writes("rooms=gated").unwrap(),
        ("rooms".to_owned(), Writes::Gated)
    );
    for bad in ["rooms", "rooms=held", "=batched", "_front=batched"] {
        assert!(parse_writes(bad).is_err(), "{bad}");
    }
    let args = <Cli as clap::Parser>::try_parse_from([
        "wasmkeep",
        "deploy",
        "--bucket",
        "file:///tmp/b",
        "--writes",
        "rooms=batched",
        "--writes",
        "chat=strict",
    ])
    .unwrap();
    match args.command {
        Command::Deploy(d) => assert_eq!(d.writes.len(), 2),
        _ => panic!("not a deploy"),
    }
}

/// `serve --writes CLASS=MODE` (ADR 0034, ADR 0046): the batched and the
/// `peer-held` classes of the ones given with `--actor`, refused for a
/// class not served or with `--app` (a deployed version names its own).
#[test]
fn serve_writes_names_served_classes_only() {
    use super::serve_writes;
    use wasmkeep_server::apps::Writes;
    let served = ["t", "rooms", "counter"];
    let given = vec![
        ("rooms".to_owned(), Writes::Batched),
        ("t".to_owned(), Writes::Strict),
        ("counter".to_owned(), Writes::Batched),
        ("counter".to_owned(), Writes::PeerHeld),
        ("t".to_owned(), Writes::Gated),
    ];
    let [batched, peer_held, gated] = serve_writes(&given, &served, false).unwrap();
    assert_eq!(gated.into_iter().collect::<Vec<_>>(), vec!["t".to_owned()]);
    assert_eq!(
        batched.into_iter().collect::<Vec<_>>(),
        vec!["rooms".to_owned()]
    );
    assert_eq!(
        peer_held.into_iter().collect::<Vec<_>>(),
        vec!["counter".to_owned()],
        "the last mode given wins"
    );
    assert!(serve_writes(&[("other".to_owned(), Writes::Batched)], &served, false).is_err());
    assert!(serve_writes(&given, &served, true).is_err(), "with --app");
    let [batched, peer_held, gated] = serve_writes(&[], &served, true).unwrap();
    assert!(batched.is_empty() && peer_held.is_empty() && gated.is_empty());
}

// An operation handle must be accepted without selecting a new operation.
fn resume_cli(command: &[&str]) {
    use clap::Parser as _;
    let mut argv = vec!["wasmkeep"];
    argv.extend_from_slice(command);
    argv.extend_from_slice(&[
        "--bucket",
        "s3://b",
        "--app",
        "acme/shop",
        "--resume",
        "0123456789abcdef",
    ]);
    assert!(super::Cli::try_parse_from(argv).is_ok());
}
#[test]
fn stable_id_actor_delete_resume() {
    resume_cli(&["actor", "delete", "room/x"]);
}
#[test]
fn stable_id_app_delete_resume() {
    resume_cli(&["app", "delete"]);
}
#[test]
fn stable_id_actor_restore_resume() {
    resume_cli(&["actor", "restore", "room/x"]);
}
#[test]
fn stable_id_backup_restore_resume() {
    resume_cli(&["backup", "restore", "--from", "s3://archive"]);
}

#[test]
fn stable_id_actor_delete_timeout_finish_recreate_resume() {
    use object_store::{ObjectStoreExt as _, path::Path};
    let store: std::sync::Arc<dyn object_store::ObjectStore> =
        std::sync::Arc::new(object_store::memory::InMemory::new());
    let rt = tokio::runtime::Runtime::new().unwrap();
    let history = Path::from(
        "wk/state/acme/shop/actors/room/x%201/snapshot/0000000000000001-0000000000000001.ltx",
    );
    rt.block_on(store.put(&history, b"history present".to_vec().into()))
        .unwrap();
    let open = || Ok((store.clone(), "wk".into()));
    let poll = std::time::Duration::ZERO;
    let args = delete_args(&["--accept-orphans", "--wait", "0"]);
    assert!(super::actor_delete_on(&args, open, poll).is_err());
    let request = keys_of(&store)
        .into_iter()
        .find(|k| k.contains("/deletes/"))
        .unwrap();
    let id = request.rsplit('/').next().unwrap();
    rt.block_on(async {
        store
            .put(
                &Path::from(format!("wk/{}.done", request.strip_prefix("wk/").unwrap())),
                Vec::new().into(),
            )
            .await
            .unwrap();
        store.delete(&Path::from(request.as_str())).await.unwrap();
        store
            .put(&history, b"new incarnation".to_vec().into())
            .await
            .unwrap();
    });
    let app_keys = || {
        keys_of(&store)
            .into_iter()
            .filter(|k| !k.starts_with("wk/changes/"))
            .collect::<Vec<_>>()
    };
    let before = app_keys();
    let all = keys_of(&store);
    for unknown in ["deadbeef", "../../invalid"] {
        assert!(
            super::actor_delete_on(
                &delete_args(&["--resume", unknown, "--wait", "0"]),
                open,
                poll
            )
            .is_err()
        );
        // Refused: not even a record of it.
        assert_eq!(keys_of(&store), all);
    }

    for _ in 0..2 {
        super::actor_delete_on(&delete_args(&["--resume", id, "--wait", "0"]), open, poll).unwrap();
        assert_eq!(app_keys(), before);
    }
    rt.block_on(store.delete(&Path::from(format!("{request}.done"))))
        .unwrap();
    let expired = app_keys();
    assert!(
        super::actor_delete_on(&delete_args(&["--resume", id, "--no-wait"]), open, poll).is_err()
    );
    assert_eq!(app_keys(), expired);
    assert_eq!(
        rt.block_on(async { store.get(&history).await.unwrap().bytes().await.unwrap() }),
        "new incarnation"
    );
}

#[test]
fn stable_id_app_delete_timeout_finish_recreate_resume() {
    use object_store::{ObjectStoreExt as _, path::Path};
    let store: std::sync::Arc<dyn object_store::ObjectStore> =
        std::sync::Arc::new(object_store::memory::InMemory::new());
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let current = Path::from("apps/acme/shop/current");
        store.put(&current, b"old".to_vec().into()).await.unwrap();
        let mut ask = wasmkeep_server::apps::DeleteApp {
            resume: None,
            wait: std::time::Duration::ZERO,
            force: false,
            who: "test".into(),
            late: std::time::Duration::from_secs(10),
        };
        let run = |ask: wasmkeep_server::apps::DeleteApp| {
            let store = store.clone();
            async move {
                wasmkeep_server::apps::delete_app(
                    store,
                    "",
                    "acme",
                    "shop",
                    &ask,
                    &mut |_| {},
                    std::time::Duration::ZERO,
                    std::time::Duration::ZERO,
                )
                .await
            }
        };
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), run(ask.clone()))
                .await
                .is_err()
        );
        let app = wasmkeep_server::apps::AppRef::new(store.clone(), "", "acme", "shop");
        let tombstone = app.tombstone().await.unwrap().unwrap();
        let id = tombstone
            .lines()
            .find_map(|s| s.strip_prefix("id "))
            .unwrap()
            .to_owned();
        ask.late = std::time::Duration::ZERO;
        run(ask.clone()).await.unwrap();
        ask.resume = Some(id.clone());
        for _ in 0..2 {
            run(ask.clone()).await.unwrap();
        }
        app.recreate(std::time::Duration::ZERO).await.unwrap();
        store
            .put(&current, b"new incarnation".to_vec().into())
            .await
            .unwrap();
        ask.resume = Some(id);
        for _ in 0..2 {
            assert!(run(ask.clone()).await.is_err());
            assert!(app.tombstone().await.unwrap().is_none());
            assert_eq!(
                store.get(&current).await.unwrap().bytes().await.unwrap(),
                "new incarnation"
            );
        }
    });
}

/// ADR 0038, M6: `cluster drain --process ID` drains every node id that
/// process runs.
#[test]
fn a_process_is_drained_through_every_node_id_it_runs() {
    use clap::Parser as _;
    let parse = |argv: &[&str]| {
        super::Cli::try_parse_from(argv)
            .map(|_| ())
            .map_err(|e| e.to_string())
    };
    assert!(
        parse(&[
            "wasmkeep",
            "cluster",
            "drain",
            "--process",
            "edge-1",
            "--bucket",
            "s3://b"
        ])
        .is_ok()
    );
    assert!(parse(&["wasmkeep", "cluster", "drain", "a", "--bucket", "s3://b"]).is_ok());
    assert!(parse(&["wasmkeep", "cluster", "drain", "--bucket", "s3://b"]).is_err());
    assert!(
        parse(&[
            "wasmkeep",
            "cluster",
            "drain",
            "a",
            "--process",
            "edge-1",
            "--bucket",
            "s3://b"
        ])
        .is_err()
    );
    let n = |id: &str, process: Option<&str>, at: u64| {
        let mut n = wasmkeep_cluster::membership::NodeInfo::decode(
            format!("wasmkeep-node 3\nlive test\n{at}\n{id}\nhttp://x\n0\nacme/shop\n").as_bytes(),
        )
        .unwrap();
        n.id = id.to_owned();
        n.written_at_ms = at;
        n.process = process.map(str::to_owned);
        n
    };
    let now = 1_000_000;
    let nodes = [
        n("shop-1", Some("edge-1"), now),
        n("blog-1", Some("edge-1"), now),
        n("shop-2", Some("edge-2"), now),
        n("old-1", Some("edge-1"), now - 600_000),
    ];
    assert_eq!(
        super::process_node_ids(&nodes, "edge-1", now, 30_000),
        ["blog-1", "shop-1"]
    );
    // A node started without a node file (one `wasmkeep serve` under a
    // plain unit) names no process: its id stands for it.
    let nodes = [
        n("plain-1", None, now),
        n("plain-2", None, now - 600_000),
        n("shop-1", Some("edge-1"), now),
        n("edge-1", None, now),
    ];
    assert_eq!(
        super::process_node_ids(&nodes, "plain-1", now, 30_000),
        ["plain-1"]
    );
    // Not one that is no longer live, nor one that names a process.
    assert!(super::process_node_ids(&nodes, "plain-2", now, 30_000).is_empty());
    assert!(super::process_node_ids(&nodes, "shop-1", now, 30_000).is_empty());
    // A process's name wins over a node id that happens to equal it.
    assert_eq!(
        super::process_node_ids(&nodes, "edge-1", now, 30_000),
        ["shop-1"]
    );
    // Even when that process is down: its stale heartbeats still name
    // it, so the plain node with its name is not drained in its place.
    let nodes = [
        n("shop-1", Some("edge-1"), now - 600_000),
        n("edge-1", None, now),
    ];
    assert!(super::process_node_ids(&nodes, "edge-1", now, 30_000).is_empty());
}

#[test]
fn assets_flags_conflicts() {
    use clap::Parser;
    for extra in [
        vec!["--assets-not-found", "spa"],
        vec!["--assets-front-first", "api/"],
        vec!["--assets", "web", "--no-assets"],
        vec!["--rollback", "--assets", "web"],
        vec!["--rollback", "--assets-verify"],
    ] {
        let mut args = vec![
            "wasmkeep",
            "deploy",
            "--app",
            "t/a",
            "--bucket",
            "s3://b",
            "--no-project",
        ];
        args.extend(extra);
        assert!(super::Cli::try_parse_from(args).is_err());
    }
}

#[test]
fn assets_unchanged_report_counts_the_index_as_a_repair() {
    let mut deployed = wasmkeep_server::apps::Deployed {
        current: wasmkeep_server::apps::Current {
            version: "0123456789abcdef".into(),
            seq: 1,
            marked: true,
            rooted: true,
            trial: None,
        },
        previous: Some("0123456789abcdef".into()),
        copy_of: None,
        unchanged: true,
        repaired: 0,
        newly_marked: false,
        diff: wasmkeep_server::apps::Diff {
            assets: Some("unchanged"),
            ..Default::default()
        },
    };
    assert_eq!(
        super::deployed_line("t", "a", &deployed, false),
        "t/a: unchanged"
    );
    deployed.repaired = 2;
    assert_eq!(
        super::deployed_line("t", "a", &deployed, false),
        "t/a: unchanged, 2 repaired"
    );
}

#[test]
fn assets_collect_command() {
    use clap::Parser;
    use object_store::{ObjectStoreExt as _, memory::InMemory, path::Path};
    let parsed = crate::Cli::try_parse_from([
        "wasmkeep",
        "assets",
        "collect",
        "--app",
        "acme/shop",
        "--bucket",
        "s3://bucket",
        "--version-retention-secs",
        "0",
    ])
    .unwrap();
    let crate::Command::Assets(crate::AssetsCommand::Collect(args)) = parsed.command else {
        panic!("wrong command");
    };
    let store = std::sync::Arc::new(InMemory::new());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let key = Path::from(format!("apps/acme/shop/_assets/content/{}", "a".repeat(64)));
    runtime.block_on(store.put(&key, vec![].into())).unwrap();
    crate::assets_collect_in(&args, store.clone(), store.clone(), "").unwrap();
    assert!(runtime.block_on(store.head(&key)).is_err());
}

/// `assets collect` deletes from the app, so it is refused as every other
/// writer is once the app is finalized above this version, and deletes
/// nothing.
#[test]
fn assets_collect_is_refused_under_a_later_floor() {
    use object_store::{ObjectStoreExt as _, memory::InMemory, path::Path};
    use wasmkeep_cluster::app_format::floor;
    let store = std::sync::Arc::new(InMemory::new());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let key = Path::from(format!("apps/acme/shop/_assets/content/{}", "a".repeat(64)));
    runtime.block_on(store.put(&key, vec![].into())).unwrap();
    let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
    let collect = |at: floor::Minor| {
        let record = Path::from(floor::key("", "acme", "shop"));
        runtime
            .block_on(store.put(&record, floor::encode(at).into()))
            .unwrap();
        let args = crate::AssetsCollectArgs {
            record: Default::default(),
            app: ("acme".into(), "shop".into()),
            bucket: "s3://bucket".into(),
            version_retention_secs: 0,
        };
        crate::assets_collect_in(&args, store.clone(), store.clone(), "")
    };
    let e = collect(this.next()).unwrap_err().to_string();
    assert!(e.contains("older than the cluster"), "{e}");
    assert!(runtime.block_on(store.head(&key)).is_ok());
    collect(this).unwrap();
    assert!(runtime.block_on(store.head(&key)).is_err());
}

/// Node links point where configuration says, in this order, never at a
/// request's `Host` (ADR 0030, decision 7).
#[test]
fn node_links_point_at_the_configured_base() {
    let args = parse_serve(&["--blob-link-base", "https://files.example.net/"]).unwrap();
    assert_eq!(
        super::link_base(&args, &["shop.example.com".into()]).as_deref(),
        Some("https://files.example.net")
    );
    let args = parse_serve(&[]).unwrap();
    assert_eq!(
        super::link_base(&args, &["shop.example.com".into()]).as_deref(),
        Some("https://shop.example.com")
    );
    assert_eq!(
        super::link_base(&args, &[]).as_deref(),
        Some("http://10.0.0.11:8080")
    );
    for bad in ["files.example.net", "https://x/path", "https://u@x"] {
        assert!(parse_serve(&["--blob-link-base", bad]).is_err(), "{bad}");
    }
    let args = parse_serve(&[
        "--blob-links",
        "node",
        "--blob-link-endpoint",
        "https://s3.example.com",
    ])
    .unwrap();
    assert_eq!(args.blob_links, wasmkeep_cli::blob_links::Mode::Node);
}

/// #611: the hidden test age of ended records is refused below the
/// late-request bound (ADR 0054, amendment 5): a first record's create sent
/// before a removal must not land after it.
#[test]
fn the_test_age_of_ended_records_is_never_below_the_late_request_bound() {
    let bound = wasmkeep_cluster::removal::LATE_REQUEST_MS;
    for below in ["0", "3000", &(bound - 1).to_string()] {
        assert!(
            parse_serve(&["--ended-record-age-ms-for-tests", below]).is_err(),
            "{below} accepted"
        );
    }
    let args = parse_serve(&["--ended-record-age-ms-for-tests", &bound.to_string()]).unwrap();
    assert_eq!(
        crate::serve::ended_record_age(&args),
        std::time::Duration::from_millis(bound)
    );
}

#[test]
fn allocator_cli_defaults_overrides_and_validation() {
    use clap::Parser as _;
    let cli = super::Cli::try_parse_from(["wasmkeep", "serve"]).unwrap();
    assert_eq!(
        cli.malloc_arena_max,
        wasmkeep_runtime::default_malloc_arena_max()
    );
    let super::Command::Serve(args) = cli.command else {
        unreachable!()
    };
    assert_eq!(args.idle_memory_trim_secs, 60);
    for argv in [
        vec!["wasmkeep", "--malloc-arena-max", "0", "serve"],
        vec!["wasmkeep", "serve", "--malloc-arena-max", "0"],
    ] {
        assert_eq!(
            super::Cli::try_parse_from(argv).unwrap().malloc_arena_max,
            0
        );
    }
    assert_eq!(
        super::Cli::try_parse_from(["wasmkeep", "serve", "--malloc-arena-max", "16"])
            .unwrap()
            .malloc_arena_max,
        16
    );
    for value in ["-1", "2147483648", "invalid"] {
        assert!(
            super::Cli::try_parse_from(["wasmkeep", "serve", "--malloc-arena-max", value]).is_err()
        );
    }
    assert_eq!(
        parse_serve(&["--idle-memory-trim-secs", "0"])
            .unwrap()
            .idle_memory_trim_secs,
        0
    );
}

/// `actor where` reads an actor's ownership record and the owner's
/// heartbeat, and writes nothing: a placed actor shows its owner, whether
/// that node is live and since when; an actor with no record, or one whose
/// owner released it, is "not placed".
#[test]
fn actor_where_shows_the_owner_and_writes_nothing() {
    use clap::Parser as _;
    use object_store::{
        ObjectStore, ObjectStoreExt as _, PutPayload, memory::InMemory, path::Path,
    };
    use wasmkeep_cluster::node_lease::OwnerRecord;
    use wasmkeep_cluster::state_root::{Family, StateRoot};
    let store: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(InMemory::new());
    let rt = tokio::runtime::Runtime::new().unwrap();
    let now = super::status::now_ms();
    let put = |key: String, body: Vec<u8>| {
        rt.block_on(store.put(&Path::from(key), PutPayload::from(body)))
            .unwrap();
    };
    // node-a is live (a heartbeat written now), node-b's is long stale.
    let heartbeat = |id: &str, at: u64| {
        format!(
            "wasmkeep-node 3\nlive beef\n{at}\n{id}\nhttp://{id}\n0.0.0\nacme/shop\n\n\nserving\n\ntake\n"
        )
        .into_bytes()
    };
    put("wk/nodes/node-a".into(), heartbeat("node-a", now));
    put(
        "wk/nodes/node-b".into(),
        heartbeat("node-b", now - 3_600_000),
    );
    let root = StateRoot::new("wk", "acme", "shop");
    let record = |node: Option<&str>| OwnerRecord {
        holder: node.map(|n| (n.to_owned(), "beef".to_owned())),
        generation: 2,
        recorded: None,
    };
    put(
        root.bucket_key(Family::Owners, "room/lobby"),
        record(Some("node-a")).encode(),
    );
    put(
        root.bucket_key(Family::Owners, "room/gone"),
        record(Some("node-b")).encode(),
    );
    put(
        root.bucket_key(Family::Owners, "room/idle"),
        record(None).encode(),
    );
    let before = keys_of(&store);
    // The owners' folders are never listed: each record's time comes from
    // its own GET.
    let unlisted: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(FailingGet {
        inner: std::sync::Arc::clone(&store),
        key: Path::from("none"),
        no_list: Some("wk/state/"),
        once: None,
    });
    let super::Cli {
        command: super::Command::Actor(super::ActorCommand::Where(args)),
        ..
    } = super::Cli::try_parse_from([
        "wasmkeep",
        "actor",
        "where",
        "--app",
        "acme/shop",
        "--bucket",
        "s3://b/wk",
        "room/lobby",
        "room/gone",
        "room/idle",
        "room/never",
    ])
    .unwrap()
    else {
        unreachable!()
    };
    let read = |this: (u32, u32)| {
        let this = wasmkeep_cluster::app_format::floor::Minor {
            major: this.0,
            minor: this.1,
        };
        super::actor_where::report_on(&args, Some(this), || {
            Ok((std::sync::Arc::clone(&unlisted), "wk".into()))
        })
        .unwrap()
    };
    // ADR 0043, section 5: a read-only command warns about a live node
    // outside this `wasmkeep`'s range and goes on, with the same rows. The
    // stale node-b is not one; beside 0.0 and 0.1 there is no warning.
    let far = read((0, 9));
    assert_eq!(far.warnings.len(), 1, "{:?}", far.warnings);
    assert!(
        far.warnings[0].contains("this `wasmkeep` (0.9) runs only beside")
            && far.warnings[0].contains("acme/shop has live nodes outside that: node-a (0.0.0)"),
        "{:?}",
        far.warnings
    );
    let report = read((0, 1));
    assert_eq!(report.warnings, Vec::<String>::new());
    // A `wasmkeep` whose own version cannot be read still answers.
    let unread = super::actor_where::report_on(&args, None, || {
        Ok((std::sync::Arc::clone(&unlisted), "wk".into()))
    })
    .unwrap();
    assert!(unread.warnings.is_empty());
    assert_eq!(unread.to_json(), report.to_json());
    assert_eq!(far.to_text(now), report.to_text(now));
    assert_eq!(far.to_json(), report.to_json());
    let text = report.to_text(now);
    let line = |actor: &str| {
        text.lines()
            .find(|l| l.starts_with(actor))
            .unwrap_or_else(|| panic!("no line for {actor}: {text}"))
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
    };
    assert!(
        line("room/lobby").starts_with("room/lobby node-a yes "),
        "{text}"
    );
    assert!(
        line("room/gone").starts_with("room/gone node-b no "),
        "{text}"
    );
    assert_eq!(line("room/idle"), "room/idle not placed - -");
    assert_eq!(line("room/never"), "room/never not placed - -");
    let json = report.to_json();
    assert_eq!(json[0]["owner"], "node-a");
    assert_eq!(json[0]["live"], true);
    assert!(json[0]["since_ms"].is_u64());
    assert!(json[3]["owner"].is_null());
    assert_eq!(json[3]["placed"], false);
    // Read-only: not one key was written, changed or removed.
    assert_eq!(keys_of(&store), before);
}

/// `actor where` refuses an ownership record it cannot decode, naming it,
/// rather than report the actor as not placed.
#[test]
fn actor_where_refuses_an_undecodable_record() {
    use clap::Parser as _;
    use object_store::{
        ObjectStore, ObjectStoreExt as _, PutPayload, memory::InMemory, path::Path,
    };
    use wasmkeep_cluster::state_root::{Family, StateRoot};
    let store: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(InMemory::new());
    let rt = tokio::runtime::Runtime::new().unwrap();
    let key = StateRoot::new("wk", "acme", "shop").bucket_key(Family::Owners, "room/lobby");
    rt.block_on(store.put(
        &Path::from(key.clone()),
        PutPayload::from(b"not a record".to_vec()),
    ))
    .unwrap();
    let super::Cli {
        command: super::Command::Actor(super::ActorCommand::Where(args)),
        ..
    } = super::Cli::try_parse_from([
        "wasmkeep",
        "actor",
        "where",
        "--app",
        "acme/shop",
        "--bucket",
        "s3://b/wk",
        "room/lobby",
    ])
    .unwrap()
    else {
        unreachable!()
    };
    let error = super::actor_where::report_on(&args, None, || {
        Ok((std::sync::Arc::clone(&store), "wk".into()))
    })
    .unwrap_err()
    .to_string();
    assert!(error.contains("cannot be decoded"), "{error}");
    assert!(error.contains("owners/room/lobby"), "{error}");
}

/// `control/changed` is overwritten without a condition, but a bucket may
/// answer 409 or 412 to one of two overwrites at once (parallel `actor
/// move`s): the CLI writes it again after a pause, then gives up and
/// warns. Any other error is not retried.
#[test]
fn an_announce_is_written_again_after_a_conflict() {
    use std::sync::Mutex;
    use wasmkeep_cluster::lease::BucketError;
    struct Answers(Mutex<Vec<Result<(), BucketError>>>, Mutex<usize>);
    impl wasmkeep_cluster::control::Keys for Answers {
        async fn list_keys(&self, _: &str) -> Result<Vec<(String, u64)>, BucketError> {
            unreachable!()
        }
        async fn put_empty(&self, _: &str) -> Result<(), BucketError> {
            unreachable!()
        }
        async fn put_body(&self, key: &str, _: Vec<u8>) -> Result<(), BucketError> {
            assert_eq!(key, wasmkeep_cluster::control::CHANGED);
            *self.1.lock().unwrap() += 1;
            self.0.lock().unwrap().remove(0)
        }
        async fn get_body(&self, _: &str) -> Result<Option<Vec<u8>>, BucketError> {
            unreachable!()
        }
        async fn delete(&self, _: &str) -> Result<(), BucketError> {
            unreachable!()
        }
    }
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let pauses = [std::time::Duration::ZERO; 2];
    let run = |answers: Vec<Result<(), BucketError>>| {
        let keys = Answers(Mutex::new(answers), Mutex::new(0));
        let r = rt.block_on(super::announce_with_retry(&keys, pauses));
        (r.map_err(|e| e.to_string()), *keys.1.lock().unwrap())
    };
    let conflict = || Err(BucketError::Conflict);
    assert_eq!(run(vec![conflict(), conflict(), Ok(())]), (Ok(()), 3));
    assert_eq!(
        run(vec![conflict(), conflict(), conflict()]),
        (Err("precondition failed".into()), 3)
    );
    let unavailable = || Err(BucketError::Unavailable("down".into()));
    assert_eq!(run(vec![unavailable()]).1, 1);
    assert_eq!(run(vec![conflict(), unavailable()]).1, 2);
}

/// `actor accept-loss --node` (ADR 0046): every record of the app whose
/// witness or tail names the node is written one generation up, naming
/// nobody, with neither field and no recorded head; a record held by a
/// live holder, another node's pointer and a record with none are left
/// alone.
#[test]
fn accept_loss_by_node_gives_up_only_that_nodes_pointers() {
    use clap::Parser as _;
    use object_store::{ObjectStore, ObjectStoreExt as _, memory::InMemory, path::Path};
    use wasmkeep_cluster::node_lease::{NodeLeaseObject, NodeState, OwnerRecord};
    use wasmkeep_cluster::recorded_head::{NodeName, RecordedHead, StoreId, Tail, Witness};
    let store: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(InMemory::new());
    let rt = tokio::runtime::Runtime::new().unwrap();
    finalized(&rt, &store);
    let key = |name: &str| Path::from(format!("wk/state/acme/shop/owners/c/{name}"));
    let witness = |node: &str| Witness {
        node: NodeName::new(node).unwrap(),
        store: StoreId([3; 16]),
    };
    let tail = |node: &str| Tail {
        node: NodeName::new(node).unwrap(),
        store: StoreId([3; 16]),
        generation: 4,
    };
    let record = |holder: Option<(&str, &str)>, w: Option<Witness>, t: Option<Tail>| OwnerRecord {
        holder: holder.map(|(n, i)| (n.to_owned(), i.to_owned())),
        generation: 5,
        recorded: Some(RecordedHead {
            witness: w,
            tail: t,
            ..RecordedHead::UNKNOWN
        }),
    };
    let records = [
        ("released", record(None, None, Some(tail("n3")))),
        (
            "freed",
            record(Some(("h1", "i1")), Some(witness("n3")), None),
        ),
        (
            "live",
            record(Some(("h2", "i1")), Some(witness("n3")), None),
        ),
        ("other", record(None, None, Some(tail("n4")))),
        ("plain", record(None, None, None)),
    ];
    let now = super::status::now_ms();
    rt.block_on(async {
        for (name, r) in &records {
            store.put(&key(name), r.encode().into()).await.unwrap();
        }
        // h1 runs another process now (its records are free); h2 is live.
        for (node, instance) in [("h1", "i2"), ("h2", "i1")] {
            let lease = NodeLeaseObject {
                state: NodeState::Live,
                instance: Some(instance.into()),
                written_at_ms: now,
            };
            store
                .put(
                    &Path::from(format!("wk/nodes/{node}")),
                    lease.encode().into(),
                )
                .await
                .unwrap();
        }
    });
    let super::Cli {
        command: super::Command::Actor(super::ActorCommand::AcceptLoss(args)),
        ..
    } = super::Cli::try_parse_from([
        "wasmkeep",
        "actor",
        "accept-loss",
        "--app",
        "acme/shop",
        "--node",
        "n3",
        "--bucket",
        "s3://b/wk",
    ])
    .unwrap()
    else {
        unreachable!()
    };
    let lines = accept_loss_lines(&rt, &args, &store).unwrap();
    let joined = lines.join("\n");
    assert_eq!(lines.len(), 3, "{joined}");
    assert!(
        joined.contains("c/released: gave up the writes of generation 4 that n3"),
        "{joined}"
    );
    assert!(
        joined.contains("c/freed: gave up the writes of generation 5 that n3"),
        "{joined}"
    );
    assert!(
        joined.contains("c/live: left alone: its holder h2 is live"),
        "{joined}"
    );
    let read = |name: &str| {
        rt.block_on(async {
            OwnerRecord::decode(&store.get(&key(name)).await.unwrap().bytes().await.unwrap())
                .unwrap()
        })
    };
    for name in ["released", "freed"] {
        let r = read(name);
        assert_eq!((r.holder.clone(), r.generation), (None, 6), "{name}");
        assert_eq!(r.recorded, Some(RecordedHead::UNKNOWN), "{name}");
    }
    for (name, before) in &records[2..] {
        assert_eq!(&read(name), before, "{name}");
    }
    // Run again: nothing left of n3's but the live holder's.
    let again = accept_loss_lines(&rt, &args, &store).unwrap();
    assert_eq!(again.len(), 1, "{again:?}");
}

/// ADR 0068: in an app that goes by its records, the head that the bucket has stays with its
/// stamp, and the record says whose writes were given up. One that only the witness had
/// goes, for the one that the record says the bucket has, if it is there. A history that is
/// not whole is left alone.
#[test]
fn accept_loss_by_record_keeps_the_head_that_the_bucket_has() {
    use clap::Parser as _;
    use object_store::{ObjectStore, ObjectStoreExt as _, memory::InMemory, path::Path};
    use wasmkeep_cluster::app_format::floor;
    use wasmkeep_cluster::node_lease::OwnerRecord;
    use wasmkeep_cluster::recorded_head::{NodeName, Position, RecordedHead, StoreId, Tail};
    use wasmkeep_cluster::replication::{Segment, SegmentId, segment_key, snapshot_key};
    let release = wasmkeep_cluster::upgrade::HISTORY_BY_RECORD_RELEASE;
    if wasmkeep_cluster::upgrade::this_minor().unwrap() < release {
        // No tool of an older version writes to such an app.
        return;
    }
    let store: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(InMemory::new());
    let rt = tokio::runtime::Runtime::new().unwrap();
    let put = |key: String, body: Vec<u8>| {
        rt.block_on(store.put(&Path::from(key), body.into()))
            .unwrap();
    };
    put("wk/formats/acme/shop/floor".into(), floor::encode(release));
    let owner = |name: &str| format!("wk/state/acme/shop/owners/c/{name}");
    let found = RecordedHead {
        head: Position::Known {
            generation: 4,
            txid: 3,
            checksum: 9,
        },
        set_at: 4,
        tail: Some(Tail {
            node: NodeName::new("n3").unwrap(),
            store: StoreId([3; 16]),
            generation: 4,
        }),
        ..RecordedHead::UNKNOWN
    };
    let record = OwnerRecord {
        holder: None,
        generation: 5,
        recorded: Some(found),
    };
    let at_2 = Position::Known {
        generation: 4,
        txid: 2,
        checksum: 8,
    };
    let mut behind = record.clone();
    behind.recorded.as_mut().unwrap().in_bucket = Some(at_2);
    for (name, segments) in [
        ("behind", &[2][..]),
        ("gone", &[2]),
        ("there", &[2, 3]),
        ("torn", &[3]),
    ] {
        let record = if name == "behind" { &behind } else { &record };
        put(owner(name), record.encode());
        let folder = format!("wk/state/acme/shop/actors/c/{name}");
        let at = |txid| SegmentId {
            generation: 4,
            txid,
        };
        put(format!("{folder}/{}", snapshot_key(at(1))), vec![0]);
        for txid in segments {
            let segment = Segment {
                id: at(*txid),
                parent_generation: 4,
            };
            put(format!("{folder}/{}", segment_key(&segment)), vec![0]);
        }
    }
    let args = "wasmkeep actor accept-loss --app acme/shop --node n3 --bucket s3://b/wk";
    let super::Command::Actor(super::ActorCommand::AcceptLoss(args)) =
        super::Cli::try_parse_from(args.split(' ')).unwrap().command
    else {
        unreachable!()
    };
    let lines = accept_loss_lines(&rt, &args, &store).unwrap();
    assert_eq!(lines.len(), 4, "{lines:?}");
    assert!(lines[0].contains("c/behind: gave up") && lines[0].contains("had confirmed before"));
    assert!(lines[1].contains("c/gone: gave up") && lines[1].contains("with no recorded head"));
    assert!(lines[2].contains("c/there: gave up") && lines[2].contains("which the bucket has"));
    assert!(lines[3].contains("c/torn: left alone"), "{lines:?}");
    let read = |name: &str| {
        let key = Path::from(owner(name));
        let body = rt.block_on(async { store.get(&key).await.unwrap().bytes().await.unwrap() });
        OwnerRecord::decode(&body).unwrap()
    };
    let marked = RecordedHead {
        loss_accepted: Some(4),
        ..RecordedHead::UNKNOWN
    };
    assert_eq!(read("gone").recorded, Some(marked));
    let kept = RecordedHead {
        head: at_2,
        set_at: found.set_at,
        ..marked
    };
    assert_eq!(read("behind").recorded, Some(kept));
    let kept = RecordedHead {
        head: found.head,
        set_at: found.set_at,
        ..marked
    };
    assert_eq!(read("there").recorded, Some(kept));
    assert_eq!(read("torn"), record);
}

/// `actor accept-loss` run by a script: `out` gets its lines, nobody is asked.
fn unasked<'a>(
    out: &'a mut dyn FnMut(&str) -> std::io::Result<()>,
) -> super::actor_cmd::Operator<'a> {
    super::actor_cmd::Operator {
        out,
        say: Box::leak(Box::new(|_: &str| {})),
        ask: None,
    }
}

/// An actor whose node and witness are both gone: `actor where` says that it
/// waits, for whom, since when and what ends it; `accept-loss` says what it
/// gives up, writes nothing without a yes, and with one says what follows.
#[test]
fn an_actor_that_waits_for_a_lost_witness_is_said_to() {
    use clap::Parser as _;
    use object_store::{ObjectStore, ObjectStoreExt as _, memory::InMemory, path::Path};
    use wasmkeep_cluster::node_lease::{NodeLeaseObject, NodeState, OwnerRecord};
    use wasmkeep_cluster::recorded_head::{NodeName, RecordedHead, StoreId, Tail};
    let store: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(InMemory::new());
    let rt = tokio::runtime::Runtime::new().unwrap();
    finalized(&rt, &store);
    let key = Path::from("wk/state/acme/shop/owners/c/a");
    let record = OwnerRecord {
        holder: None,
        generation: 5,
        recorded: Some(RecordedHead {
            tail: Some(Tail {
                node: NodeName::new("n3").unwrap(),
                store: StoreId([3; 16]),
                generation: 4,
            }),
            ..RecordedHead::UNKNOWN
        }),
    };
    let lease = |state, ago: u64| NodeLeaseObject {
        state,
        instance: Some("i1".into()),
        written_at_ms: super::status::now_ms() - ago,
    };
    let put = |key: &Path, body: Vec<u8>| {
        rt.block_on(async { store.put(key, body.into()).await.unwrap() });
    };
    put(&key, record.encode());
    let node = Path::from("wk/nodes/n3");
    put(&node, lease(NodeState::Fenced, 240_000).encode());

    let parsed = |args: &[&str]| {
        let line = [&["wasmkeep", "actor"], args, &["--bucket", "s3://b/wk"]].concat();
        let super::Command::Actor(actor) = super::Cli::try_parse_from(line).unwrap().command else {
            unreachable!()
        };
        actor
    };
    let looked = || {
        let super::ActorCommand::Where(args) = parsed(&["where", "--app", "acme/shop", "c/a"])
        else {
            unreachable!()
        };
        let open = || Ok((store.clone(), "wk".to_owned()));
        super::actor_where::report_on(&args, None, open).unwrap()
    };
    let report = looked();
    let text = report.to_text(super::status::now_ms());
    for said in [
        "not placed",
        "c/a waits for its witness n3",
        "its lease was fenced 4 min ago",
        "wasmkeep actor accept-loss --app acme/shop c/a --bucket s3://b/wk",
    ] {
        assert!(text.contains(said), "{said}: {text}");
    }
    let json = report.to_json();
    assert_eq!(json[0]["waits_for"]["witness"], "n3");
    assert_eq!(json[0]["waits_for"]["witness_live"], false);
    // The witness is back: said too, since the actor still waits for an event.
    put(&node, lease(NodeState::Live, 0).encode());
    let text = looked().to_text(super::status::now_ms());
    assert!(text.contains("n3 is live, but does not"), "{text}");
    put(&node, lease(NodeState::Fenced, 240_000).encode());

    let super::ActorCommand::AcceptLoss(args) =
        parsed(&["accept-loss", "--app", "acme/shop", "c/a"])
    else {
        unreachable!()
    };
    for answer in [false, true] {
        let (mut lines, mut said) = (Vec::new(), String::new());
        let result = rt.block_on(super::accept_loss_on(
            &args,
            store.clone(),
            "wk",
            &mut super::actor_cmd::Operator {
                out: &mut |l| {
                    lines.push(l.to_owned());
                    Ok(())
                },
                say: &mut |l| said.push_str(l),
                ask: Some(&mut || Ok(answer)),
            },
        ));
        assert!(said.contains("c/a: writes of generation 4 on n3"), "{said}");
        assert!(said.contains("no node has the actor, last tried"), "{said}");
        assert!(said.contains("n3 is gone since 4 min ago"), "{said}");
        assert!(said.contains("cannot be known from here"), "{said}");
        let now = rt.block_on(async { store.get(&key).await.unwrap().bytes().await.unwrap() });
        let written = OwnerRecord::decode(&now).unwrap() != record;
        assert_eq!((result.is_ok(), written), (answer, answer));
        assert_eq!(lines.len(), usize::from(answer), "{lines:?}");
        assert_eq!(said.contains("another 30 s"), answer, "{said}");
    }
}

/// `actor accept-loss` says of each actor since when nobody has it, and of the
/// node whether it is back with the writes; an actor beside `--node` is given up
/// alone, and only if it is that node that it waits for.
#[test]
fn accept_loss_says_since_when_and_takes_one_actor_of_a_node() {
    use clap::Parser as _;
    use object_store::{ObjectStore, ObjectStoreExt as _, memory::InMemory, path::Path};
    use wasmkeep_cluster::node_lease::{NodeLeaseObject, NodeState, OwnerRecord};
    use wasmkeep_cluster::recorded_head::{NodeName, RecordedHead, StoreId, Tail, Witness};
    let store: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(InMemory::new());
    let rt = tokio::runtime::Runtime::new().unwrap();
    let key = |name: &str| Path::from(format!("wk/state/acme/shop/owners/c/{name}"));
    let record = |holder: Option<&str>, node: &str| OwnerRecord {
        holder: holder.map(|n| (n.to_owned(), "i1".to_owned())),
        generation: 5,
        recorded: Some(RecordedHead {
            witness: holder.map(|_| Witness {
                node: NodeName::new(node).unwrap(),
                store: StoreId([3; 16]),
            }),
            tail: holder.is_none().then(|| Tail {
                node: NodeName::new(node).unwrap(),
                store: StoreId([3; 16]),
                generation: 4,
            }),
            ..RecordedHead::UNKNOWN
        }),
    };
    let records = [
        ("gone", record(Some("h1"), "n3")),
        ("held", record(Some("h2"), "n3")),
        ("tried", record(None, "n3")),
        ("other", record(None, "n4")),
    ];
    rt.block_on(async {
        let floor = wasmkeep_cluster::app_format::floor::OLDEST;
        let body = wasmkeep_cluster::app_format::floor::encode(floor);
        let at = Path::from("wk/formats/acme/shop/floor");
        store.put(&at, body.into()).await.unwrap();
        for (name, r) in &records {
            store.put(&key(name), r.encode().into()).await.unwrap();
        }
        for (node, state, ago) in [
            ("h1", NodeState::Fenced, 7_300_000),
            ("h2", NodeState::Live, 0),
            ("n3", NodeState::Live, 0),
        ] {
            let lease = NodeLeaseObject {
                state,
                instance: Some("i1".into()),
                written_at_ms: super::status::now_ms() - ago,
            };
            let at = Path::from(format!("wk/nodes/{node}"));
            store.put(&at, lease.encode().into()).await.unwrap();
        }
    });
    let run = |more: &[&str], answer: bool| {
        let line = [
            &["wasmkeep", "actor", "accept-loss", "--app", "acme/shop"],
            more,
            &["--node", "n3", "--bucket", "s3://b/wk"],
        ]
        .concat();
        let super::Command::Actor(super::ActorCommand::AcceptLoss(args)) =
            super::Cli::try_parse_from(line).unwrap().command
        else {
            unreachable!()
        };
        let (mut lines, mut said) = (Vec::new(), Vec::new());
        let done = rt.block_on(super::accept_loss_on(
            &args,
            store.clone(),
            "wk",
            &mut super::actor_cmd::Operator {
                out: &mut |l| {
                    lines.push(l.to_owned());
                    Ok(())
                },
                say: &mut |l| said.push(l.to_owned()),
                ask: Some(&mut || Ok(answer)),
            },
        ));
        assert_eq!(done.is_ok(), answer || said.is_empty());
        (lines, said.join("\n"))
    };
    let read = |name: &str| {
        let body = rt.block_on(async { store.get(&key(name)).await.unwrap().bytes().await });
        OwnerRecord::decode(&body.unwrap()).unwrap()
    };

    let (_, said) = run(&[], false);
    for line in [
        "c/gone: writes of generation 5 on n3; its node h1 is gone since 2 h ago",
        "c/held: writes of generation 5 on n3; its node h2 is live and has it",
        "c/tried: writes of generation 4 on n3; no node has the actor, last tried 0 s ago",
        "n3 is LIVE",
        "name it: CLASS/NAME",
    ] {
        assert!(said.contains(line), "{line}: {said}");
    }
    assert!(!said.contains("c/other"), "{said}");

    // Another node's: not touched, nor asked about.
    let (lines, said) = run(&["c/other"], true);
    assert!(lines[0].contains("does not name n3"), "{lines:?}");
    assert_eq!((lines.len(), said.as_str()), (1, ""));
    // One of the node's: that one alone.
    let (lines, said) = run(&["c/tried"], true);
    assert!(lines[0].contains("c/tried: gave up"), "{lines:?}");
    assert!(!said.contains("c/gone"), "{said}");
    assert!(!read("tried").carries());
    for (name, before) in records.iter().filter(|(n, _)| *n != "tried") {
        assert_eq!(&read(name), before, "{name}");
    }
}

/// A record that could not be read while the others were shown, and reads at its
/// turn, is not given up: nobody saw it, or was asked about it.
#[test]
fn accept_loss_gives_up_only_what_it_showed() {
    use clap::Parser as _;
    use object_store::{ObjectStore, ObjectStoreExt as _, memory::InMemory, path::Path};
    use wasmkeep_cluster::node_lease::OwnerRecord;
    use wasmkeep_cluster::recorded_head::{NodeName, RecordedHead, StoreId, Tail};
    let inner: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(InMemory::new());
    let rt = tokio::runtime::Runtime::new().unwrap();
    finalized(&rt, &inner);
    let key = |name: &str| Path::from(format!("wk/state/acme/shop/owners/c/{name}"));
    let record = OwnerRecord {
        holder: None,
        generation: 5,
        recorded: Some(RecordedHead {
            tail: Some(Tail {
                node: NodeName::new("n3").unwrap(),
                store: StoreId([3; 16]),
                generation: 4,
            }),
            ..RecordedHead::UNKNOWN
        }),
    };
    rt.block_on(async {
        for name in ["a", "b"] {
            inner.put(&key(name), record.encode().into()).await.unwrap();
        }
    });
    let super::Command::Actor(super::ActorCommand::AcceptLoss(args)) =
        super::Cli::try_parse_from([
            "wasmkeep",
            "actor",
            "accept-loss",
            "--app",
            "acme/shop",
            "--node",
            "n3",
            "--bucket",
            "s3://b/wk",
        ])
        .unwrap()
        .command
    else {
        unreachable!()
    };
    let refuses = std::sync::Arc::new(FailingGet {
        inner: inner.clone(),
        key: key("b"),
        no_list: None,
        once: Some(std::sync::atomic::AtomicBool::new(true)),
    });
    let (mut lines, mut said) = (Vec::new(), String::new());
    rt.block_on(super::accept_loss_on(
        &args,
        refuses,
        "wk",
        &mut super::actor_cmd::Operator {
            out: &mut |l| {
                lines.push(l.to_owned());
                Ok(())
            },
            say: &mut |l| said.push_str(l),
            ask: Some(&mut || Ok(true)),
        },
    ))
    .unwrap();
    assert!(said.contains("c/b: its record could not be read"), "{said}");
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert!(lines[0].contains("c/a: gave up"), "{lines:?}");
    assert!(
        lines[1].contains("c/b") && lines[1].contains("left alone"),
        "{lines:?}"
    );
    let now = rt.block_on(async { inner.get(&key("b")).await.unwrap().bytes().await.unwrap() });
    assert_eq!(OwnerRecord::decode(&now).unwrap(), record);
}

/// `actor accept-loss` on `store` (prefix `wk`), its lines collected.
fn accept_loss_lines(
    rt: &tokio::runtime::Runtime,
    args: &super::AcceptLossArgs,
    store: &std::sync::Arc<dyn object_store::ObjectStore>,
) -> anyhow::Result<Vec<String>> {
    let mut lines = Vec::new();
    rt.block_on(super::accept_loss_on(
        args,
        store.clone(),
        "wk",
        &mut unasked(&mut |l| {
            lines.push(l.to_owned());
            Ok(())
        }),
    ))?;
    Ok(lines)
}

/// A store whose every read of `key` fails, and that refuses a listing
/// under `no_list` (a panic).
#[derive(Debug)]
struct FailingGet {
    inner: std::sync::Arc<dyn object_store::ObjectStore>,
    key: object_store::path::Path,
    no_list: Option<&'static str>,
    /// Set: only the first read fails.
    once: Option<std::sync::atomic::AtomicBool>,
}

impl std::fmt::Display for FailingGet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("store with a failing read")
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for FailingGet {
    async fn put_opts(
        &self,
        path: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(path, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        path: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(path, opts).await
    }
    async fn get_opts(
        &self,
        path: &object_store::path::Path,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let fails = |once: &std::sync::atomic::AtomicBool| {
            once.swap(false, std::sync::atomic::Ordering::SeqCst)
        };
        if *path == self.key && self.once.as_ref().is_none_or(fails) {
            return Err(object_store::Error::Generic {
                store: "test",
                source: "injected read failure".into(),
            });
        }
        self.inner.get_opts(path, opts).await
    }
    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        if let (Some(no), Some(p)) = (self.no_list, prefix) {
            assert!(!p.as_ref().starts_with(no), "listed {p}");
        }
        self.inner.list(prefix)
    }
    fn delete_stream(
        &self,
        paths: futures_util::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        self.inner.delete_stream(paths)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        opts: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
}

/// A store that answers none of the next `left` writes of a delete request, which may
/// have landed.
#[derive(Debug)]
struct NoAnswer {
    inner: std::sync::Arc<dyn object_store::ObjectStore>,
    left: std::sync::atomic::AtomicUsize,
    lands: bool,
}

impl std::fmt::Display for NoAnswer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("store without answers")
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for NoAnswer {
    async fn put_opts(
        &self,
        path: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let request = path.as_ref().contains("/deletes/");
        let left = |n: usize| n.checked_sub(1);
        let order = std::sync::atomic::Ordering::SeqCst;
        if request && self.left.try_update(order, order, left).is_ok() {
            if self.lands {
                self.inner.put_opts(path, payload, opts).await?;
            }
            return Err(object_store::Error::Generic {
                store: "test",
                source: "no answer".into(),
            });
        }
        self.inner.put_opts(path, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        path: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(path, opts).await
    }
    async fn get_opts(
        &self,
        path: &object_store::path::Path,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(path, opts).await
    }
    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(prefix)
    }
    fn delete_stream(
        &self,
        paths: futures_util::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        self.inner.delete_stream(paths)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        opts: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
}

/// The write of a delete request got no answer: it is sent again, and is one request.
/// If none is ever answered, the command says that it may stand, and how to ask.
#[test]
fn actor_delete_sends_a_request_without_an_answer_again() {
    use object_store::{ObjectStore, ObjectStoreExt as _, PutPayload, memory::InMemory};
    for (left, lands) in [(1, true), (2, false), (100, false)] {
        let inner: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(InMemory::new());
        let root = wasmkeep_cluster::state_root::StateRoot::new("", "acme", "shop");
        let history = wasmkeep_server::history_folder(&root, "room", "x 1");
        let segment = object_store::path::Path::from(format!("wk/{history}wal/1-1-0.ltx"));
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(inner.put(&segment, PutPayload::from("x")))
            .unwrap();
        let store: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(NoAnswer {
            inner: std::sync::Arc::clone(&inner),
            left: left.into(),
            lands,
        });
        let open = || Ok((std::sync::Arc::clone(&store), "wk".to_owned()));
        let poll = std::time::Duration::from_millis(20);
        let args = delete_args(&["--accept-orphans", "--no-wait"]);
        let asked = super::actor_delete_on(&args, open, poll);
        let requests = keys_of(&inner)
            .iter()
            .filter(|k| k.contains("/deletes/"))
            .count();
        assert_eq!(
            requests,
            usize::from(left < 100),
            "{left} unanswered, landed: {lands}"
        );
        if left == 100 {
            let e = format!("{:#}", asked.unwrap_err());
            assert!(e.contains("may have been filed"), "{e}");
            assert!(e.contains("--resume "), "{e}");
        } else {
            asked.unwrap();
        }
    }
}

/// An error at a later actor does not hide the losses already accepted:
/// each one is given out as it is made, before the error.
#[test]
fn accept_loss_reports_each_change_before_a_later_error() {
    use clap::Parser as _;
    use object_store::{ObjectStore, ObjectStoreExt as _, memory::InMemory, path::Path};
    use wasmkeep_cluster::node_lease::OwnerRecord;
    use wasmkeep_cluster::recorded_head::{NodeName, RecordedHead, StoreId, Tail};
    let inner: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(InMemory::new());
    let rt = tokio::runtime::Runtime::new().unwrap();
    finalized(&rt, &inner);
    let key = |name: &str| Path::from(format!("wk/state/acme/shop/owners/c/{name}"));
    let record = OwnerRecord {
        holder: None,
        generation: 5,
        recorded: Some(RecordedHead {
            tail: Some(Tail {
                node: NodeName::new("n3").unwrap(),
                store: StoreId([3; 16]),
                generation: 4,
            }),
            ..RecordedHead::UNKNOWN
        }),
    };
    rt.block_on(async {
        for name in ["a", "b"] {
            inner.put(&key(name), record.encode().into()).await.unwrap();
        }
    });
    let store: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(FailingGet {
        inner,
        key: key("b"),
        no_list: None,
        once: None,
    });
    let super::Cli {
        command: super::Command::Actor(super::ActorCommand::AcceptLoss(args)),
        ..
    } = super::Cli::try_parse_from([
        "wasmkeep",
        "actor",
        "accept-loss",
        "--app",
        "acme/shop",
        "--node",
        "n3",
        "--bucket",
        "s3://b/wk",
    ])
    .unwrap()
    else {
        unreachable!()
    };
    let mut lines = Vec::new();
    let mut out = |l: &str| {
        lines.push(l.to_owned());
        Ok(())
    };
    let mut nobody = unasked(&mut out);
    let result = rt.block_on(super::accept_loss_on(&args, store, "wk", &mut nobody));
    let error = result.unwrap_err().to_string();
    assert!(error.contains("c/b"), "{error}");
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines[0].contains("c/a: gave up the writes of generation 4 that n3"),
        "{lines:?}"
    );
}

/// An output that cannot be written stops `actor accept-loss` before the
/// next actor: a loss accepted with no line to record it is the last one,
/// and the error carries the line it could not write.
#[test]
fn accept_loss_stops_at_a_failing_output() {
    use clap::Parser as _;
    use object_store::{ObjectStore, ObjectStoreExt as _, memory::InMemory, path::Path};
    use wasmkeep_cluster::node_lease::OwnerRecord;
    use wasmkeep_cluster::recorded_head::{NodeName, RecordedHead, StoreId, Tail};
    let store: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(InMemory::new());
    let rt = tokio::runtime::Runtime::new().unwrap();
    finalized(&rt, &store);
    let key = |name: &str| Path::from(format!("wk/state/acme/shop/owners/c/{name}"));
    let record = OwnerRecord {
        holder: None,
        generation: 5,
        recorded: Some(RecordedHead {
            tail: Some(Tail {
                node: NodeName::new("n3").unwrap(),
                store: StoreId([3; 16]),
                generation: 4,
            }),
            ..RecordedHead::UNKNOWN
        }),
    };
    rt.block_on(async {
        for name in ["a", "b"] {
            store.put(&key(name), record.encode().into()).await.unwrap();
        }
    });
    let super::Cli {
        command: super::Command::Actor(super::ActorCommand::AcceptLoss(args)),
        ..
    } = super::Cli::try_parse_from([
        "wasmkeep",
        "actor",
        "accept-loss",
        "--app",
        "acme/shop",
        "--node",
        "n3",
        "--bucket",
        "s3://b/wk",
    ])
    .unwrap()
    else {
        unreachable!()
    };
    let mut calls = 0;
    let result = rt.block_on(super::accept_loss_on(
        &args,
        store.clone(),
        "wk",
        &mut unasked(&mut |_| {
            calls += 1;
            Err(std::io::Error::other("disk full"))
        }),
    ));
    let error = result.unwrap_err().to_string();
    assert_eq!(calls, 1, "{error}");
    assert!(error.contains("disk full"), "{error}");
    assert!(
        error.contains("c/a: gave up the writes of generation 4 that n3"),
        "{error}"
    );
    let read = |name: &str| {
        let body =
            rt.block_on(async { store.get(&key(name)).await.unwrap().bytes().await.unwrap() });
        OwnerRecord::decode(&body).unwrap()
    };
    assert_ne!(read("a"), record, "a's loss was accepted");
    assert_eq!(read("b"), record, "b was not reached");
}

/// The test kit's leases of a second cannot be asked for: no option of any command, the
/// hidden ones too, and no key of a node file names a lease's length. `test-kit-node` is in
/// no help, and takes what `serve` takes.
#[test]
fn no_option_and_no_file_shortens_a_lease() {
    use clap::CommandFactory as _;
    fn options(command: &clap::Command, found: &mut Vec<String>) {
        let named = |a: &clap::Arg| format!("{} {}", command.get_name(), a.get_id());
        found.extend(command.get_arguments().map(named));
        command.get_subcommands().for_each(|c| options(c, found));
    }
    let cli = super::Cli::command();
    let mut found = Vec::new();
    options(&cli, &mut found);
    found.retain(|o| {
        ["lease", "ttl", "heartbeat", "kit"]
            .iter()
            .any(|w| o.contains(w))
    });
    found.retain(|o| !o.starts_with("test-kit"));
    // Whether released leases are removed, and which file of a key.
    assert_eq!(found, ["serve no_lease_removal"], "{found:?}");
    let of = |name: &str| {
        let mut found = Vec::new();
        options(cli.find_subcommand(name).unwrap(), &mut found);
        let bare = |o: &String| o.split_once(' ').unwrap().1.to_owned();
        found.iter().map(bare).collect::<Vec<_>>()
    };
    assert_eq!(of("serve"), of("test-kit-node"));
    assert!(cli.find_subcommand("test-kit-node").unwrap().is_hide_set());

    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("wasmkeep-node.toml");
    for key in ["lease-ttl-ms", "lease", "heartbeat-ms", "test-kit"] {
        let text = format!("[process]\n{key} = 1000\n[[app]]\napp = \"a/b\"\n");
        std::fs::write(&file, text).unwrap();
        let e = super::node_file::read(&file).unwrap_err();
        assert!(format!("{e:#}").contains(key), "{e:#}");
    }
}

#[test]
fn every_cli_command_has_a_history_decision() {
    use clap::CommandFactory as _;
    const WRITES: &[&str] = &[
        "deploy",
        "assets collect",
        "secrets set",
        "secrets unset",
        "secrets reset",
        "secrets rotate-key",
        "certificate retry",
        // With `--manage` alone.
        "inspect",
        "state seal",
        "state rotate-key",
        "state try-copy",
        "state was-restored",
        "state give-up-sealing",
        "cluster drain",
        "cluster undrain",
        "cluster fence",
        "cluster forget",
        "cluster upgrade finalize",
        "actor move",
        "actor delete",
        "actor restore",
        "actor accept-loss",
        "app delete",
        "app format",
        "map repair",
        "app jobs pause",
        "app jobs resume",
        "app jobs run",
        "backup restore",
    ];
    const EXCLUDED: &[&str] = &[
        "logs",
        "feed",
        "feed compact",
        "serve",
        "dev",
        "build",
        "new",
        "backup create",
        "backup list",
        "backup prune",
        "backup schedule",
        "backup verify",
        "cluster status",
        "cluster diagnose",
        "cluster verify",
        "cluster upgrade status",
        "actor copies",
        "actor history",
        "actor export",
        "actor sql",
        "actor where",
        "actor list",
        "map check",
        "app jobs list",
        "app jobs show",
        "secrets list",
        "secrets new-key",
        "state status",
        "app usage",
        "app files",
        "app changes",
        "test-kit",
        "test-kit-node",
        "test-kit-deploy",
    ];
    fn visit(cmd: &clap::Command, path: &str, seen: &mut Vec<String>) {
        if cmd.get_subcommands().next().is_none() || path == "feed" {
            let writes = WRITES.contains(&path);
            assert_ne!(
                writes,
                EXCLUDED.contains(&path),
                "classify {path} for operator history"
            );
            if path != "test-kit-deploy" {
                assert_eq!(
                    writes,
                    cmd.get_arguments()
                        .any(|a| a.get_long() == Some("allow-unrecorded")),
                    "{path}"
                );
            }
            seen.push(path.to_owned());
        }
        for child in cmd.get_subcommands() {
            visit(child, format!("{path} {}", child.get_name()).trim(), seen);
        }
    }
    let mut seen = Vec::new();
    visit(&super::Cli::command(), "", &mut seen);
    assert_eq!(seen.len(), WRITES.len() + EXCLUDED.len(), "{seen:?}");
}

#[test]
fn jobs_commands_are_closed_and_manual_runs_require_an_explicit_id() {
    use clap::Parser as _;
    for args in [
        vec!["jobs", "list", "--app", "acme/shop", "--json"],
        vec!["jobs", "show", "--app", "acme/shop", "nightly"],
        vec![
            "jobs",
            "pause",
            "--app",
            "acme/shop",
            "nightly",
            "--operator",
            "Julien",
        ],
        vec!["jobs", "resume", "--app", "acme/shop", "nightly"],
        vec![
            "jobs",
            "run",
            "--app",
            "acme/shop",
            "nightly",
            "--request-id",
            "manual-é-17",
        ],
    ] {
        let parsed = super::Cli::try_parse_from(
            ["wasmkeep", "app"]
                .into_iter()
                .chain(args)
                .chain(["--bucket", "s3://test"]),
        );
        assert!(parsed.is_ok(), "{parsed:?}");
    }
    for args in [
        vec!["jobs", "run", "--app", "acme/shop", "nightly"],
        vec![
            "jobs",
            "run",
            "--app",
            "acme/shop",
            "nightly",
            "--request-id",
            "",
        ],
        vec!["jobs", "show", "--app", "acme/shop", "../nightly"],
        vec!["jobs", "list", "--app", "acme/shop", "--allow-unrecorded"],
        vec!["jobs", "apply", "--app", "acme/shop", "nightly"],
    ] {
        assert!(
            super::Cli::try_parse_from(
                ["wasmkeep", "app"]
                    .into_iter()
                    .chain(args)
                    .chain(["--bucket", "s3://test"])
            )
            .is_err()
        );
    }
}

#[test]
fn actor_copies_accepts_existing_flags_and_aliases() {
    use clap::Parser;
    for (archive, feed) in [("--from", "--out"), ("--archive", "--feed")] {
        let cli = super::Cli::try_parse_from([
            "wasmkeep",
            "actor",
            "copies",
            "cart/u42",
            "--app",
            "t/shop",
            "--bucket",
            "s3://live",
            archive,
            "s3://backup",
            feed,
            "feed-dir",
            "--data-dir",
            "data",
            "--json",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            super::Command::Actor(super::ActorCommand::Copies(_))
        ));
    }
}
