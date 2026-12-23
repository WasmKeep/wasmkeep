use super::*;
use wasmkeep_cluster::witness::{Append, Position};

fn append(id: StoreId, byte: u8) -> Message {
    Message::Append {
        store: id,
        append: Append {
            actor: "counter/a".into(),
            generation: 1,
            segment: Position {
                generation: 1,
                txid: 1,
            },
            parent: Position::default(),
            bytes: vec![byte; 32],
        },
    }
}
fn files(dir: &Path) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            paths.extend(files(&path));
        } else {
            paths.push(path);
        }
    }
    paths.sort();
    paths
}

/// `wasmkeep_witness_calls_total` counts each answer by call and kind,
/// and `wasmkeep_witness_fsync_seconds` observes each call that wrote.
#[test]
fn answers_are_counted_by_call_and_kind_and_fsyncs_are_timed() {
    use crate::metrics::{METRICS, WitnessAnswer as A, WitnessCall as C};
    let count = |c: C, a: A| METRICS.witness_calls[c as usize][a as usize].load(Ordering::Relaxed);
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let id = w.id();
    let before = [
        count(C::Append, A::Held),
        count(C::Append, A::Behind),
        count(C::Append, A::Refused),
        count(C::Landed, A::Ok),
        count(C::Seal, A::Ok),
        count(C::Seal, A::Behind),
    ];
    let fsyncs = METRICS.witness_fsync_seconds.count();
    assert_eq!(
        w.apply(append(id, 1), None),
        Ok(Message::Held { store: id })
    );
    assert!(
        METRICS.witness_fsync_seconds.count() > fsyncs,
        "a held append synced"
    );
    // Not the child of the tenure's head: behind.
    let Message::Append {
        append: mut append_gap,
        ..
    } = append(id, 2)
    else {
        unreachable!()
    };
    append_gap.segment.txid = 5;
    append_gap.parent = Position {
        generation: 1,
        txid: 4,
    };
    assert_eq!(
        w.apply(
            Message::Append {
                store: id,
                append: append_gap
            },
            None
        ),
        Ok(Message::Failed { store: id })
    );
    // Another store's id: refused.
    assert_eq!(
        w.apply(append(StoreId([9; 16]), 1), None),
        Ok(Message::Failed { store: id })
    );
    let at = Position {
        generation: 1,
        txid: 1,
    };
    assert_eq!(
        w.apply(
            Message::Landed {
                store: id,
                actor: "counter/a".into(),
                generation: 1,
                head: at,
            },
            None
        ),
        Ok(Message::LandedOk { store: id })
    );
    let seal = |head| Message::Seal {
        store: id,
        actor: "counter/a".into(),
        generation: 1,
        head,
    };
    // A head behind what the store knows landed: behind.
    assert_eq!(
        w.apply(seal(Position::default()), None),
        Ok(Message::Failed { store: id })
    );
    assert!(matches!(w.apply(seal(at), None), Ok(Message::Tail { .. })));
    let after = [
        count(C::Append, A::Held),
        count(C::Append, A::Behind),
        count(C::Append, A::Refused),
        count(C::Landed, A::Ok),
        count(C::Seal, A::Ok),
        count(C::Seal, A::Behind),
    ];
    for (i, (b, a)) in before.iter().zip(after).enumerate() {
        assert!(a > *b, "series {i} did not move: {before:?} {after:?}");
    }
    let page = crate::metrics::render(crate::metrics::Gauges::default());
    assert!(
        page.contains("wasmkeep_witness_calls_total{call=\"seal\",answer=\"behind\"} "),
        "{page}"
    );
    assert!(page.contains("wasmkeep_witness_fsync_seconds_bucket{le=\"0.032\"} "));
}

#[test]
fn a_store_directory_left_without_its_id_opens_again() {
    let dir = tempfile::tempdir().unwrap();
    // An earlier start died after creating the directory and its lock,
    // before the id was written.
    fs::create_dir(dir.path().join("witness")).unwrap();
    fs::write(dir.path().join("witness").join(".lock"), b"").unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let id = w.id();
    drop(w);
    assert_eq!(Witness::open(dir.path(), "t/shop").unwrap().id(), id);
}

#[test]
fn a_replayed_append_writes_one_file_and_a_seal_survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let id = w.id();
    let request = append(id, 1);
    assert_eq!(
        w.apply(request.clone(), None),
        Ok(Message::Held { store: id })
    );
    let before = files(dir.path());
    assert_eq!(
        w.apply(request.clone(), None),
        Ok(Message::Held { store: id })
    );
    assert_eq!(files(dir.path()), before);
    assert_eq!(
        before
            .iter()
            .filter(|p| p.extension().is_some_and(|s| s == "ltx"))
            .count(),
        1
    );
    let seal = Message::Seal {
        store: id,
        actor: "counter/a".into(),
        generation: 1,
        head: Position::default(),
    };
    let tail = w.apply(seal.clone(), None).unwrap();
    assert!(matches!(&tail, Message::Tail { entries, .. } if entries.len() == 1));
    drop(w);
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    assert_eq!(w.id(), id);
    assert_eq!(w.apply(seal, None), Ok(tail));
    assert_eq!(w.apply(request, None), Ok(Message::Failed { store: id }));
    assert!(!w.empty());
}

#[test]
fn actor_directories_named_like_temporary_files_survive_restart() {
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let id = w.id();
    for name in [".pending/a", ".lock/a"] {
        let mut request = append(id, 1);
        if let Message::Append { append, .. } = &mut request {
            append.actor = name.into();
        }
        assert_eq!(w.apply(request, None), Ok(Message::Held { store: id }));
    }
    drop(w);
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    assert_eq!(w.node.state.lock().unwrap().store.bytes(), 64);
}

#[test]
fn a_missing_or_unknown_store_id_is_never_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    drop(w);
    let id = dir.path().join("witness/id");
    fs::write(&id, b"wasmkeep-witness-store 2\nunknown").unwrap();
    assert!(Witness::open(dir.path(), "t/shop").is_err());
    assert_eq!(fs::read(&id).unwrap(), b"wasmkeep-witness-store 2\nunknown");
    // A store that holds entries is never given a new id: without its
    // id it refuses to open. (An empty one draws a new id, which no
    // record names, so a taker asking for the old one waits.)
    fs::remove_file(&id).unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let fresh = w.id();
    assert!(matches!(
        w.apply(append(fresh, 1), None),
        Ok(Message::Held { .. })
    ));
    drop(w);
    fs::remove_file(&id).unwrap();
    assert!(Witness::open(dir.path(), "t/shop").is_err());
    assert!(!id.exists());
}

/// A failed installation (here a rename refused: a directory where the
/// base goes) poisons the store until it is reopened: it never answers
/// "held" after it.
#[test]
fn a_disk_failure_poisoning_the_store_never_answers_held() {
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let blocker = dir
        .path()
        .join("witness/tenures/t/shop/counter/a@0000000000000001/base");
    fs::create_dir_all(blocker.join("in-the-way")).unwrap();
    let request = append(w.id(), 1);
    assert!(matches!(
        w.apply(request.clone(), None),
        Ok(Message::Failed { .. })
    ));
    fs::remove_dir_all(&blocker).unwrap();
    assert!(matches!(w.apply(request, None), Ok(Message::Failed { .. })));
    assert!(w.empty());
}

#[test]
fn apps_have_shares_recovered_bytes_and_counted_orphans() {
    let dir = tempfile::tempdir().unwrap();
    let a = Witness::open(dir.path(), "t/a").unwrap();
    let b = Witness::open(dir.path(), "t/b").unwrap();
    assert_eq!(a.id(), b.id());
    {
        let s = a.node.shares();
        assert!(s.room("t/a", STORE_BYTES * 3 / 4));
        assert!(!s.room("t/a", STORE_BYTES * 3 / 4 + 1));
        assert!(!s.room("t/a", STORE_BYTES + 1));
    }
    assert!(matches!(
        a.apply(append(a.id(), 1), None),
        Ok(Message::Held { .. })
    ));
    assert!(matches!(
        b.apply(append(b.id(), 2), None),
        Ok(Message::Held { .. })
    ));
    drop(a);
    assert_eq!(gauges(), (64, 32));
    drop(b);
    let a = Witness::open(dir.path(), "t/a").unwrap();
    assert_eq!(gauges(), (64, 32));
    assert_eq!(a.node.shares().used["t/a"], 32);
}

#[tokio::test]
async fn drain_is_bounded_and_landed_wakes_it_without_removing_anything() {
    let dir = tempfile::tempdir().unwrap();
    let w = Arc::new(Witness::open(dir.path(), "t/shop").unwrap());
    let id = w.id();
    w.apply(append(id, 1), None).unwrap();
    assert!(!w.drain(Duration::from_millis(10)).await);
    assert!(!w.empty());
    let mut new = append(id, 2);
    if let Message::Append { append, .. } = &mut new {
        append.actor = "counter/b".into();
    }
    assert_eq!(w.apply(new, None), Ok(Message::NoRoom { store: id }));
    let wait = Arc::clone(&w);
    let waiting = tokio::spawn(async move { wait.drain(Duration::from_secs(1)).await });
    tokio::task::yield_now().await;
    w.apply(
        Message::Landed {
            store: id,
            actor: "counter/a".into(),
            generation: 1,
            head: Position {
                generation: 1,
                txid: 1,
            },
        },
        None,
    )
    .unwrap();
    assert!(waiting.await.unwrap());
    assert!(w.empty());
    drop(w);
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    assert_eq!(w.id(), id);
    assert!(w.empty());
}

/// Bytes a previous process left (a `landed` that never arrived) are
/// not waited for by a stop: no owner calls about them in this process.
/// They stay on disk, under the same store id, for a takeover to seal.
#[tokio::test(start_paused = true)]
async fn a_stop_does_not_wait_for_bytes_a_previous_process_left() {
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let id = w.id();
    w.apply(append(id, 1), None).unwrap();
    drop(w);
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    assert_eq!(w.id(), id);
    let started = tokio::time::Instant::now();
    assert!(w.drain_store(Duration::from_secs(10)).await);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "the stop waited {:?} for bytes nobody will land",
        started.elapsed()
    );
    assert!(w.drain(Duration::from_secs(10)).await);
    assert!(started.elapsed() < Duration::from_secs(1));
    assert!(!w.empty(), "nothing swept");
    assert_eq!(w.node.state.lock().unwrap().store.bytes(), 32);
}

/// A tenure of this process whose last call is older than
/// [`QUIET`] (its owner killed, its last `landed` lost) is not waited
/// for either; one still being called about is, until it lands.
#[tokio::test(start_paused = true)]
async fn a_stop_waits_for_live_tenures_only() {
    let dir = tempfile::tempdir().unwrap();
    let w = Arc::new(Witness::open(dir.path(), "t/shop").unwrap());
    let id = w.id();
    w.apply(append(id, 1), None).unwrap();
    tokio::time::advance(QUIET + Duration::from_millis(1)).await;
    let started = tokio::time::Instant::now();
    assert!(w.drain_store(Duration::from_secs(10)).await);
    assert!(
        started.elapsed() < Duration::from_millis(100),
        "waited {:?}",
        started.elapsed()
    );
    assert!(!w.empty(), "nothing swept");
    w.set_draining(false);

    // A live tenure beside the orphan: the stop waits for its landing.
    let mut live = append(id, 2);
    if let Message::Append { append, .. } = &mut live {
        append.actor = "counter/b".into();
    }
    assert_eq!(w.apply(live, None), Ok(Message::Held { store: id }));
    assert!(!w.drain_store(Duration::from_millis(10)).await);
    let wait = Arc::clone(&w);
    let started = tokio::time::Instant::now();
    let waiting = tokio::spawn(async move { wait.drain_store(Duration::from_secs(10)).await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!waiting.is_finished(), "a live tenure is waited for");
    w.apply(
        Message::Landed {
            store: id,
            actor: "counter/b".into(),
            generation: 1,
            head: Position {
                generation: 1,
                txid: 1,
            },
        },
        None,
    )
    .unwrap();
    assert!(waiting.await.unwrap());
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(w.node.state.lock().unwrap().store.bytes(), 32);

    // A live tenure that never lands is waited for until it has been
    // quiet for [`QUIET`], not for the whole limit.
    w.set_draining(false);
    let mut quiet = append(id, 3);
    if let Message::Append { append, .. } = &mut quiet {
        append.actor = "counter/c".into();
    }
    assert_eq!(w.apply(quiet, None), Ok(Message::Held { store: id }));
    let started = tokio::time::Instant::now();
    assert!(w.drain_store(Duration::from_secs(10)).await);
    assert!(
        started.elapsed() >= QUIET - Duration::from_millis(1)
            && started.elapsed() < QUIET + Duration::from_millis(100),
        "waited {:?}",
        started.elapsed()
    );
}

/// A tenant named like the store's own file, and an actor's name the
/// disk cannot hold: refused for that call, never poisoning the store
/// that holds every other app's writes.
#[test]
fn one_bad_path_poisons_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let odd = Witness::open(dir.path(), "id/shop").unwrap();
    let other = Witness::open(dir.path(), "t/shop").unwrap();
    let id = odd.id();
    assert_eq!(
        odd.apply(append(id, 1), None),
        Ok(Message::Held { store: id })
    );
    let mut long = append(id, 2);
    if let Message::Append { append, .. } = &mut long {
        append.actor = format!("counter/{}", "x".repeat(300));
    }
    assert!(matches!(
        other.apply(long, None),
        Ok(Message::Failed { .. })
    ));
    assert_eq!(
        other.apply(append(id, 3), None),
        Ok(Message::Held { store: id })
    );
    drop((odd, other));
    let w = Witness::open(dir.path(), "id/shop").unwrap();
    assert_eq!(w.node.state.lock().unwrap().store.bytes(), 64);
}

/// Bytes left on the store (a `landed` that never arrived) never keep a
/// drain from reporting: a pass does not wait for them, and once the
/// drain has waited its bound it reports, saying what is left.
#[tokio::test(start_paused = true)]
async fn a_drain_with_leftover_bytes_reports_once_bounded() {
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    w.apply(append(w.id(), 1), None).unwrap();
    let started = tokio::time::Instant::now();
    assert!(!w.drain_pass().await);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "a pass waited {:?}",
        started.elapsed()
    );
    tokio::time::advance(DRAIN_WAIT + Duration::from_secs(1)).await;
    let started = tokio::time::Instant::now();
    assert!(w.drain_pass().await, "reported once its bound passed");
    assert!(started.elapsed() < Duration::from_secs(1));
    assert!(!w.empty(), "nothing swept");
}

// Invoked only by the parent test, which kills this process between
// writing a partial temporary segment and syncing/installing it.
#[test]
fn kill_writer() {
    let Some(dir) = std::env::var_os("WASMKEEP_WITNESS_KILL_DIR") else {
        return;
    };
    let root = PathBuf::from(dir).join("witness");
    let mut store = Store::open(
        RealDisk::open(root.clone(), Arc::default()).unwrap(),
        StoreId([3; 16]),
        STORE_BYTES,
    )
    .unwrap();
    let Message::Append { mut append, .. } = append(store.id(), 1) else {
        unreachable!()
    };
    append.actor = "t/shop/counter/a".into();
    store.append(store.id(), append).unwrap();
    let mut disk = store.into_disk();
    disk.stage("tenures/t/shop/counter/a@0000000000000001/wal/0000000000000002-0000000000000001-0000000000000001.ltx", b"torn").unwrap();
    fs::write(root.join("../ready"), b"ready").unwrap();
    loop {
        std::thread::park();
    }
}

#[test]
fn a_torn_file_after_a_kill_is_not_held() {
    let dir = tempfile::tempdir().unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "cluster::witness::tests::kill_writer",
            "--test-threads",
            "1",
        ])
        .env("WASMKEEP_WITNESS_KILL_DIR", dir.path())
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !dir.path().join("ready").exists() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    let ready = dir.path().join("ready").exists();
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(ready, "child reached the partial write");
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    assert_eq!(w.id(), StoreId([3; 16]));
    let tail = w
        .apply(
            Message::Seal {
                store: w.id(),
                actor: "counter/a".into(),
                generation: 1,
                head: Position::default(),
            },
            None,
        )
        .unwrap();
    assert!(
        matches!(tail, Message::Tail { entries, .. } if entries.len() == 1 && entries[0].segment.txid == 1)
    );
    assert_eq!(w.node.state.lock().unwrap().store.bytes(), 32);
}

fn segment(id: StoreId, actor: &str, generation: u64, txid: u64) -> Message {
    Message::Append {
        store: id,
        append: Append {
            actor: actor.into(),
            generation,
            segment: Position { generation, txid },
            parent: Position {
                generation: if txid == 1 { 0 } else { generation - 1 },
                txid: txid - 1,
            },
            bytes: vec![7; 32],
        },
    }
}
fn landed(id: StoreId, actor: &str, generation: u64, txid: u64) -> Message {
    Message::Landed {
        store: id,
        actor: actor.into(),
        generation,
        head: Position { generation, txid },
    }
}

/// A tenure that holds nothing is removed, directory and all, once a
/// later tenure of its actor is on the store; the store opens again
/// without it. Before, every acquisition left a directory for good.
#[test]
fn a_finished_tenure_is_removed_with_its_directory() {
    let dir = tempfile::tempdir().unwrap();
    let tenures = dir.path().join("witness/tenures/t/shop");
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let id = w.id();
    for (actor, generations) in [("counter/a", 3), ("solo/x", 1)] {
        for generation in 1..=generations {
            assert_eq!(
                w.apply(segment(id, actor, generation, generation), None),
                Ok(Message::Held { store: id })
            );
            assert_eq!(
                w.apply(landed(id, actor, generation, generation), None),
                Ok(Message::LandedOk { store: id })
            );
        }
    }
    let kept = |name: &str| tenures.join(name).exists();
    assert!(!kept("counter/a@0000000000000001"));
    assert!(!kept("counter/a@0000000000000002"));
    assert!(kept("counter/a@0000000000000003/base"));
    assert!(kept("solo/x@0000000000000001/base"));
    assert_eq!(w.node.state().store.tenures(), 2);
    // A late append of a tenure that is over is refused.
    assert_eq!(
        w.apply(segment(id, "counter/a", 1, 2), None),
        Ok(Message::Failed { store: id })
    );
    assert!(!kept("counter/a@0000000000000001"));
    drop(w);
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    assert_eq!(w.id(), id);
    assert_eq!(w.node.state().store.tenures(), 2);
    assert!(w.empty());
}

/// An app deleted and created again starts its generations over. The
/// store keeps the epoch it last served the app at: under another, what
/// it held of the earlier app is removed before any call, so the new
/// app's first tenure is held. Left there, the old tenure (generation
/// 9) refused every append of the new app below it.
#[test]
fn an_app_created_again_never_meets_its_old_tenures() {
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open_at(dir.path(), "t/shop", Some(&epoch("first"))).unwrap();
    let other = Witness::open_at(dir.path(), "t/shop2", Some(&epoch("first"))).unwrap();
    let id = w.id();
    for generation in [8, 9] {
        assert_eq!(
            w.apply(segment(id, "counter/a", generation, generation), None),
            Ok(Message::Held { store: id })
        );
    }
    assert_eq!(
        other.apply(segment(id, "counter/a", 9, 9), None),
        Ok(Message::Held { store: id })
    );
    // The generation going down, with the old tenures there.
    assert_eq!(
        w.apply(segment(id, "counter/a", 1, 1), None),
        Ok(Message::Failed { store: id })
    );
    drop(w);
    // The same epoch: the same app, everything kept.
    let w = Witness::open_at(dir.path(), "t/shop", Some(&epoch("first"))).unwrap();
    assert!(!w.empty());
    assert_eq!(w.node.state().store.tenures(), 3);
    drop(w);
    let w = Witness::open_at(dir.path(), "t/shop", Some(&epoch("second"))).unwrap();
    assert!(w.empty());
    assert_eq!(w.node.state().store.tenures(), 1, "the other app's");
    assert!(!other.empty());
    assert!(
        !dir.path()
            .join("witness/tenures/t/shop/counter/a@0000000000000009")
            .exists()
    );
    assert_eq!(
        w.apply(segment(id, "counter/a", 1, 1), None),
        Ok(Message::Held { store: id })
    );
    let sealed = w.apply(
        Message::Seal {
            store: id,
            actor: "counter/a".into(),
            generation: 1,
            head: Position::default(),
        },
        None,
    );
    assert!(matches!(sealed, Ok(Message::Tail { entries, .. }) if entries.len() == 1));
    drop(w);
    // Kept across a restart at the new epoch.
    let w = Witness::open_at(dir.path(), "t/shop", Some(&epoch("second"))).unwrap();
    assert!(!w.empty());
    // A deleted app's tenures go when its node stops serving it.
    assert_eq!(w.forget_app().unwrap(), (1, 32));
    assert!(w.empty());
    assert_eq!(w.node.state().store.tenures(), 1);
}

fn epoch(epoch: &str) -> crate::apps::WitnessEpoch {
    crate::apps::WitnessEpoch {
        epoch: epoch.into(),
        recreated_since: false,
        evidence: None,
    }
}

/// A store with no epoch on record, on a node that has not served the
/// app since it was created again (its local marker differed from the
/// bucket's): what the store holds under the app's name is the earlier
/// app's, and goes. Another app's stays.
#[test]
fn a_store_with_no_epoch_forgets_an_app_created_again_since_the_node_served_it() {
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let other = Witness::open(dir.path(), "t/shop2").unwrap();
    let id = w.id();
    w.apply(segment(id, "counter/a", 9, 9), None).unwrap();
    other.apply(segment(id, "counter/a", 9, 9), None).unwrap();
    drop(w);
    let evidence = dir.path().join("evidence");
    fs::write(&evidence, b"").unwrap();
    let again = crate::apps::WitnessEpoch {
        epoch: "second".into(),
        recreated_since: true,
        evidence: Some(evidence.clone()),
    };
    let w = Witness::open_at(dir.path(), "t/shop", Some(&again)).unwrap();
    assert!(w.empty());
    assert!(!other.empty());
    assert!(!evidence.exists(), "acted on, and the epoch recorded");
    assert_eq!(
        w.apply(segment(id, "counter/a", 1, 1), None),
        Ok(Message::Held { store: id })
    );
    drop(w);
    // The epoch is on record now: the same answer again changes nothing.
    let w = Witness::open_at(dir.path(), "t/shop", Some(&again)).unwrap();
    assert!(!w.empty());
}

/// Two apps of one tenant started together (a node file starts its
/// apps at once) each record their own epoch. With one temporary file
/// for the tenant, one app's record could hold the other's epoch, and
/// its next start then removed everything the store held of it.
#[test]
fn two_apps_of_one_tenant_starting_together_keep_their_own_epochs() {
    for round in 0..40 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_path_buf();
        let start = Arc::new(std::sync::Barrier::new(2));
        let threads: Vec<_> = ["a", "b"]
            .into_iter()
            .map(|app| {
                let (path, start) = (path.clone(), Arc::clone(&start));
                std::thread::spawn(move || {
                    start.wait();
                    let name = format!("t/{app}");
                    let w = Witness::open_at(&path, &name, Some(&epoch(app))).unwrap();
                    let id = w.id();
                    w.apply(segment(id, "counter/a", 1, 1), None).unwrap();
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        for app in ["a", "b"] {
            let record = path.join(format!("witness-apps/t/{app}.epoch"));
            assert_eq!(fs::read_to_string(record).unwrap(), app, "round {round}");
            let w = Witness::open_at(&path, &format!("t/{app}"), Some(&epoch(app))).unwrap();
            assert!(!w.empty(), "round {round}: {app} lost what its store held");
        }
    }
}

/// A poisoned store ends the background removal of finished tenures
/// instead of being asked again every few milliseconds for good.
#[test]
fn retiring_stops_on_a_poisoned_store() {
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let id = w.id();
    // A directory where a base goes: the installation fails, and the
    // store is poisoned.
    let blocker = dir
        .path()
        .join("witness/tenures/t/shop/counter/a@0000000000000001/base");
    fs::create_dir_all(blocker.join("in-the-way")).unwrap();
    assert_eq!(
        w.apply(append(id, 1), None),
        Ok(Message::Failed { store: id })
    );
    assert_eq!(w.node.state().store.retire(), Err(Error::Poisoned));
    let node = Arc::clone(&w.node);
    let done = std::thread::spawn(move || node.retire(Duration::from_millis(1)));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !done.is_finished() {
        assert!(std::time::Instant::now() < deadline, "the loop never ended");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A store that kept no epoch (written before one was kept) keeps its
/// tenures at its first start with one: they may hold writes a
/// takeover still needs.
#[test]
fn a_store_with_no_epoch_on_record_keeps_its_tenures() {
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let id = w.id();
    w.apply(append(id, 1), None).unwrap();
    drop(w);
    let w = Witness::open_at(dir.path(), "t/shop", Some(&epoch("first"))).unwrap();
    assert!(!w.empty());
    drop(w);
    let w = Witness::open_at(dir.path(), "t/shop", Some(&epoch("first"))).unwrap();
    assert!(!w.empty());
}

/// A store left by a version that kept every tenure is cleaned at the
/// start, and an actor's last tenure takes its class's directory with
/// it only when nothing else is there.
#[test]
fn a_start_removes_the_tenures_an_earlier_version_left() {
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let id = w.id();
    drop(w);
    let root = dir.path().join("witness/tenures/t/shop/counter");
    let position = |g: u64, t: u64| format!("{g:016x} {t:016x}\n");
    for generation in 1..=4_u64 {
        let tenure = root.join(format!("a@{generation:016x}"));
        fs::create_dir_all(tenure.join("wal")).unwrap();
        fs::write(
            tenure.join("base"),
            position(generation - 1, generation - 1),
        )
        .unwrap();
        fs::write(tenure.join("landed"), position(generation, generation)).unwrap();
    }
    // Left empty by a removal cut short.
    fs::create_dir_all(
        dir.path()
            .join("witness/tenures/t/shop/gone/b@0000000000000001/wal"),
    )
    .unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    assert_eq!(w.id(), id);
    assert_eq!(w.node.state().store.tenures(), 1);
    let left: Vec<_> = fs::read_dir(&root)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(left, ["a@0000000000000004"]);
    assert!(!dir.path().join("witness/tenures/t/shop/gone").exists());
}

/// A node asked to drain refuses a new append (which ends the level
/// for that tenure: nothing more is held here), where it answered "no
/// room" and was asked again at every write. What it holds is still
/// answered: a replay, a landing, a seal.
#[test]
fn a_draining_node_refuses_new_appends_and_answers_for_what_it_holds() {
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let id = w.id();
    assert_eq!(
        w.apply(append(id, 1), None),
        Ok(Message::Held { store: id })
    );
    w.set_node_draining(true);
    assert_eq!(
        w.apply(segment(id, "counter/a", 1, 2), None),
        Ok(Message::Failed { store: id })
    );
    assert_eq!(
        w.apply(segment(id, "counter/b", 1, 1), None),
        Ok(Message::Failed { store: id })
    );
    assert_eq!(
        w.apply(append(id, 1), None),
        Ok(Message::Held { store: id }),
        "the replay of a held append"
    );
    assert_eq!(
        w.apply(landed(id, "counter/a", 1, 1), None),
        Ok(Message::LandedOk { store: id })
    );
    assert!(w.empty());
    // A stop alone keeps the level: "no room".
    w.set_node_draining(false);
    w.set_draining(true);
    assert_eq!(
        w.apply(segment(id, "counter/b", 1, 1), None),
        Ok(Message::NoRoom { store: id })
    );
    w.set_draining(false);
    assert_eq!(
        w.apply(segment(id, "counter/b", 1, 1), None),
        Ok(Message::Held { store: id })
    );
}

/// A file installed in a directory that exists syncs that directory
/// alone; a new tenure syncs each directory it created into its parent
/// once. Every ancestor up to the data directory was synced for every
/// file before.
#[test]
fn an_installation_syncs_only_the_directories_it_changed() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("witness");
    let mut disk = RealDisk::open(root.clone(), Arc::new(AtomicU64::new(0))).unwrap();
    let install = |disk: &mut RealDisk, key: &str| {
        let before = disk.directory_syncs;
        disk.stage(key, b"x").unwrap();
        disk.sync_file(key).unwrap();
        disk.sync_directory().unwrap();
        disk.directory_syncs - before
    };
    let tenure = "tenures/t/shop/counter/a@0000000000000001";
    // The file's directory, and the parents of the five created.
    assert_eq!(install(&mut disk, &format!("{tenure}/base")), 6);
    assert_eq!(install(&mut disk, &format!("{tenure}/sealed")), 1);
    // Its wal directory, into the tenure's.
    assert_eq!(install(&mut disk, &format!("{tenure}/wal/1.ltx")), 2);
    assert_eq!(install(&mut disk, &format!("{tenure}/wal/2.ltx")), 1);
    let remove = |disk: &mut RealDisk, key: &str| {
        let before = disk.directory_syncs;
        disk.remove(key).unwrap();
        disk.sync_directory().unwrap();
        disk.directory_syncs - before
    };
    for file in ["wal/1.ltx", "wal/2.ltx", "sealed"] {
        assert_eq!(remove(&mut disk, &format!("{tenure}/{file}")), 1);
    }
    assert!(root.join(tenure).join("wal").exists());
    // The last file of the tenure: its directories go, up to the
    // store's `tenures/`, which is the one synced.
    assert_eq!(remove(&mut disk, &format!("{tenure}/base")), 1);
    assert!(root.join("tenures").exists());
    assert!(!root.join("tenures/t").exists());
    // A start syncs each directory once, whatever it holds.
    for n in 0..20 {
        install(&mut disk, &format!("{tenure}/wal/{n}.ltx"));
    }
    let before = disk.directory_syncs;
    assert_eq!(disk.files().unwrap().len(), 20);
    assert_eq!(disk.directory_syncs - before, 7);
}

/// Segment `txid` of `actor`'s tenure 1, its bytes all `byte`.
fn held_segment(id: StoreId, actor: &str, txid: u64, byte: u8) -> Message {
    Message::Append {
        store: id,
        append: Append {
            actor: actor.into(),
            generation: 1,
            segment: Position {
                generation: 1,
                txid,
            },
            parent: Position {
                generation: u64::from(txid > 1),
                txid: txid - 1,
            },
            bytes: vec![byte; 32],
        },
    }
}

/// What an in-order bucket shows of `held`'s tenure of segments made
/// by [`held_segment`]: every key from its first held segment to its
/// last, and `last` under the last one's.
fn shows(held: &Held, last: Option<Vec<u8>>) -> SweepRead {
    SweepRead {
        last: last.map(bytes::Bytes::from),
        keys: (held.first.txid..=held.segment.txid)
            .map(|txid| {
                format!(
                    "wal/{txid:016x}-{:016x}-{:016x}.ltx",
                    held.generation,
                    u64::from(txid > 1)
                )
            })
            .collect(),
        over: false,
    }
}

/// What a sweep's bucket read was asked.
#[derive(Default)]
struct Bucket {
    asked: Mutex<Vec<(String, String)>>,
}

impl Bucket {
    fn asked(&self) -> Vec<(String, String)> {
        self.asked.lock().unwrap().clone()
    }
}

/// The issue's case: the owner's last landing never came, and nothing
/// called about the tenure since. Before the age nothing is asked;
/// after it the bucket returns the segment, and the bytes go, so a
/// drain no longer waits for them or warns.
#[tokio::test(start_paused = true)]
async fn a_quiet_tenure_the_bucket_holds_is_swept_and_a_drain_reports_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    w.apply(held_segment(w.id(), "counter/a", 1, 5), None)
        .unwrap();
    w.apply(held_segment(w.id(), "counter/a", 2, 6), None)
        .unwrap();
    let age = Duration::from_secs(60);
    let bucket = Bucket::default();
    let read = |tail: String, held: Held| {
        bucket.asked.lock().unwrap().push((tail, held.key()));
        let read = shows(&held, Some(vec![6; 32]));
        async move { Ok(read) }
    };
    assert_eq!(w.sweep_with(age, read).await, SweepPass::default());
    assert!(bucket.asked().is_empty(), "nothing is asked before the age");
    tokio::time::advance(age).await;
    assert_eq!(
        w.sweep_with(age, read).await,
        SweepPass {
            dropped: 1,
            kept: 0
        }
    );
    assert_eq!(
        bucket.asked(),
        vec![(
            "counter/a".to_owned(),
            "wal/0000000000000002-0000000000000001-0000000000000001.ltx".to_owned()
        )],
        "the history key's tail and the segment's key in it"
    );
    assert!(w.empty());
    assert_eq!(w.node.state().store.bytes(), 0);
    let started = tokio::time::Instant::now();
    assert!(w.drain_pass().await, "nothing left to wait for");
    assert_eq!(started.elapsed(), Duration::ZERO);
    // The tenure is the actor's newest: its landing mark stays, and a
    // takeover with a listing behind it is told so.
    let behind = w.apply(
        Message::Seal {
            store: w.id(),
            actor: "counter/a".into(),
            generation: 1,
            head: Position {
                generation: 1,
                txid: 1,
            },
        },
        None,
    );
    assert_eq!(behind, Ok(Message::Failed { store: w.id() }));
}

/// A segment the bucket does not return (not there, a history removed
/// whole, other bytes under its key, a bucket that does not answer) or
/// an actor named by a digest: kept, and not asked again before
/// another age.
#[tokio::test(start_paused = true)]
async fn a_tenure_the_bucket_does_not_show_covered_is_kept_and_judged_an_age_later() {
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    for actor in ["counter/a", "counter/b", "counter/c", "counter/H0123"] {
        w.apply(held_segment(w.id(), actor, 1, 5), None).unwrap();
    }
    let age = Duration::from_secs(60);
    let bucket = Bucket::default();
    let read = |tail: String, held: Held| {
        bucket
            .asked
            .lock()
            .unwrap()
            .push((tail.clone(), held.key()));
        async move {
            match tail.as_str() {
                "counter/a" => Ok(SweepRead::default()),
                "counter/b" => Ok(shows(&held, Some(vec![9; 32]))),
                _ => Err("no answer".to_owned()),
            }
        }
    };
    tokio::time::advance(age).await;
    assert_eq!(
        w.sweep_with(age, read).await,
        SweepPass {
            dropped: 0,
            kept: 4
        }
    );
    let tails: Vec<String> = bucket.asked().into_iter().map(|(t, _)| t).collect();
    assert_eq!(
        tails,
        ["counter/a", "counter/b", "counter/c"],
        "never the digest"
    );
    assert_eq!(w.node.state().store.bytes(), 4 * 32);
    tokio::time::advance(age / 2).await;
    assert_eq!(w.sweep_with(age, read).await, SweepPass::default());
    assert_eq!(bucket.asked().len(), 3, "not asked again before an age");
    tokio::time::advance(age / 2).await;
    assert_eq!(w.sweep_with(age, read).await.kept, 4);
    assert_eq!(bucket.asked().len(), 6);
    assert_eq!(w.node.state().store.bytes(), 4 * 32);
}

/// An owner that calls while the bucket is read: the judgment is left
/// (its stamp moved), and the tenure is quiet again only from that
/// call.
#[tokio::test(start_paused = true)]
async fn a_call_while_the_bucket_is_read_leaves_the_tenure_for_later() {
    let dir = tempfile::tempdir().unwrap();
    let w = Arc::new(Witness::open(dir.path(), "t/shop").unwrap());
    w.apply(held_segment(w.id(), "counter/a", 1, 5), None)
        .unwrap();
    let age = Duration::from_secs(60);
    tokio::time::advance(age).await;
    let owner = Arc::clone(&w);
    let read = |_tail: String, held: Held| {
        let owner = Arc::clone(&owner);
        async move {
            owner
                .apply(held_segment(owner.id(), "counter/a", 2, 6), None)
                .unwrap();
            Ok(shows(&held, Some(vec![5; 32])))
        }
    };
    assert_eq!(w.sweep_with(age, read).await, SweepPass::default());
    assert_eq!(w.node.state().store.bytes(), 64);
    tokio::time::advance(age / 2).await;
    let none = |_: String, _: Held| async { Ok(SweepRead::default()) };
    assert_eq!(w.sweep_with(age, none).await, SweepPass::default());
}

/// One app's sweep judges its own tenures only, on a store two apps
/// share.
#[tokio::test(start_paused = true)]
async fn an_apps_sweep_judges_only_its_own_tenures() {
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let other = Witness::open(dir.path(), "t/other").unwrap();
    other
        .apply(held_segment(w.id(), "counter/a", 1, 5), None)
        .unwrap();
    let age = Duration::from_secs(60);
    tokio::time::advance(age).await;
    let all = |_: String, held: Held| async move { Ok(shows(&held, Some(vec![5; 32]))) };
    assert_eq!(w.sweep_with(age, all).await, SweepPass::default());
    assert!(!other.empty());
    assert_eq!(other.sweep_with(age, all).await.dropped, 1);
    assert!(other.empty());
}

/// #621: a sweep's read of the bucket, under every node prefix: the
/// history's segment keys from the tenure's first held one up to its
/// last held (no snapshot, nothing above), never another actor's whose
/// name starts the same, and the last held segment's bytes.
#[tokio::test]
async fn a_sweep_lists_and_reads_the_history_where_its_uploaders_wrote_it() {
    use object_store::ObjectStoreExt as _;
    let segment = |txid: u64, generation: u64, parent: u64| {
        format!("wal/{txid:016x}-{generation:016x}-{parent:016x}.ltx")
    };
    let snapshot = "snapshot/0000000000000001-0000000000000001.ltx".to_owned();
    for prefix in ["", "p", "p/"] {
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let mut config = super::super::ClusterConfig::new("n1", "http://n1", Arc::clone(&store));
        config.prefix = prefix.into();
        let c = Cluster::new(
            &config,
            &wasmkeep_cluster::state_root::StateRoot::new("ignored/", "acme", "blog"),
        )
        .unwrap();
        let address = wasmkeep_runtime::ActorAddress::new("acme", "chat", "room-1").unwrap();
        let sibling = wasmkeep_runtime::ActorAddress::new("acme", "chat", "room-10").unwrap();
        let wire = super::super::witness_actor(&address).unwrap();
        let tail = super::super::witness_client::history_tail(&wire).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "acme/blog").unwrap();
        for txid in 2..=3 {
            w.apply(held_segment(w.id(), &wire, txid, 5), None).unwrap();
        }
        let held = w.node.state().store.held().next().unwrap();
        let history = c.history_key(&address);
        let objects = [
            (format!("{history}/{}", segment(1, 1, 0)), vec![5; 32]),
            (format!("{history}/{}", segment(2, 1, 1)), vec![5; 32]),
            (format!("{history}/{}", segment(3, 1, 1)), vec![5; 32]),
            (format!("{history}/{}", segment(4, 1, 1)), vec![5; 32]),
            (format!("{history}/{snapshot}"), vec![1]),
            (
                format!("{}/{}", c.history_key(&sibling), segment(2, 1, 1)),
                vec![5; 32],
            ),
        ];
        for (key, bytes) in objects {
            store
                .put(&super::super::StorePath::from(key), bytes.into())
                .await
                .unwrap();
        }
        let read = c.witness_sweep_read(tail, &held).await.unwrap();
        assert_eq!(
            read.last.as_deref(),
            Some(&[5; 32][..]),
            "prefix {prefix:?}"
        );
        assert_eq!(
            read.keys,
            [segment(2, 1, 1), segment(3, 1, 1)].into(),
            "prefix {prefix:?}"
        );
        // Other bytes under the last segment's key: not read.
        store
            .put(
                &super::super::StorePath::from(format!("{history}/{}", segment(3, 1, 1))),
                vec![5; 8].into(),
            )
            .await
            .unwrap();
        assert_eq!(c.witness_sweep_read(tail, &held).await.unwrap().last, None);
    }
}

/// #622: a sweep's read of the actor's ownership record, under every node
/// prefix. Tenure 1 wrote segments its store was never told had landed, a
/// later tenure went on writing, and its compaction collected them: the
/// bucket shows none of them, and before this rule the store kept them for
/// good. Swept once the record moved past the tenure and points at none of
/// it; kept while the record is absent, unreadable, a removal's mark, the
/// tenure's own, or carries its tail.
#[tokio::test(start_paused = true)]
async fn a_tenure_whose_segments_were_collected_is_swept_by_its_record() {
    use object_store::ObjectStoreExt as _;
    use wasmkeep_cluster::node_lease::OwnerRecord;
    use wasmkeep_cluster::recorded_head::{NodeName, RecordedHead, StoreId as RecordStore, Tail};
    let record = |generation, held: bool, tail: Option<u64>| {
        OwnerRecord {
            holder: held.then(|| ("n2".to_owned(), "i".to_owned())),
            generation,
            recorded: Some(RecordedHead {
                tail: tail.map(|generation| Tail {
                    node: NodeName::new("n1").unwrap(),
                    store: RecordStore([7; 16]),
                    generation,
                }),
                ..RecordedHead::UNKNOWN
            }),
        }
        .encode()
    };
    let mark = wasmkeep_cluster::removal::Mark {
        generation: 9,
        at_ms: 1,
    }
    .encode();
    let cases = [
        ("no record", None, false),
        ("unreadable", Some(b"?".to_vec()), false),
        ("a removal's mark", Some(mark), false),
        ("the tenure's own", Some(record(1, true, None)), false),
        ("its tail owed", Some(record(1, false, Some(1))), false),
        ("its tail carried", Some(record(4, true, Some(1))), false),
        ("released, landed", Some(record(1, false, None)), true),
        ("a later tenure", Some(record(4, true, None)), true),
    ];
    let age = Duration::from_secs(60);
    for prefix in ["", "p", "p/"] {
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let mut config = super::super::ClusterConfig::new("n1", "http://n1", Arc::clone(&store));
        config.prefix = prefix.into();
        let c = Cluster::new(
            &config,
            &wasmkeep_cluster::state_root::StateRoot::new("ignored/", "acme", "blog"),
        )
        .unwrap();
        let address = wasmkeep_runtime::ActorAddress::new("acme", "chat", "room-1").unwrap();
        let wire = super::super::witness_actor(&address).unwrap();
        // What the later tenure's compaction left: its snapshot alone.
        let snapshot = format!(
            "{}/snapshot/0000000000000009-0000000000000004.ltx",
            c.history_key(&address)
        );
        store
            .put(&super::super::StorePath::from(snapshot), vec![1].into())
            .await
            .unwrap();
        let owner = c.location(&c.owner_key(&address));
        for (case, body, dropped) in &cases {
            let dir = tempfile::tempdir().unwrap();
            let w = Witness::open(dir.path(), "acme/blog").unwrap();
            for txid in 1..=2 {
                w.apply(held_segment(w.id(), &wire, txid, 5), None).unwrap();
            }
            match body {
                Some(body) => {
                    store.put(&owner, body.clone().into()).await.unwrap();
                }
                None => assert!(store.get(&owner).await.is_err()),
            }
            tokio::time::advance(age).await;
            let pass = w.sweep_pass(&c, age).await;
            assert_eq!(
                (pass.dropped, pass.kept),
                (usize::from(*dropped), usize::from(!dropped)),
                "{case}, prefix {prefix:?}"
            );
            assert_eq!(w.empty(), *dropped, "{case}, prefix {prefix:?}");
        }
    }
}

/// Holds segments `1..=n` of `actor`'s tenure 1.
fn hold(w: &Witness, actor: &str, n: u64) {
    for txid in 1..=n {
        w.apply(held_segment(w.id(), actor, txid, 5), None).unwrap();
    }
}

/// #620: a large tenure is dropped [`SWEEP_STEP`] segments under one
/// turn of the store's lock: between two steps the lock is free, and
/// another tenure's append is answered.
#[tokio::test(start_paused = true)]
async fn a_large_tenure_is_swept_in_steps_with_the_lock_free_between_them() {
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let n = 2 * SWEEP_STEP as u64 + 1;
    hold(&w, "counter/a", n);
    let age = Duration::from_secs(60);
    tokio::time::advance(age).await;
    let steps = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let seen = Arc::clone(&steps);
    w.between_steps.lock().unwrap().0 = Some(Box::new(move |w: &Witness| {
        let step = seen.fetch_add(1, Ordering::SeqCst) + 1;
        // Answered while the sweep is between two steps.
        assert_eq!(
            w.apply(held_segment(w.id(), "counter/b", step, 6), None),
            Ok(Message::Held { store: w.id() })
        );
        let left = w.node.state().store.bytes();
        assert_eq!(
            left,
            (n as usize - step as usize * SWEEP_STEP) * 32 + step as usize * 32
        );
    }));
    let read = |_: String, held: Held| async move { Ok(shows(&held, Some(vec![5; 32]))) };
    assert_eq!(
        w.sweep_with(age, read).await,
        SweepPass {
            dropped: 1,
            kept: 0
        }
    );
    assert_eq!(steps.load(Ordering::SeqCst), 2, "three steps, two gaps");
    // What is left is the other tenure's, appended between the steps.
    assert_eq!(w.node.state().store.bytes(), 2 * 32);
}

/// #620: the owner calls about the tenure between two steps (it came
/// back): the sweep stops there, and what is left, up to the segment
/// judged and above it, is for a pass an age after that call.
#[tokio::test(start_paused = true)]
async fn a_call_between_two_steps_stops_the_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let n = 2 * SWEEP_STEP as u64 + 1;
    hold(&w, "counter/a", n);
    let age = Duration::from_secs(60);
    tokio::time::advance(age).await;
    w.between_steps.lock().unwrap().0 = Some(Box::new(move |w: &Witness| {
        w.apply(held_segment(w.id(), "counter/a", n + 1, 5), None)
            .unwrap();
    }));
    let read = |_: String, held: Held| async move { Ok(shows(&held, Some(vec![5; 32]))) };
    assert_eq!(w.sweep_with(age, read).await.dropped, 1, "in part");
    let left = (n as usize + 1 - SWEEP_STEP) * 32;
    assert_eq!(w.node.state().store.bytes(), left);
    w.between_steps.lock().unwrap().0 = None;
    tokio::time::advance(age / 2).await;
    assert_eq!(w.sweep_with(age, read).await, SweepPass::default());
    assert_eq!(w.node.state().store.bytes(), left);
}

/// A store that cannot be opened says what was tried, on which path, and
/// what the system answered: `Disk` alone stood for all of these.
#[test]
fn an_error_opening_the_store_names_its_cause() {
    let why = |data: &Path, epoch: Option<&crate::apps::WitnessEpoch>| {
        Witness::open_at(data, "t/shop", epoch)
            .unwrap_err()
            .to_string()
    };
    let dir = tempfile::tempdir().unwrap();
    let data = fs::canonicalize(dir.path()).unwrap();
    let said = why(&data.join("gone"), None);
    assert!(
        said.contains("resolving") && said.contains("os error"),
        "{said}"
    );
    // A file where the store's directory goes.
    fs::write(data.join("witness"), b"").unwrap();
    let said = why(&data, None);
    let lock = data.join("witness/.lock");
    let lock = lock.display().to_string();
    assert!(
        said.contains(&format!("opening {lock}: ")) && said.contains("os error"),
        "{said}"
    );
    fs::remove_file(data.join("witness")).unwrap();
    // A directory where the app's epoch goes.
    let record = data.join("witness-apps/t/shop.epoch");
    fs::create_dir_all(&record).unwrap();
    let said = why(&data, Some(&epoch("first")));
    assert!(
        said.contains(&format!("reading {}: ", record.display())),
        "{said}"
    );
}

/// Another process on the same data directory: refused at once, and said.
/// (A lock is held by an open file: a second one here is another's.)
#[test]
fn a_store_another_process_holds_is_refused_at_once() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("witness")).unwrap();
    let theirs = File::create(dir.path().join("witness/.lock")).unwrap();
    theirs.try_lock().unwrap();
    let started = std::time::Instant::now();
    let said = Witness::open(dir.path(), "t/shop").unwrap_err().to_string();
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
    assert!(
        said.contains("another process, or this one under another path"),
        "{said}"
    );
    drop(theirs);
    Witness::open(dir.path(), "t/shop").unwrap();
}

/// Runs `f` on a thread; its answer, which must come within ten seconds.
fn within<T: Send + 'static>(
    f: impl FnOnce() -> T + Send + 'static,
) -> std::sync::mpsc::Receiver<T> {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx
}
const SOON: Duration = Duration::from_secs(10);

/// Lets `w`, its store's last, go on a thread, and returns once the
/// closing has begun: no app has the store open from then on, and it is
/// not closed before the sender returned is dropped. The receiver answers
/// once it is.
fn closing(
    data: &Path,
    w: Witness,
) -> (std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>) {
    let (hold, held) = std::sync::mpsc::channel();
    let (begin, begun) = std::sync::mpsc::channel();
    let root = fs::canonicalize(data).unwrap().join("witness");
    HELD_CLOSINGS.lock().unwrap().insert(root, (begin, held));
    let closed = within(move || drop(w));
    begun.recv_timeout(SOON).expect("the closing begins");
    (hold, closed)
}

/// An app that starts while the last one before it closes the store (its
/// registry entry is gone, its lock file not closed yet) waits for that,
/// and opens it. It was refused by this process's own lock, as if another
/// process held it.
#[test]
fn an_app_starting_while_the_store_closes_waits_for_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let w = Witness::open_at(&path, "t/a", Some(&epoch("a"))).unwrap();
    let id = w.id();
    w.apply(segment(id, "counter/a", 1, 1), None).unwrap();
    let (hold, closed) = closing(&path, w);
    let opened = within({
        let path = path.clone();
        move || Witness::open_at(&path, "t/b", Some(&epoch("b"))).map_err(|e| e.to_string())
    });
    // Not refused, and not open either, while the store is closing.
    let early = opened.recv_timeout(Duration::from_millis(300));
    let early = early.map(|w| w.map(|w| w.id()));
    assert!(early.is_err(), "{early:?}");
    drop(hold);
    closed.recv_timeout(SOON).unwrap();
    let b = opened.recv_timeout(SOON).unwrap().unwrap();
    assert_eq!(b.id(), id, "the same store");
    let a = Witness::open_at(&path, "t/a", Some(&epoch("a"))).unwrap();
    assert!(!a.empty(), "what it held is kept");
}

/// The last app closes the store, two start, and one of them cannot: the
/// other opens it, whichever comes first, and the store closes and opens
/// again after them. Nothing waits for anything that waits for it.
#[test]
fn starts_and_a_failed_start_while_the_store_closes_all_end() {
    for round in 0..20 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_path_buf();
        let w = Witness::open_at(&path, "t/a", Some(&epoch("a"))).unwrap();
        // A directory where the record of `bad`'s epoch goes.
        fs::create_dir_all(path.join("witness-apps/t/bad.epoch")).unwrap();
        let (hold, closed) = closing(&path, w);
        let start = |app: &'static str| {
            let path = path.clone();
            within(move || {
                Witness::open_at(&path, &format!("t/{app}"), Some(&epoch(app)))
                    .map_err(|e| e.to_string())
            })
        };
        let (first, second) = if round % 2 == 0 {
            ("bad", "b")
        } else {
            ("b", "bad")
        };
        let started = [(first, start(first)), (second, start(second))];
        std::thread::sleep(Duration::from_millis(5));
        drop(hold);
        closed.recv_timeout(SOON).unwrap();
        let mut open = Vec::new();
        for (app, answer) in started {
            match (app, answer.recv_timeout(SOON).unwrap()) {
                ("b", Ok(w)) => open.push(w),
                ("bad", Err(why)) => assert!(why.contains("bad.epoch"), "{why}"),
                (app, other) => panic!("round {round}, {app}: {:?}", other.map(|w| w.id())),
            }
        }
        let again = within(move || {
            drop(open);
            Witness::open_at(&path, "t/c", Some(&epoch("c"))).map(|w| w.id())
        });
        again.recv_timeout(SOON).unwrap().unwrap();
    }
}

/// The wait ends: past its limit the start fails, and says what it waited
/// for.
#[test]
fn a_store_that_does_not_finish_closing_fails_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let w = Witness::open(&path, "t/a").unwrap();
    let (hold, closed) = closing(&path, w);
    let why = Witness::open_inner(&path, "t/b", Duration::from_millis(100)).unwrap_err();
    let why = why.to_string();
    assert!(
        why.contains("waited 100ms for this process to close"),
        "{why}"
    );
    assert!(why.contains("witness"), "{why}");
    drop(hold);
    closed.recv_timeout(SOON).unwrap();
    Witness::open(&path, "t/b").unwrap();
}

/// Only the wait for the closing counts towards its limit: not the time a
/// start is held up by the registry's lock, which another app's start
/// keeps across its fsyncs.
#[test]
fn a_busy_registry_does_not_use_up_the_wait() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let w = Witness::open(&path, "t/a").unwrap();
    let id = w.id();
    let (hold, closed) = closing(&path, w);
    let registry = STORES.lock().unwrap();
    let opened = within(move || {
        Witness::open_inner(&path, "t/b", Duration::from_secs(1))
            .map(|w| w.id())
            .map_err(|e| e.to_string())
    });
    std::thread::sleep(Duration::from_millis(1_200));
    drop(registry);
    let early = opened.recv_timeout(Duration::from_millis(100));
    assert!(early.is_err(), "still closing: {early:?}");
    drop(hold);
    closed.recv_timeout(SOON).unwrap();
    assert_eq!(opened.recv_timeout(SOON).unwrap(), Ok(id));
}

/// A call the disk fails says so in the log, once a minute for each kind
/// of failure: with what was done, the path and the system's error for the
/// one that failed, and that the store refuses work for those after it. An
/// ordinary refusal says nothing.
#[test]
fn a_call_the_disk_fails_is_logged() {
    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Logs {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let logs = Logs::default();
    let writer = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let id = w.id();
    let failed = Ok(Message::Failed { store: id });
    tracing::subscriber::with_default(subscriber, || {
        // Behind what the store knows: refused, and the disk is well.
        assert_eq!(w.apply(segment(id, "counter/a", 1, 5), None), failed);
        let said = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        assert!(!said.contains("WARN"), "{said}");
        // A directory where a base goes: its installation fails, and the
        // store refuses work from then on.
        let base = "witness/tenures/t/shop/counter/b@0000000000000001/base";
        fs::create_dir_all(dir.path().join(base).join("in-the-way")).unwrap();
        for _ in 0..3 {
            assert_eq!(w.apply(segment(id, "counter/b", 1, 1), None), failed);
        }
    });
    let said = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    let lines: Vec<&str> = said.lines().filter(|l| l.contains("WARN")).collect();
    assert_eq!(lines.len(), 2, "{said}");
    assert!(
        lines[0].contains("installing") && lines[0].contains("os error"),
        "{said}"
    );
    assert!(lines[0].contains("b@0000000000000001/base"), "{said}");
    assert!(
        lines[0].contains("app=t/shop") && lines[0].contains("call=\"append\""),
        "{said}"
    );
    assert!(lines[1].contains("until it is reopened"), "{said}");
}
