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
    let w = Witness::open_compared(dir.path(), "t/shop", Some(&epoch("first"))).unwrap();
    let other = Witness::open_compared(dir.path(), "t/shop2", Some(&epoch("first"))).unwrap();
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
    let w = Witness::open_compared(dir.path(), "t/shop", Some(&epoch("first"))).unwrap();
    assert!(!w.empty());
    assert_eq!(w.node.state().store.tenures(), 3);
    drop(w);
    let w = Witness::open_compared(dir.path(), "t/shop", Some(&epoch("second"))).unwrap();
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
    let w = Witness::open_compared(dir.path(), "t/shop", Some(&epoch("second"))).unwrap();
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
    let w = Witness::open_compared(dir.path(), "t/shop", Some(&again)).unwrap();
    assert!(w.empty());
    assert!(!other.empty());
    assert!(!evidence.exists(), "acted on, and the epoch recorded");
    assert_eq!(
        w.apply(segment(id, "counter/a", 1, 1), None),
        Ok(Message::Held { store: id })
    );
    drop(w);
    // The epoch is on record now: the same answer again changes nothing.
    let w = Witness::open_compared(dir.path(), "t/shop", Some(&again)).unwrap();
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
                    let w = Witness::open_compared(&path, &name, Some(&epoch(app))).unwrap();
                    // The store answers once both were compared.
                    start.wait();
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
            let w = Witness::open_compared(&path, &format!("t/{app}"), Some(&epoch(app))).unwrap();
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
    let w = Witness::open_compared(dir.path(), "t/shop", Some(&epoch("first"))).unwrap();
    assert!(!w.empty());
    drop(w);
    let w = Witness::open_compared(dir.path(), "t/shop", Some(&epoch("first"))).unwrap();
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

/// A sync that failed is not tried again: a second one can say that all is well
/// when the file's pages were dropped. The file is never installed.
#[test]
fn a_file_whose_sync_failed_is_not_synced_again() {
    let dir = tempfile::tempdir().unwrap();
    let data = fs::canonicalize(dir.path()).unwrap();
    let root = data.join("witness");
    let mut disk = RealDisk::open(root.clone(), Arc::new(AtomicU64::new(0))).unwrap();
    fs::write(data.join(reserve::FILE), b"").unwrap();
    disk.stage("id", b"x").unwrap();
    fill(&data, Some(Full::AtTheSync(std::io::ErrorKind::Other)));
    let first = disk.sync_file("id");
    fill(&data, None);
    assert!(first.is_err());
    assert!(disk.sync_file("id").is_err(), "the second sync said yes");
    assert!(disk.sync_directory().is_err());
    assert!(!root.join("id").exists());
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
        over: None,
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
    let read = |tail: Option<String>, held: Held| {
        bucket
            .asked
            .lock()
            .unwrap()
            .push((tail.unwrap(), held.key()));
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
    let read = |tail: Option<String>, held: Held| {
        bucket
            .asked
            .lock()
            .unwrap()
            .push((tail.clone().unwrap(), held.key()));
        async move {
            match tail.as_deref().unwrap() {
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
            kept: 3
        }
    );
    let tails: Vec<String> = bucket.asked().into_iter().map(|(t, _)| t).collect();
    assert_eq!(
        tails,
        ["counter/a", "counter/b", "counter/c"],
        "not the digest, whose name is not known"
    );
    assert_eq!(w.node.state().store.bytes(), 4 * 32);
    tokio::time::advance(age / 2).await;
    assert_eq!(w.sweep_with(age, read).await, SweepPass::default());
    assert_eq!(bucket.asked().len(), 3, "not asked again before an age");
    tokio::time::advance(age / 2).await;
    assert_eq!(w.sweep_with(age, read).await.kept, 3);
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
    let read = |_tail: Option<String>, held: Held| {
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
    let none = |_: Option<String>, _: Held| async { Ok(SweepRead::default()) };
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
    let all = |_: Option<String>, held: Held| async move { Ok(shows(&held, Some(vec![5; 32]))) };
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
        let mut config =
            super::super::ClusterConfig::over_one_client("n1", "http://n1", Arc::clone(&store));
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
        // Of an app of which it does not know whether it is encrypted it takes nothing for
        // landed.
        let unknown = c
            .witness_sweep_read(Some(tail), &held, &Removed::default())
            .await;
        assert_eq!(unknown.unwrap().last, None);
        c.sealing().gate(c.lease_epoch()).await.unwrap();
        let read = c
            .witness_sweep_read(Some(tail), &held, &Removed::default())
            .await
            .unwrap();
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
        assert_eq!(
            c.witness_sweep_read(Some(tail), &held, &Removed::default())
                .await
                .unwrap()
                .last,
            None
        );
    }
}

/// An app whose state is encrypted (ADR 0051): a segment that landed after a
/// conversion had ended has the bytes that this node holds, and nobody opens it
/// there. The sweep does not take it for landed, or the only good copy would go.
#[tokio::test]
async fn a_sweep_does_not_count_what_the_app_takes_no_more() {
    use crate::state_keys::{Current, StateKeys, Use};
    use object_store::ObjectStoreExt as _;
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let secrets = [crate::secrets::SecretsKey::generate().unwrap()];
    let keys = StateKeys::new(Arc::clone(&store), "", "acme", "blog");
    let keys = keys.with_floor().await;
    keys.first(&secrets).await.unwrap();
    let line = |used| Current {
        number: 0,
        oldest: 0,
        used,
        files: None,
        turn: wasmkeep_cluster::sealed_state::Turn::default(),
    };
    let sealed = line(Use::Sealed);
    keys.advance(&secrets, line(Use::Unused), sealed)
        .await
        .unwrap();
    let mut config =
        super::super::ClusterConfig::over_one_client("n1", "http://n1", Arc::clone(&store));
    config.sealing = crate::cluster::sealing::SealingConfig {
        secrets: secrets.to_vec(),
        on: true,
        serves: true,
        ..Default::default()
    };
    let root = wasmkeep_cluster::state_root::StateRoot::new("", "acme", "blog");
    let c = Cluster::new(&config, &root).unwrap();
    let address = wasmkeep_runtime::ActorAddress::new("acme", "chat", "room-1").unwrap();
    let wire = super::super::witness_actor(&address).unwrap();
    let tail = super::super::witness_client::history_tail(&wire).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "acme/blog").unwrap();
    w.apply(held_segment(w.id(), &wire, 2, 5), None).unwrap();
    let held = w.node.state().store.held().next().unwrap();
    let at = c.witness_sweep_location(tail, &held.key());
    store
        .put(&super::super::StorePath::from(at), vec![5; 32].into())
        .await
        .unwrap();
    let last = async || {
        let removed = Removed::default();
        let read = c.witness_sweep_read(Some(tail), &held, &removed);
        read.await.unwrap().last
    };
    assert_eq!(last().await, None, "how the app stands is not known yet");
    c.sealing().gate(1).await.unwrap();
    assert_eq!(last().await.as_deref(), Some(&[5; 32][..]), "plain is read");
    keys.advance(&secrets, sealed, line(Use::SealedOnly))
        .await
        .unwrap();
    c.sealing().gate(2).await.unwrap();
    assert_eq!(
        last().await,
        None,
        "the same bytes, and no reader takes them"
    );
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
        ("no record, and no floor", None, false),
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
        let mut config =
            super::super::ClusterConfig::over_one_client("n1", "http://n1", Arc::clone(&store));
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
    let read = |_: Option<String>, held: Held| async move { Ok(shows(&held, Some(vec![5; 32]))) };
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
    let read = |_: Option<String>, held: Held| async move { Ok(shows(&held, Some(vec![5; 32]))) };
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
        Witness::open_compared(data, "t/shop", epoch)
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
    let w = Witness::open_compared(&path, "t/a", Some(&epoch("a"))).unwrap();
    let id = w.id();
    w.apply(segment(id, "counter/a", 1, 1), None).unwrap();
    let (hold, closed) = closing(&path, w);
    let opened = within({
        let path = path.clone();
        move || Witness::open_compared(&path, "t/b", Some(&epoch("b"))).map_err(|e| e.to_string())
    });
    // Not refused, and not open either, while the store is closing.
    let early = opened.recv_timeout(Duration::from_millis(300));
    let early = early.map(|w| w.map(|w| w.id()));
    assert!(early.is_err(), "{early:?}");
    drop(hold);
    closed.recv_timeout(SOON).unwrap();
    let b = opened.recv_timeout(SOON).unwrap().unwrap();
    assert_eq!(b.id(), id, "the same store");
    let a = Witness::open_compared(&path, "t/a", Some(&epoch("a"))).unwrap();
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
        let w = Witness::open_compared(&path, "t/a", Some(&epoch("a"))).unwrap();
        // A directory where the record of `bad`'s epoch goes.
        fs::create_dir_all(path.join("witness-apps/t/bad.epoch")).unwrap();
        let (hold, closed) = closing(&path, w);
        let start = |app: &'static str| {
            let path = path.clone();
            within(move || {
                Witness::open_compared(&path, &format!("t/{app}"), Some(&epoch(app)))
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
            Witness::open_compared(&path, "t/c", Some(&epoch("c"))).map(|w| w.id())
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
    let why =
        Witness::open_inner(&path, "t/b", Duration::from_millis(100), BTreeSet::new()).unwrap_err();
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
        Witness::open_inner(&path, "t/b", Duration::from_secs(1), BTreeSet::new())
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

/// A bucket that keeps each listing asked of it (its prefix and where it
/// starts), and can fail one after a number of keys.
#[derive(Debug)]
struct Listed {
    inner: object_store::memory::InMemory,
    lists: Mutex<Vec<(String, Option<String>)>>,
    fail_after: Arc<Mutex<Option<usize>>>,
}

impl std::fmt::Display for Listed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Listed")
    }
}

type Metas =
    futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>;

impl Listed {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: object_store::memory::InMemory::new(),
            lists: Mutex::default(),
            fail_after: Arc::default(),
        })
    }

    /// The listings of records and histories asked since the last call (a
    /// node's start lists more, on its own time).
    fn lists(&self) -> Vec<(String, Option<String>)> {
        let mut lists = std::mem::take(&mut *self.lists.lock().unwrap());
        lists.retain(|(of, _)| of.contains("/owners/") || of.contains("/actors/"));
        lists
    }

    fn cut(&self, listing: Metas) -> Metas {
        use futures_util::StreamExt as _;
        let fail_after = Arc::clone(&self.fail_after);
        listing
            .map(move |meta| {
                let mut after = fail_after.lock().unwrap();
                match after.as_mut() {
                    Some(0) => {
                        *after = None;
                        Err(object_store::Error::Generic {
                            store: "test",
                            source: "the listing failed".into(),
                        })
                    }
                    Some(n) => {
                        *n -= 1;
                        meta
                    }
                    None => meta,
                }
            })
            .boxed()
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for Listed {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&object_store::path::Path>) -> Metas {
        let of = prefix.map(ToString::to_string).unwrap_or_default();
        self.lists.lock().unwrap().push((of, None));
        self.cut(self.inner.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&object_store::path::Path>,
        offset: &object_store::path::Path,
    ) -> Metas {
        let of = prefix.map(ToString::to_string).unwrap_or_default();
        self.lists
            .lock()
            .unwrap()
            .push((of, Some(offset.to_string())));
        self.cut(self.inner.list_with_offset(prefix, offset))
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
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A node over a [`Listed`] bucket, and its witness store.
struct Rig {
    bucket: Arc<Listed>,
    c: Arc<Cluster>,
    w: Witness,
    _dir: tempfile::TempDir,
}

/// The sweep's age in the tests on [`Rig`].
const RIG_AGE: Duration = Duration::from_secs(3600);

impl Rig {
    /// A node that serves the app at the removal's upgrade floor, its lease
    /// valid, the reclaim's marker of this bucket root written.
    async fn new(prefix: &str) -> Self {
        let rig = Self::over(prefix, tempfile::tempdir().unwrap());
        rig.starts().await;
        rig
    }

    /// [`Self::new`] over the data directory `dir`, before the first pass
    /// of the reclaim.
    fn over(prefix: &str, dir: tempfile::TempDir) -> Self {
        let bucket = Listed::new();
        let mut config = super::super::ClusterConfig::over_one_client(
            "n1",
            "http://n1",
            Arc::clone(&bucket) as Arc<dyn object_store::ObjectStore>,
        );
        config.prefix = prefix.into();
        let c = Cluster::new(
            &config,
            &wasmkeep_cluster::state_root::StateRoot::new("ignored/", "acme", "blog"),
        )
        .unwrap();
        c.validity.set_until(Some(u64::MAX));
        c.set_removal_epoch(&crate::blobs::epoch(None, None));
        let w = Witness::open(dir.path(), "acme/blog").unwrap();
        w.set_marker_dir(dir.path().join("local"));
        Self {
            bucket,
            c,
            w,
            _dir: dir,
        }
    }

    /// What the reclaim's first pass does: the marker of this root, written
    /// or found.
    async fn starts(&self) {
        use wasmkeep_cluster::app_format::floor;
        let floor = floor::encode(floor::OLDEST);
        let key = wasmkeep_cluster::app_format::floor::key_of(self.c.state_root());
        use object_store::ObjectStoreExt as _;
        self.bucket
            .put(&super::super::StorePath::from(key), floor.into())
            .await
            .unwrap();
        let (dir, app) = (self._dir.path(), "acme/blog");
        removed_ground(&self.c, &dir.join("local"), &folder_of(dir, app))
            .await
            .unwrap();
        // The marker's time is a wall clock's, and its test is strict.
        std::thread::sleep(Duration::from_millis(5));
    }

    fn address(class: &str, name: &str) -> wasmkeep_runtime::ActorAddress {
        wasmkeep_runtime::ActorAddress::new("acme", class, name).unwrap()
    }

    /// The store holds one segment of the actor's tenure 1. Whether a
    /// digest names it there.
    fn holds(&self, class: &str, name: &str) -> bool {
        let wire = super::super::witness_actor(&Self::address(class, name)).unwrap();
        self.w
            .apply(held_segment(self.w.id(), &wire, 1, 5), None)
            .unwrap();
        super::super::witness_client::history_tail(&wire).is_none()
    }

    async fn put(&self, key: &str, body: Vec<u8>) {
        use object_store::ObjectStoreExt as _;
        self.bucket
            .put(&self.c.location(key), body.into())
            .await
            .unwrap();
    }

    /// The actor's record: held at `generation`, no pointer.
    async fn record(&self, class: &str, name: &str, generation: u64) {
        let record = wasmkeep_cluster::node_lease::OwnerRecord {
            holder: Some(("n2".into(), "i".into())),
            generation,
            recorded: None,
        };
        let key = self.c.owner_key(&Self::address(class, name));
        self.put(&key, record.encode()).await;
    }

    async fn floor(&self, generation: u64) {
        let floor = wasmkeep_cluster::generation_floor::GenerationFloor {
            generation,
            markers: wasmkeep_cluster::generation_floor::Markers::None,
        };
        let key = wasmkeep_cluster::generation_floor::key(self.c.state_root());
        self.put(&key, floor.encode()).await;
    }

    async fn sweep(&self) -> (usize, usize) {
        let pass = self.w.sweep_pass(&self.c, RIG_AGE).await;
        (pass.dropped, pass.kept)
    }

    fn held(&self) -> usize {
        self.w.node.state().store.held().count()
    }

    fn outcome(outcome: &str) -> u64 {
        crate::metrics::METRICS
            .witness_sweeps
            .get(&[("outcome", outcome)])
            .load(Ordering::Relaxed)
    }
}

/// #622, for the names a witness holds by a digest (a capital, `:`, `@`, a
/// space, an accent, a long one): one listing of their class's records
/// finds them all, a few keys a pass and from where it stopped; each is
/// judged as any other tenure. Names whose keys tell them, and keys this
/// version does not write, are passed over.
#[tokio::test(start_paused = true)]
async fn digest_names_are_found_in_one_listing_and_swept() {
    for prefix in ["", "p", "p/"] {
        let rig = Rig::new(prefix).await;
        let long = "x".repeat(250);
        let long_escaped = "É".repeat(100);
        let names = ["Room", "a:b", "a@b", "a b", "é", &long, &long_escaped];
        for name in names {
            assert!(rig.holds("chat", name), "{name}");
            rig.record("chat", name, 4).await;
        }
        for name in ["plain", "other", "zz"] {
            rig.record("chat", name, 4).await;
        }
        for odd in ["%zz", "%41~", "x~12"] {
            rig.put(&rig.c.record_key("chat", odd), b"?".to_vec()).await;
        }
        assert_eq!(rig.sweep().await, (0, 0));
        assert!(rig.bucket.lists().is_empty(), "nothing is due");
        tokio::time::advance(RIG_AGE).await;
        let mut dropped = 0;
        let mut lists = Vec::new();
        for _ in 0..12 {
            let (d, kept) = rig.sweep().await;
            assert_eq!(kept, 0);
            dropped += d;
            lists.extend(rig.bucket.lists());
        }
        assert_eq!((dropped, rig.held()), (names.len(), 0), "prefix {prefix:?}");
        let folder = rig.c.location("state/acme/blog/owners/chat").to_string();
        assert!(lists.iter().all(|(of, _)| *of == folder), "{lists:?}");
        assert_eq!(
            lists.iter().filter(|(_, from)| from.is_none()).count(),
            1,
            "one listing, gone on from where it stopped: {lists:?}"
        );
        assert!(lists.len() > 1, "a page each: {lists:?}");
        assert_eq!(
            crate::metrics::METRICS
                .witness_name_pages
                .swap(0, Ordering::Relaxed),
            lists.len() as u64
        );
        // Nothing is held: nothing is remembered, nor asked.
        tokio::time::advance(RIG_AGE).await;
        assert_eq!(rig.sweep().await, (0, 0));
        assert!(rig.bucket.lists().is_empty());
        let names = rig.w.names();
        assert!(names.found.is_empty() && names.missed.is_empty() && names.at.is_none());
    }
}

/// At rest, a node lists no ownership record: with no tenure named by a
/// digest, and once such a name is known, whatever the record says.
#[tokio::test(start_paused = true)]
async fn a_node_without_a_digest_to_find_lists_nothing() {
    let rig = Rig::new("p").await;
    assert!(!rig.holds("chat", "plain"));
    rig.record("chat", "plain", 1).await;
    for _ in 0..3 {
        tokio::time::advance(RIG_AGE).await;
        assert_eq!(rig.sweep().await, (0, 1));
        // Its own history, as before; no class.
        let lists = rig.bucket.lists();
        assert!(
            lists.iter().all(|(of, _)| !of.contains("/owners/")),
            "{lists:?}"
        );
    }
    // Still held by its owner: its name is found once, and it is kept.
    assert!(rig.holds("chat", "Room"));
    rig.record("chat", "Room", 1).await;
    let mut asked = 0;
    for _ in 0..3 {
        tokio::time::advance(RIG_AGE).await;
        assert_eq!(rig.sweep().await, (0, 2));
        asked += rig
            .bucket
            .lists()
            .iter()
            .filter(|(of, _)| of.contains("/owners/"))
            .count();
    }
    assert_eq!(asked, 1, "remembered");
    assert_eq!(rig.held(), 2);
}

/// A listing that fails goes on from its last page at the next pass; once it
/// is done, another class's starts over.
#[tokio::test(start_paused = true)]
async fn a_listing_of_names_that_fails_goes_on_where_it_stopped() {
    let rig = Rig::new("").await;
    for name in ["Aa", "Bb", "Cc", "Zz"] {
        rig.record("chat", name, 4).await;
    }
    assert!(rig.holds("chat", "Zz"));
    tokio::time::advance(RIG_AGE).await;
    // The first page is read, the second fails.
    *rig.bucket.fail_after.lock().unwrap() = Some(3);
    assert_eq!(rig.sweep().await, (0, 0));
    let second = rig
        .c
        .location("state/acme/blog/owners/chat/%42b")
        .to_string();
    let from = |lists: Vec<(String, Option<String>)>| -> Vec<Option<String>> {
        lists.into_iter().map(|(_, from)| from).collect()
    };
    assert_eq!(from(rig.bucket.lists()), [None, Some(second.clone())]);
    // Another class's tenure comes due meanwhile: this listing ends first.
    assert!(rig.holds("board", "Q"));
    rig.record("board", "Q", 4).await;
    tokio::time::advance(RIG_AGE).await;
    let (mut dropped, mut lists) = (0, Vec::new());
    for _ in 0..3 {
        dropped += rig.sweep().await.0;
        lists.extend(rig.bucket.lists());
    }
    assert_eq!(dropped, 2);
    let of = |i: usize| (lists[i].0.rsplit('/').next().unwrap(), lists[i].1.clone());
    assert_eq!(of(0), ("chat", Some(second)), "{lists:?}");
    assert_eq!(of(1), ("board", None), "{lists:?}");
    assert_eq!(lists.len(), 2, "{lists:?}");
}

/// #622, the last case: the actor's record was removed with it. Its tenure
/// goes once the app's generation floor, which a removal raises first, is
/// at it or above; without that it stays. For a digest, whose key cannot be
/// read, two whole listings a day apart stand for the absent record.
#[tokio::test(start_paused = true)]
async fn a_removed_actors_tenure_is_swept_under_the_floor() {
    let rig = Rig::new("p").await;
    assert!(!rig.holds("chat", "plain"));
    assert!(rig.holds("chat", "Room"));
    tokio::time::advance(RIG_AGE).await;
    assert_eq!(rig.sweep().await, (0, 1), "no floor");
    assert_eq!(rig.bucket.lists().len(), 2, "the class, and a history");
    rig.floor(1).await;
    tokio::time::advance(RIG_AGE).await;
    assert_eq!(rig.sweep().await, (0, 1), "absent once");
    tokio::time::advance(RIG_AGE).await;
    assert_eq!(rig.sweep().await, (1, 0), "the plain one, absent again");
    assert!(
        rig.bucket
            .lists()
            .iter()
            .all(|(of, _)| of.contains("/actors/")),
        "looked for a day later"
    );
    tokio::time::advance(SWEEP_NAMES_AGAIN).await;
    // A key it cannot read may be the actor's: this listing proves nothing.
    let odd = rig.c.record_key("chat", "%zz");
    rig.put(&odd, b"?".to_vec()).await;
    assert_eq!(rig.sweep().await, (0, 0));
    assert_eq!(rig.bucket.lists().len(), 1);
    use object_store::ObjectStoreExt as _;
    rig.bucket.delete(&rig.c.location(&odd)).await.unwrap();
    tokio::time::advance(SWEEP_NAMES_AGAIN).await;
    assert_eq!(rig.sweep().await, (1, 0), "missed twice");
    assert_eq!(rig.held(), 0);
    assert_eq!(Rig::outcome("removed"), 2);
    assert_eq!(Rig::outcome("unnamed"), 3);
}

/// An actor removed, then back: what two listings missed was the tenure
/// before. The new tenure of the same name is not taken for removed, though
/// the floor has risen above it since (another actor was removed).
#[tokio::test(start_paused = true)]
async fn a_listing_that_missed_an_earlier_tenure_says_nothing_of_a_later_one() {
    let rig = Rig::new("").await;
    assert!(rig.holds("chat", "Room"));
    tokio::time::advance(RIG_AGE).await;
    assert_eq!(rig.sweep().await, (0, 0));
    tokio::time::advance(SWEEP_NAMES_AGAIN).await;
    assert_eq!(rig.sweep().await, (0, 1), "missed twice, no floor: kept");
    // Back at generation 7, its tail owed by its record.
    let wire = super::super::witness_actor(&Rig::address("chat", "Room")).unwrap();
    let mut append = held_segment(rig.w.id(), &wire, 1, 6);
    if let Message::Append { append, .. } = &mut append {
        append.generation = 7;
        append.segment.generation = 7;
    }
    assert_eq!(
        rig.w.apply(append, None),
        Ok(Message::Held { store: rig.w.id() })
    );
    rig.record("chat", "Room", 7).await;
    rig.floor(9).await;
    // Its name is some passes away: judged before it is found, it would go
    // as the earlier one does.
    for i in 0..9 {
        rig.record("chat", &format!("A{i}"), 7).await;
    }
    for _ in 0..80 {
        tokio::time::advance(RIG_AGE).await;
        rig.sweep().await;
    }
    let held: Vec<u64> = rig
        .w
        .node
        .state()
        .store
        .held()
        .map(|h| h.generation)
        .collect();
    assert_eq!(held, [7], "the earlier one is over, the later one held");
}

/// B2: tenures that cannot be judged take none of a pass's places.
#[tokio::test(start_paused = true)]
async fn digests_not_found_leave_the_sweeps_places_to_the_others() {
    let rig = Rig::new("").await;
    for i in 0..SWEEP_TENURES + 4 {
        assert!(rig.holds("chat", &format!("Gone{i}")));
    }
    tokio::time::advance(Duration::from_secs(1)).await;
    // The newest, so the last by age.
    assert!(!rig.holds("chat", "plain"));
    rig.record("chat", "plain", 4).await;
    tokio::time::advance(RIG_AGE).await;
    assert_eq!(rig.sweep().await, (1, 0));
    assert_eq!(rig.held(), SWEEP_TENURES + 4);
}

/// B3: what a tenure was dropped by is told apart.
#[tokio::test(start_paused = true)]
async fn a_drop_says_what_showed_it() {
    use wasmkeep_cluster::node_lease::OwnerRecord;
    let rig = Rig::new("").await;
    rig.c.sealing().gate(rig.c.lease_epoch()).await.unwrap();
    for name in ["over", "lost", "gone"] {
        assert!(!rig.holds("chat", name));
    }
    assert!(rig.holds("chat", "Cov"));
    rig.record("chat", "over", 4).await;
    let lost = OwnerRecord {
        holder: None,
        generation: 2,
        recorded: Some(wasmkeep_cluster::recorded_head::RecordedHead::UNKNOWN),
    };
    let key = rig.c.owner_key(&Rig::address("chat", "lost"));
    rig.put(&key, lost.encode()).await;
    rig.floor(1).await;
    // Still held by its owner, its segment in the bucket.
    rig.record("chat", "Cov", 1).await;
    let segment = format!(
        "{}/wal/{:016x}-{:016x}-{:016x}.ltx",
        rig.c.history_key(&Rig::address("chat", "Cov")),
        1,
        1,
        0
    );
    use object_store::ObjectStoreExt as _;
    rig.bucket
        .put(&super::super::StorePath::from(segment), vec![5; 32].into())
        .await
        .unwrap();
    let mut dropped = 0;
    for _ in 0..3 {
        // The digest's name is on the class's second page, and an absent
        // record is asked for twice.
        tokio::time::advance(RIG_AGE).await;
        dropped += rig.sweep().await.0;
    }
    assert_eq!(dropped, 4);
    for outcome in ["over", "loss_accepted", "removed", "dropped"] {
        assert_eq!(Rig::outcome(outcome), 1, "{outcome}");
    }
}

/// A store outlives its bucket on the node's disk. Judged against another
/// one that has the same app, a floor above its tenures and none of their
/// records, it keeps them, for good: they are not known to be of that root.
/// What began since goes as any removed actor's.
#[tokio::test(start_paused = true)]
async fn another_bucket_with_a_floor_takes_no_tenure_for_removed() {
    let here = Rig::new("p").await;
    assert!(!here.holds("chat", "plain"));
    assert!(here.holds("chat", "Room"));
    here.record("chat", "plain", 1).await;
    here.record("chat", "Room", 1).await;
    tokio::time::advance(RIG_AGE).await;
    assert_eq!(here.sweep().await, (0, 2), "held by their owners");
    let Rig {
        bucket, w, _dir, ..
    } = here;
    drop(w);
    // The node is given another bucket: other actors, a floor.
    let elsewhere = Rig::over("p", _dir);
    elsewhere.starts().await;
    elsewhere.record("chat", "other", 9).await;
    elsewhere.floor(9).await;
    assert!(!elsewhere.holds("chat", "since"));
    let mut dropped = 0;
    for _ in 0..80 {
        tokio::time::advance(RIG_AGE).await;
        dropped += elsewhere.sweep().await.0;
    }
    assert_eq!(
        (dropped, elsewhere.held()),
        (1, 2),
        "what began there alone"
    );
    drop(bucket);
}

/// The ground of a removal: with the node's lease not valid, the app under a
/// restore's fence, below the removal's upgrade floor, or a generation floor
/// that went down, no absent record is taken for one.
#[tokio::test(start_paused = true)]
async fn an_absent_record_is_no_removal_without_its_ground() {
    let floors = wasmkeep_cluster::app_format::floor::key_of(
        &wasmkeep_cluster::state_root::StateRoot::new("", "acme", "blog"),
    );
    for case in ["lease", "restoring", "upgrade floor", "rolled back", "none"] {
        let rig = Rig::new("").await;
        rig.floor(9).await;
        assert!(!rig.holds("chat", "plain"));
        match case {
            "lease" => {
                // Asked at once: the node renews it on its own.
                let dirs = (
                    rig._dir.path().join("local"),
                    folder_of(rig._dir.path(), "acme/blog"),
                );
                assert!(
                    removed_ground(&rig.c, &dirs.0, &dirs.1)
                        .await
                        .unwrap()
                        .is_some()
                );
                rig.c.validity.set_until(None);
                assert_eq!(removed_ground(&rig.c, &dirs.0, &dirs.1).await, Ok(None));
                continue;
            }
            "restoring" => rig.put("apps/acme/blog/restoring", b"x".to_vec()).await,
            "upgrade floor" => {
                let old = wasmkeep_cluster::app_format::floor::Minor {
                    major: 0,
                    minor: 14,
                };
                rig.put(&floors, wasmkeep_cluster::app_format::floor::encode(old))
                    .await;
                // Read again: a node keeps what it read once.
                let (dir, bucket) = (rig._dir, rig.bucket);
                drop((rig.w, rig.c));
                let mut again = Rig::over("", dir);
                let mut config = super::super::ClusterConfig::over_one_client(
                    "n1",
                    "http://n1",
                    Arc::clone(&bucket) as Arc<dyn object_store::ObjectStore>,
                );
                config.prefix = String::new();
                again.c = Cluster::new(
                    &config,
                    &wasmkeep_cluster::state_root::StateRoot::new("ignored/", "acme", "blog"),
                )
                .unwrap();
                again.bucket = bucket;
                again.c.validity.set_until(Some(u64::MAX));
                again.c.set_removal_epoch(&crate::blobs::epoch(None, None));
                for _ in 0..4 {
                    tokio::time::advance(RIG_AGE).await;
                    assert_eq!(again.sweep().await, (0, 1), "{case}");
                }
                continue;
            }
            "rolled back" => {
                tokio::time::advance(RIG_AGE).await;
                assert_eq!(rig.sweep().await, (0, 1), "the floor is seen at 9");
                rig.floor(4).await;
            }
            _ => {}
        }
        let mut dropped = 0;
        for _ in 0..4 {
            tokio::time::advance(RIG_AGE).await;
            dropped += rig.sweep().await.0;
        }
        assert_eq!(dropped, usize::from(case == "none"), "{case}");
    }
}

/// Every file of `from`, in `to`, whose node is not running.
fn copy(from: &Path, to: &Path) {
    let _ = fs::remove_dir_all(to);
    fs::create_dir_all(to).unwrap();
    for path in files(from) {
        let at = to.join(path.strip_prefix(from).unwrap());
        fs::create_dir_all(at.parent().unwrap()).unwrap();
        fs::copy(&path, at).unwrap();
    }
}

/// A lease's number of `store`, of another run than any here.
fn said(store: StoreId, number: u64) -> Said {
    let beat = beat::Mark { number, run: 7 };
    Said { store, beat }
}

/// [`Witness::open_at`] in a process that serves `t/a` and `t/b`.
fn open_of_two(data: &Path, app: &str) -> Witness {
    let serves = BTreeSet::from(["t/a".to_owned(), "t/b".to_owned()]);
    Witness::open_among(data, app, None, serves).unwrap()
}

/// `w`'s lease written, not for the first time: its beat first. What it then says.
fn leased(w: &Witness) -> Vec<Said> {
    w.began();
    w.raise();
    let (store, says) = w.says();
    says.all(Some(store))
}

fn held(w: &Witness) -> bool {
    let id = w.id();
    w.apply(append(id, 1), None) == Ok(Message::Held { store: id })
}

/// ADR 0046, amendment of 2026-12-27: before its app's lease was compared the store
/// answers nothing, and an older copy never does.
#[test]
fn an_older_copy_is_set_aside_before_it_answers() {
    let dir = tempfile::tempdir().unwrap();
    let (data, copied) = (dir.path().join("data"), dir.path().join("copy"));
    fs::create_dir(&data).unwrap();
    let w = Witness::open(&data, "t/shop").unwrap();
    let id = w.id();
    leased(&w);
    copy(&data, &copied);
    assert!(held(&w));
    let lease = leased(&w);
    drop(w);
    let right = dir.path().join("right");
    copy(&data, &right);

    // The copy, twice over: the second time the lease names the new store.
    let mut lease = lease;
    for _ in 0..2 {
        copy(&copied, &data);
        let w = Witness::open_at(&data, "t/shop", None).unwrap();
        assert_eq!(w.id(), id, "nothing but the lease tells");
        assert_eq!(
            w.apply(append(id, 1), None),
            Err(StatusCode::SERVICE_UNAVAILABLE)
        );
        w.compare(&lease).unwrap();
        assert_ne!(w.id(), id);
        let seal = Message::Seal {
            store: id,
            actor: "counter/a".into(),
            generation: 1,
            head: Position::default(),
        };
        let new = w.id();
        assert_eq!(w.apply(seal, None), Ok(Message::Failed { store: new }));
        assert!(held(&w), "the new one takes writes");
        let aside = data.join(format!("{OLDER}{}", beat::hex(id)));
        assert!(aside.join("id").exists());
        lease = leased(&w);
        assert_eq!(w.says().1.older, [id]);
        // Its folder gone, nothing is said of it any more.
        fs::remove_dir_all(aside).unwrap();
        assert_eq!(w.says().1.older, []);
    }
    copy(&right, &data);
    let w = Witness::open_at(&data, "t/shop", None).unwrap();
    w.compare(&lease).unwrap();
    assert_eq!(w.id(), id);
    assert_eq!(w.node.state().store.entries().count(), 1);
}

/// A store that cannot be opened next, once.
pub(super) static REFUSED: Mutex<Option<PathBuf>> = Mutex::new(None);

/// The older store is out of the way, and the disk gives no fresh one: nothing is
/// answered, by the old one either, and the next try goes on from there.
#[test]
fn an_older_copy_answers_nothing_though_no_fresh_store_can_be_opened() {
    let dir = tempfile::tempdir().unwrap();
    let data = fs::canonicalize(dir.path()).unwrap();
    let w = Witness::open(&data, "t/shop").unwrap();
    let id = w.id();
    let lease = [said(id, 9)];
    *REFUSED.lock().unwrap() = Some(data.join("witness"));
    assert!(w.compare(&lease).is_err());
    assert!(!held(&w));
    assert!(!data.join("witness").exists());
    w.compare(&lease).unwrap();
    assert!(w.id() != id && held(&w));
    assert_eq!(w.says().1.older, [id]);
    assert_eq!(set_aside_in(&data).unwrap().len(), 1);
}

/// The older store cannot even be moved: it is known to be older, and answers for no
/// app, those included whose own leases say nothing against it.
#[tokio::test(start_paused = true)]
async fn an_older_copy_that_cannot_be_moved_answers_for_no_app() {
    let dir = tempfile::tempdir().unwrap();
    let a = open_of_two(dir.path(), "t/a");
    let b = open_of_two(dir.path(), "t/b");
    a.compare(&[]).unwrap();
    fs::rename(dir.path().join("witness"), dir.path().join("elsewhere")).unwrap();
    assert!(b.compare(&[said(b.id(), 9)]).is_err());
    tokio::time::advance(HEARD_WAIT).await;
    assert!(!held(&a));
    fs::rename(dir.path().join("elsewhere"), dir.path().join("witness")).unwrap();
    b.compare(&[said(b.id(), 9)]).unwrap();
    assert!(held(&a) && held(&b));
}

/// Nor while it waits to be moved, behind a write of the beat that hangs.
#[tokio::test(start_paused = true)]
async fn an_older_copy_that_waits_to_be_moved_answers_for_no_app() {
    let dir = tempfile::tempdir().unwrap();
    let a = Witness::open(dir.path(), "t/a").unwrap();
    let b = Witness::open_at(dir.path(), "t/b", None).unwrap();
    let id = a.id();
    assert!(!held(&a), "b is not compared");
    tokio::time::advance(HEARD_WAIT).await;
    assert!(held(&a));
    let writing = a.node.beating.lock().unwrap();
    std::thread::scope(|scope| {
        let comparing = scope.spawn(|| b.compare(&[said(id, 9)]).unwrap());
        while !a.node.found_older.load(Ordering::Acquire) {
            std::thread::yield_now();
        }
        assert!(!held(&a));
        drop(writing);
        comparing.join().unwrap();
    });
    assert!(a.id() != id && held(&a) && held(&b));
}

/// Two apps in one process, the second one started late: the store it finds out is
/// replaced under the first one too, whose lease goes on naming both.
#[tokio::test(start_paused = true)]
async fn an_older_copy_found_by_a_later_app_is_set_aside_for_all() {
    let dir = tempfile::tempdir().unwrap();
    let (data, copied) = (dir.path().join("data"), dir.path().join("copy"));
    fs::create_dir(&data).unwrap();
    let a = Witness::open(&data, "t/a").unwrap();
    let b = Witness::open(&data, "t/b").unwrap();
    let id = a.id();
    let a_lease = leased(&a);
    leased(&b);
    copy(&data, &copied);
    assert!(held(&b));
    let b_lease = leased(&b);
    drop((a, b));

    copy(&copied, &data);
    let a = open_of_two(&data, "t/a");
    a.compare(&a_lease).unwrap();
    assert_eq!(a.id(), id);
    // This process is to serve b, which is waited for, and then not any longer.
    assert_eq!(
        a.apply(append(id, 1), None),
        Err(StatusCode::SERVICE_UNAVAILABLE)
    );
    assert_eq!(leased(&a), a_lease, "nor is a number drawn");
    tokio::time::advance(HEARD_WAIT).await;
    assert!(held(&a));
    let numbers = leased(&a);
    let b = open_of_two(&data, "t/b");
    b.compare(&b_lease).unwrap();
    let new = b.id();
    assert!(new != id && a.id() == new);
    assert_eq!((a.empty(), a.node.shares().bytes), (true, 0));
    assert_eq!(
        a.apply(append(id, 2), None),
        Ok(Message::Failed { store: new })
    );
    assert!(held(&a) && held(&b));
    let said = leased(&a);
    // a held something on the copy: its lease goes on saying so.
    assert!(said.contains(&numbers[0]) && said.iter().any(|s| s.store == new));
    assert!(leased(&b).contains(&b_lease[0]));
}

/// Two apps that start together: the store answers neither before both leases were
/// compared, so the right disk is known when it comes back.
#[test]
fn a_store_answers_once_every_app_that_opened_it_was_compared() {
    let dir = tempfile::tempdir().unwrap();
    let a = Witness::open_at(dir.path(), "t/a", None).unwrap();
    let b = Witness::open_at(dir.path(), "t/b", None).unwrap();
    a.compare(&[]).unwrap();
    assert!(!held(&a));
    b.compare(&[]).unwrap();
    assert!(held(&a) && held(&b));
    // One whose start ends before that is waited for no more; and a store that
    // answers goes on, whoever opens it.
    drop((a, b));
    let a = Witness::open_at(dir.path(), "t/a", None).unwrap();
    let b = Witness::open_at(dir.path(), "t/b", None).unwrap();
    a.compare(&[]).unwrap();
    assert!(!held(&a));
    drop(b);
    assert!(held(&a));
    let b = Witness::open_at(dir.path(), "t/b", None).unwrap();
    assert!(held(&a) && !held(&b));
}

/// An app that this node serves no more has a line in the beat's file, which stays,
/// and nobody to compare it: the store answers the others at once.
#[test]
fn an_app_that_is_served_no_more_is_not_waited_for() {
    let dir = tempfile::tempdir().unwrap();
    let a = Witness::open(dir.path(), "t/a").unwrap();
    let b = Witness::open(dir.path(), "t/b").unwrap();
    let b_lease = leased(&b);
    let a_lease = leased(&a);
    drop((a, b));
    let serves = BTreeSet::from(["t/a".to_owned()]);
    let a = Witness::open_among(dir.path(), "t/a", None, serves).unwrap();
    let id = a.id();
    a.compare(&a_lease).unwrap();
    assert!(held(&a));
    leased(&a);
    drop(a);
    // Served again, later: its lease says its number still, and the disk has it.
    let b = Witness::open_at(dir.path(), "t/b", None).unwrap();
    b.compare(&b_lease).unwrap();
    assert_eq!(b.id(), id);
}

/// A disk that hangs while another app's number is written keeps no app from its
/// first lease: the comparison waits for nothing, unless the store is older.
#[test]
fn a_comparison_waits_for_no_beat_that_is_being_written() {
    let dir = tempfile::tempdir().unwrap();
    let a = Witness::open(dir.path(), "t/a").unwrap();
    let b = Witness::open_at(dir.path(), "t/b", None).unwrap();
    let writing = a.node.beating.lock().unwrap();
    b.compare(&[said(StoreId([9; 16]), 5)]).unwrap();
    assert!(held(&b));
    drop(writing);
}

/// Killed at any step of the beat, the disk is never behind its own lease.
#[test]
fn the_right_disk_is_never_taken_for_an_older_copy() {
    let dir = tempfile::tempdir().unwrap();
    let mut lease = Vec::new();
    for step in 0..12 {
        let w = Witness::open_at(dir.path(), "t/shop", None).unwrap();
        let id = w.id();
        w.compare(&lease).unwrap();
        assert_eq!(w.id(), id, "step {step}");
        assert_eq!(w.says().1.older, []);
        assert!(held(&w));
        let file = dir.path().join(format!("{BEAT}{}", beat::hex(id)));
        match step % 4 {
            // Before anything, and with the temporary file half written.
            0 => {}
            1 => {
                let temp = format!(".{BEAT}{}.pending", beat::hex(id));
                fs::write(dir.path().join(temp), b"was").unwrap();
            }
            // On disk, no lease written.
            2 => {
                let before = fs::read(&file).ok();
                w.raise();
                assert_eq!(fs::read(&file).ok(), before, "before its first lease");
                w.began();
                w.raise();
                assert_ne!(fs::read(&file).ok(), before);
            }
            _ => lease = leased(&w),
        }
    }
    assert_eq!(lease.len(), 1);
}

/// A disk that does not take the number: the lease keeps the last one that is on
/// it, and the next one it takes stands for all that changed.
#[test]
fn a_number_the_disk_refuses_is_not_said() {
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let file = dir.path().join(format!("{BEAT}{}", beat::hex(w.id())));
    fs::create_dir(&file).unwrap();
    assert_eq!(leased(&w), []);
    fs::remove_dir(&file).unwrap();
    let first = leased(&w)[0].beat.number;
    assert!(held(&w));
    fs::remove_file(&file).unwrap();
    fs::create_dir(&file).unwrap();
    assert_eq!(leased(&w)[0].beat.number, first);
    fs::remove_dir(&file).unwrap();
    assert!(leased(&w)[0].beat.number > first);
}

/// A beat that is not this store's is refused by name, not taken for none.
#[test]
fn a_beat_that_cannot_be_read_stops_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let id = Witness::open(dir.path(), "t/shop").unwrap().id();
    let name = format!("{BEAT}{}", beat::hex(id));
    fs::write(dir.path().join(&name), b"wasmkeep-witness-beat 2\n").unwrap();
    let why = Witness::open_at(dir.path(), "t/shop", None).unwrap_err();
    assert!(why.to_string().contains(&name), "{why}");
}

/// A node that was away for long has nothing to wait for in its start check, so its
/// lease task is ahead of the store's opening: the lease it finds stays as it is
/// until the store was compared with it.
#[tokio::test(start_paused = true)]
async fn no_lease_is_written_before_the_store_is_open_and_compared() {
    use object_store::ObjectStoreExt as _;
    use wasmkeep_cluster::node_lease::{NodeLeaseObject, NodeState};
    let dir = tempfile::tempdir().unwrap();
    let id = Witness::open(dir.path(), "acme/shop").unwrap().id();
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let was = said(id, 9);
    let info = || {
        let bucket = wasmkeep_cluster::object_store::ObjectStoreBucket::new(
            Arc::clone(&store),
            String::new(),
        );
        let m = wasmkeep_cluster::membership::Membership::new(
            bucket,
            crate::cluster::SystemClock,
            "n",
            "http://n",
            9_000,
            1_000,
        );
        let m = m.unwrap().with_app("acme/shop");
        m.set_witness_source(Box::new(move || {
            let says = Says {
                beat: Some(was.beat),
                ..Says::default()
            };
            (Some(id), says)
        }));
        m.lease_payload()
    };
    let before = NodeLeaseObject {
        state: NodeState::Fenced,
        instance: Some("beef".into()),
        written_at_ms: 1,
    }
    .encode_with(&info());
    let key = object_store::path::Path::from("nodes/n");
    store.put(&key, before.clone().into()).await.unwrap();
    let floor = object_store::path::Path::from("formats/acme/shop/floor");
    let this = wasmkeep_cluster::upgrade::this_minor().unwrap();
    let this = wasmkeep_cluster::app_format::floor::encode(this);
    store.put(&floor, this.into()).await.unwrap();
    let read = async || store.get(&key).await.unwrap().bytes().await.unwrap();

    let mut config =
        super::super::ClusterConfig::over_one_client("n", "http://n", Arc::clone(&store));
    config.cluster_tls = Some(super::super::ClusterTlsConfig::new("https://n.test:7443"));
    let root = wasmkeep_cluster::state_root::StateRoot::new("", "acme", "shop");
    let c = Cluster::new(&config, &root).unwrap();
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(read().await, before, "written without the store");

    let w = Arc::new(Witness::open_at(dir.path(), "acme/shop", None).unwrap());
    c.witness_started(&w);
    for _ in 0..6_000 {
        if read().await != before {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_ne!(w.id(), id, "the lease said a later change");
    let now = super::super::NodeInfo::decode(&read().await).unwrap();
    assert_eq!(now.witness_store, Some(w.id()));
    assert_eq!(now.witness_says.past, [was]);
    assert_eq!(now.witness_says.older, [id]);
}

/// A store that cannot be opened ends the app's start, and its lease task with it,
/// which would otherwise keep the node's id in the process for good.
#[tokio::test(start_paused = true)]
async fn a_start_without_its_store_leaves_no_lease_task() {
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut config = super::super::ClusterConfig::over_one_client("n", "http://n", store);
    config.cluster_tls = Some(super::super::ClusterTlsConfig::new("https://n.test:7443"));
    let root = wasmkeep_cluster::state_root::StateRoot::new("", "acme", "shop");
    let c = Cluster::new(&config, &root).unwrap();
    let mut done = c.lease_done.subscribe();
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert!(!*done.borrow(), "it waits for the store");
    c.witness_not_opened();
    let ended = tokio::time::timeout(Duration::from_secs(60), done.wait_for(|d| *d));
    assert!(ended.await.unwrap().is_ok());
}

/// A disk that is made to be full.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Full {
    /// Until the room kept on it is given back.
    ButKept,
    /// Somebody else takes that too.
    Quite,
    /// As `ButKept`, and found out only when a file is synced: with this error.
    AtTheSync(std::io::ErrorKind),
}
static FULL: Mutex<BTreeMap<PathBuf, Full>> = Mutex::new(BTreeMap::new());

/// Whether the disk of the data directory `data` was made full.
pub(super) fn full(data: &Path) -> Option<Full> {
    let how = FULL.lock().unwrap().get(data).copied();
    how.filter(|how| !matches!(how, Full::AtTheSync(_)))
}

/// What a write of the store in `root` meets.
pub(super) fn refuses(root: &Path) -> Option<std::io::Error> {
    let data = root.parent()?;
    let refuses = match full(data)? {
        Full::ButKept => data.join(reserve::FILE).exists(),
        Full::Quite => true,
        Full::AtTheSync(_) => false,
    };
    refuses.then(|| std::io::ErrorKind::StorageFull.into())
}

/// What the sync of a file of the store in `root` meets.
pub(super) fn refuses_sync(root: &Path) -> Option<std::io::Error> {
    let data = root.parent()?;
    match FULL.lock().unwrap().get(data)? {
        Full::AtTheSync(kind) if data.join(reserve::FILE).exists() => Some((*kind).into()),
        _ => None,
    }
}

fn fill(data: &Path, how: Option<Full>) {
    let data = fs::canonicalize(data).unwrap();
    let mut all = FULL.lock().unwrap();
    match how {
        Some(how) => all.insert(data, how),
        None => all.remove(&data),
    };
}

fn seal(id: StoreId, actor: &str, generation: u64) -> Message {
    Message::Seal {
        store: id,
        actor: actor.into(),
        generation,
        head: Position::default(),
    }
}

/// What a disk that is full does, `more` making it full in the way it is given and `less`
/// not any more: held writes land, a tenure is sealed and gives its tail, one never seen is
/// fenced; new writes wait for the bucket, of every app, until there is room again.
fn full_disk(data: &Path, more: impl Fn(), less: impl Fn()) {
    let w = Witness::open(data, "t/shop").unwrap();
    let other = Witness::open(data, "t/blog").unwrap();
    let id = w.id();
    let held = Ok(Message::Held { store: id });
    let reserve = data.join(reserve::FILE);
    assert!(!reserve.exists(), "nothing before the first write");
    for txid in 1..=3 {
        assert_eq!(w.apply(held_segment(id, "counter/a", txid, 7), None), held);
    }
    assert_eq!(w.apply(held_segment(id, "counter/b", 1, 7), None), held);
    assert_eq!(fs::metadata(&reserve).unwrap().len(), reserve::SIZE);

    more();
    assert_eq!(
        w.apply(landed(id, "counter/a", 1, 2), None),
        Ok(Message::LandedOk { store: id })
    );
    assert!(!reserve.exists(), "given back");
    assert_eq!(reserve::missing(), 1);
    for (w, actor) in [(&w, "counter/b"), (&other, "counter/x")] {
        let txid = if actor == "counter/b" { 2 } else { 1 };
        assert_eq!(
            w.apply(held_segment(id, actor, txid, 7), None),
            Ok(Message::NoRoom { store: id })
        );
    }
    // One that is held already is said to be.
    assert_eq!(w.apply(held_segment(id, "counter/a", 3, 7), None), held);
    let Ok(Message::Tail { entries, .. }) = w.apply(seal(id, "counter/b", 1), None) else {
        panic!("no tail")
    };
    assert_eq!(entries.len(), 1);
    let never = w.apply(seal(id, "counter/never", 1), None);
    assert!(matches!(never, Ok(Message::Tail { entries, .. }) if entries.is_empty()));

    // A start on the full disk opens what is there, and counts at once what it lacks.
    drop((w, other));
    assert_eq!(reserve::missing(), 0);
    let w = Witness::open(data, "t/shop").unwrap();
    assert_eq!((w.id(), reserve::missing()), (id, 1));
    for actor in ["counter/b", "counter/never"] {
        assert_eq!(
            w.apply(held_segment(id, actor, 1, 7), None),
            Ok(Message::Failed { store: id }),
            "{actor} is sealed"
        );
    }
    assert_eq!(
        w.apply(held_segment(id, "counter/a", 4, 7), None),
        Ok(Message::NoRoom { store: id })
    );
    less();
    assert_eq!(w.apply(held_segment(id, "counter/a", 4, 7), None), held);
    assert_eq!(fs::metadata(&reserve).unwrap().len(), reserve::SIZE);
    assert_eq!(reserve::missing(), 0);
    assert_eq!(w.node.state().store.bytes(), {
        let a = held_segment(id, "counter/a", 3, 7);
        let Message::Append { append, .. } = a else {
            unreachable!()
        };
        3 * append.bytes.len()
    });
}

#[test]
fn a_full_disk_still_lands_and_seals() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path();
    full_disk(
        data,
        || fill(data, Some(Full::ButKept)),
        || fill(data, None),
    );
}

/// The same on a disk that really is full: a small one of its own, in memory, which needs no
/// root where a user may have a namespace of its own. The test runs itself again in there.
#[test]
#[ignore = "by hand: it needs a user namespace, which some systems refuse"]
fn a_disk_that_is_really_full_still_lands_and_seals() {
    const AT: &str = "WASMKEEP_TEST_FULL_DISK";
    if let Some(data) = std::env::var_os(AT) {
        let data = PathBuf::from(data);
        let filler = data.join("somebody-elses");
        let more = || {
            let mut file = File::create(&filler).unwrap();
            while file.write_all(&[7; 4096]).is_ok() {}
        };
        return full_disk(&data, more, || fs::remove_file(&filler).unwrap());
    }
    let dir = tempfile::tempdir().unwrap();
    let run = "mount -t tmpfs -o size=4m tmpfs \"$WASMKEEP_TEST_FULL_DISK\" && exec \"$0\" \
               --ignored --exact cluster::witness::tests::a_disk_that_is_really_full_still_lands_and_seals";
    let ran = std::process::Command::new("unshare")
        .args(["-Urm", "sh", "-c", run])
        .arg(std::env::current_exe().unwrap())
        .env(AT, dir.path())
        .status();
    assert!(ran.unwrap().success());
}

/// On a disk that is almost full nothing is kept, and a store that holds something says so
/// once: at its start, and not again with each write, until it had room in between.
#[test]
fn a_disk_with_no_room_to_keep_is_said_once() {
    #[derive(Clone, Default)]
    struct Said(std::sync::Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Said {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let (said, dir) = (Said::default(), tempfile::tempdir().unwrap());
    let writer = said.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let lines = || {
        let text = String::from_utf8(said.0.lock().unwrap().clone()).unwrap();
        text.matches("the disk is almost full").count()
    };
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let id = w.id();
    let mut txid = 0;
    let mut append = |w: &Witness| {
        txid += 1;
        let answer = w.apply(held_segment(id, "counter/a", txid, 7), None);
        let held = answer == Ok(Message::Held { store: id });
        txid -= u64::from(!held);
        held
    };
    assert!(append(&w));
    drop(w);
    // As a store of 0.25 leaves it: segments, and no room kept.
    fs::remove_file(dir.path().join(reserve::FILE)).unwrap();
    for round in 1..=2 {
        fill(dir.path(), Some(Full::ButKept));
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        assert_eq!((lines(), reserve::missing()), (round, 1));
        assert!(!append(&w) && !append(&w));
        assert_eq!(lines(), round);
        fill(dir.path(), None);
        assert!(append(&w));
        assert_eq!(reserve::missing(), 0);
        fs::remove_file(dir.path().join(reserve::FILE)).unwrap();
        drop(w);
    }
    // With room again a start takes it by itself, before any write.
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    assert!(dir.path().join(reserve::FILE).exists());
    assert_eq!((lines(), reserve::missing()), (2, 0));
    drop(w);
}

/// Where somebody else takes the room that was given back, the call fails and nothing is
/// lost: what was held is, no tail is said to be empty, and the store goes on by itself
/// once there is room.
#[test]
fn room_that_somebody_else_takes_loses_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let id = w.id();
    let failed = Ok(Message::Failed { store: id });
    let first = held_segment(id, "counter/a", 1, 7);
    w.apply(first.clone(), None).unwrap();
    fill(dir.path(), Some(Full::Quite));
    for _ in 0..2 {
        assert_eq!(w.apply(landed(id, "counter/a", 1, 1), None), failed);
        assert_eq!(w.apply(seal(id, "counter/a", 1), None), failed);
        assert_eq!(w.apply(seal(id, "counter/never", 1), None), failed);
    }
    assert_eq!(w.apply(first, None), Ok(Message::Held { store: id }));
    fill(dir.path(), None);
    let tail = w.apply(seal(id, "counter/a", 1), None);
    assert!(matches!(tail, Ok(Message::Tail { entries, .. }) if entries.len() == 1));
}

/// Some file systems find out at the sync that they are full: then too the room is given back
/// and the landing written. Any other error there closes the store until the next start, as
/// it does for every file: what is on that disk is not known any more.
#[test]
fn only_a_full_disk_is_forgiven_at_the_sync() {
    use std::io::ErrorKind;
    for (kind, goes_on) in [
        (ErrorKind::StorageFull, true),
        (ErrorKind::QuotaExceeded, true),
        (ErrorKind::Other, false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let id = w.id();
        for txid in 1..=2 {
            w.apply(held_segment(id, "counter/a", txid, 7), None)
                .unwrap();
        }
        fill(dir.path(), Some(Full::AtTheSync(kind)));
        let said = w.apply(landed(id, "counter/a", 1, 1), None);
        assert_eq!(
            said == Ok(Message::LandedOk { store: id }),
            goes_on,
            "{kind}"
        );
        assert_eq!(dir.path().join(reserve::FILE).exists(), !goes_on);
        fill(dir.path(), None);
        let next = w.apply(held_segment(id, "counter/b", 1, 7), None);
        assert_eq!(next == Ok(Message::Held { store: id }), goes_on, "{kind}");
        drop(w);
        // One landed and one came, or neither: every other byte is there at the next start.
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        assert_eq!(w.node.state().store.bytes(), 2 * 32, "{kind}");
    }
}

/// Only the two writes spend it: not a segment, nor another error of the disk. A start takes
/// over what is whole, and makes anew what is cut or has holes.
#[test]
fn the_room_is_kept_for_landings_and_seals_alone() {
    let dir = tempfile::tempdir().unwrap();
    let reserve = dir.path().join(reserve::FILE);
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let id = w.id();
    let failed = Ok(Message::Failed { store: id });
    w.apply(held_segment(id, "counter/a", 1, 7), None).unwrap();
    fill(dir.path(), Some(Full::ButKept));
    assert_eq!(w.apply(held_segment(id, "counter/a", 2, 7), None), failed);
    assert_eq!(w.apply(held_segment(id, "counter/new", 1, 7), None), failed);
    assert!(reserve.exists());
    fill(dir.path(), None);
    // A folder where a seal's file is written.
    let odd = "witness/tenures/t/shop/counter/a@0000000000000001/.pending";
    fs::create_dir(dir.path().join(odd)).unwrap();
    assert_eq!(w.apply(seal(id, "counter/a", 1), None), failed);
    assert!(reserve.exists());
    fs::remove_dir(dir.path().join(odd)).unwrap();
    let mut before = fs::read(&reserve).unwrap();
    drop(w);
    let starts = [(None, true), (Some(false), false), (Some(true), false)];
    for (n, (spoil, same)) in starts.into_iter().enumerate() {
        if let Some(holes) = spoil {
            let file = File::create(&reserve).unwrap();
            file.set_len(if holes { reserve::SIZE } else { 9 }).unwrap();
        }
        let w = Witness::open(dir.path(), "t/shop").unwrap();
        let actor = format!("counter/n{n}");
        let held = w.apply(held_segment(id, &actor, 1, 7), None);
        assert_eq!(held, Ok(Message::Held { store: id }));
        let now = fs::read(&reserve).unwrap();
        assert_eq!(now.len() as u64, reserve::SIZE);
        assert_eq!(now == before, same, "{spoil:?}");
        before = now;
    }
}

#[test]
fn actor_copies_finds_a_long_name_in_an_open_or_older_store() {
    use wasmkeep_runtime::ActorAddress;
    let dir = tempfile::tempdir().unwrap();
    let w = Witness::open(dir.path(), "t/shop").unwrap();
    let id = w.id();
    let actor = ActorAddress::new("t", "c", "X".repeat(190)).unwrap();
    let mut message = append(id, 1);
    if let Message::Append { append, .. } = &mut message {
        append.actor = super::super::witness_actor(&actor).unwrap();
    }
    assert_eq!(w.apply(message, None), Ok(Message::Held { store: id }));
    let check = || {
        let before = files(dir.path());
        let folders = witness_folders(dir.path(), "t/shop", &actor).unwrap();
        assert_eq!(folders.len(), 1);
        assert!(!files(&folders[0]).is_empty());
        let other = ActorAddress::new("t", "c", "X".repeat(189)).unwrap();
        assert!(
            witness_folders(dir.path(), "t/shop", &other)
                .unwrap()
                .is_empty()
        );
        assert_eq!(files(dir.path()), before);
    };
    check();
    drop(w);
    fs::rename(
        dir.path().join(STORE),
        dir.path().join(format!("{OLDER}{}", beat::hex(id))),
    )
    .unwrap();
    check();
}
