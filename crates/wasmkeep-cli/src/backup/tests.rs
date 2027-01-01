use super::*;
use object_store::ObjectStoreExt;
use wasmkeep_cluster::replication::{Segment, SegmentId, segment_key, snapshot_key};
use wasmkeep_storage::{StateDir, Storage, StorageConfig};

mod before_clear;
mod beside_restore;
mod bodies;
mod content_type;
mod from_env;
mod late;
mod moved;
mod parallel;
mod restore_clock;
mod s3;
mod sealed;
mod sealed_files;
mod sealed_restore;
mod sealed_run;
mod standing;
mod state_keys;
mod support;
use support::{FailMutation, Fixture, ReadOnly, Unreadable, actor_archive, verify_now};

#[tokio::test]
async fn incremental_archive_replays_and_verification_refuses_missing_data() {
    let mut f = Fixture::new().await;
    let before = history::list_objects(&f.source, "").await.unwrap();
    let first = f.create().await;
    assert_eq!(
        before,
        history::list_objects(&f.source, "").await.unwrap(),
        "backup mutated source"
    );
    verify_now(&f.dest, "", &first, None).await.unwrap();
    f.increment().await;
    let second = f.create().await;
    verify_now(&f.dest, "", &first, None).await.unwrap();
    verify_now(&f.dest, "", &second, None).await.unwrap();
    let run = load(&f.dest, "", &second).await.unwrap();
    assert_eq!(disk_actor(&run.actors[0]).unwrap()["txid"], 2);
    assert_eq!(
        disk_actor(&run.actors[0]).unwrap()["replayed_objects"],
        1,
        "cache should apply only the new segment"
    );
    assert_eq!(disk_actor(&run.actors[0]).unwrap()["alarm"], 123456);
    let actor = &disk_actor(&run.actors[0]).unwrap();
    let name = actor["plan"][0].as_str().unwrap();
    let hash = actor["objects"][name]["sha256"].as_str().unwrap();
    f.dest
        .delete(&Key::from(format!("data/{hash}")))
        .await
        .unwrap();
    assert!(verify_now(&f.dest, "", &second, None).await.is_err());
}
#[tokio::test]
async fn incomplete_partial_and_tampered_manifests_are_refused() {
    let f = Fixture::new().await;
    assert!(verify_now(&f.dest, "", "unfinished", None).await.is_err());
    let id = f.create().await;
    let run = load(&f.dest, "", &id).await.unwrap();
    let mut complete = run.complete.clone();
    complete["failed"] = json!([{"actor":"missing","error":"collected"}]);
    json_put(&f.dest, &format!("runs/{id}/complete"), &complete, true)
        .await
        .unwrap();
    assert!(verify_now(&f.dest, "", &id, Some(1)).await.is_err());
    json_put(&f.dest, &format!("runs/{id}/complete"), &run.complete, true)
        .await
        .unwrap();
    put(
        &f.dest,
        text(&run.complete["chunks"][0], "key").unwrap(),
        b"[]".to_vec(),
        true,
    )
    .await
    .unwrap();
    assert!(verify_now(&f.dest, "", &id, None).await.is_err());
}
/// ADR 0043, section 2: a backup run is the CLI's own format. A run of a
/// later format, whole and with its digests right, is refused by this
/// `wasmkeep`, never read as format 1.
#[tokio::test]
async fn a_run_of_a_later_format_is_refused() {
    let f = Fixture::new().await;
    no_floor(&f.source).await;
    let id = f.create().await;
    let run = load(&f.dest, "", &id).await.unwrap();
    assert_eq!(run.complete["format"], 1);
    let root_key = format!("runs/{id}/root");
    let root: Value =
        serde_json::from_slice(&read(&f.dest, &root_key, META_MAX).await.unwrap()).unwrap();
    // The run as a later version would write it: its root names the new
    // manifest's digest.
    let write = async |complete: &Value| {
        let hash = json_put(&f.dest, &format!("runs/{id}/complete"), complete, true)
            .await
            .unwrap();
        let mut root = root.clone();
        root["sha256"] = json!(hash);
        json_put(&f.dest, &root_key, &root, true).await.unwrap();
    };
    let mut later = run.complete.clone();
    later["format"] = json!(5);
    write(&later).await;
    let refused = load(&f.dest, "", &id).await.map(drop).unwrap_err();
    assert!(
        format!("{refused:#}").contains("unknown or inconsistent backup format"),
        "{refused:#}"
    );
    write(&run.complete).await;
    load(&f.dest, "", &id).await.unwrap();
}
#[tokio::test]
async fn recreated_source_keys_do_not_overwrite_an_earlier_run() {
    let f = Fixture::new().await;
    let first = f.create().await;
    let mut replacement = Fixture::new().await;
    put(
        &f.source,
        "apps/acme/shop/recreated",
        b"incarnation two".to_vec(),
        false,
    )
    .await
    .unwrap();
    // Same key and txid, different LTX stamp/digest, as after recreation.
    let bytes = replacement
        .db
        .snapshot()
        .unwrap()
        .to_ltx(1, 1, 999)
        .unwrap();
    let name = format!(
        "state/acme/shop/actors/counter/alice/{}",
        snapshot_key(SegmentId {
            generation: 1,
            txid: 1
        })
    );
    put(&f.source, &name, bytes, true).await.unwrap();
    let second = f.create().await;
    let a = load(&f.dest, "", &first).await.unwrap();
    let b = load(&f.dest, "", &second).await.unwrap();
    assert_ne!(
        disk_actor(&a.actors[0]).unwrap()["objects"],
        disk_actor(&b.actors[0]).unwrap()["objects"]
    );
    verify_now(&f.dest, "", &first, None).await.unwrap();
    verify_now(&f.dest, "", &second, None).await.unwrap();
}
#[tokio::test]
async fn tombstone_and_prune_refuse_completion() {
    let f = Fixture::new().await;
    put(
        &f.source,
        "apps/acme/shop/deleted",
        b"deleted".to_vec(),
        false,
    )
    .await
    .unwrap();
    assert!(create(&f.args(), &f.source, "", &f.dest, "").await.is_err());
    f.source
        .delete(&Key::from("apps/acme/shop/deleted"))
        .await
        .unwrap();
    put(&f.dest, "prunes/active", b"active".to_vec(), false)
        .await
        .unwrap();
    assert!(create(&f.args(), &f.source, "", &f.dest, "").await.is_err());
    assert!(optional(&f.dest, "latest").await.unwrap().is_none());
}
#[test]
fn carry_requires_size_and_etag_and_boundary_segment_is_kept() {
    let snapshot = SegmentId {
        generation: 1,
        txid: 2,
    };
    let segment = Segment {
        id: snapshot,
        parent_generation: 1,
    };
    let listing = Listing {
        snapshots: vec![snapshot],
        segments: vec![segment],
    };
    let keys = history::copy_keys(&listing, &plan_restore(&listing).unwrap()).unwrap();
    assert_eq!(keys, vec![snapshot_key(snapshot), segment_key(&segment)]);
    let mut meta = ObjectMeta {
        location: Key::from("test"),
        last_modified: chrono::DateTime::from_timestamp(0, 0).unwrap(),
        size: 3,
        e_tag: Some("new".into()),
        version: None,
    };
    let old = json!({"size":3,"etag":"old","version":null});
    assert!(!same(&meta, &old));
    meta.e_tag = Some("old".into());
    assert!(same(&meta, &old));
    meta.size = 4;
    assert!(!same(&meta, &old));
}

/// A retained key still listed whose every read misses: the actor is read
/// again a bounded number of times (`ATTEMPTS`), then kept with the key
/// as a gap, never retried for ever and never given up as a whole.
#[tokio::test]
async fn a_listed_key_that_keeps_missing_is_retried_then_a_gap() {
    let mut f = Fixture::new().await;
    f.increment().await;
    let prefix = "state/acme/shop/actors/counter/alice/";
    // A snapshot at the head, so the first one is off the plan.
    let bytes = f.db.snapshot().unwrap().to_ltx(1, 2, 500).unwrap();
    put(
        &f.source,
        &format!(
            "{prefix}{}",
            snapshot_key(SegmentId {
                generation: 1,
                txid: 2
            })
        ),
        bytes,
        false,
    )
    .await
    .unwrap();
    let first = snapshot_key(SegmentId {
        generation: 1,
        txid: 1,
    });
    let unreadable = Arc::new(Unreadable {
        inner: f.source.clone(),
        key: Key::from(format!("{prefix}{first}")),
        misses: Default::default(),
    });
    let source: Store = unreadable.clone();
    let copier = Copier {
        reading: &support::reading(),
        source: &source,
        dest: &f.dest,
        dp: "",
        cache: None,
        all: true,
        retention: std::time::Duration::ZERO,
    };
    let actor = copier
        .actor(
            prefix,
            history::list_objects(&source, prefix).await.unwrap(),
            None,
            &Gate::Shut,
        )
        .await
        .unwrap();
    assert_eq!(actor["gaps"], json!([first]));
    assert_eq!(actor["collected"], json!([]));
    assert_eq!(
        unreadable.misses.load(std::sync::atomic::Ordering::SeqCst),
        ATTEMPTS
    );
}
#[tokio::test]
async fn source_is_list_get_only_and_idle_actor_costs_no_gets() {
    use std::sync::atomic::Ordering;
    let f = Fixture::new().await;
    let readonly = Arc::new(ReadOnly {
        inner: f.source.clone(),
        gets: Default::default(),
        collect: Default::default(),
        collect_after: 0,
        fail_collect: false,
    });
    let source: Store = readonly.clone();
    let dest = f.dest.clone();
    let copier = Copier {
        reading: &support::reading(),
        source: &source,
        dest: &dest,
        dp: "",
        cache: None,
        all: false,
        retention: std::time::Duration::ZERO,
    };
    let prefix = "state/acme/shop/actors/counter/alice/";
    let first = copier
        .actor(
            prefix,
            history::list_objects(&source, prefix).await.unwrap(),
            None,
            &Gate::Shut,
        )
        .await
        .unwrap();
    readonly.gets.store(0, Ordering::SeqCst);
    let second = copier
        .actor(
            prefix,
            history::list_objects(&source, prefix).await.unwrap(),
            Some(&first),
            &Gate::Shut,
        )
        .await
        .unwrap();
    assert_eq!(first, second);
    assert_eq!(readonly.gets.load(Ordering::SeqCst), 0);
    create(&f.args(), &source, "", &dest, "").await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn the_cache_is_this_accounts_alone() {
    use std::os::unix::fs::PermissionsExt as _;
    let mode =
        |path: &std::path::Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
    let f = Fixture::new().await;
    f.create().await;
    let cache = f.args().cache.unwrap();
    assert_eq!(mode(&cache), 0o700);
    let mut files = 0;
    for entry in std::fs::read_dir(&cache).unwrap() {
        assert_eq!(mode(&entry.unwrap().path()), 0o600);
        files += 1;
    }
    assert!(files > 0);
}

#[tokio::test]
async fn corrupt_raw_cache_falls_back_and_deleted_boundary_replays_empty() {
    let mut f = Fixture::new().await;
    let first = f.create().await;
    let prefix = "state/acme/shop/actors/counter/alice/";
    let cache = f.args().cache.unwrap();
    std::fs::write(
        cache.join(format!("{}.db", digest(prefix.as_bytes()))),
        b"broken",
    )
    .unwrap();
    f.increment().await;
    let second = f.create().await;
    verify_now(&f.dest, "", &second, None).await.unwrap();
    let run = load(&f.dest, "", &second).await.unwrap();
    assert!(
        disk_actor(&run.actors[0]).unwrap()["replayed_objects"]
            .as_u64()
            .unwrap()
            > 1
    );
    f.db.exec("DROP TABLE counts", &[]).unwrap();
    f.db.clear_alarm().unwrap();
    let reset = Segment {
        id: SegmentId {
            generation: 1,
            txid: 3,
        },
        parent_generation: 1,
    };
    let bytes =
        f.db.take_changes()
            .unwrap()
            .unwrap()
            .to_ltx(3, 3, 300)
            .unwrap();
    put(
        &f.source,
        &format!("{prefix}{}", segment_key(&reset)),
        bytes,
        false,
    )
    .await
    .unwrap();
    let bytes = f.db.snapshot().unwrap().to_ltx(1, 3, 400).unwrap();
    put(
        &f.source,
        &format!("{prefix}{}", snapshot_key(reset.id)),
        bytes,
        false,
    )
    .await
    .unwrap();
    let deleted = f.create().await;
    let run = load(&f.dest, "", &deleted).await.unwrap();
    assert!(
        disk_actor(&run.actors[0]).unwrap()["plan"]
            .as_array()
            .unwrap()
            .contains(&json!(segment_key(&reset)))
    );
    assert!(
        replay(
            &Reading::default(),
            &f.dest,
            "",
            &disk_actor(&run.actors[0]).unwrap()
        )
        .await
        .unwrap()
        .verification
        .tables
        .is_empty()
    );
    verify_now(&f.dest, "", &first, None).await.unwrap();
    verify_now(&f.dest, "", &deleted, None).await.unwrap();
}

#[tokio::test]
async fn collector_between_listing_and_get_forces_a_fresh_plan() {
    let mut f = Fixture::new().await;
    f.increment().await;
    let prefix = "state/acme/shop/actors/counter/alice/";
    let old = Key::from(format!(
        "{prefix}{}",
        snapshot_key(SegmentId {
            generation: 1,
            txid: 1
        })
    ));
    let new = Key::from(format!(
        "{prefix}{}",
        snapshot_key(SegmentId {
            generation: 1,
            txid: 2
        })
    ));
    let bytes = f.db.snapshot().unwrap().to_ltx(1, 2, 500).unwrap();
    let source: Store = Arc::new(ReadOnly {
        inner: f.source.clone(),
        gets: Default::default(),
        collect: std::sync::Mutex::new(Some((old, new, bytes))),
        collect_after: 0,
        fail_collect: false,
    });
    let copier = Copier {
        reading: &support::reading(),
        source: &source,
        dest: &f.dest,
        dp: "",
        cache: None,
        all: false,
        retention: std::time::Duration::ZERO,
    };
    let actor = copier
        .actor(
            prefix,
            history::list_objects(&source, prefix).await.unwrap(),
            None,
            &Gate::Shut,
        )
        .await
        .unwrap();
    assert_eq!(actor["txid"], 2);
    assert_eq!(
        actor["plan"][0],
        snapshot_key(SegmentId {
            generation: 1,
            txid: 2
        })
    );
    replay(&Reading::default(), &f.dest, "", &actor)
        .await
        .unwrap();
}
#[tokio::test]
async fn corrupt_ltx_records_partial_and_never_verifies() {
    let f = Fixture::new().await;
    let path = format!(
        "state/acme/shop/actors/counter/alice/{}",
        snapshot_key(SegmentId {
            generation: 1,
            txid: 1
        })
    );
    let mut bytes = read(&f.source, &path, MAX).await.unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 1;
    put(&f.source, &path, bytes, true).await.unwrap();
    assert!(create(&f.args(), &f.source, "", &f.dest, "").await.is_err());
    let id = latest(&f.dest, "").await.unwrap().unwrap();
    let run = load(&f.dest, "", &id).await.unwrap();
    assert_eq!(array(&run.complete, "failed").unwrap().len(), 1);
    let actor = wasmkeep_runtime::ActorAddress::new("acme", "counter", "alice").unwrap();
    let found = copies(&f.dest, "", "shop", &actor).await.unwrap();
    assert_eq!(found.detail["names_only"], 1);
    assert_eq!(found.detail["runs"], json!([id]));
    assert!(verify_now(&f.dest, "", &id, None).await.is_err());
}

#[tokio::test]
async fn snapshot_must_match_its_boundary_even_when_both_ltx_files_are_valid() {
    let mut f = Fixture::new().await;
    f.increment().await;
    f.create().await;
    let mut other = Fixture::new().await;
    let bytes = other.db.snapshot().unwrap().to_ltx(1, 2, 300).unwrap();
    let prefix = "state/acme/shop/actors/counter/alice/";
    put(
        &f.source,
        &format!(
            "{prefix}{}",
            snapshot_key(SegmentId {
                generation: 1,
                txid: 2
            })
        ),
        bytes,
        false,
    )
    .await
    .unwrap();
    for cache in [None, f.args().cache] {
        let copier = Copier {
            reading: &support::reading(),
            source: &f.source,
            dest: &f.dest,
            dp: "",
            cache: cache.as_deref(),
            all: false,
            retention: std::time::Duration::ZERO,
        };
        let error = copier
            .actor(
                prefix,
                history::list_objects(&f.source, prefix).await.unwrap(),
                None,
                &Gate::Shut,
            )
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("boundary segment checksum"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn destination_rejects_every_bucket_alias() {
    let f = Fixture::new().await;
    for name in ["AWS_BUCKET", "AWS_BUCKET_NAME", "bucket", "bucket_name"] {
        let file = f._dir.path().join("destination.env");
        std::fs::write(&file, format!("{name}=source\nAWS_REGION=us-east-1\n")).unwrap();
        let mut args = f.args();
        args.to_env = Some(file);
        assert!(destination(&args).is_err(), "accepted {name}");
    }
}

#[tokio::test]
async fn editing_complete_cannot_hide_failed_membership() {
    let f = Fixture::new().await;
    put(
        &f.source,
        &format!(
            "state/acme/shop/actors/counter/bob/{}",
            snapshot_key(SegmentId {
                generation: 1,
                txid: 1
            })
        ),
        b"broken".to_vec(),
        false,
    )
    .await
    .unwrap();
    assert!(create(&f.args(), &f.source, "", &f.dest, "").await.is_err());
    let id = latest(&f.dest, "").await.unwrap().unwrap();
    let run = load(&f.dest, "", &id).await.unwrap();
    let mut complete = run.complete;
    complete["failed"] = json!([]);
    json_put(&f.dest, &format!("runs/{id}/complete"), &complete, true)
        .await
        .unwrap();
    assert!(
        verify_now(&f.dest, "", &id, None).await.is_err(),
        "failure hidden by complete-only edit"
    );
}

#[tokio::test]
async fn history_all_reports_listed_get_miss() {
    let mut f = Fixture::new().await;
    f.increment().await;
    let prefix = "state/acme/shop/actors/counter/alice/";
    let old = Key::from(format!(
        "{prefix}{}",
        snapshot_key(SegmentId {
            generation: 1,
            txid: 1
        })
    ));
    let new = Key::from(format!(
        "{prefix}{}",
        snapshot_key(SegmentId {
            generation: 1,
            txid: 2
        })
    ));
    let bytes = f.db.snapshot().unwrap().to_ltx(1, 2, 500).unwrap();
    put(&f.source, new.as_ref(), bytes.clone(), false)
        .await
        .unwrap();
    let source: Store = Arc::new(ReadOnly {
        inner: f.source.clone(),
        gets: Default::default(),
        collect: std::sync::Mutex::new(Some((old, new, bytes))),
        collect_after: 0,
        fail_collect: false,
    });
    let copier = Copier {
        reading: &support::reading(),
        source: &source,
        dest: &f.dest,
        dp: "",
        cache: None,
        all: true,
        retention: std::time::Duration::ZERO,
    };
    let actor = copier
        .actor(
            prefix,
            history::list_objects(&source, prefix).await.unwrap(),
            None,
            &Gate::Shut,
        )
        .await
        .unwrap();
    // The first snapshot went from below the second and its segment: what
    // collection deletes, so recorded as collected, not as a gap.
    assert_eq!(array(&actor, "gaps").unwrap().len(), 0);
    assert_eq!(
        actor["collected"],
        json!([snapshot_key(SegmentId {
            generation: 1,
            txid: 1
        })])
    );
}

/// A key gone between the listing and its read that no collection could
/// have deleted (no listed snapshot with its segment above it) stays a
/// gap: `--require-continuous` (the default) refuses the run and its
/// verification; `--require-continuous false` completes with the gap.
#[tokio::test]
async fn a_miss_no_collection_explains_stays_a_gap() {
    for continuous in [None, Some(false)] {
        let mut f = Fixture::new().await;
        f.increment().await;
        let prefix = "state/acme/shop/actors/counter/alice/";
        // Generation 2 takes over at txid 3; a late segment of generation
        // 1 at txid 3 is off the chain. No snapshot has its segment listed.
        f.db.exec("UPDATE counts SET n=3", &[]).unwrap();
        let bytes =
            f.db.take_changes()
                .unwrap()
                .unwrap()
                .to_ltx(3, 3, 300)
                .unwrap();
        let at = |generation, parent_generation| Segment {
            id: SegmentId {
                generation,
                txid: 3,
            },
            parent_generation,
        };
        put(
            &f.source,
            &format!("{prefix}{}", segment_key(&at(2, 1))),
            bytes.clone(),
            false,
        )
        .await
        .unwrap();
        let late = Key::from(format!("{prefix}{}", segment_key(&at(1, 1))));
        put(&f.source, late.as_ref(), bytes.clone(), false)
            .await
            .unwrap();
        let source: Store = Arc::new(ReadOnly {
            inner: f.source.clone(),
            gets: Default::default(),
            collect: std::sync::Mutex::new(Some((late, Key::from("elsewhere/unrelated"), bytes))),
            collect_after: 0,
            fail_collect: false,
        });
        let mut args = f.args();
        args.require_continuous = continuous;
        // Old enough: only the shape is wrong.
        args.history_retention_secs = 0;
        let raced = create(&args, &source, "", &f.dest, "").await;
        let refused = continuous.is_none();
        assert_eq!(raced.is_err(), refused, "{continuous:?}");
        let run_id = latest(&f.dest, "").await.unwrap().unwrap();
        let run = load(&f.dest, "", &run_id).await.unwrap();
        let actor = disk_actor(&run.actors[0]).unwrap();
        assert_eq!(actor["status"], if refused { "failed" } else { "copied" });
        assert_eq!(actor["gaps"], json!([segment_key(&at(1, 1))]), "{actor}");
        assert_eq!(actor["collected"], json!([]), "{actor}");
        assert_eq!(
            verify_now(&f.dest, "", &run_id, None).await.is_err(),
            refused
        );
    }
}

/// ADR 0042, Tests, "Readers": `backup create` racing an idle pass. The
/// actor rests with an idle snapshot at its head; the pass deletes
/// `idle_collectable` of the released generation (here the first
/// snapshot) after the backup listed and before its first read, as any
/// collection may:
/// - `--history head` completes and verifies at the head;
/// - `--history all`, continuous (the default) or not, lists again after
///   the miss, finds the first snapshot gone from below the idle snapshot
///   and its segment, as the rule deletes it, and completes in the same
///   run: the key recorded as collected, no gap, and the backup verifies.
///   (Before 0.8.1 the continuous run was refused as partial, and the
///   next one completed.)
#[tokio::test]
async fn backup_create_during_an_idle_pass() {
    for (history, continuous) in [
        (History::Head, None),
        (History::All, Some(false)),
        (History::All, None),
    ] {
        let mut f = Fixture::new().await;
        f.increment().await;
        let prefix = "state/acme/shop/actors/counter/alice/";
        let at_head = SegmentId {
            generation: 1,
            txid: 2,
        };
        let idle = Key::from(format!("{prefix}{}", snapshot_key(at_head)));
        let bytes = f.db.snapshot().unwrap().to_ltx(1, 2, 500).unwrap();
        put(&f.source, idle.as_ref(), bytes.clone(), false)
            .await
            .unwrap();
        let listed = history::list_objects(&f.source, prefix).await.unwrap();
        let listing = wasmkeep_cluster::replication::Listing::from_keys(
            listed.keys().map(|k| k.strip_prefix(prefix).unwrap_or(k)),
        );
        let (snapshot, gone) =
            wasmkeep_cluster::replication::idle_collectable(&listing, 1).unwrap();
        assert_eq!(snapshot, at_head);
        assert_eq!(
            gone,
            [snapshot_key(SegmentId {
                generation: 1,
                txid: 1
            })]
        );
        // At the first read: the pass's delete. The hook also writes an
        // object; one outside the app, so no listed object changes.
        let racing = Arc::new(ReadOnly {
            inner: f.source.clone(),
            gets: Default::default(),
            collect: std::sync::Mutex::new(Some((
                Key::from(format!("{prefix}{}", gone[0])),
                Key::from("elsewhere/unrelated"),
                bytes,
            ))),
            collect_after: 0,
            fail_collect: false,
        });
        let source: Store = racing.clone();
        let mut args = f.args();
        args.history = history;
        args.require_continuous = continuous;
        // The objects here were written a moment ago: a window of 0 lets
        // the pass's delete be older than it, as a pass's deletes are.
        args.history_retention_secs = 0;
        let run_id = create(&args, &source, "", &f.dest, "")
            .await
            .unwrap_or_else(|e| panic!("{history:?} {continuous:?}: {e:#}"));
        assert!(
            racing.collect.lock().unwrap().is_none(),
            "the pass's delete ran"
        );
        assert_eq!(latest(&f.dest, "").await.unwrap().unwrap(), run_id);
        verify_now(&f.dest, "", &run_id, None).await.unwrap();
        let run = load(&f.dest, "", &run_id).await.unwrap();
        let actor = disk_actor(&run.actors[0]).unwrap();
        assert_eq!(actor["status"], "copied");
        assert_eq!(actor["txid"], 2, "{history:?} {continuous:?}");
        assert_eq!(array(&actor, "gaps").unwrap().len(), 0);
        if history == History::All {
            assert_eq!(actor["collected"], json!([gone[0]]));
        }
    }
}

/// The same race with the key younger than the window (the default hour):
/// no collection by the rule could have deleted it, whatever the shape, so
/// a continuous run refuses it as a gap; the next run, listed after the
/// delete, completes.
#[tokio::test]
async fn a_key_younger_than_the_window_gone_below_a_snapshot_stays_a_gap() {
    let mut f = Fixture::new().await;
    f.increment().await;
    let prefix = "state/acme/shop/actors/counter/alice/";
    let at_head = SegmentId {
        generation: 1,
        txid: 2,
    };
    let bytes = f.db.snapshot().unwrap().to_ltx(1, 2, 500).unwrap();
    put(
        &f.source,
        &format!("{prefix}{}", snapshot_key(at_head)),
        bytes.clone(),
        false,
    )
    .await
    .unwrap();
    let first = snapshot_key(SegmentId {
        generation: 1,
        txid: 1,
    });
    let source: Store = Arc::new(ReadOnly {
        inner: f.source.clone(),
        gets: Default::default(),
        collect: std::sync::Mutex::new(Some((
            Key::from(format!("{prefix}{first}")),
            Key::from("elsewhere/unrelated"),
            bytes,
        ))),
        collect_after: 0,
        fail_collect: false,
    });
    let args = f.args();
    assert_eq!(args.history_retention_secs, 3600);
    assert!(create(&args, &source, "", &f.dest, "").await.is_err());
    let run_id = latest(&f.dest, "").await.unwrap().unwrap();
    let actor = disk_actor(&load(&f.dest, "", &run_id).await.unwrap().actors[0]).unwrap();
    assert_eq!(actor["status"], "failed");
    assert_eq!(actor["gaps"], json!([first]));
    assert_eq!(actor["collected"], json!([]));
    create(&args, &source, "", &f.dest, "").await.unwrap();
}

#[tokio::test]
async fn chunks_stay_below_loader_cap() {
    let dest: Store = Arc::new(object_store::memory::InMemory::new());
    let mut chunks = Vec::new();
    let mut actors = vec![
        json!({"prefix":"large", "objects": {"one": "x".repeat(3 << 20), "two": "y".repeat(3 << 20)}}),
    ];
    flush_chunk(&dest, "runs/test", &mut chunks, &mut actors, &mut None)
        .await
        .unwrap();
    for chunk in chunks {
        checked_json(
            &dest,
            text(&chunk, "key").unwrap(),
            text(&chunk, "sha256").unwrap(),
        )
        .await
        .unwrap();
    }
}

#[test]
fn effective_store_identity_refuses_prefix_overlap() {
    assert!(
        disjoint(
            ("https://s3.example", "live", "prod//actors"),
            ("https://s3.example", "live", "prod/actors")
        )
        .is_err()
    );
    assert_eq!(
        endpoint_identity("https://S3.EXAMPLE:443/").unwrap(),
        endpoint_identity("https://s3.example").unwrap()
    );
    assert_eq!(
        endpoint_identity("https://s3.amazonaws.com").unwrap(),
        endpoint_identity("https://s3.us-east-1.amazonaws.com/").unwrap()
    );
    for alias in ["AWS_BUCKET", "AWS_BUCKET_NAME", "bucket", "bucket_name"] {
        assert!(
            setting(alias)
                .unwrap_err()
                .to_string()
                .contains("bucket override")
        );
    }
    for prefix in ["", "prod", "prod/archive"] {
        assert!(
            disjoint(
                ("https://s3.example", "live", "prod"),
                ("https://s3.example", "live", prefix)
            )
            .is_err()
        );
    }
    disjoint(
        ("https://s3.example", "live", "prod"),
        ("https://s3.example", "live", "other"),
    )
    .unwrap();
    assert!(
        disjoint(
            ("https://one.example", "live", "prod"),
            ("https://two.example", "live", "prod"),
        )
        .is_err()
    );
}

#[tokio::test]
async fn latest_digest_and_protected_app_membership_are_checked() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let run = load(&f.dest, "", &id).await.unwrap();
    let mut complete = run.complete.clone();
    complete["source"] = json!("s3://another");
    json_put(&f.dest, &format!("runs/{id}/complete"), &complete, true)
        .await
        .unwrap();
    assert!(
        latest(&f.dest, "")
            .await
            .unwrap_err()
            .to_string()
            .contains("digest mismatch")
    );
    // Even if both mutable roots are refreshed, chunk membership cannot be
    // removed by editing just the completion record.
    complete = run.complete;
    complete["actors"] = json!(0);
    complete["chunks"] = json!([]);
    let hash = json_put(&f.dest, &format!("runs/{id}/complete"), &complete, true)
        .await
        .unwrap();
    json_put(&f.dest, "latest", &json!({"run":id,"sha256":hash}), true)
        .await
        .unwrap();
    json_put(
        &f.dest,
        &format!("runs/{id}/root"),
        &json!({"run":id,"sha256":hash}),
        true,
    )
    .await
    .unwrap();
    assert!(
        verify_now(&f.dest, "", &id, None)
            .await
            .unwrap_err()
            .to_string()
            .contains("membership")
    );
}

#[tokio::test]
async fn a_collected_historical_segment_splits_ranges_without_a_gap() {
    for continuous in [true, false] {
        let mut f = Fixture::new().await;
        f.increment().await;
        let prefix = "state/acme/shop/actors/counter/alice/";
        for txid in 3..=4 {
            f.db.exec(&format!("UPDATE counts SET n={txid}"), &[])
                .unwrap();
            let bytes =
                f.db.take_changes()
                    .unwrap()
                    .unwrap()
                    .to_ltx(txid, txid, txid as i64 * 100)
                    .unwrap();
            let segment = Segment {
                id: SegmentId {
                    generation: 1,
                    txid,
                },
                parent_generation: 1,
            };
            put(
                &f.source,
                &format!("{prefix}{}", segment_key(&segment)),
                bytes,
                false,
            )
            .await
            .unwrap();
        }
        let snapshot = Key::from(format!(
            "{prefix}{}",
            snapshot_key(SegmentId {
                generation: 1,
                txid: 4
            })
        ));
        let bytes = f.db.snapshot().unwrap().to_ltx(1, 4, 500).unwrap();
        put(&f.source, snapshot.as_ref(), bytes.clone(), false)
            .await
            .unwrap();
        let missing = Key::from(format!(
            "{prefix}{}",
            segment_key(&Segment {
                id: SegmentId {
                    generation: 1,
                    txid: 2
                },
                parent_generation: 1
            })
        ));
        let source: Store = Arc::new(ReadOnly {
            inner: f.source.clone(),
            gets: Default::default(),
            collect: std::sync::Mutex::new(Some((missing, snapshot, bytes))),
            collect_after: 0,
            fail_collect: false,
        });
        let mut args = f.args();
        args.require_continuous = Some(continuous);
        args.history_retention_secs = 0;
        // Segment 2 went from below the snapshot at 4 and its segment: a
        // collection (cut short, or its deletes landing one at a time) may
        // leave exactly this. Not a gap, so the continuous run completes;
        // the ranges still record what was archived.
        create(&args, &source, "", &f.dest, "").await.unwrap();
        let id = latest(&f.dest, "").await.unwrap().unwrap();
        let run = load(&f.dest, "", &id).await.unwrap();
        let actor = disk_actor(&run.actors[0]).unwrap();
        assert_eq!(
            actor["ranges"],
            json!([{"generation":1,"start":1,"end":1},{"generation":1,"start":4,"end":4}])
        );
        assert_eq!(array(&actor, "gaps").unwrap().len(), 0);
        assert_eq!(array(&actor, "collected").unwrap().len(), 1);
        verify_now(&f.dest, "", &id, None).await.unwrap();
    }
}

#[tokio::test]
async fn newer_snapshot_cannot_hide_a_broken_historical_chain() {
    let mut f = Fixture::new().await;
    f.increment().await;
    let prefix = "state/acme/shop/actors/counter/alice/";
    let bytes = f.db.snapshot().unwrap().to_ltx(1, 2, 300).unwrap();
    put(
        &f.source,
        &format!(
            "{prefix}{}",
            snapshot_key(SegmentId {
                generation: 1,
                txid: 2
            })
        ),
        bytes,
        false,
    )
    .await
    .unwrap();
    let mut other = Fixture::new().await;
    other.db.exec("INSERT INTO counts VALUES(99)", &[]).unwrap();
    other.db.take_changes().unwrap();
    let bytes = other.db.snapshot().unwrap().to_ltx(1, 1, 100).unwrap();
    put(
        &f.source,
        &format!(
            "{prefix}{}",
            snapshot_key(SegmentId {
                generation: 1,
                txid: 1
            })
        ),
        bytes,
        true,
    )
    .await
    .unwrap();
    let copier = Copier {
        reading: &support::reading(),
        source: &f.source,
        dest: &f.dest,
        dp: "",
        cache: None,
        all: true,
        retention: std::time::Duration::ZERO,
    };
    let error = copier
        .actor(
            prefix,
            history::list_objects(&f.source, prefix).await.unwrap(),
            None,
            &Gate::Shut,
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("checksum"), "{error:#}");
}

#[tokio::test]
async fn rereview_destination_refuses_ambiguous_addressing() {
    let f = Fixture::new().await;
    for settings in [
        "AWS_VIRTUAL_HOSTED_STYLE_REQUEST=true\nAWS_ENDPOINT=https://source.s3.us-east-1.amazonaws.com",
        "AWS_ENDPOINT=https://source.s3.us-east-1.amazonaws.com",
        "AWS_ENDPOINT=https://destination.storage.example.com",
        "AWS_ENDPOINT=https://source.storage.example.com",
        "AWS_ENDPOINT=https://SOURCE.storage.example.com./",
        "AWS_ENDPOINT=https://other.s3.us-east-1.amazonaws.com",
        "AWS_ENDPOINT=https://minio.example.com/bucket",
        "AWS_ENDPOINT=https://minio.example.com/?bucket=source",
        "AWS_ENDPOINT=https://user:password@minio.example.com",
        "AWS_ENDPOINT=https://minio.example.com/#bucket",
        "AWS_ENDPOINT=https://s3.s3.us-east-1.amazonaws.com",
        "AWS_VIRTUAL_HOSTED_STYLE_REQUEST=false",
    ] {
        let file = f._dir.path().join("destination.env");
        std::fs::write(&file, format!("AWS_REGION=us-east-1\n{settings}\n")).unwrap();
        let mut args = f.args();
        args.to_env = Some(file);
        assert!(destination(&args).is_err(), "accepted {settings}");
    }
}

#[tokio::test]
async fn destination_accepts_path_style_custom_dns_endpoints() {
    let f = Fixture::new().await;
    for endpoint in [
        "https://account.r2.cloudflarestorage.com",
        "https://s3.ca-east-tor.io.cloud.ovh.net",
        "https://minio.example.com",
        "https://source-backup.example.com",
    ] {
        let file = f._dir.path().join("destination.env");
        std::fs::write(
            &file,
            format!("AWS_REGION=us-east-1\nAWS_ENDPOINT={endpoint}\n"),
        )
        .unwrap();
        let mut args = f.args();
        args.to_env = Some(file.clone());
        destination(&args).unwrap_or_else(|e| panic!("refused {endpoint}: {e:#}"));
        let (_, _, source_endpoint) = configured(&args.bucket, Some(&file), None).unwrap();
        let (_, _, dest_endpoint) = configured(&args.to, Some(&file), Some("source")).unwrap();
        disjoint(
            (&source_endpoint, "source", ""),
            (&dest_endpoint, "destination", ""),
        )
        .unwrap();
        for prefix in ["", "prod", "prod/archive"] {
            assert!(
                disjoint(
                    (&source_endpoint, "source", "prod"),
                    (&dest_endpoint, "source", prefix),
                )
                .is_err()
            );
        }
        disjoint(
            (&source_endpoint, "source", "prod"),
            (&dest_endpoint, "source", "archive"),
        )
        .unwrap();
    }
    assert_eq!(
        endpoint_identity("https://MINIO.example.com.:443/").unwrap(),
        endpoint_identity("https://minio.example.com").unwrap(),
    );
}

#[tokio::test]
async fn rereview_old_run_complete_has_own_digest() {
    let f = Fixture::new().await;
    let first = f.create().await;
    let mut complete = load(&f.dest, "", &first).await.unwrap().complete;
    f.create().await;
    complete["incarnations"] = json!({"acme/other":null});
    json_put(&f.dest, &format!("runs/{first}/complete"), &complete, true)
        .await
        .unwrap();
    assert!(verify_now(&f.dest, "", &first, None).await.is_err());
}

#[test]
fn rereview_snapshot_without_boundary_is_recoverable() {
    let objects = BTreeMap::from([
        (
            snapshot_key(SegmentId {
                generation: 1,
                txid: 64,
            }),
            json!({}),
        ),
        (
            segment_key(&Segment {
                id: SegmentId {
                    generation: 1,
                    txid: 2,
                },
                parent_generation: 1,
            }),
            json!({}),
        ),
    ]);
    assert_eq!(
        recoverable_ranges(&json!({"objects":objects})).unwrap(),
        vec![json!({"generation":1,"start":64,"end":64})]
    );
}

#[tokio::test]
async fn rereview_actor_memory_budget_is_enforced() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let mut complete = load(&f.dest, "", &id).await.unwrap().complete;
    let path = text(&complete["chunks"][0], "key").unwrap().to_owned();
    let mut actor = disk_actor(&load(&f.dest, "", &id).await.unwrap().actors[0]).unwrap();
    actor["oversize"] = json!("x".repeat(8 * 1024 * 1024));
    let encoded = serde_json::to_string(&actor).unwrap();
    let fragments: Vec<_> = encoded.as_bytes().chunks(1024 * 1024).enumerate().map(|(part, bytes)|
        json!({"part":part,"last":(part+1)*1024*1024>=encoded.len(),"json":std::str::from_utf8(bytes).unwrap()})).collect();
    let hash = json_put(&f.dest, &path, &json!(fragments), true)
        .await
        .unwrap();
    complete["chunks"][0]["sha256"] = json!(hash);
    let hash = json_put(&f.dest, &format!("runs/{id}/complete"), &complete, true)
        .await
        .unwrap();
    json_put(
        &f.dest,
        &format!("runs/{id}/root"),
        &json!({"run":id,"sha256":hash}),
        true,
    )
    .await
    .unwrap();
    let result = load(&f.dest, "", &id).await;
    assert!(result.is_err(), "unbounded actor accepted");
    assert!(result.err().unwrap().to_string().contains("budget"));
}

#[tokio::test]
async fn rereview_retry_observations_include_vanished_non_head() {
    let mut f = Fixture::new().await;
    f.increment().await;
    let prefix = "state/acme/shop/actors/counter/alice/";
    let old = Key::from(format!(
        "{prefix}{}",
        snapshot_key(SegmentId {
            generation: 1,
            txid: 1
        })
    ));
    let new = Key::from(format!(
        "{prefix}{}",
        snapshot_key(SegmentId {
            generation: 1,
            txid: 2
        })
    ));
    let bytes = f.db.snapshot().unwrap().to_ltx(1, 2, 500).unwrap();
    put(&f.source, new.as_ref(), bytes.clone(), false)
        .await
        .unwrap();
    let source: Store = Arc::new(ReadOnly {
        inner: f.source.clone(),
        gets: Default::default(),
        collect: std::sync::Mutex::new(Some((old, new, bytes))),
        collect_after: 0,
        fail_collect: false,
    });
    let missing = segment_key(&Segment {
        id: SegmentId {
            generation: 1,
            txid: 3,
        },
        parent_generation: 1,
    });
    let initial = BTreeMap::from([(
        missing.clone(),
        ObjectMeta {
            location: Key::from(format!("{prefix}{missing}")),
            last_modified: chrono::DateTime::from_timestamp(0, 0).unwrap(),
            size: 1,
            e_tag: None,
            version: None,
        },
    )]);
    let copier = Copier {
        reading: &support::reading(),
        source: &source,
        dest: &f.dest,
        dp: "",
        cache: None,
        all: true,
        retention: std::time::Duration::ZERO,
    };
    let actor = copier
        .actor(prefix, initial, None, &Gate::Shut)
        .await
        .unwrap();
    // Every key observed by any attempt is accounted for: the first
    // snapshot, gone from below the second and its segment, as collected;
    // the head the first listing named, which nothing explains, as a gap.
    assert_eq!(
        actor["collected"],
        json!([snapshot_key(SegmentId {
            generation: 1,
            txid: 1
        })])
    );
    assert_eq!(actor["gaps"], json!([missing]));
}

#[tokio::test]
async fn rereview_spool_and_index_budgets_fail_explicitly() {
    let f = Fixture::new().await;
    let id = f.create().await;
    for (disk, memory, label) in [
        (1, INDEX_MAX, "spool disk"),
        (SPOOL_MAX, 1, "resident index"),
    ] {
        let result = load_with_budget(&f.dest, "", &id, disk, memory, &Lanes::one()).await;
        assert!(result.is_err());
        assert!(result.err().unwrap().to_string().contains(label));
    }
}

#[tokio::test]
async fn rereview_old_two_app_run_cannot_drop_failed_app() {
    let f = Fixture::new().await;
    for (tail, body) in [
        ("current", b"v1 1 3\n".to_vec()),
        ("v1/manifest", b"wasmkeep-manifest 1\n".to_vec()),
    ] {
        put(&f.source, &format!("apps/acme/other/{tail}"), body, false)
            .await
            .unwrap();
    }
    put(
        &f.source,
        &format!(
            "state/acme/other/actors/counter/bob/{}",
            snapshot_key(SegmentId {
                generation: 1,
                txid: 1
            })
        ),
        b"broken".to_vec(),
        false,
    )
    .await
    .unwrap();
    let mut args = f.args();
    args.all = true;
    args.app = None;
    assert!(create(&args, &f.source, "", &f.dest, "").await.is_err());
    let old = latest(&f.dest, "").await.unwrap().unwrap();
    let mut complete = load(&f.dest, "", &old).await.unwrap().complete;
    assert!(create(&args, &f.source, "", &f.dest, "").await.is_err());
    assert_ne!(latest(&f.dest, "").await.unwrap().unwrap(), old);
    let mut retained = Vec::new();
    for chunk in array(&complete, "chunks").unwrap() {
        let value = checked_json(
            &f.dest,
            text(chunk, "key").unwrap(),
            text(chunk, "sha256").unwrap(),
        )
        .await
        .unwrap();
        if text(&value[0], "json")
            .unwrap()
            .contains("state/acme/shop/")
        {
            retained.push(chunk.clone());
        }
    }
    complete["chunks"] = json!(retained);
    complete["apps"]
        .as_array_mut()
        .unwrap()
        .retain(|app| text(app, "key").unwrap().ends_with("/acme/shop"));
    complete["actors"] = json!(1);
    complete["failed"] = json!([]);
    let hash = json_put(&f.dest, &format!("runs/{old}/complete"), &complete, true)
        .await
        .unwrap();
    assert!(
        verify_now(&f.dest, "", &old, None)
            .await
            .unwrap_err()
            .to_string()
            .contains("digest mismatch")
    );
    json_put(
        &f.dest,
        &format!("runs/{old}/root"),
        &json!({"run":old,"sha256":hash}),
        true,
    )
    .await
    .unwrap();
    assert!(
        verify_now(&f.dest, "", &old, None)
            .await
            .unwrap_err()
            .to_string()
            .contains("incarnation membership")
    );
    complete["incarnations"]
        .as_object_mut()
        .unwrap()
        .remove("acme/other");
    let hash = json_put(&f.dest, &format!("runs/{old}/complete"), &complete, true)
        .await
        .unwrap();
    json_put(
        &f.dest,
        &format!("runs/{old}/root"),
        &json!({"run":old,"sha256":hash}),
        true,
    )
    .await
    .unwrap();
    assert!(
        verify_now(&f.dest, "", &old, None)
            .await
            .unwrap_err()
            .to_string()
            .contains("started membership")
    );
}

#[test]
fn fix4_unproven_endpoint_aliases_are_refused() {
    for (a, b) in [
        ("https://one.example", "https://two.example"),
        ("aws", "https://custom.example"),
        ("aws", "aws"),
    ] {
        for tail in ["", "prod", "prod/archive"] {
            let error = disjoint((a, "live", "prod"), (b, "live", tail)).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("different bucket name or a non-overlapping prefix")
            );
        }
        disjoint((a, "live", "prod"), (b, "live", "archive")).unwrap();
        disjoint((a, "live", "prod"), (b, "backup", "prod")).unwrap();
    }
    disjoint(("aws", "live", "prod"), ("aws-cn", "live", "prod")).unwrap();
}

#[tokio::test]
async fn fix4_retry_preserves_copied_reference_after_expiry() {
    let mut f = Fixture::new().await;
    f.increment().await;
    let prefix = "state/acme/shop/actors/counter/alice/";
    let first = snapshot_key(SegmentId {
        generation: 1,
        txid: 1,
    });
    let new = snapshot_key(SegmentId {
        generation: 1,
        txid: 2,
    });
    let source: Store = Arc::new(ReadOnly {
        inner: f.source.clone(),
        gets: Default::default(),
        collect_after: 1,
        fail_collect: true,
        collect: std::sync::Mutex::new(Some((
            Key::from(format!("{prefix}{first}")),
            Key::from(format!("{prefix}{new}")),
            f.db.snapshot().unwrap().to_ltx(1, 2, 200).unwrap(),
        ))),
    });
    let copier = Copier {
        reading: &support::reading(),
        source: &source,
        dest: &f.dest,
        dp: "",
        cache: None,
        all: true,
        retention: std::time::Duration::ZERO,
    };
    let actor = copier
        .actor(
            prefix,
            list_bounded(&source, prefix).await.unwrap(),
            None,
            &Gate::Shut,
        )
        .await
        .unwrap();
    assert!(
        actor["objects"].get(&first).is_some(),
        "validated copy lost on retry"
    );
    assert!(!array(&actor, "gaps").unwrap().contains(&json!(first)));
    assert!(array(&actor, "gaps").unwrap().is_empty());
}

#[tokio::test]
async fn fix4_range_reads_are_linear() {
    let mut f = Fixture::new().await;
    let prefix = "state/acme/shop/actors/counter/alice/";
    for txid in 2..=24 {
        f.db.exec("UPDATE counts SET n=n+1", &[]).unwrap();
        let bytes =
            f.db.take_changes()
                .unwrap()
                .unwrap()
                .to_ltx(txid, txid, txid as i64)
                .unwrap();
        let name = segment_key(&Segment {
            id: SegmentId {
                generation: 1,
                txid,
            },
            parent_generation: 1,
        });
        put(&f.source, &format!("{prefix}{name}"), bytes, false)
            .await
            .unwrap();
    }
    let id = f.create().await;
    let actor = disk_actor(&load(&f.dest, "", &id).await.unwrap().actors[0]).unwrap();
    let counted = Arc::new(ReadOnly {
        inner: f.dest.clone(),
        gets: Default::default(),
        collect: Default::default(),
        collect_after: 0,
        fail_collect: false,
    });
    let store: Store = counted.clone();
    verify_ranges(&Reading::default(), &store, "", &actor)
        .await
        .unwrap();
    let reads = counted.gets.load(std::sync::atomic::Ordering::SeqCst);
    assert!(reads <= 50, "24 positions needed {reads} reads");
}

#[tokio::test]
async fn fix4_retry_references_require_current_size_etag_and_version() {
    for field in ["size", "etag", "version"] {
        let f = Fixture::new().await;
        let prefix = "state/acme/shop/actors/counter/alice/";
        let name = snapshot_key(SegmentId {
            generation: 1,
            txid: 1,
        });
        let listed = list_bounded(&f.source, prefix).await.unwrap();
        let meta = &listed[&name];
        let bytes = history::get(&f.source, &meta.location, Some(meta), MAX)
            .await
            .unwrap();
        let mut entry = save_blob(
            &f.dest,
            "",
            meta.location.as_ref(),
            bytes.to_vec(),
            Some(meta),
            None,
        )
        .await
        .unwrap();
        let expected = entry.clone();
        entry[field] = if field == "size" {
            json!(0)
        } else {
            json!("different")
        };
        let mut validated = serde_json::Map::from_iter([(name.clone(), entry)]);
        let counted = Arc::new(ReadOnly {
            inner: f.source.clone(),
            gets: Default::default(),
            collect: Default::default(),
            collect_after: 0,
            fail_collect: false,
        });
        let source: Store = counted.clone();
        let copier = Copier {
            reading: &support::reading(),
            source: &source,
            dest: &f.dest,
            dp: "",
            cache: None,
            all: true,
            retention: std::time::Duration::ZERO,
        };
        let actor = copier
            .attempt(
                prefix,
                &Looked::by_listing(listed.clone()),
                None,
                &mut validated,
            )
            .await
            .unwrap();
        assert!(
            counted.gets.load(std::sync::atomic::Ordering::SeqCst) > 0,
            "reused changed {field}"
        );
        assert_eq!(actor["objects"][&name][field], expected[field]);
    }
}

#[tokio::test]
async fn fix4_range_verification_follows_generation_branches() {
    let mut f = Fixture::new().await;
    f.increment().await;
    let prefix = "state/acme/shop/actors/counter/alice/";
    // Two children of the same retained base, one after an ownership change.
    let original = segment_key(&Segment {
        id: SegmentId {
            generation: 1,
            txid: 2,
        },
        parent_generation: 1,
    });
    let branch = segment_key(&Segment {
        id: SegmentId {
            generation: 2,
            txid: 2,
        },
        parent_generation: 1,
    });
    let bytes = history::get(
        &f.source,
        &Key::from(format!("{prefix}{original}")),
        None,
        MAX,
    )
    .await
    .unwrap();
    put(
        &f.source,
        &format!("{prefix}{branch}"),
        bytes.to_vec(),
        false,
    )
    .await
    .unwrap();
    let id = f.create().await;
    let actor = disk_actor(&load(&f.dest, "", &id).await.unwrap().actors[0]).unwrap();
    assert_eq!(
        actor["ranges"],
        json!([{"generation":1,"start":1,"end":2},{"generation":2,"start":2,"end":2}])
    );
    verify_ranges(&Reading::default(), &f.dest, "", &actor)
        .await
        .unwrap();
}

fn restore_args(id: &str, in_place: bool) -> Restore {
    Restore {
        resume: None,
        from: "s3://destination".into(),
        from_env: None,
        run: Some(id.into()),
        app: ("acme".into(), "shop".into()),
        bucket: "s3://target".into(),
        in_place,
        trial: false,
        abort: false,
        deploy: None,
        skip_file_bodies: false,
        accept_provisional: false,
        force: false,
        secrets: Default::default(),
        from_secrets: Vec::new(),
        writer: None,
        record: Default::default(),
        endpoint: None,
    }
}

/// Certificates that nodes ordered, and the account they ordered them with, are ordered anew
/// after a restore: no copy of their keys is kept with the backups.
#[tokio::test]
async fn a_backup_holds_nothing_of_the_certificates() {
    let f = Fixture::new().await;
    for name in ["account", "a.test/current", "a.test/cert/0000000000000001"] {
        let key = format!("apps/acme/shop/tls/{name}");
        put(&f.source, &key, b"a certificate's".to_vec(), false)
            .await
            .unwrap();
    }
    f.create().await;
    let copied = list_bounded(&f.dest, "").await.unwrap();
    assert!(!copied.is_empty());
    for (at, _) in copied {
        assert!(!at.contains("tls"), "{at}");
        let body = read(&f.dest, &at, MAX).await.unwrap();
        let body = String::from_utf8_lossy(&body);
        assert!(
            !body.contains("/tls/") && !body.contains("a certificate's"),
            "{at}"
        );
    }
}

const CERTIFICATES: [&str; 5] = [
    "apps/acme/shop/tls/account",
    "apps/acme/shop/tls/a.test/order",
    "apps/acme/shop/tls/a.test/key/1",
    "apps/acme/shop/tls/a.test/cert/0000000000000001",
    "apps/acme/shop/tls/a.test/current",
];

async fn put_certificates(store: &Store) {
    for path in CERTIFICATES {
        put(store, path, path.as_bytes().to_vec(), false)
            .await
            .unwrap();
    }
}

async fn assert_certificates(store: &Store, when: &str) {
    for path in CERTIFICATES {
        let held = optional(store, path).await.unwrap();
        assert_eq!(held.as_deref(), Some(path.as_bytes()), "{when}: {path}");
    }
}

/// No backup holds an app's certificates: a restore over it that is undone leaves them.
#[tokio::test]
async fn an_undone_restore_keeps_the_certificates() {
    let f = Fixture::new().await;
    let id = f.create().await;
    put_certificates(&f.source).await;
    let live = b"wasmkeep-manifest 1".to_vec();
    put(&f.source, "apps/acme/shop/v1/manifest", live, true)
        .await
        .unwrap();
    let mut args = restore_args(&id, true);
    args.deploy = Some(DeployChoice::Backup);
    let over = async |args: &Restore| {
        restore::execute(args, &f.dest, "", &f.source, "", std::time::Duration::ZERO).await
    };
    over(&args).await.unwrap_err();
    assert_certificates(&f.source, "stopped in copy").await;
    let journal = read(&f.source, "apps/acme/shop/restoring", META_MAX)
        .await
        .unwrap();
    let journal: Value = serde_json::from_slice(&journal).unwrap();
    args.run = Some(text(&journal, "before_restore").unwrap().into());
    over(&args).await.unwrap();
    assert_certificates(&f.source, "undone").await;
}

/// A root that has certificates and nothing else is an empty one: an app is restored into it,
/// also as a trial, the restore is aborted and made again, and `app delete` removes it whole.
#[tokio::test]
async fn an_app_is_restored_beside_its_certificates() {
    let f = Fixture::new().await;
    let id = f.create().await;
    for trial in [false, true] {
        let target: Store = Arc::new(object_store::memory::InMemory::new());
        put_certificates(&target).await;
        let mut args = restore_args(&id, false);
        args.trial = trial;
        args.deploy = Some(DeployChoice::Backup);
        // It stops once the deploy is copied: the first actor's alarm cannot be written.
        let stops: Store = Arc::new(FailMutation {
            inner: target.clone(),
            count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            fail: 8,
            lost: false,
            stray: false,
        });
        let onto = async |args: &Restore, target: &Store| {
            restore::execute(args, &f.dest, "", target, "", std::time::Duration::ZERO).await
        };
        onto(&args, &stops).await.unwrap_err();
        args.abort = true;
        args.run = None;
        onto(&args, &target).await.unwrap();
        assert_certificates(&target, "aborted").await;
        args.abort = false;
        args.run = Some(id.clone());
        onto(&args, &target).await.unwrap();
        assert_certificates(&target, "restored").await;
        let current = optional(&target, "apps/acme/shop/current").await.unwrap();
        assert!(current.is_some());

        let delete = wasmkeep_server::apps::DeleteApp {
            resume: None,
            wait: std::time::Duration::ZERO,
            force: true,
            who: "test".into(),
            late: std::time::Duration::ZERO,
        };
        wasmkeep_server::apps::delete_app(
            target.clone(),
            "",
            "acme",
            "shop",
            &delete,
            &mut |_| {},
            std::time::Duration::ZERO,
            std::time::Duration::ZERO,
        )
        .await
        .unwrap();
        let left = list_bounded(&target, "apps/acme/shop/").await.unwrap();
        assert!(left.keys().all(|tail| !tail.starts_with("tls")), "{left:?}");
    }
}

#[tokio::test]
async fn restore_empty_refuses_nonempty_and_tombstone() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    put(&target, "state/acme/shop/unknown", b"keep".to_vec(), false)
        .await
        .unwrap();
    assert!(
        restore::execute(
            &restore_args(&id, false),
            &f.dest,
            "",
            &target,
            "",
            std::time::Duration::ZERO
        )
        .await
        .is_err()
    );
    assert_eq!(
        read(&target, "state/acme/shop/unknown", MAX).await.unwrap(),
        b"keep"
    );
    target
        .delete(&Key::from("state/acme/shop/unknown"))
        .await
        .unwrap();
    put(
        &target,
        "apps/acme/shop/deleted",
        b"deleted".to_vec(),
        false,
    )
    .await
    .unwrap();
    assert!(
        restore::execute(
            &restore_args(&id, true),
            &f.dest,
            "",
            &target,
            "",
            std::time::Duration::ZERO
        )
        .await
        .is_err()
    );
    assert!(
        optional(&target, "apps/acme/shop/restoring")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn backup_and_restore_leave_usage_with_each_site() {
    let f = Fixture::new().await;
    let key = "usage/acme/shop/2026-12-27/n-00000000000000000000000000000001";
    put(&f.source, key, b"source".to_vec(), false)
        .await
        .unwrap();
    let id = f.create().await;
    assert_eq!(
        optional(&f.source, key).await.unwrap().unwrap().as_slice(),
        b"source"
    );
    assert!(optional(&f.dest, key).await.unwrap().is_none());
    for expected in [None, Some(b"target".to_vec())] {
        let target: Store = Arc::new(object_store::memory::InMemory::new());
        if let Some(body) = &expected {
            put(&target, key, body.clone(), false).await.unwrap();
        }
        restore::execute(
            &restore_args(&id, false),
            &f.dest,
            "",
            &target,
            "",
            std::time::Duration::ZERO,
        )
        .await
        .unwrap();
        assert_eq!(optional(&target, key).await.unwrap(), expected);
    }
}

#[tokio::test]
async fn restore_replays_head_seeds_generation_and_rebuilds_alarm() {
    let mut f = Fixture::new().await;
    f.increment().await;
    let record = "changes/acme/shop/00000000000000000010-0123456789abcdef";
    put(&f.source, record, b"source".to_vec(), false)
        .await
        .unwrap();
    let id = f.create().await;
    verify_now(&f.dest, "", &id, None).await.unwrap();
    assert!(list_bounded(&f.dest, "changes/").await.unwrap().is_empty());
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    put(&target, record, b"target".to_vec(), false)
        .await
        .unwrap();
    restore::execute(
        &restore_args(&id, false),
        &f.dest,
        "",
        &target,
        "",
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();
    assert_eq!(optional(&target, record).await.unwrap().unwrap(), b"target");
    let tmp = tempfile::tempdir().unwrap();
    let result = history::replay(
        &target,
        "state/acme/shop/actors/counter/alice/",
        &tmp.path().join("actor.db"),
        MAX,
    )
    .await
    .unwrap();
    assert_eq!(result.position.txid, 2);
    // A new target (no floor record, no registered node): its floor is
    // created at this version, and one generation floor carries the seed
    // (the plan's 1, plus one into another prefix), no marker.
    assert_eq!(
        generation_floor_at(&target)
            .await
            .map(|f| (f.generation, f.markers)),
        Some((2, wasmkeep_cluster::generation_floor::Markers::None))
    );
    assert_eq!(
        optional(&target, "state/acme/shop/leases/counter/alice")
            .await
            .unwrap(),
        None
    );
    assert!(
        !list_bounded(&target, "state/acme/shop/alarms/")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        optional(&target, "apps/acme/shop/restoring")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        optional(&target, "apps/acme/shop/restored")
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn restore_in_place_keeps_old_only_actor_generation_and_undo() {
    let f = Fixture::new().await;
    let id = f.create().await;
    put(
        &f.source,
        "state/acme/shop/leases/counter/absent",
        b"wasmkeep-lease 2\n42\n".to_vec(),
        false,
    )
    .await
    .unwrap();
    restore::execute(
        &restore_args(&id, true),
        &f.dest,
        "",
        &f.source,
        "",
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();
    // The old-only actor's 42 (its marker) carried, plus one, by the app's
    // generation floor: the app had no floor record and no registered node.
    assert_eq!(
        generation_floor_at(&f.source)
            .await
            .map(|f| (f.generation, f.markers)),
        Some((43, wasmkeep_cluster::generation_floor::Markers::None))
    );
    assert!(
        list_bounded(&f.dest, "before-restore/")
            .await
            .unwrap()
            .len()
            == 1
    );
}

/// A per-actor lease from before node leases (version 1) is no longer
/// decoded (0.15): an in-place restore that meets one under `leases/`
/// fails before it clears the app's state, naming the cleanup of 0.14,
/// never taking it for a marker or skipping it.
#[tokio::test]
async fn restore_in_place_refuses_an_old_per_actor_lease() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let old = "state/acme/shop/leases/counter/absent";
    put(
        &f.source,
        old,
        b"wasmkeep-lease 1\na\n42\n0\n".to_vec(),
        false,
    )
    .await
    .unwrap();
    let before = keys_of(&f.source).await;
    let floor = floor_at(&f.source).await;
    let why = restore::execute(
        &restore_args(&id, true),
        &f.dest,
        "",
        &f.source,
        "",
        std::time::Duration::ZERO,
    )
    .await
    .unwrap_err();
    let why = format!("{why:#}");
    let journal: Value = serde_json::from_slice(
        &read(&f.source, "apps/acme/shop/restoring", META_MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    let nonce = text(&journal, "nonce").unwrap();
    assert!(
        why.contains(old)
            && why.contains("wasmkeep cluster markers clean")
            && why.contains("of 0.14")
            && why.contains(&format!("--resume {nonce}"))
            && why.contains("--abort"),
        "{why}"
    );
    let after = keys_of(&f.source).await;
    for key in &before {
        assert!(after.contains(key), "{key} was cleared");
    }
    // Stopped in prepare, so the operator can resume or abort it, and the
    // upgrade floor as it was (#641).
    assert_eq!(journal["phase"], "prepare");
    assert_eq!(floor_at(&f.source).await, floor);
}

/// Of a restore in place (ADR 0045, section 3): whatever write fails, the
/// resumed restore leaves the absent actor's seed in the app's
/// generation floor, and no marker.
#[tokio::test]
async fn a_restore_resumes_at_each_mutation_with_the_generation_floor() {
    let mut failures = 0;
    for (lost, fail) in [false, true]
        .into_iter()
        .flat_map(|lost| (0..100).map(move |fail| (lost, fail)))
    {
        let f = Fixture::new().await;
        put(
            &f.source,
            "apps/acme/shop/secrets/current",
            b"0123456789abcdef".to_vec(),
            false,
        )
        .await
        .unwrap();
        put(
            &f.source,
            "apps/acme/shop/secrets/0123456789abcdef",
            b"sealed".to_vec(),
            false,
        )
        .await
        .unwrap();
        set_floor(&f.source, NINETEEN).await;
        let id = f.create().await;
        put(
            &f.source,
            "state/acme/shop/leases/counter/absent",
            b"wasmkeep-lease 2\n42\n".to_vec(),
            false,
        )
        .await
        .unwrap();
        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let target: Store = Arc::new(FailMutation {
            inner: f.source.clone(),
            count: count.clone(),
            fail,
            lost,
            stray: false,
        });
        let archive: Store = Arc::new(FailMutation {
            inner: f.dest.clone(),
            count: count.clone(),
            fail,
            lost,
            stray: false,
        });
        let mut args = restore_args(&id, true);
        args.deploy = Some(DeployChoice::Backup);
        args.writer = Some(NINETEEN);
        let result =
            restore::execute(&args, &archive, "", &target, "", std::time::Duration::ZERO).await;
        let total = count.load(std::sync::atomic::Ordering::SeqCst);
        if result.is_err() {
            failures += 1;
            // Undo publication also uses the destination's prune lock.
            f.dest.delete(&Key::from("prune-lock")).await.unwrap();
            // Clearing an orphaned exclusive lock is the documented recovery
            // after a failure to release it. Never remove the fence/journal.
            if optional(&f.source, "apps/acme/shop/restore-lock")
                .await
                .unwrap()
                .is_some()
            {
                f.source
                    .delete(&Key::from("apps/acme/shop/restore-lock"))
                    .await
                    .unwrap();
            }
            if optional(&f.source, "apps/acme/shop/restoring")
                .await
                .unwrap()
                .is_some()
                || optional(&f.source, "apps/acme/shop/restored")
                    .await
                    .unwrap()
                    .is_none()
            {
                restore::execute(&args, &f.dest, "", &f.source, "", std::time::Duration::ZERO)
                    .await
                    .unwrap_or_else(|e| panic!("failure {fail}: {e:#}"));
            }
        }
        let floor = generation_floor_at(&f.source).await;
        assert_eq!(
            floor.map(|f| (f.generation, f.markers)),
            Some((43, wasmkeep_cluster::generation_floor::Markers::None)),
            "failure {fail}"
        );
        // And what tells each actor that it was put back: also after a resume in
        // clear, which removes all of the app's state.
        let restored = optional(&f.source, "state/acme/shop/restored-to").await;
        let restored = restored.unwrap().expect("written with the floor");
        let restored = wasmkeep_cluster::restored_to::decode(&restored).unwrap();
        let marker = optional(&f.source, "apps/acme/shop/restored").await;
        assert_eq!(
            (restored.generation, Some(restored.id.into_bytes())),
            (42, marker.unwrap()),
            "failure {fail}"
        );
        assert!(
            list_bounded(&f.source, "state/acme/shop/leases/")
                .await
                .unwrap()
                .is_empty(),
            "failure {fail}"
        );
        assert!(
            optional(&f.source, "apps/acme/shop/restoring")
                .await
                .unwrap()
                .is_none(),
            "failure {fail}"
        );
        let _ = total;
    }
    assert!(failures >= 15, "did not exercise all phases: {failures}");
}

#[tokio::test]
async fn restore_corruption_is_refused_before_target_writes() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let run = load(&f.dest, "", &id).await.unwrap();
    let actor = disk_actor(&run.actors[0]).unwrap();
    let object = actor["objects"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap();
    put(
        &f.dest,
        &format!("data/{}", text(object, "sha256").unwrap()),
        b"corrupt".to_vec(),
        true,
    )
    .await
    .unwrap();
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    assert!(
        restore::execute(
            &restore_args(&id, false),
            &f.dest,
            "",
            &target,
            "",
            std::time::Duration::ZERO
        )
        .await
        .is_err()
    );
    assert_eq!(
        target
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .len(),
        0
    );
}

#[tokio::test]
async fn restore_refuses_live_nodes_even_with_force_and_offline_old_versions_without_it() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    for (stamp, force) in [(now_ms().unwrap() / 1000 * 1000, true), (1, false)] {
        let body = format!(
            "wasmkeep-node 3\nlive test\n{stamp}\nold\nhttp://127.0.0.1:9\n0.4.2\nacme/shop\n"
        );
        put(&target, "nodes/old", body.into_bytes(), true)
            .await
            .unwrap();
        let mut args = restore_args(&id, false);
        args.force = force;
        assert!(
            restore::execute(&args, &f.dest, "", &target, "", std::time::Duration::ZERO)
                .await
                .is_err()
        );
        assert!(
            optional(&target, "apps/acme/shop/restoring")
                .await
                .unwrap()
                .is_none()
        );
    }
}

#[tokio::test]
async fn restore_preserves_named_alarm_and_adds_committed_time() {
    for entry in [
        wasmkeep_cluster::alarm_index::Entry::legacy(111),
        wasmkeep_cluster::alarm_index::Entry::owned(111, 1, "abc").unwrap(),
        // At the committed time itself: a key a node may still delete late.
        wasmkeep_cluster::alarm_index::Entry::owned(123456, 1, "abc").unwrap(),
    ] {
        let mut f = Fixture::new().await;
        f.db.set_meta(
            "alarm_indexed",
            &wasmkeep_cluster::alarm_index::to_meta(Some(&entry)),
        )
        .unwrap();
        f.increment().await;
        let id = f.create().await;
        let target: Store = Arc::new(object_store::memory::InMemory::new());
        restore::execute(
            &restore_args(&id, false),
            &f.dest,
            "",
            &target,
            "",
            std::time::Duration::ZERO,
        )
        .await
        .unwrap();
        let alarms = list_bounded(&target, "state/acme/shop/alarms/")
            .await
            .unwrap();
        assert_eq!(alarms.len(), 2);
        assert!(
            alarms.contains_key(&wasmkeep_cluster::alarm_index::key_tail(
                "counter", "alice", &entry
            ))
        );
        assert!(alarms.keys().any(|k| {
            let listed = wasmkeep_cluster::alarm_index::parse_listed(k).unwrap();
            listed.entry.at == 123456 && listed.entry != entry
        }));
    }
}

#[tokio::test]
async fn restore_deploy_choices_and_before_restore_run_are_usable() {
    let mut f = Fixture::new().await;
    let id = f.create().await;
    f.increment().await;
    put(
        &f.source,
        "apps/acme/shop/v2/manifest",
        b"wasmkeep-manifest 1\n".to_vec(),
        false,
    )
    .await
    .unwrap();
    put(
        &f.source,
        "apps/acme/shop/current",
        b"v2 2 3\n".to_vec(),
        true,
    )
    .await
    .unwrap();
    restore::execute(
        &restore_args(&id, true),
        &f.dest,
        "",
        &f.source,
        "",
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();
    assert_eq!(
        read(&f.source, "apps/acme/shop/current", MAX)
            .await
            .unwrap(),
        b"v2 2 3\n"
    );
    let labels = list_bounded(&f.dest, "before-restore/").await.unwrap();
    let undo = String::from_utf8(
        read(
            &f.dest,
            labels.values().next().unwrap().location.as_ref(),
            MAX,
        )
        .await
        .unwrap(),
    )
    .unwrap();
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    restore::execute(
        &restore_args(&undo, false),
        &f.dest,
        "",
        &target,
        "",
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let result = history::replay(
        &target,
        "state/acme/shop/actors/counter/alice/",
        &tmp.path().join("undo.db"),
        MAX,
    )
    .await
    .unwrap();
    assert_eq!(result.position.txid, 2);
    let mut args = restore_args(&id, true);
    args.deploy = Some(DeployChoice::Backup);
    restore::execute(&args, &f.dest, "", &f.source, "", std::time::Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(
        read(&f.source, "apps/acme/shop/current", MAX)
            .await
            .unwrap(),
        b"v1 1 3\n"
    );
}

#[tokio::test]
async fn restore_alarm_recovers_hashed_name_from_host_address() {
    let mut f = Fixture::new().await;
    let name = "z".repeat(250);
    let encoded = wasmkeep_storage::encode_segment(&name);
    f.db.set_meta("address", &format!("acme/counter/{name}"))
        .unwrap();
    f.db.take_changes().unwrap();
    let bytes = f.db.snapshot().unwrap().to_ltx(1, 1, 100).unwrap();
    let root = "state/acme/shop/actors/counter/";
    for meta in list_bounded(&f.source, root).await.unwrap().values() {
        f.source.delete(&meta.location).await.unwrap();
    }
    put(
        &f.source,
        &format!(
            "{root}{encoded}/{}",
            snapshot_key(SegmentId {
                generation: 1,
                txid: 1
            })
        ),
        bytes,
        false,
    )
    .await
    .unwrap();
    let id = f.create().await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    restore::execute(
        &restore_args(&id, false),
        &f.dest,
        "",
        &target,
        "",
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();
    let alarms = list_bounded(&target, "state/acme/shop/alarms/")
        .await
        .unwrap();
    assert_eq!(
        wasmkeep_cluster::alarm_index::parse_listed(alarms.keys().next().unwrap())
            .unwrap()
            .name,
        name
    );
}

#[tokio::test]
async fn review1_backup_refuses_restore_fence_and_changed_marker() {
    let f = Fixture::new().await;
    put(
        &f.source,
        "apps/acme/shop/restoring",
        b"busy".to_vec(),
        false,
    )
    .await
    .unwrap();
    assert!(create(&f.args(), &f.source, "", &f.dest, "").await.is_err());
    assert!(latest(&f.dest, "").await.unwrap().is_none());
    f.source
        .delete(&Key::from("apps/acme/shop/restoring"))
        .await
        .unwrap();
    let before = incarnation(&f.source, "apps/acme/shop").await.unwrap();
    put(&f.source, "apps/acme/shop/restored", b"new".to_vec(), false)
        .await
        .unwrap();
    assert_ne!(
        before,
        incarnation(&f.source, "apps/acme/shop").await.unwrap()
    );
}

#[tokio::test]
async fn review2_force_allows_partial_undo() {
    let f = Fixture::new().await;
    let id = f.create().await;
    put(
        &f.source,
        "state/acme/shop/actors/counter/broken/snapshot/0000000000000001-0000000000000001.ltx",
        b"corrupt".to_vec(),
        false,
    )
    .await
    .unwrap();
    let mut args = restore_args(&id, true);
    assert!(
        restore::execute(&args, &f.dest, "", &f.source, "", std::time::Duration::ZERO)
            .await
            .is_err()
    );
    args.force = true;
    restore::execute(&args, &f.dest, "", &f.source, "", std::time::Duration::ZERO)
        .await
        .unwrap();
}

#[tokio::test]
async fn review3_pinned_undo_recovers_copy_conflict() {
    let f = Fixture::new().await;
    let id = f.create().await;
    put(
        &f.source,
        "apps/acme/shop/v1/manifest",
        b"wasmkeep-manifest 1".to_vec(),
        true,
    )
    .await
    .unwrap();
    let mut args = restore_args(&id, true);
    args.deploy = Some(DeployChoice::Backup);
    assert!(
        restore::execute(&args, &f.dest, "", &f.source, "", std::time::Duration::ZERO)
            .await
            .is_err()
    );
    let journal: Value = serde_json::from_slice(
        &read(&f.source, "apps/acme/shop/restoring", META_MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(journal["phase"], "copy");
    args.run = Some(text(&journal, "before_restore").unwrap().into());
    let read_only: Store = Arc::new(ReadOnly {
        inner: f.dest.clone(),
        gets: 0.into(),
        collect: std::sync::Mutex::new(None),
        collect_after: usize::MAX,
        fail_collect: false,
    });
    restore::execute(
        &args,
        &read_only,
        "",
        &f.source,
        "",
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();
    assert!(
        optional(&f.source, "apps/acme/shop/restoring")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn review5_delete_and_recreate_refuse_restore() {
    let f = Fixture::new().await;
    put(
        &f.source,
        "apps/acme/shop/restoring",
        b"busy".to_vec(),
        false,
    )
    .await
    .unwrap();
    let app = wasmkeep_server::apps::AppRef::new(f.source.clone(), "", "acme", "shop");
    assert!(app.recreate(std::time::Duration::ZERO).await.is_err());
    let args = wasmkeep_server::apps::DeleteApp {
        resume: None,
        wait: std::time::Duration::ZERO,
        force: true,
        who: "test".into(),
        late: std::time::Duration::ZERO,
    };
    assert!(
        wasmkeep_server::apps::delete_app(
            f.source.clone(),
            "",
            "acme",
            "shop",
            &args,
            &mut |_| {},
            std::time::Duration::ZERO,
            std::time::Duration::ZERO
        )
        .await
        .is_err()
    );
    assert!(
        optional(&f.source, "apps/acme/shop/deleted")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        optional(&f.source, "apps/acme/shop/restoring")
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn review6_capability_not_version_metadata() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    set_floor(&target, NINETEEN).await;
    put(
        &target,
        "nodes/old",
        b"wasmkeep-node 3\nreleased test\n1\nold\nhttp://127.0.0.1:9\n0.4.2\nacme/shop\n\n\n\nsecrets\nrestore\n"
            .to_vec(),
        false,
    )
    .await
    .unwrap();
    restore::execute(
        &restore_args(&id, false),
        &f.dest,
        "",
        &target,
        "",
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn review8_deploy_check_reads_each_fence_once() {
    let dir = tempfile::tempdir().unwrap();
    let counted = Arc::new(ReadOnly {
        inner: Arc::new(object_store::memory::InMemory::new()),
        gets: 0.into(),
        collect: std::sync::Mutex::new(None),
        collect_after: usize::MAX,
        fail_collect: false,
    });
    let store: Store = counted.clone();
    let app = wasmkeep_server::apps::AppRef::new(store, "", "acme", "shop");
    let service = wasmkeep_server::ActorService::new(
        wasmkeep_runtime::Runtime::new(&Default::default()).unwrap(),
        wasmkeep_server::ActorConfig::new(dir.path()),
        vec![],
    )
    .unwrap();
    assert!(!app.update(&service).await.unwrap());
    assert_eq!(counted.gets.load(std::sync::atomic::Ordering::SeqCst), 5);
}

#[tokio::test]
async fn review4_stray_higher_generation_keeps_fence() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let inner: Store = Arc::new(object_store::memory::InMemory::new());
    let target: Store = Arc::new(FailMutation {
        inner: inner.clone(),
        count: Arc::new(0.into()),
        fail: usize::MAX,
        lost: false,
        stray: true,
    });
    assert!(
        restore::execute(
            &restore_args(&id, false),
            &f.dest,
            "",
            &target,
            "",
            std::time::Duration::ZERO
        )
        .await
        .is_err()
    );
    assert!(
        optional(&inner, "apps/acme/shop/restoring")
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn review7_fault_applies_before_losing_response() {
    let inner: Store = Arc::new(object_store::memory::InMemory::new());
    let store: Store = Arc::new(FailMutation {
        inner: inner.clone(),
        count: Arc::new(0.into()),
        fail: 0,
        lost: true,
        stray: false,
    });
    assert!(
        put(&store, "key", b"applied".to_vec(), false)
            .await
            .is_err()
    );
    assert_eq!(
        optional(&inner, "key").await.unwrap(),
        Some(b"applied".to_vec())
    );
}

#[tokio::test]
async fn review3_abort_prepare_without_archive_access() {
    use clap::Parser;
    #[derive(Parser)]
    struct Cli {
        #[command(flatten)]
        args: Restore,
    }
    let cli = Cli::try_parse_from([
        "test",
        "--from",
        "s3://archive",
        "--bucket",
        "s3://target",
        "--app",
        "acme/shop",
        "--abort",
    ]);
    assert!(
        cli.is_ok(),
        "prepare abort must be a supported CLI operation"
    );
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    let archive: Store = Arc::new(object_store::memory::InMemory::new());
    json_put(
        &target,
        "apps/acme/shop/restoring",
        &json!({"phase":"prepare", "run":"unreadable"}),
        false,
    )
    .await
    .unwrap();
    // Of an earlier restore, whose actors may have written nothing since.
    let earlier = wasmkeep_cluster::restored_to::RestoredTo {
        generation: 7,
        at_ms: 5,
        id: "a".into(),
    };
    let object = "state/acme/shop/restored-to";
    put(&target, object, earlier.encode(), false).await.unwrap();
    restore::execute(
        &cli.unwrap().args,
        &archive,
        "",
        &target,
        "",
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();
    let kept = optional(&target, object).await.unwrap();
    assert_eq!(kept, Some(earlier.encode()), "nothing was replaced");
    assert!(
        optional(&target, "apps/acme/shop/restoring")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test(start_paused = true)]
async fn review7_nonzero_late_wait_and_two_restores() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    let start = tokio::time::Instant::now();
    let late = wasmkeep_server::apps::LATE_WRITES;
    restore::execute(&restore_args(&id, false), &f.dest, "", &target, "", late)
        .await
        .unwrap();
    // No node of the app ever wrote here and every write was answered:
    // neither the quiet wait nor the lock's settle has anything to wait for.
    assert!(
        start.elapsed() < std::time::Duration::from_secs(1),
        "{:?}",
        start.elapsed()
    );
    let old = optional(&target, "apps/acme/shop/restored").await.unwrap();
    restore::execute(&restore_args(&id, true), &f.dest, "", &target, "", late)
        .await
        .unwrap();
    assert_ne!(
        old,
        optional(&target, "apps/acme/shop/restored").await.unwrap()
    );
}

/// A heartbeat of `acme/shop`'s node `id`, in `state`, last written live at
/// `written_at_ms`.
fn app_node_lease(
    id: &str,
    state: wasmkeep_cluster::node_lease::NodeState,
    written_at_ms: u64,
) -> Vec<u8> {
    node_lease_of("acme/shop", id, state, written_at_ms)
}

fn current_app_node_lease(
    id: &str,
    state: wasmkeep_cluster::node_lease::NodeState,
    written_at_ms: u64,
) -> Vec<u8> {
    String::from_utf8(app_node_lease(id, state, written_at_ms))
        .unwrap()
        .replace("\n0.0.0\n", "\n0.19.1\n")
        .into_bytes()
}

/// [`app_node_lease`] for a node of `app` (empty: one naming no app).
fn node_lease_of(
    app: &str,
    id: &str,
    state: wasmkeep_cluster::node_lease::NodeState,
    written_at_ms: u64,
) -> Vec<u8> {
    use wasmkeep_cluster::membership::NodeInfo;
    let info = NodeInfo {
        clock_ms: None,
        id: id.into(),
        address: "http://n:8080".into(),
        version: "0.0.0".into(),
        written_at_ms,
        app: app.into(),
        cluster_address: None,
        tls_pins: Vec::new(),
        drain: None,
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
    wasmkeep_cluster::node_lease::NodeLeaseObject {
        state,
        instance: Some("i1".into()),
        written_at_ms,
    }
    .encode_with(&info.payload())
}

/// A store whose listing stamps each `nodes/` object with the time it was
/// written on the test's (paused) clock, `age` earlier: the bucket's clock
/// moves with the test's, and a heartbeat may be one it stored long ago.
#[derive(Debug)]
struct AgedNodes {
    inner: Store,
    age: chrono::Duration,
    start: tokio::time::Instant,
    wall: chrono::DateTime<chrono::Utc>,
    writes: std::sync::Mutex<BTreeMap<String, tokio::time::Instant>>,
}
impl AgedNodes {
    fn store(age: chrono::Duration) -> Store {
        Arc::new(Self {
            inner: Arc::new(object_store::memory::InMemory::new()),
            age,
            start: tokio::time::Instant::now(),
            wall: chrono::Utc::now(),
            writes: Default::default(),
        })
    }
}
impl std::fmt::Display for AgedNodes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("aged heartbeats")
    }
}
#[async_trait::async_trait]
impl ObjectStore for AgedNodes {
    async fn put_opts(
        &self,
        key: &Key,
        payload: object_store::PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let result = self.inner.put_opts(key, payload, opts).await;
        if result.is_ok() && key.as_ref().starts_with("nodes/") {
            self.writes
                .lock()
                .unwrap()
                .insert(key.as_ref().to_owned(), tokio::time::Instant::now());
        }
        result
    }
    async fn put_multipart_opts(
        &self,
        key: &Key,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(key, opts).await
    }
    async fn get_opts(
        &self,
        key: &Key,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(key, opts).await
    }
    fn list(
        &self,
        prefix: Option<&Key>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        let stamps: BTreeMap<String, chrono::DateTime<chrono::Utc>> = self
            .writes
            .lock()
            .unwrap()
            .iter()
            .map(|(k, at)| {
                let since = chrono::Duration::from_std(*at - self.start).unwrap();
                (k.clone(), self.wall + since - self.age)
            })
            .collect();
        self.inner
            .list(prefix)
            .map(move |meta| {
                meta.map(|mut meta| {
                    if let Some(at) = stamps.get(meta.location.as_ref()) {
                        meta.last_modified = *at;
                    }
                    meta
                })
            })
            .boxed()
    }
    fn delete_stream(
        &self,
        keys: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        self.inner.delete_stream(keys)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&Key>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &Key,
        to: &Key,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Restores `id` into `target` and returns how long it took.
async fn timed_restore(f: &Fixture, id: &str, target: &Store) -> std::time::Duration {
    set_floor(target, NINETEEN).await;
    let start = tokio::time::Instant::now();
    restore::execute(
        &restore_args(id, false),
        &f.dest,
        "",
        target,
        "",
        wasmkeep_server::apps::LATE_WRITES,
    )
    .await
    .unwrap();
    start.elapsed()
}

#[tokio::test(start_paused = true)]
async fn restore_waits_for_a_stopped_nodes_last_write_not_for_the_fence() {
    use wasmkeep_cluster::node_lease::NodeState;
    let late = wasmkeep_server::apps::LATE_WRITES;
    let f = Fixture::new().await;
    let id = f.create().await;
    let now = u64::try_from(super::now_ms().unwrap()).unwrap();
    // A node of the app stopped moments ago: a write it sent may still land.
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    put(
        &target,
        "nodes/n1",
        current_app_node_lease("n1", NodeState::Released, now),
        false,
    )
    .await
    .unwrap();
    let waited = timed_restore(&f, &id, &target).await;
    assert!(
        waited >= late - std::time::Duration::from_secs(1) && waited < late * 2,
        "{waited:?}"
    );
    // The bucket stored its last write long ago: no wait, whatever the
    // node's clock wrote in it.
    let target = AgedNodes::store(chrono::Duration::hours(1));
    put(
        &target,
        "nodes/n1",
        current_app_node_lease("n1", NodeState::Fenced, now),
        false,
    )
    .await
    .unwrap();
    let waited = timed_restore(&f, &id, &target).await;
    assert!(waited < std::time::Duration::from_secs(1), "{waited:?}");
    // A heartbeat this version cannot read proves nothing: the fence's time
    // counts again, as before 0.7.0.
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    put(&target, "nodes/n2", b"wasmkeep-node 9\n".to_vec(), false)
        .await
        .unwrap();
    let waited = timed_restore(&f, &id, &target).await;
    assert!(
        waited >= late - std::time::Duration::from_secs(1),
        "{waited:?}"
    );
}

/// The node's clock is 45 s behind the operator's: the `written_at` it
/// wrote looks older than the bound, but the bucket stored the write just
/// now. The quiet wait is measured on the bucket's clock.
#[tokio::test(start_paused = true)]
async fn restore_measures_a_stopped_nodes_lease_on_the_buckets_clock() {
    use wasmkeep_cluster::node_lease::NodeState;
    let late = wasmkeep_server::apps::LATE_WRITES;
    let f = Fixture::new().await;
    let id = f.create().await;
    let behind = u64::try_from(super::now_ms().unwrap()).unwrap() - 45_000;
    for state in [NodeState::Released, NodeState::Fenced, NodeState::Live] {
        let target: Store = Arc::new(object_store::memory::InMemory::new());
        put(
            &target,
            "nodes/n1",
            current_app_node_lease("n1", state, behind),
            false,
        )
        .await
        .unwrap();
        let waited = timed_restore(&f, &id, &target).await;
        assert!(
            waited >= late - std::time::Duration::from_secs(1),
            "{state:?}: {waited:?}"
        );
    }
}

/// A heartbeat that names no app (format 1 serves `<tenant>/default`) cannot
/// show which app it serves: the listing proves nothing.
#[tokio::test(start_paused = true)]
async fn a_heartbeat_naming_no_app_makes_the_listing_prove_nothing() {
    use wasmkeep_cluster::node_lease::NodeState;
    let late = wasmkeep_server::apps::LATE_WRITES;
    let f = Fixture::new().await;
    let id = f.create().await;
    let target = AgedNodes::store(chrono::Duration::hours(1));
    let now = u64::try_from(super::now_ms().unwrap()).unwrap();
    put(
        &target,
        "nodes/n1",
        node_lease_of("", "n1", NodeState::Released, now - 3_600_000),
        false,
    )
    .await
    .unwrap();
    let waited = timed_restore(&f, &id, &target).await;
    assert!(
        waited >= late - std::time::Duration::from_secs(1),
        "{waited:?}"
    );
}

/// The mark `cluster forget` leaves at `nodes/<id>` is not a node: unlike
/// an object that does not decode, it does not make the listing prove
/// nothing, and the restore does not wait for it.
#[tokio::test(start_paused = true)]
async fn a_forget_mark_is_no_node_and_does_not_force_the_long_quiet_wait() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let now = u64::try_from(super::now_ms().unwrap()).unwrap();
    let marked = AgedNodes::store(chrono::Duration::hours(1));
    put(
        &marked,
        "nodes/n1",
        wasmkeep_cluster::node_lease::encode_forgotten(now - 3_600_000),
        false,
    )
    .await
    .unwrap();
    let waited = timed_restore(&f, &id, &marked).await;
    assert!(waited < std::time::Duration::from_secs(1), "{waited:?}");
    // Anything else that does not decode still does.
    let junk = AgedNodes::store(chrono::Duration::hours(1));
    put(
        &junk,
        "nodes/n1",
        b"wasmkeep-node-forgotten 2\n1\n".to_vec(),
        false,
    )
    .await
    .unwrap();
    let waited = timed_restore(&f, &id, &junk).await;
    assert!(
        waited >= wasmkeep_server::apps::LATE_WRITES - std::time::Duration::from_secs(1),
        "{waited:?}"
    );
}

/// A node of the app that keeps writing its lease through the quiet wait
/// (here unconditionally, over the restore's fence) is still acting: the
/// restore waits again from its newest write, then refuses.
#[tokio::test(start_paused = true)]
async fn a_node_still_writing_its_lease_through_the_quiet_wait_is_refused() {
    use wasmkeep_cluster::node_lease::NodeState;
    let f = Fixture::new().await;
    let id = f.create().await;
    let target = AgedNodes::store(chrono::Duration::zero());
    set_floor(&target, NINETEEN).await;
    // Its clock is a minute behind: by the operator's it looks stale.
    let behind = || u64::try_from(super::now_ms().unwrap()).unwrap() - 60_000;
    put(
        &target,
        "nodes/n1",
        current_app_node_lease("n1", NodeState::Live, behind()),
        false,
    )
    .await
    .unwrap();
    let writer = {
        let target = target.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                put(
                    &target,
                    "nodes/n1",
                    current_app_node_lease("n1", NodeState::Live, behind()),
                    true,
                )
                .await
                .unwrap();
            }
        })
    };
    let result = restore::execute(
        &restore_args(&id, false),
        &f.dest,
        "",
        &target,
        "",
        wasmkeep_server::apps::LATE_WRITES,
    )
    .await;
    writer.abort();
    let err = result.unwrap_err().to_string();
    assert!(err.contains("still writes its node lease"), "{err}");
    assert!(
        list_bounded(&target, "state/").await.unwrap().is_empty(),
        "state written while a node acts"
    );
}

#[tokio::test(start_paused = true)]
async fn a_write_answered_only_after_it_landed_keeps_the_lock_although_the_restore_succeeded() {
    let late = wasmkeep_server::apps::LATE_WRITES;
    let f = Fixture::new().await;
    let id = f.create().await;
    let run = async |fail: usize| {
        let empty: Store = Arc::new(object_store::memory::InMemory::new());
        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        // Every mutation lands; the answer to mutation `fail` is lost.
        let target: Store = Arc::new(FailMutation {
            inner: empty.clone(),
            count: count.clone(),
            fail,
            lost: true,
            stray: false,
        });
        let start = tokio::time::Instant::now();
        let result =
            restore::execute(&restore_args(&id, false), &f.dest, "", &target, "", late).await;
        let lock = optional(&empty, "apps/acme/shop/restore-lock")
            .await
            .unwrap()
            .unwrap();
        (
            result,
            start.elapsed(),
            count.load(std::sync::atomic::Ordering::SeqCst),
            lock,
        )
    };
    let (result, waited, total, _) = run(usize::MAX).await;
    result.unwrap();
    assert!(waited < std::time::Duration::from_secs(1), "{waited:?}");
    assert!(total > 10, "{total}");
    let mut recovered = 0;
    // Mutation 0 is the lock's own write and the last its release: neither
    // has a lock to hold afterwards. Every one in between does.
    for fail in 1..total - 1 {
        let (result, waited, _, lock) = run(fail).await;
        assert!(
            waited >= late - std::time::Duration::from_secs(1),
            "mutation {fail}: {waited:?} ({result:?})"
        );
        assert!(lock.starts_with(b"unlocked "), "mutation {fail}");
        // Recovered: a create that finds the same bytes is not an error.
        if result.is_ok() {
            recovered += 1;
        }
    }
    assert!(recovered > 0, "no restore recovered from a lost answer");
}

#[tokio::test]
async fn review1_backup_changed_restore_marker_refuses_publication() {
    let f = Fixture::new().await;
    let old = f.create().await;
    put(&f.source, "apps/acme/shop/restored", b"old".to_vec(), false)
        .await
        .unwrap();
    put(&f.source, "race-trigger", b"trigger".to_vec(), false)
        .await
        .unwrap();
    let source: Store = Arc::new(ReadOnly {
        inner: f.source.clone(),
        gets: 0.into(),
        collect_after: 0,
        fail_collect: false,
        collect: std::sync::Mutex::new(Some((
            Key::from("race-trigger"),
            Key::from("apps/acme/shop/restored"),
            b"new".to_vec(),
        ))),
    });
    assert!(create(&f.args(), &source, "", &f.dest, "").await.is_err());
    assert_eq!(latest(&f.dest, "").await.unwrap(), Some(old));
}

#[tokio::test]
async fn review7_prepare_local_to_app_check_gap_refuses_old_files() {
    let dir = tempfile::tempdir().unwrap();
    let store: Store = Arc::new(object_store::memory::InMemory::new());
    let app = wasmkeep_server::apps::AppRef::new(store.clone(), "", "acme", "shop");
    app.prepare_local(dir.path()).await.unwrap();
    let service = wasmkeep_server::ActorService::new(
        wasmkeep_runtime::Runtime::new(&Default::default()).unwrap(),
        wasmkeep_server::ActorConfig::new(dir.path()),
        vec![],
    )
    .unwrap();
    put(
        &store,
        "apps/acme/shop/restored",
        b"new incarnation".to_vec(),
        false,
    )
    .await
    .unwrap();
    assert!(app.update(&service).await.is_err());
}

#[tokio::test(start_paused = true)]
async fn review7_concurrent_restore_is_refused_during_quiet_window() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    let args = restore_args(&id, false);
    let late = wasmkeep_server::apps::LATE_WRITES;
    let (first, second) = tokio::join!(
        restore::execute(&args, &f.dest, "", &target, "", late),
        restore::execute(&args, &f.dest, "", &target, "", late)
    );
    assert_ne!(
        first.is_ok(),
        second.is_ok(),
        "exactly one restore may hold the lock"
    );
}

#[tokio::test]
async fn review2_partial_pinned_undo_recovers_only_covered_actors() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let broken = format!(
        "state/acme/shop/actors/counter/broken/{}",
        snapshot_key(SegmentId {
            generation: 1,
            txid: 1
        })
    );
    put(&f.source, &broken, b"corrupt".to_vec(), false)
        .await
        .unwrap();
    let target: Store = Arc::new(FailMutation {
        inner: f.source.clone(),
        count: Arc::new(0.into()),
        fail: usize::MAX,
        lost: false,
        stray: true,
    });
    let mut args = restore_args(&id, true);
    args.force = true;
    assert!(
        restore::execute(&args, &f.dest, "", &target, "", std::time::Duration::ZERO)
            .await
            .is_err()
    );
    let journal: Value = serde_json::from_slice(
        &read(&f.source, "apps/acme/shop/restoring", META_MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(journal["phase"], "copy");
    args.run = Some(text(&journal, "before_restore").unwrap().into());
    args.deploy = Some(DeployChoice::Backup);
    args.force = false;
    assert!(
        restore::execute(&args, &f.dest, "", &f.source, "", std::time::Duration::ZERO)
            .await
            .is_err()
    );
    args.force = true;
    restore::execute(&args, &f.dest, "", &f.source, "", std::time::Duration::ZERO)
        .await
        .unwrap();
    assert!(optional(&f.source, &broken).await.unwrap().is_none());
    assert!(
        optional(&f.source, "apps/acme/shop/restoring")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test(start_paused = true)]
async fn restore_abort_empty_root_every_phase_without_archive() {
    for phase in ["prepare", "clear", "copy", "abort"] {
        for fail in [usize::MAX, 1, 3] {
            // Of prepare there is no cleanup to cut off.
            if phase == "prepare" && fail == 3 {
                continue;
            }
            let target: Store = Arc::new(object_store::memory::InMemory::new());
            let archive: Store = Arc::new(object_store::memory::InMemory::new());
            json_put(
                &target,
                "apps/acme/shop/restoring",
                &json!({
                    "phase":phase, "run":"lost", "binding":{"in_place":false, "deploy":"Backup"}
                }),
                false,
            )
            .await
            .unwrap();
            for path in [
                "state/acme/shop/actors/counter/a/snapshot",
                "state/acme/shop/leases/counter/a",
                "state/acme/shop/alarms/a",
                "apps/acme/shop/current",
                "apps/acme/shop/v1/manifest",
                "apps/acme/shop/secrets/current",
                "apps/acme/shop/restored",
                "state/acme/shop2/keep",
                "apps/acme/shop2/current",
                "apps/acme/shop/recreated",
                "apps/acme/shop/tls/account",
                "apps/acme/shop/tls/a.test/order",
            ] {
                put(&target, path, b"keep-or-clean".to_vec(), false)
                    .await
                    .unwrap();
            }
            let faulty: Store = Arc::new(FailMutation {
                inner: target.clone(),
                count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                fail,
                lost: false,
                stray: false,
            });
            let mut args = restore_args("lost", false);
            args.run = None;
            args.abort = true;
            let started = tokio::time::Instant::now();
            let result = restore::execute(
                &args,
                &archive,
                "",
                &faulty,
                "",
                std::time::Duration::from_secs(40),
            )
            .await;
            if fail != usize::MAX {
                assert!(result.is_err());
                assert!(
                    optional(&target, "apps/acme/shop/restoring")
                        .await
                        .unwrap()
                        .is_some(),
                    "cleanup failure must retain fence"
                );
                restore::execute(
                    &args,
                    &archive,
                    "",
                    &target,
                    "",
                    std::time::Duration::from_secs(40),
                )
                .await
                .unwrap();
            } else {
                result.unwrap();
            }
            assert!(started.elapsed() >= std::time::Duration::from_secs(80));
            assert!(
                optional(&target, "apps/acme/shop/restoring")
                    .await
                    .unwrap()
                    .is_none()
            );
            if phase == "prepare" {
                // Nothing had been copied: what is there was there before.
                for path in [
                    "state/acme/shop/actors/counter/a/snapshot",
                    "apps/acme/shop/current",
                    "apps/acme/shop/v1/manifest",
                    "apps/acme/shop/secrets/current",
                ] {
                    assert!(optional(&target, path).await.unwrap().is_some(), "{path}");
                }
                continue;
            }
            assert!(
                list_bounded(&target, "state/acme/shop/")
                    .await
                    .unwrap()
                    .is_empty()
            );
            for path in [
                "apps/acme/shop/current",
                "apps/acme/shop/v1/manifest",
                "apps/acme/shop/secrets/current",
                "apps/acme/shop/restoring",
            ] {
                assert!(
                    optional(&target, path).await.unwrap().is_none(),
                    "{phase}: {path}"
                );
            }
            for path in [
                "apps/acme/shop/restored",
                "apps/acme/shop/recreated",
                "apps/acme/shop/tls/account",
                "apps/acme/shop/tls/a.test/order",
                "state/acme/shop2/keep",
                "apps/acme/shop2/current",
            ] {
                assert!(
                    optional(&target, path).await.unwrap().is_some(),
                    "{phase}: {path}"
                );
            }
        }
    }
}

#[tokio::test]
async fn restore_abort_in_place_after_prepare_refuses_even_without_flag() {
    for phase in ["clear", "copy"] {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        json_put(
            &store,
            "apps/acme/shop/restoring",
            &json!({"phase":phase, "binding":{"in_place":true}}),
            false,
        )
        .await
        .unwrap();
        let mut args = restore_args("lost", false);
        args.abort = true;
        let err = restore::execute(&args, &store, "", &store, "", std::time::Duration::ZERO)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("pinned before_restore"), "{err}");
        assert!(
            optional(&store, "apps/acme/shop/restoring")
                .await
                .unwrap()
                .is_some()
        );
    }
}

#[tokio::test(start_paused = true)]
async fn restore_abort_checks_live_nodes_after_quiet_and_excludes_competing_restore() {
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    json_put(
        &target,
        "apps/acme/shop/restoring",
        &json!({"phase":"copy", "binding":{"in_place":false,"deploy":"Backup"}}),
        false,
    )
    .await
    .unwrap();
    put(
        &target,
        "state/acme/shop/partial",
        b"retain".to_vec(),
        false,
    )
    .await
    .unwrap();
    let mut args = restore_args("lost", false);
    args.abort = true;
    args.force = true;
    let late = std::time::Duration::from_secs(40);
    let intruder = async {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        let err = restore::execute(&args, &target, "", &target, "", late)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("locked"), "{err}");
        let stamp = now_ms().unwrap();
        put(
            &target,
            "nodes/live",
            format!(
                "wasmkeep-node 3\nlive test\n{stamp}\nlive\nhttp://127.0.0.1:9\n0.4.2\nacme/shop\n"
            )
            .into_bytes(),
            false,
        )
        .await
        .unwrap();
    };
    let (result, ()) = tokio::join!(
        restore::execute(&args, &target, "", &target, "", late),
        intruder
    );
    assert!(result.unwrap_err().to_string().contains("live nodes"));
    assert!(
        optional(&target, "state/acme/shop/partial")
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        optional(&target, "apps/acme/shop/restoring")
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn restore_abort_failed_copy_with_stray_history_and_lost_archive() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    let faulty: Store = Arc::new(FailMutation {
        inner: target.clone(),
        count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        fail: usize::MAX,
        lost: false,
        stray: true,
    });
    let mut args = restore_args(&id, false);
    let err = restore::execute(&args, &f.dest, "", &faulty, "", std::time::Duration::ZERO)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("unexpected head"), "{err}");
    let journal: Value = serde_json::from_slice(
        &read(&target, "apps/acme/shop/restoring", META_MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(journal["phase"], "copy");
    let missing: Store = Arc::new(object_store::memory::InMemory::new());
    args.abort = true;
    args.run = None;
    restore::execute(&args, &missing, "", &target, "", std::time::Duration::ZERO)
        .await
        .unwrap();
    assert!(
        list_bounded(&target, "state/acme/shop/")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        optional(&target, "apps/acme/shop/current")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        optional(&target, "apps/acme/shop/restoring")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn actor_restore_from_backup_replays_selected_position_and_rejects_tampering() {
    let mut f = Fixture::new().await;
    f.increment().await;
    let id = f.create().await;
    let output = f._dir.path().join("actor-restore.db");
    let from = export_actor(
        &actor_archive(&f.dest, ""),
        Some(&id),
        "acme",
        "shop",
        "counter",
        "alice",
        history::Point::Txid(1),
        &output,
        &[],
        (&f.source, ""),
        &ActorScratch::new().unwrap(),
    )
    .await
    .unwrap();
    assert_eq!((&from.run, from.encrypted), (&id, false));
    assert_eq!(from.export.position.txid, 1);
    assert_eq!(&std::fs::read(&output).unwrap()[18..20], &[2, 2]);
    let loaded = load(&f.dest, "", &id).await.unwrap();
    assert_eq!(json!(from.began_ms), loaded.complete["began_ms"]);
    let actor = disk_actor(&loaded.actors[0]).unwrap();
    let object = actor["objects"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap();
    let digest = text(object, "sha256").unwrap();
    put(
        &f.dest,
        &format!("data/{digest}"),
        b"corrupt".to_vec(),
        true,
    )
    .await
    .unwrap();
    let refused = f._dir.path().join("refused.db");
    assert!(
        export_actor(
            &actor_archive(&f.dest, ""),
            Some(&id),
            "acme",
            "shop",
            "counter",
            "alice",
            history::Point::Head,
            &refused,
            &[],
            (&f.source, ""),
            &ActorScratch::new().unwrap(),
        )
        .await
        .is_err()
    );
    assert!(!refused.exists());
}

/// An actor's folder has the bytes of its name encoded, and the bucket's client
/// encodes the `%` of those once more. The run names the folder as it is there.
/// The directory of every sharded map has such a name, `shard:MAP`.
#[tokio::test]
async fn an_actor_of_any_name_is_found_in_a_backup() {
    let f = Fixture::new().await;
    let at = |name: &str| {
        let name = wasmkeep_storage::encode_segment(name);
        let id = SegmentId {
            generation: 1,
            txid: 1,
        };
        format!("state/acme/shop/actors/counter/{name}/{}", snapshot_key(id))
    };
    let names = ["alice", "shard:users", "Room", "a b@c%d", "\u{e9}t\u{e9}"];
    let one = read(&f.source, &at("alice"), META_MAX).await.unwrap();
    for name in &names[1..] {
        put(&f.source, &at(name), one.clone(), false).await.unwrap();
    }
    f.create().await;
    for (n, name) in names.iter().enumerate() {
        let actor = wasmkeep_runtime::ActorAddress::new("acme", "counter", *name).unwrap();
        let found = copies(&f.dest, "", "shop", &actor).await.unwrap();
        assert_eq!(found.detail["runs"].as_array().unwrap().len(), 1, "{name}");
        let output = f._dir.path().join(format!("{n}.db"));
        let from = export_actor(
            &actor_archive(&f.dest, ""),
            None,
            "acme",
            "shop",
            "counter",
            name,
            history::Point::Head,
            &output,
            &[],
            (&f.source, ""),
            &ActorScratch::new().unwrap(),
        )
        .await
        .map(|from| from.export.position.txid);
        assert_eq!(from.map_err(|e| format!("{e:#}")), Ok(1), "{name}");
    }
}

/// The undo run is the latest of the archive once a restore in place is done. It holds what was
/// replaced, so a restore that names no run does not take it, in place or elsewhere.
#[tokio::test]
async fn a_restore_without_a_run_does_not_take_the_undo_run() {
    let mut f = Fixture::new().await;
    let id = f.create().await;
    f.increment().await;
    let mut args = restore_args(&id, true);
    args.run = None;
    let zero = std::time::Duration::ZERO;
    restore::execute(&args, &f.dest, "", &f.source, "", zero)
        .await
        .unwrap();
    let undo = latest(&f.dest, "").await.unwrap().unwrap();
    assert_ne!(undo, id);
    let before = list_bounded(&f.source, "").await.unwrap();
    let elsewhere: Store = Arc::new(object_store::memory::InMemory::new());
    for (target, in_place) in [(&f.source, true), (&elsewhere, false)] {
        let mut args = restore_args(&id, in_place);
        args.run = None;
        let refused = restore::execute(&args, &f.dest, "", target, "", zero).await;
        let refused = refused.unwrap_err().to_string();
        assert!(
            refused.contains(&format!("--run {undo}")) && refused.contains("Nothing was changed"),
            "{refused}"
        );
    }
    assert_eq!(before, list_bounded(&f.source, "").await.unwrap());
    assert!(list_bounded(&elsewhere, "").await.unwrap().is_empty());
    // One actor of it is not taken either.
    let archive = actor_archive(&f.dest, "");
    let refused = archive.run_id(None).await.unwrap_err().to_string();
    assert!(refused.contains(&undo), "{refused}");
    // By its id it is.
    let args = restore_args(&undo, true);
    restore::execute(&args, &f.dest, "", &f.source, "", zero)
        .await
        .unwrap();
    // A backup after it is the latest, and is taken.
    let next = f.create().await;
    let mut args = restore_args(&next, false);
    args.run = None;
    restore::execute(&args, &f.dest, "", &elsewhere, "", zero)
        .await
        .unwrap();
}

/// A restore into an empty place found a deploy and secrets there, wrote over them, and its abort
/// deleted them.
#[tokio::test]
async fn a_restore_elsewhere_does_not_replace_a_deploy_that_is_there() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let zero = std::time::Duration::ZERO;
    for there in ["current", "secrets/current"] {
        let target: Store = Arc::new(object_store::memory::InMemory::new());
        let path = format!("apps/acme/shop/{there}");
        put(&target, &path, b"v9 9 3\n".to_vec(), false)
            .await
            .unwrap();
        let before = list_bounded(&target, "").await.unwrap();
        let args = restore_args(&id, false);
        let refused = restore::execute(&args, &f.dest, "", &target, "", zero).await;
        let refused = format!("{:#}", refused.unwrap_err());
        assert!(
            refused.contains("--deploy keep") && refused.contains("--in-place"),
            "{refused}"
        );
        assert_eq!(before, list_bounded(&target, "").await.unwrap());
        // Begun by a version that did not look: the abort leaves what was there.
        json_put(
            &target,
            "apps/acme/shop/restoring",
            &json!({"phase":"prepare","nonce":"n","run":id,"binding":{"in_place":false,"deploy":"Backup"}}),
            false,
        )
        .await
        .unwrap();
        let mut abort = restore_args(&id, false);
        abort.run = None;
        abort.abort = true;
        restore::execute(&abort, &f.dest, "", &target, "", zero)
            .await
            .unwrap();
        let kept = optional(&target, &path).await.unwrap();
        assert_eq!(kept.as_deref(), Some(&b"v9 9 3\n"[..]));
    }
}

/// What the refusal above names is there: in place, the deploy goes into the undo run first.
#[tokio::test]
async fn a_deploy_without_actors_is_replaced_in_place_and_can_be_undone() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let zero = std::time::Duration::ZERO;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    for (path, body) in [
        ("apps/acme/shop/current", &b"v9 9 3\n"[..]),
        ("apps/acme/shop/v9/manifest", b"wasmkeep-manifest 1\n"),
    ] {
        put(&target, path, body.to_vec(), false).await.unwrap();
    }
    set_floor(&target, NINETEEN).await;
    let mut args = restore_args(&id, true);
    args.deploy = Some(DeployChoice::Backup);
    restore::execute(&args, &f.dest, "", &target, "", zero)
        .await
        .unwrap();
    let current = async || read(&target, "apps/acme/shop/current", MAX).await.unwrap();
    assert_eq!(current().await, b"v1 1 3\n");
    args.run = latest(&f.dest, "").await.unwrap();
    restore::execute(&args, &f.dest, "", &target, "", zero)
        .await
        .unwrap();
    assert_eq!(current().await, b"v9 9 3\n");
}

/// No backup is made of an app without a deploy, so no undo run either. That was found once the
/// restore held the app, which then stayed held until `--abort`.
#[tokio::test]
async fn a_restore_in_place_refuses_an_app_without_a_deploy_before_it_holds_it() {
    let zero = std::time::Duration::ZERO;
    for (left, advice) in [
        ("nothing", "Leave out --in-place"),
        ("apps/acme/shop/secrets/", "Deploy the app there first"),
        ("state/", "Deploy the app there first"),
    ] {
        let f = Fixture::new().await;
        let pointer = b"0000000000000001\n".to_vec();
        put(&f.source, "apps/acme/shop/secrets/current", pointer, false)
            .await
            .unwrap();
        put(
            &f.source,
            "apps/acme/shop/secrets/0000000000000001",
            b"sealed".to_vec(),
            false,
        )
        .await
        .unwrap();
        let archived = Fixture::new().await;
        let id = archived.create().await;
        for (path, meta) in list_bounded(&f.source, "").await.unwrap() {
            let of_the_app = path.starts_with("apps/acme/shop/") || path.starts_with("state/");
            if of_the_app && !path.starts_with(left) {
                f.source.delete(&meta.location).await.unwrap();
            }
        }
        let before = list_bounded(&f.source, "").await.unwrap();
        let mut args = restore_args(&id, true);
        args.deploy = Some(DeployChoice::Backup);
        let refused = restore::execute(&args, &archived.dest, "", &f.source, "", zero).await;
        let refused = format!("{:#}", refused.unwrap_err());
        assert!(
            refused.contains(advice) && refused.contains("Nothing was changed"),
            "{left}: {refused}"
        );
        assert_eq!(before, list_bounded(&f.source, "").await.unwrap(), "{left}");
        // Begun by a version that did not look: how to get out of it.
        let binding = json!({"run":id,"from":args.from,"bucket":args.bucket,"app":"acme/shop",
            "in_place":true,"deploy":"Backup","root":digest(
                &read(&archived.dest, &format!("runs/{id}/root"), META_MAX).await.unwrap())});
        let begun = json!({"phase":"prepare","nonce":"n","run":id,"binding":binding});
        json_put(&f.source, "apps/acme/shop/restoring", &begun, false)
            .await
            .unwrap();
        let refused = restore::execute(&args, &archived.dest, "", &f.source, "", zero).await;
        let refused = format!("{:#}", refused.unwrap_err());
        assert!(refused.contains("end it with --abort"), "{left}: {refused}");
    }
}

/// Secrets alone, set before the first deploy: the refusal says to deploy first, and then the
/// restore in place takes them into the undo run.
#[tokio::test]
async fn secrets_without_a_deploy_are_kept_until_the_app_is_deployed() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let zero = std::time::Duration::ZERO;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    let name = wasmkeep_server::secrets::object_name(1);
    let pointer = format!("{name}\n").into_bytes();
    let there = [
        (format!("apps/acme/shop/secrets/{name}"), b"sealed".to_vec()),
        ("apps/acme/shop/secrets/current".to_owned(), pointer),
    ];
    for (path, body) in &there {
        put(&target, path, body.clone(), false).await.unwrap();
    }
    set_floor(&target, NINETEEN).await;
    let args = restore_args(&id, false);
    let refused = restore::execute(&args, &f.dest, "", &target, "", zero).await;
    let refused = format!("{:#}", refused.unwrap_err());
    assert!(refused.contains("Deploy the app there first"), "{refused}");
    for (path, body) in [
        ("apps/acme/shop/current", &b"v9 9 3\n"[..]),
        ("apps/acme/shop/v9/manifest", b"wasmkeep-manifest 1\n"),
    ] {
        put(&target, path, body.to_vec(), false).await.unwrap();
    }
    let mut args = restore_args(&id, true);
    args.deploy = Some(DeployChoice::Backup);
    restore::execute(&args, &f.dest, "", &target, "", zero)
        .await
        .unwrap();
    let current = async || read(&target, "apps/acme/shop/current", MAX).await.unwrap();
    assert_eq!(current().await, b"v1 1 3\n");
    args.run = latest(&f.dest, "").await.unwrap();
    restore::execute(&args, &f.dest, "", &target, "", zero)
        .await
        .unwrap();
    assert_eq!(current().await, b"v9 9 3\n");
    for (path, body) in &there {
        assert_eq!(&read(&target, path, MAX).await.unwrap(), body, "{path}");
    }
}

/// The undo run of a restore with `--force` lacks an actor. Once that restore is done it is still
/// all there is of the replaced state: `--force` restores it, and says what it lacks.
#[tokio::test]
async fn a_partial_undo_run_is_restored_with_force_after_its_restore() {
    let mut f = Fixture::new().await;
    let id = f.create().await;
    f.increment().await;
    let broken =
        "state/acme/shop/actors/counter/broken/snapshot/0000000000000001-0000000000000001.ltx";
    put(&f.source, broken, b"corrupt".to_vec(), false)
        .await
        .unwrap();
    let zero = std::time::Duration::ZERO;
    let mut args = restore_args(&id, true);
    args.force = true;
    restore::execute(&args, &f.dest, "", &f.source, "", zero)
        .await
        .unwrap();
    let undo = latest(&f.dest, "").await.unwrap().unwrap();
    let mut args = restore_args(&undo, true);
    let refused = restore::execute(&args, &f.dest, "", &f.source, "", zero).await;
    let refused = refused.unwrap_err().to_string();
    assert!(
        refused.contains("counter/broken") && refused.contains("--force"),
        "{refused}"
    );
    args.force = true;
    restore::execute(&args, &f.dest, "", &f.source, "", zero)
        .await
        .unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let back = history::replay(
        &f.source,
        "state/acme/shop/actors/counter/alice/",
        &tmp.path().join("undone.db"),
        MAX,
    )
    .await;
    assert_eq!(back.unwrap().position.txid, 2);
    // A partial run that no restore made is refused, whatever is given.
    put(&f.source, broken, b"corrupt".to_vec(), true)
        .await
        .unwrap();
    assert!(create(&f.args(), &f.source, "", &f.dest, "").await.is_err());
    let mut args = restore_args(&latest(&f.dest, "").await.unwrap().unwrap(), true);
    args.force = true;
    let refused = restore::execute(&args, &f.dest, "", &f.source, "", zero).await;
    let refused = refused.unwrap_err().to_string();
    assert!(refused.contains("partial run"), "{refused}");
}

/// A restore in place leaves its undo run as the latest of the archive. `backup verify` that
/// names no run is about the backups: it takes the last one of these.
#[tokio::test]
async fn a_verify_that_names_no_run_passes_over_an_undo_run() {
    let mut f = Fixture::new().await;
    let first = f.create().await;
    f.increment().await;
    // An id has the second in which its run began.
    tokio::time::sleep(std::time::Duration::from_millis(1_100)).await;
    let last = f.create().await;
    assert_eq!(run_to_verify(&f.dest, "").await.unwrap(), last);
    // And so after an undo, whose own undo run is the latest then.
    let mut undo = last.clone();
    for _ in 0..2 {
        let args = restore_args(&undo, true);
        let zero = std::time::Duration::ZERO;
        restore::execute(&args, &f.dest, "", &f.source, "", zero)
            .await
            .unwrap();
        let now = latest(&f.dest, "").await.unwrap().unwrap();
        assert_ne!(now, undo);
        undo = now;
        assert_eq!(run_to_verify(&f.dest, "").await.unwrap(), last);
    }
    // Stopped before the restore named it: the run says itself what it is.
    for path in list_bounded(&f.dest, "before-restore/")
        .await
        .unwrap()
        .into_values()
    {
        f.dest.delete(&path.location).await.unwrap();
    }
    assert_eq!(run_to_verify(&f.dest, "").await.unwrap(), last);
    // Without a backup, no undo run is taken for one.
    for path in list_bounded(&f.dest, "runs/").await.unwrap().into_values() {
        let of = |id: &String| path.location.as_ref().contains(id.as_str());
        if of(&first) || of(&last) {
            f.dest.delete(&path.location).await.unwrap();
        }
    }
    let none = run_to_verify(&f.dest, "").await.unwrap_err().to_string();
    assert!(none.contains(&undo) && none.contains("--run"), "{none}");
}

/// Secrets that come with a backup open only with the key they were sealed under.
#[tokio::test]
async fn a_restore_names_the_key_of_the_secrets_that_it_brings() {
    use wasmkeep_server::secrets::{Place, SecretSet, SecretsKey, object_name, seal};
    let f = Fixture::new().await;
    let source_app = "apps/acme/shop/";
    let note = async |id: &str, given: &[SecretsKey]| {
        let run = load(&f.dest, "", id).await.unwrap();
        restore::secrets_note(&f.dest, "", source_app, &run.apps[0], given)
            .await
            .unwrap()
    };
    assert_eq!(note(&f.create().await, &[]).await, None);
    let key = SecretsKey::generate().unwrap();
    let place = Place::new("", "acme", "shop");
    let sealed = seal(&key, &place, 1, &SecretSet::default()).unwrap();
    let name = object_name(1);
    for (tail, bytes) in [
        (name.as_str(), sealed),
        ("current", format!("{name}\n").into_bytes()),
    ] {
        put(
            &f.source,
            &format!("{source_app}secrets/{tail}"),
            bytes,
            false,
        )
        .await
        .unwrap();
    }
    let id = f.create().await;
    let other = SecretsKey::generate().unwrap();
    for given in [&[][..], &[other]] {
        let says = note(&id, given).await.unwrap();
        assert!(says.contains(key.id()), "{says}");
    }
    assert_eq!(note(&id, &[key]).await, None);
}

/// Content of an archive that no run names.
fn orphan() -> String {
    format!("data/{}", digest(b"orphan"))
}

fn prune_time() -> u128 {
    now_ms().unwrap() + 25 * 60 * 60 * 1000
}

#[tokio::test]
async fn prune_retention_latest_shared_objects_and_destination_only() {
    let f = Fixture::new().await;
    let first = f.create().await;
    let second = f.create().await;
    let before = list_bounded(&f.source, "").await.unwrap();
    // Keep latest even if it is not the lexicographically newest run.
    let root = read(&f.dest, &format!("runs/{first}/root"), META_MAX)
        .await
        .unwrap();
    put(&f.dest, "latest", root, true).await.unwrap();
    prune::execute(&f.dest, "", 0, prune_time()).await.unwrap();
    assert!(load(&f.dest, "", &first).await.is_ok());
    assert!(load(&f.dest, "", &second).await.is_err());
    verify_now(&f.dest, "", &first, None).await.unwrap();
    assert_eq!(before, list_bounded(&f.source, "").await.unwrap());
}

#[tokio::test]
async fn prune_pins_undo_and_restoring_runs() {
    let f = Fixture::new().await;
    let undo = f.create().await;
    let restoring = f.create().await;
    let latest = f.create().await;
    put(
        &f.dest,
        "before-restore/nonce",
        undo.as_bytes().to_vec(),
        false,
    )
    .await
    .unwrap();
    put(
        &f.dest,
        &format!("restoring/{restoring}"),
        restoring.as_bytes().to_vec(),
        false,
    )
    .await
    .unwrap();
    prune::execute(&f.dest, "", 0, prune_time()).await.unwrap();
    for id in [undo, restoring, latest] {
        verify_now(&f.dest, "", &id, None).await.unwrap();
    }
}

#[tokio::test]
async fn prune_refuses_running_create_and_collects_abandoned_runs() {
    let f = Fixture::new().await;
    f.create().await;
    json_put(
        &f.dest,
        "runs/abandoned/started",
        &json!({"started_ms":now_ms().unwrap(),"run":"abandoned"}),
        false,
    )
    .await
    .unwrap();
    assert!(
        prune::execute(&f.dest, "", 0, now_ms().unwrap())
            .await
            .is_err()
    );
    assert!(
        optional(&f.dest, "runs/abandoned/started")
            .await
            .unwrap()
            .is_some()
    );
    prune::execute(&f.dest, "", 0, prune_time()).await.unwrap();
    assert!(
        optional(&f.dest, "runs/abandoned/started")
            .await
            .unwrap()
            .is_none()
    );
    // Finished markers must allow a subsequent create.
    f.create().await;
}

#[tokio::test]
async fn prune_age_floor_and_newest_n() {
    let f = Fixture::new().await;
    let a = f.create().await;
    let b = f.create().await;
    let c = f.create().await;
    let orphan = format!("data/{}", digest(b"orphan"));
    put(&f.dest, &orphan, b"orphan".to_vec(), false)
        .await
        .unwrap();
    prune::execute(&f.dest, "", 0, now_ms().unwrap())
        .await
        .unwrap();
    assert!(optional(&f.dest, &orphan).await.unwrap().is_some());
    for id in [&a, &b, &c] {
        assert!(load(&f.dest, "", id).await.is_ok());
    }
    prune::execute(&f.dest, "", 2, prune_time()).await.unwrap();
    let mut ids = [a, b, c.clone()];
    ids.sort();
    for id in &ids[1..] {
        assert!(load(&f.dest, "", id).await.is_ok());
    }
    if ids[0] != c {
        assert!(load(&f.dest, "", &ids[0]).await.is_err());
    }
    assert!(optional(&f.dest, &orphan).await.unwrap().is_none());
}

/// A run with failed actors is no backup that can be restored: it does not take the place of one.
#[tokio::test]
async fn prune_counts_the_runs_that_can_be_restored() {
    let f = Fixture::new().await;
    let good = f.create().await;
    let older = f.create().await;
    let (older, good) = (older.clone().min(good.clone()), older.max(good));
    let broken =
        "state/acme/shop/actors/counter/broken/snapshot/0000000000000001-0000000000000001.ltx";
    put(&f.source, broken, b"corrupt".to_vec(), false)
        .await
        .unwrap();
    // An id begins with its second.
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let mut failed = Vec::new();
    for _ in 0..2 {
        let made = create(&f.args(), &f.source, "", &f.dest, "").await;
        assert!(made.is_err());
        failed.push(latest(&f.dest, "").await.unwrap().unwrap());
    }
    failed.sort();
    assert!(good < failed[0], "{good} {failed:?}");
    prune::execute(&f.dest, "", 1, prune_time()).await.unwrap();
    verify_now(&f.dest, "", &good, None).await.unwrap();
    // The newest is kept as before, failed or not.
    assert!(load(&f.dest, "", &failed[1]).await.is_ok());
    assert!(load(&f.dest, "", &older).await.is_err());
}

#[tokio::test]
async fn prune_interruption_each_mutation_and_lost_response() {
    for lost in [false, true] {
        let mut failures = 0;
        for fail in 0..100 {
            let f = Fixture::new().await;
            let old = f.create().await;
            let latest = f.create().await;
            put(&f.dest, &orphan(), b"orphan".to_vec(), false)
                .await
                .unwrap();
            let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let faulty: Store = Arc::new(FailMutation {
                inner: f.dest.clone(),
                count: count.clone(),
                fail,
                lost,
                stray: false,
            });
            let result = prune::execute(&faulty, "", 0, prune_time()).await;
            let mutations = count.load(std::sync::atomic::Ordering::SeqCst);
            let exhausted = fail >= mutations;
            if exhausted {
                result.unwrap();
            } else {
                // An uncertain PUT can recover by reading back identical
                // bytes (same_or_create); pre-write failures must propagate.
                if !lost {
                    assert!(result.is_err(), "mutation {fail} must report failure");
                }
                failures += 1;
            }
            // Simulate recovery after stopping the crashed process and draining its I/O.
            f.dest.delete(&Key::from("prune-lock")).await.unwrap();
            prune::execute(&f.dest, "", 0, prune_time()).await.unwrap();
            assert!(load(&f.dest, "", &old).await.is_err());
            verify_now(&f.dest, "", &latest, None).await.unwrap();
            if exhausted {
                break;
            }
            assert!(fail < 99, "mutation sweep must reach a fault-free pass");
        }
        assert!(failures > 0, "mutation sweep must inject failures");
    }
}

#[tokio::test]
async fn prune_invalid_kept_manifest_fails_before_deleting() {
    let f = Fixture::new().await;
    let old = f.create().await;
    let kept = f.create().await;
    put(
        &f.dest,
        &format!("runs/{kept}/complete"),
        b"{}".to_vec(),
        true,
    )
    .await
    .unwrap();
    assert!(prune::execute(&f.dest, "", 0, prune_time()).await.is_err());
    assert!(load(&f.dest, "", &old).await.is_ok());
}

#[derive(Debug)]
struct PrunePause {
    inner: Store,
    at: &'static str,
    paused: std::sync::atomic::AtomicBool,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}
impl std::fmt::Display for PrunePause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("prune interleaving")
    }
}
#[async_trait::async_trait]
impl ObjectStore for PrunePause {
    async fn put_opts(
        &self,
        path: &Key,
        payload: object_store::PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let result = self.inner.put_opts(path, payload, opts).await?;
        let matches = path.as_ref().starts_with(self.at) || path.as_ref().ends_with(self.at);
        if matches && !self.paused.swap(true, std::sync::atomic::Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(result)
    }
    async fn put_multipart_opts(
        &self,
        _: &Key,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        unreachable!()
    }
    async fn get_opts(
        &self,
        path: &Key,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        // pin() has completed its first marker snapshot when it asks for
        // the pin. Pause before that GET, not before marker publication.
        if self.at == "@pin-snapshot"
            && path.as_ref().starts_with("restoring/")
            && !self.paused.swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.inner.get_opts(path, opts).await
    }
    fn list(
        &self,
        prefix: Option<&Key>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    fn delete_stream(
        &self,
        keys: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        if self.at != "@delete" || self.paused.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return self.inner.delete_stream(keys);
        }
        let inner = self.inner.clone();
        let entered = self.entered.clone();
        let release = self.release.clone();
        use futures_util::StreamExt;
        keys.then(move |key| {
            let inner = inner.clone();
            let entered = entered.clone();
            let release = release.clone();
            async move {
                let key = key?;
                // The request has left the client: dropping its future does
                // not cancel the remote DELETE. Explicitly drain this task
                // before recovery clears the lock.
                let task = tokio::spawn(async move {
                    entered.notify_one();
                    release.notified().await;
                    inner.delete(&key).await?;
                    Ok(key)
                });
                task.await.unwrap()
            }
        })
        .boxed()
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&Key>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &Key,
        to: &Key,
        opts: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
}

#[tokio::test]
async fn prune_concurrent_create_both_start_orders() {
    for at_started in [true, false] {
        let f = Fixture::new().await;
        let latest = f.create().await;
        let pause = Arc::new(PrunePause {
            inner: f.dest.clone(),
            at: if at_started { "/started" } else { "prunes/" },
            paused: false.into(),
            entered: Default::default(),
            release: Default::default(),
        });
        let store: Store = pause.clone();
        if at_started {
            let args = f.args();
            let creating = create(&args, &f.source, "", &store, "");
            let racing = async {
                pause.entered.notified().await;
                assert!(
                    prune::execute(&f.dest, "", 0, now_ms().unwrap())
                        .await
                        .is_err()
                );
                pause.release.notify_one();
            };
            let (result, ()) = tokio::join!(creating, racing);
            // The marker snapshot precedes started: even a fully finished
            // refused prune must invalidate this create (the ABA case).
            assert!(result.is_err());
        } else {
            let pruning = prune::execute(&store, "", 0, now_ms().unwrap());
            let racing = async {
                pause.entered.notified().await;
                assert!(create(&f.args(), &f.source, "", &f.dest, "").await.is_err());
                pause.release.notify_one();
            };
            let (result, ()) = tokio::join!(pruning, racing);
            result.unwrap();
        }
        verify_now(&f.dest, "", &latest, None).await.unwrap();
    }
}

#[tokio::test]
async fn prune_removes_unshared_content_but_keeps_shared_app_objects() {
    let f = Fixture::new().await;
    let old = f.create().await;
    put(
        &f.source,
        "apps/acme/shop/current",
        b"v2 1 3\n".to_vec(),
        true,
    )
    .await
    .unwrap();
    put(
        &f.source,
        "apps/acme/shop/v2/manifest",
        b"wasmkeep-manifest 1\n".to_vec(),
        false,
    )
    .await
    .unwrap();
    let kept = f.create().await;
    prune::execute(&f.dest, "", 0, prune_time()).await.unwrap();
    assert!(load(&f.dest, "", &old).await.is_err());
    assert!(
        optional(&f.dest, &format!("data/{}", digest(b"v1 1 3\n")))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        optional(
            &f.dest,
            &format!("data/{}", digest(b"wasmkeep-manifest 1\n"))
        )
        .await
        .unwrap()
        .is_some()
    );
    verify_now(&f.dest, "", &kept, None).await.unwrap();
}

#[tokio::test]
async fn prune_protects_run_of_real_interrupted_restore_fence() {
    let f = Fixture::new().await;
    let restoring = f.create().await;
    f.create().await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    let fault: Store = Arc::new(FailMutation {
        inner: target.clone(),
        count: Arc::new(0.into()),
        fail: 3,
        lost: false,
        stray: false,
    });
    assert!(
        restore::execute(
            &restore_args(&restoring, false),
            &f.dest,
            "",
            &fault,
            "",
            std::time::Duration::ZERO
        )
        .await
        .is_err()
    );
    let bytes = optional(&target, "apps/acme/shop/restoring")
        .await
        .unwrap()
        .expect("restore must have reached its fence");
    let journal: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(journal["run"], restoring);
    prune::execute(&f.dest, "", 0, prune_time()).await.unwrap();
    verify_now(&f.dest, "", &restoring, None).await.unwrap();
}

#[tokio::test]
async fn prune_excludes_other_pruners_and_restore_pin_during_scan() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let pause = Arc::new(PrunePause {
        inner: f.dest.clone(),
        at: "prunes/",
        paused: false.into(),
        entered: Default::default(),
        release: Default::default(),
    });
    let store: Store = pause.clone();
    let pruning = prune::execute(&store, "", 0, now_ms().unwrap());
    let racing = async {
        pause.entered.notified().await;
        assert!(
            prune::execute(&f.dest, "", 0, now_ms().unwrap())
                .await
                .is_err()
        );
        assert!(prune::pin(&f.dest, "", &id).await.is_err());
        assert!(
            optional(&f.dest, &format!("restoring/{id}"))
                .await
                .unwrap()
                .is_none()
        );
        pause.release.notify_one();
    };
    let (result, ()) = tokio::join!(pruning, racing);
    result.unwrap();
    prune::pin(&f.dest, "", &id).await.unwrap();
}

#[tokio::test]
async fn prune_prefix_isolation() {
    let f = Fixture::new().await;
    let outside = f.create().await;
    let old = create(&f.args(), &f.source, "", &f.dest, "archive")
        .await
        .unwrap();
    let kept = create(&f.args(), &f.source, "", &f.dest, "archive")
        .await
        .unwrap();
    prune::execute(&f.dest, "archive", 0, prune_time())
        .await
        .unwrap();
    assert!(load(&f.dest, "archive", &old).await.is_err());
    verify_now(&f.dest, "archive", &kept, None).await.unwrap();
    verify_now(&f.dest, "", &outside, None).await.unwrap();
}

/// A prefix that is no archive, and one with something else beside the runs: nothing is removed
/// there, and nothing written.
#[tokio::test]
async fn prune_leaves_alone_what_is_not_of_an_archive() {
    let f = Fixture::new().await;
    f.create().await;
    let refused = async |store: &Store, names: &str| {
        let before = list_bounded(store, "").await.unwrap();
        let e = prune::execute(store, "", 0, prune_time())
            .await
            .unwrap_err();
        let why = format!("{e:#}");
        assert!(why.contains(names), "{why}");
        assert_eq!(list_bounded(store, "").await.unwrap(), before);
    };
    let empty = || -> Store { Arc::new(object_store::memory::InMemory::new()) };
    let copy = async |from: &Store, to: &Store, below: &str| {
        for (path, meta) in list_bounded(from, "").await.unwrap() {
            let body = from.get(&meta.location).await.unwrap();
            let body = body.bytes().await.unwrap().to_vec();
            put(to, &format!("{below}{path}"), body, false)
                .await
                .unwrap();
        }
    };
    // Another app's archive one folder down, and the prefix has none.
    for below in ["data/", "runs/", "shop/"] {
        let store = empty();
        copy(&f.dest, &store, below).await;
        refused(&store, "no backup archive").await;
        // A key that only looks like one of an archive.
        let blob = format!("data/{}", digest(b"x"));
        if below == "shop/" {
            put(&store, &blob, b"x".to_vec(), false).await.unwrap();
            refused(&store, "no backup archive").await;
        }
    }
    // The same beside an archive.
    for below in ["data/", "runs/", "runs/prod/", "data/x/"] {
        let store = empty();
        copy(&f.dest, &store, "").await;
        copy(&f.dest, &store, below).await;
        refused(&store, below).await;
    }
    // A digest is written in small letters.
    let other = format!("data/{}", digest(b"x").to_uppercase());
    put(&f.dest, &other, b"x".to_vec(), false).await.unwrap();
    refused(&f.dest, &other).await;
}

/// Under `runs/` a folder that no backup began is somebody's own, also where its names could be
/// those of a run. Prune of either kind leaves it, and what is not of a run's form stops it.
#[tokio::test]
async fn prune_removes_no_run_that_no_backup_wrote() {
    let f = Fixture::new().await;
    let old = f.create().await;
    let kept = f.create().await;
    let theirs = [
        "runs/team/app/reports/2026",
        "runs/team/files/reports/2026/00000001",
        "runs/team/actors/00000001",
        "runs/other/started",
        "runs/other/app/reports/2026",
        "runs/third/complete",
        "runs/third/verified",
    ];
    for path in theirs {
        put(&f.dest, path, b"the only copy".to_vec(), false)
            .await
            .unwrap();
    }
    // Another run's start says nothing of this one.
    let start = read(&f.dest, &format!("runs/{old}/started"), META_MAX).await;
    put(&f.dest, "runs/copied/started", start.unwrap(), false)
        .await
        .unwrap();
    // `third` is not taken for the newest complete run.
    prune::execute(&f.dest, "", 1, prune_time()).await.unwrap();
    prune::execute(&f.dest, "", 0, prune_time()).await.unwrap();
    for path in theirs.iter().chain([&"runs/copied/started"]) {
        assert!(optional(&f.dest, path).await.unwrap().is_some(), "{path}");
    }
    assert!(load(&f.dest, "", &old).await.is_err());
    verify_now(&f.dest, "", &kept, None).await.unwrap();
    // A schedule's prune finds no start for some of them, which is no fault of the archive.
    prune::scheduled(&f.dest, "", 1, &kept).await.unwrap();

    for path in [
        "runs/team/app/reports/2026/only-copy",
        "runs/team/app/reports",
        "runs/team/files/reports/2026",
        "runs/team/files/reports/2026/first",
        "runs/team/actors/one",
        "runs/team/actors/0000001",
        "runs/team/root/x",
    ] {
        put(&f.dest, path, b"x".to_vec(), false).await.unwrap();
        let before = list_bounded(&f.dest, "").await.unwrap();
        let e = prune::execute(&f.dest, "", 0, prune_time()).await;
        let e = format!("{:#}", e.expect_err(path));
        assert!(e.contains(path) && e.contains("Nothing was removed"), "{e}");
        assert_eq!(list_bounded(&f.dest, "").await.unwrap(), before);
        f.dest.delete(&Key::from(path)).await.unwrap();
    }
}

/// The first backup of an archive did not end: what it left goes.
#[tokio::test]
async fn prune_takes_an_archive_whose_first_backup_did_not_end() {
    let f = Fixture::new().await;
    let id = f.create().await;
    for path in ["latest", &format!("runs/{id}/complete")] {
        f.dest.delete(&Key::from(path)).await.unwrap();
    }
    prune::execute(&f.dest, "", 0, prune_time()).await.unwrap();
    for left in ["runs/", "data/"] {
        assert!(list_bounded(&f.dest, left).await.unwrap().is_empty());
    }
}

/// A restore that was given up did not end well for whoever asks by its ID.
#[tokio::test]
async fn an_aborted_restore_is_not_done() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    let faulty: Store = Arc::new(FailMutation {
        inner: target.clone(),
        count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        fail: 12,
        lost: false,
        stray: false,
    });
    let mut args = restore_args(&id, false);
    args.deploy = Some(DeployChoice::Backup);
    let run = async |args: &Restore, target: &Store| {
        restore::execute(args, &f.dest, "", target, "", std::time::Duration::ZERO).await
    };
    run(&args, &faulty).await.unwrap_err();
    let journal = read(&target, "apps/acme/shop/restoring", META_MAX).await;
    let journal: Value = serde_json::from_slice(&journal.unwrap()).unwrap();
    assert_eq!(journal["phase"], "copy");
    let operation = journal["nonce"].as_str().unwrap().to_owned();
    let marker = || optional(&target, "apps/acme/shop/restored");
    assert_eq!(marker().await.unwrap().unwrap(), operation.as_bytes());
    args.abort = true;
    run(&args, &target).await.unwrap();
    args.abort = false;
    args.resume = Some(operation.clone());
    let e = run(&args, &target).await.unwrap_err();
    assert!(e.to_string().contains(&operation), "{e:#}");
    // Still one that no node saw before: what it keeps of the app goes.
    let after = marker().await.unwrap().unwrap();
    assert_ne!(after, operation.as_bytes());
    // The same restore, begun again, is done when it is.
    args.resume = None;
    run(&args, &target).await.unwrap();
    let done = String::from_utf8(marker().await.unwrap().unwrap()).unwrap();
    args.resume = Some(done);
    run(&args, &target).await.unwrap();
}

#[tokio::test]
async fn prune_cannot_enter_between_create_complete_and_latest() {
    let f = Fixture::new().await;
    let previous = f.create().await;
    let pause = Arc::new(PrunePause {
        inner: f.dest.clone(),
        at: "/complete",
        paused: false.into(),
        entered: Default::default(),
        release: Default::default(),
    });
    let store: Store = pause.clone();
    let args = f.args();
    let creating = create(&args, &f.source, "", &store, "");
    let racing = async {
        pause.entered.notified().await;
        assert_eq!(latest(&f.dest, "").await.unwrap(), Some(previous));
        // Even treating all data as old cannot prune the unpublished run.
        let error = prune::execute(&f.dest, "", 0, prune_time())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("prune locked"));
        pause.release.notify_one();
    };
    let (result, ()) = tokio::join!(creating, racing);
    let id = result.unwrap();
    assert_eq!(latest(&f.dest, "").await.unwrap(), Some(id.clone()));
    verify_now(&f.dest, "", &id, None).await.unwrap();
}

#[tokio::test]
async fn prune_exact_age_boundary_preserves_then_collects() {
    let f = Fixture::new().await;
    f.create().await;
    let started = json!({"run":"abandoned"});
    json_put(&f.dest, "runs/abandoned/started", &started, false)
        .await
        .unwrap();
    let stamp = f
        .dest
        .head(&Key::from("runs/abandoned/started"))
        .await
        .unwrap()
        .last_modified
        .timestamp_millis() as u128;
    let boundary = stamp + 24 * 60 * 60 * 1000;
    assert!(prune::execute(&f.dest, "", 0, boundary).await.is_err());
    prune::execute(&f.dest, "", 0, boundary + 1).await.unwrap();
    assert!(
        optional(&f.dest, "runs/abandoned/started")
            .await
            .unwrap()
            .is_none()
    );

    put(&f.dest, &orphan(), b"orphan".to_vec(), false)
        .await
        .unwrap();
    let stamp = f
        .dest
        .head(&Key::from(orphan()))
        .await
        .unwrap()
        .last_modified
        .timestamp_millis() as u128;
    let boundary = stamp + 24 * 60 * 60 * 1000;
    prune::execute(&f.dest, "", 0, boundary).await.unwrap();
    assert!(optional(&f.dest, &orphan()).await.unwrap().is_some());
    prune::execute(&f.dest, "", 0, boundary + 1).await.unwrap();
    assert!(optional(&f.dest, &orphan()).await.unwrap().is_none());
}

#[tokio::test]
async fn actor_groups_does_not_repoll_an_exhausted_s3_listing() {
    let fixture = Fixture::new().await;
    let source: Store = Arc::new(ReadOnly {
        inner: fixture.source,
        gets: Default::default(),
        collect: Default::default(),
        collect_after: 0,
        fail_collect: false,
    });
    let groups: Vec<_> = actor_groups(&source, "state/acme/shop/actors/")
        .try_collect()
        .await
        .unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].0, "state/acme/shop/actors/counter/alice/");
    assert_eq!(groups[0].1.len(), 1);
}

/// Unlike an injected error, cancellation never reaches execute's finish
/// block. Test a landed marker and an accepted but still pending DELETE.
#[tokio::test]
async fn prune_dropped_future_leaves_barrier_until_late_delete_is_drained() {
    for at in ["prunes/", "@delete"] {
        let f = Fixture::new().await;
        let old = f.create().await;
        let latest = f.create().await;
        let pause = Arc::new(PrunePause {
            inner: f.dest.clone(),
            at,
            paused: false.into(),
            entered: Default::default(),
            release: Default::default(),
        });
        let store: Store = pause.clone();
        let mut pruning = Box::pin(prune::execute(&store, "", 0, prune_time()));
        tokio::select! {
            biased;
            () = pause.entered.notified() => {},
            result = &mut pruning => panic!("prune completed before pause: {result:?}"),
        }
        drop(pruning);
        assert!(prune::markers(&f.dest, "").await.is_err());
        assert!(prune::execute(&f.dest, "", 0, prune_time()).await.is_err());
        assert!(prune::pin(&f.dest, "", &latest).await.is_err());
        assert!(create(&f.args(), &f.source, "", &f.dest, "").await.is_err());
        if at == "@delete" {
            // The first DELETE targets old/complete. It has not landed yet.
            let complete = format!("runs/{old}/complete");
            assert!(optional(&f.dest, &complete).await.unwrap().is_some());
            pause.release.notify_one();
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while optional(&f.dest, &complete).await.unwrap().is_some() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
        verify_now(&f.dest, "", &latest, None).await.unwrap();
        // Model the documented operator recovery only after remote I/O drains.
        f.dest.delete(&Key::from("prune-lock")).await.unwrap();
        prune::execute(&f.dest, "", 0, prune_time()).await.unwrap();
        assert!(load(&f.dest, "", &old).await.is_err());
        verify_now(&f.dest, "", &latest, None).await.unwrap();
        prune::markers(&f.dest, "").await.unwrap();
    }
}

#[tokio::test]
async fn pin_paused_after_first_marker_snapshot_detects_a_whole_prune() {
    let f = Fixture::new().await;
    let old = f.create().await;
    let latest = f.create().await;
    let pause = Arc::new(PrunePause {
        inner: f.dest.clone(),
        at: "@pin-snapshot",
        paused: false.into(),
        entered: Default::default(),
        release: Default::default(),
    });
    let store: Store = pause.clone();
    let pinning = prune::pin(&store, "", &old);
    let interleave = async {
        pause.entered.notified().await;
        prune::execute(&f.dest, "", 0, prune_time()).await.unwrap();
        assert!(load(&f.dest, "", &old).await.is_err());
        pause.release.notify_one();
    };
    let (result, ()) = tokio::join!(pinning, interleave);
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("prune raced restore pin")
    );
    assert!(
        optional(&f.dest, &format!("restoring/{old}"))
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        load(&f.dest, "", &old).await.is_err(),
        "failed pin cannot resurrect a run"
    );
    verify_now(&f.dest, "", &latest, None).await.unwrap();
}

#[tokio::test]
async fn prune_waits_for_delayed_delete_before_finalizing() {
    let f = Fixture::new().await;
    let old = f.create().await;
    let latest = f.create().await;
    let pause = Arc::new(PrunePause {
        inner: f.dest.clone(),
        at: "@delete",
        paused: false.into(),
        entered: Default::default(),
        release: Default::default(),
    });
    let store: Store = pause.clone();
    let pruning = prune::execute(&store, "", 0, prune_time());
    let interleave = async {
        pause.entered.notified().await;
        assert!(
            optional(&f.dest, &format!("runs/{old}/complete"))
                .await
                .unwrap()
                .is_some()
        );
        assert!(prune::markers(&f.dest, "").await.is_err());
        assert!(prune::pin(&f.dest, "", &old).await.is_err());
        assert!(prune::execute(&f.dest, "", 0, prune_time()).await.is_err());
        verify_now(&f.dest, "", &latest, None).await.unwrap();
        pause.release.notify_one();
    };
    let (result, ()) = tokio::join!(pruning, interleave);
    result.unwrap();
    prune::markers(&f.dest, "").await.unwrap();
    assert!(load(&f.dest, "", &old).await.is_err());
    verify_now(&f.dest, "", &latest, None).await.unwrap();
}

#[tokio::test]
async fn stable_id_backup_restore_timeout_finish_recreate_resume() {
    let f = Fixture::new().await;
    let run = f.create().await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    set_floor(&target, NINETEEN).await;
    // A recently stopped node keeps the restore in the quiet wait after
    // it writes the prepare journal.
    put(
        &target,
        "nodes/n1",
        current_app_node_lease(
            "n1",
            wasmkeep_cluster::node_lease::NodeState::Released,
            u64::try_from(super::now_ms().unwrap()).unwrap(),
        ),
        false,
    )
    .await
    .unwrap();
    // The restore future is not Send.
    let local = tokio::task::LocalSet::new();
    let mut restoring = {
        let args = restore_args(&run, false);
        let archive = f.dest.clone();
        let target = target.clone();
        local.spawn_local(async move {
            restore::execute(
                &args,
                &archive,
                "",
                &target,
                "",
                std::time::Duration::from_secs(10),
            )
            .await
        })
    };
    let wait_for_journal = async {
        loop {
            if let Some(bytes) = optional(&target, "apps/acme/shop/restoring").await.unwrap() {
                break bytes;
            }
            tokio::select! {
                result = &mut restoring => panic!("restore ended before interruption: {result:?}"),
                () = tokio::task::yield_now() => {}
            }
        }
    };
    let bytes = local
        .run_until(tokio::time::timeout(
            std::time::Duration::from_secs(10),
            wait_for_journal,
        ))
        .await
        .expect("restore did not write its journal");
    restoring.abort();
    assert!(local.run_until(restoring).await.unwrap_err().is_cancelled());

    let journal: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(journal["phase"], "prepare");
    let id = text(&journal, "nonce").unwrap().to_owned();
    let mut args = restore_args(&run, false);
    args.resume = Some("deadbeefdeadbeef".into());
    assert!(
        restore::execute(&args, &f.dest, "", &target, "", std::time::Duration::ZERO)
            .await
            .is_err()
    );
    assert_eq!(
        serde_json::from_slice::<Value>(
            &read(&target, "apps/acme/shop/restoring", META_MAX)
                .await
                .unwrap()
        )
        .unwrap(),
        journal
    );
    args.resume = Some(id.clone());
    // Simulate operator recovery of the stopped CLI's exclusive lock.
    put(
        &target,
        "apps/acme/shop/restore-lock",
        b"unlocked recovery".to_vec(),
        true,
    )
    .await
    .unwrap();
    restore::execute(&args, &f.dest, "", &target, "", std::time::Duration::ZERO)
        .await
        .unwrap();
    for (_, meta) in list_bounded(&target, "state/acme/shop/").await.unwrap() {
        target.delete(&meta.location).await.unwrap();
    }
    put(
        &target,
        "state/acme/shop/new-incarnation",
        b"keep".to_vec(),
        false,
    )
    .await
    .unwrap();
    args.resume = Some(id);
    for _ in 0..2 {
        restore::execute(&args, &f.dest, "", &target, "", std::time::Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            read(&target, "state/acme/shop/new-incarnation", MAX)
                .await
                .unwrap(),
            b"keep"
        );
        assert!(
            optional(&target, "apps/acme/shop/restoring")
                .await
                .unwrap()
                .is_none()
        );
    }
    put(
        &target,
        "apps/acme/shop/restored",
        b"different nonce".to_vec(),
        true,
    )
    .await
    .unwrap();
    assert!(
        restore::execute(&args, &f.dest, "", &target, "", std::time::Duration::ZERO)
            .await
            .is_err()
    );
    assert_eq!(
        read(&target, "state/acme/shop/new-incarnation", MAX)
            .await
            .unwrap(),
        b"keep"
    );
}

#[tokio::test]
async fn backup_restore_unknown_resume_files_nothing() {
    let f = Fixture::new().await;
    let run = f.create().await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    let mut args = restore_args(&run, false);
    args.resume = Some("0123456789abcdef".into());
    assert!(
        restore::execute(&args, &f.dest, "", &target, "", std::time::Duration::ZERO)
            .await
            .is_err()
    );
    assert!(list_bounded(&target, "").await.unwrap().is_empty());
}

// Files and assets (ADR 0030, section 5, "Backup and restore of a whole
// app"; slice B6).

/// The source's epoch: neither marker written.
fn fresh_epoch() -> String {
    wasmkeep_server::blobs::epoch(None, None)
}
fn alice_ns(incarnation: &str) -> String {
    format!("counter/{}/{incarnation}", digest(b"alice"))
}
async fn put_file(store: &Store, epoch: &str, ns: &str, name: &str, bytes: &[u8], ctype: &str) {
    let mut attributes = object_store::Attributes::new();
    attributes.insert(
        object_store::Attribute::ContentType,
        ctype.to_owned().into(),
    );
    store
        .put_opts(
            &Key::parse(format!("state/acme/shop/blobs/{epoch}/{ns}/{name}")).unwrap(),
            bytes.to_vec().into(),
            PutOptions {
                attributes,
                ..Default::default()
            },
        )
        .await
        .unwrap();
}
async fn file_at(store: &Store, path: &str) -> Option<(Vec<u8>, Option<String>)> {
    let got = match store
        .get_opts(&Key::parse(path).unwrap(), Default::default())
        .await
    {
        Ok(got) => got,
        Err(object_store::Error::NotFound { .. }) => return None,
        Err(e) => panic!("{e}"),
    };
    let ctype = got
        .attributes
        .get(&object_store::Attribute::ContentType)
        .map(|v| v.as_ref().to_owned());
    Some((got.bytes().await.unwrap().to_vec(), ctype))
}
/// A second version with one asset, made current.
async fn deploy_assets(source: &Store) -> (String, String) {
    let content = b"<h1>hello</h1>".to_vec();
    let content_digest = digest(&content);
    let index = format!(
        "wasmkeep-assets 1\nnot-found front\nfile index.html text/html identity:{content_digest}:{}\n",
        content.len()
    );
    let parsed = wasmkeep_server::assets::Index::parse(index.as_bytes()).unwrap();
    assert_eq!(parsed.bytes(), index.as_bytes());
    let index_digest = digest(index.as_bytes());
    put(
        source,
        &format!("apps/acme/shop/_assets/index/{index_digest}"),
        index.into_bytes(),
        false,
    )
    .await
    .unwrap();
    put(
        source,
        &format!("apps/acme/shop/_assets/content/{content_digest}"),
        content,
        false,
    )
    .await
    .unwrap();
    // Markers a deploy leaves: never copied.
    put(
        source,
        "apps/acme/shop/_assets/deploying/x",
        b"m".to_vec(),
        false,
    )
    .await
    .unwrap();
    put(
        source,
        "apps/acme/shop/v2/manifest",
        format!("wasmkeep-manifest 7\nprevious v1\nassets {index_digest}\n").into_bytes(),
        false,
    )
    .await
    .unwrap();
    put(source, "apps/acme/shop/current", b"v2 2 3\n".to_vec(), true)
        .await
        .unwrap();
    (index_digest, content_digest)
}
async fn restored_epoch(target: &Store) -> String {
    let recreated = optional(target, "apps/acme/shop/recreated").await.unwrap();
    let restored = optional(target, "apps/acme/shop/restored").await.unwrap();
    wasmkeep_server::blobs::epoch(recreated.as_deref(), restored.as_deref())
}

#[tokio::test]
async fn files_and_assets_come_back_under_the_new_epoch() {
    let f = Fixture::new().await;
    let epoch = fresh_epoch();
    put_file(
        &f.source,
        &epoch,
        &alice_ns("0"),
        "photos/a.jpg",
        b"jpeg",
        "image/jpeg",
    )
    .await;
    put_file(
        &f.source,
        &epoch,
        "_front/main/0",
        "logo.png",
        b"png",
        "image/png",
    )
    .await;
    // Another incarnation of alice (deleted after her copy), and an actor
    // the run holds no database for: neither comes back.
    put_file(
        &f.source,
        &epoch,
        &alice_ns("00000000deadbeef"),
        "old",
        b"old",
        "text/plain",
    )
    .await;
    let bob = format!("counter/{}/0", digest(b"bob"));
    put_file(&f.source, &epoch, &bob, "b", b"bob", "text/plain").await;
    // Cluster state that is never copied.
    put(
        &f.source,
        &format!("state/acme/shop/blob-sweeps/counter/{}/0", digest(b"alice")),
        b"wasmkeep-blob-sweep 1\nswept\n".to_vec(),
        false,
    )
    .await
    .unwrap();
    put(
        &f.source,
        "state/acme/shop/blob-usage",
        b"1".to_vec(),
        false,
    )
    .await
    .unwrap();
    let (index_digest, content_digest) = deploy_assets(&f.source).await;
    let id = f.create().await;
    verify_now(&f.dest, "", &id, None).await.unwrap();
    let run = load(&f.dest, "", &id).await.unwrap();
    assert_eq!(
        disk_actor(&run.actors[0]).unwrap()["blob_namespace"],
        json!(alice_ns("0"))
    );
    assert_eq!(run.apps[0]["blob_epoch"], json!(epoch));
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    restore::execute(
        &restore_args(&id, false),
        &f.dest,
        "",
        &target,
        "",
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();
    let new = restored_epoch(&target).await;
    assert_ne!(new, epoch);
    let root = format!("state/acme/shop/blobs/{new}");
    assert_eq!(
        file_at(&target, &format!("{root}/{}/photos/a.jpg", alice_ns("0"))).await,
        Some((b"jpeg".to_vec(), Some("image/jpeg".into())))
    );
    assert_eq!(
        file_at(&target, &format!("{root}/_front/main/0/logo.png")).await,
        Some((b"png".to_vec(), Some("image/png".into())))
    );
    let written: Vec<_> = list_bounded(&target, "state/acme/shop/")
        .await
        .unwrap()
        .into_keys()
        .collect();
    assert!(
        !written
            .iter()
            .any(|k| k.contains("deadbeef") || k.contains(&digest(b"bob"))),
        "{written:?}"
    );
    assert!(
        !written
            .iter()
            .any(|k| k.starts_with("blob-sweeps") || k == "blob-usage"),
        "{written:?}"
    );
    assert!(
        !written
            .iter()
            .any(|k| k.starts_with(&format!("blobs/{epoch}"))),
        "{written:?}"
    );
    assert_eq!(
        read(
            &target,
            &format!("apps/acme/shop/_assets/content/{content_digest}"),
            MAX
        )
        .await
        .unwrap(),
        b"<h1>hello</h1>"
    );
    assert!(
        optional(
            &target,
            &format!("apps/acme/shop/_assets/index/{index_digest}")
        )
        .await
        .unwrap()
        .is_some()
    );
    assert!(
        optional(&target, "apps/acme/shop/_assets/deploying/x")
            .await
            .unwrap()
            .is_none()
    );
    // Nor did the archive take any of it.
    for object in array(&run.apps[0], "objects").unwrap() {
        let k = text(object, "key").unwrap();
        assert!(!k.contains("deploying") && !k.contains("blob-"), "{k}");
    }
}

#[tokio::test]
async fn a_second_run_reads_no_unchanged_file_and_verify_needs_every_file() {
    use std::sync::atomic::Ordering;
    let f = Fixture::new().await;
    let epoch = fresh_epoch();
    put_file(&f.source, &epoch, &alice_ns("0"), "a", b"one", "text/plain").await;
    let readonly = Arc::new(ReadOnly {
        inner: f.source.clone(),
        gets: Default::default(),
        collect: Default::default(),
        collect_after: usize::MAX,
        fail_collect: false,
    });
    let source: Store = readonly.clone();
    create(&f.args(), &source, "", &f.dest, "").await.unwrap();
    let first = latest(&f.dest, "").await.unwrap().unwrap();
    // Count only GETs under blobs/ in the second run.
    let counting = Arc::new(CountBlobGets {
        inner: f.source.clone(),
        gets: Default::default(),
        oversized: false,
        listings: Default::default(),
        late_change: None,
    });
    let source: Store = counting.clone();
    create(&f.args(), &source, "", &f.dest, "").await.unwrap();
    assert_eq!(
        counting.gets.load(Ordering::SeqCst),
        0,
        "an unchanged file was read again"
    );
    let second = latest(&f.dest, "").await.unwrap().unwrap();
    assert_ne!(first, second);
    verify_now(&f.dest, "", &second, None).await.unwrap();
    f.dest
        .delete(&Key::from(format!("data/{}", digest(b"one"))))
        .await
        .unwrap();
    assert!(
        verify_now(&f.dest, "", &second, None).await.is_err(),
        "verify passed without the file's object"
    );
}

#[tokio::test]
async fn a_large_file_goes_through_the_spool() {
    let f = Fixture::new().await;
    let epoch = fresh_epoch();
    let big: Vec<u8> = (0..20u32 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
    put_file(
        &f.source,
        &epoch,
        &alice_ns("0"),
        "big.bin",
        &big,
        "application/octet-stream",
    )
    .await;
    let id = f.create().await;
    let stored = read(&f.dest, &format!("data/{}", digest(&big)), MAX)
        .await
        .unwrap();
    assert_eq!(stored.len(), big.len());
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    restore::execute(
        &restore_args(&id, false),
        &f.dest,
        "",
        &target,
        "",
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();
    let new = restored_epoch(&target).await;
    let (bytes, _) = file_at(
        &target,
        &format!("state/acme/shop/blobs/{new}/{}/big.bin", alice_ns("0")),
    )
    .await
    .unwrap();
    assert_eq!(digest(&bytes), digest(&big));
}

#[tokio::test]
async fn prune_keeps_a_named_file_and_drops_an_unnamed_one() {
    let f = Fixture::new().await;
    let epoch = fresh_epoch();
    put_file(
        &f.source,
        &epoch,
        &alice_ns("0"),
        "kept",
        b"kept",
        "text/plain",
    )
    .await;
    let first = f.create().await;
    f.source
        .delete(
            &Key::parse(format!(
                "state/acme/shop/blobs/{epoch}/{}/kept",
                alice_ns("0")
            ))
            .unwrap(),
        )
        .await
        .unwrap();
    put_file(
        &f.source,
        &epoch,
        &alice_ns("0"),
        "new",
        b"new",
        "text/plain",
    )
    .await;
    let second = f.create().await;
    // Keep latest (the second run) only: `kept` is named by no kept run.
    prune::execute(&f.dest, "", 0, prune_time()).await.unwrap();
    assert!(load(&f.dest, "", &first).await.is_err());
    assert!(
        optional(&f.dest, &format!("data/{}", digest(b"new")))
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        optional(&f.dest, &format!("data/{}", digest(b"kept")))
            .await
            .unwrap()
            .is_none()
    );
    verify_now(&f.dest, "", &second, None).await.unwrap();
}

#[tokio::test]
async fn an_in_place_restore_moves_files_to_a_new_epoch() {
    let f = Fixture::new().await;
    let epoch = fresh_epoch();
    put_file(
        &f.source,
        &epoch,
        &alice_ns("0"),
        "a",
        b"before",
        "text/plain",
    )
    .await;
    let id = f.create().await;
    put_file(
        &f.source,
        &epoch,
        &alice_ns("0"),
        "a",
        b"after",
        "text/plain",
    )
    .await;
    restore::execute(
        &restore_args(&id, true),
        &f.dest,
        "",
        &f.source,
        "",
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();
    let new = restored_epoch(&f.source).await;
    assert_ne!(new, epoch);
    assert_eq!(
        file_at(
            &f.source,
            &format!("state/acme/shop/blobs/{new}/{}/a", alice_ns("0"))
        )
        .await
        .map(|f| f.0),
        Some(b"before".to_vec())
    );
    // An upload through a link issued before the restore names the old
    // epoch: it lands there, and nothing reads it.
    put_file(
        &f.source,
        &epoch,
        &alice_ns("0"),
        "late",
        b"late",
        "text/plain",
    )
    .await;
    assert!(
        file_at(
            &f.source,
            &format!("state/acme/shop/blobs/{new}/{}/late", alice_ns("0"))
        )
        .await
        .is_none()
    );
    // The undo run copied the files the restore replaced.
    let labels = list_bounded(&f.dest, "before-restore/").await.unwrap();
    let undo = String::from_utf8(
        read(
            &f.dest,
            labels.values().next().unwrap().location.as_ref(),
            MAX,
        )
        .await
        .unwrap(),
    )
    .unwrap();
    assert!(
        optional(&f.dest, &format!("data/{}", digest(b"after")))
            .await
            .unwrap()
            .is_some(),
        "undo run {undo} lacks the replaced file"
    );
}

/// Counts GETs of files (`blobs/`) and passes everything to `inner`.
#[derive(Debug)]
struct CountBlobGets {
    inner: Store,
    gets: std::sync::atomic::AtomicUsize,
    late_change: Option<(Store, String, Arc<std::sync::atomic::AtomicBool>)>,
    oversized: bool,
    listings: std::sync::atomic::AtomicUsize,
}
impl std::fmt::Display for CountBlobGets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("counting source")
    }
}
#[async_trait::async_trait]
impl ObjectStore for CountBlobGets {
    async fn put_opts(
        &self,
        p: &Key,
        b: object_store::PutPayload,
        o: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(p, b, o).await
    }
    async fn put_multipart_opts(
        &self,
        p: &Key,
        o: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(
        &self,
        p: &Key,
        o: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if p.as_ref().contains("/blobs/") && !o.head {
            self.gets.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        self.inner.get_opts(p, o).await
    }
    fn list(
        &self,
        prefix: Option<&Key>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        if self.oversized {
            return self
                .inner
                .list(prefix)
                .map_ok(|mut meta| {
                    if meta.location.as_ref().ends_with("/too-big") {
                        meta.size = wasmkeep_server::blobs::MAX_FILE_CEILING + 1;
                    }
                    meta
                })
                .boxed();
        }
        if prefix.is_some_and(|p| p.as_ref().contains("/blobs/"))
            // The size check comes first. Change the file at the copy listing.
            && self.listings.fetch_add(1, std::sync::atomic::Ordering::SeqCst) > 0
            && let Some((archive, copied, changed)) = self.late_change.clone()
        {
            let inner = self.inner.clone();
            let prefix = prefix.cloned();
            return futures_util::stream::once(async move {
                // The actor's snapshot is already in the archive. No sleep
                // or race with a scheduler decides which bytes are backed up.
                assert!(archive.head(&Key::from(copied)).await.is_ok());
                put_file(
                    &inner,
                    &fresh_epoch(),
                    &alice_ns("0"),
                    "value",
                    b"2",
                    "text/plain",
                )
                .await;
                changed.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok::<_, object_store::Error>(inner.list(prefix.as_ref()))
            })
            .try_flatten()
            .boxed();
        }
        self.inner.list(prefix)
    }
    fn delete_stream(
        &self,
        s: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        self.inner.delete_stream(s)
    }
    async fn list_with_delimiter(
        &self,
        p: Option<&Key>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(
        &self,
        a: &Key,
        b: &Key,
        o: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(a, b, o).await
    }
}

#[test]
fn missing_file_manifest_warning_is_specific_to_blob_imports() {
    assert!(restore::missing_files_warning(true, &json!({})).is_some());
    assert!(restore::missing_files_warning(false, &json!({})).is_none());
    assert!(restore::missing_files_warning(true, &json!({"files": []})).is_none());
}

#[tokio::test]
async fn file_changed_after_actor_copy_restores_newer_than_its_row() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let f = Fixture::new().await;
    put_file(
        &f.source,
        &fresh_epoch(),
        &alice_ns("0"),
        "value",
        b"1",
        "text/plain",
    )
    .await;
    let objects = history::list_objects(&f.source, "state/acme/shop/actors/counter/alice/")
        .await
        .unwrap();
    let snapshot = f
        .source
        .get(&objects.values().next().unwrap().location)
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let changed = Arc::new(AtomicBool::new(false));
    let source: Store = Arc::new(CountBlobGets {
        inner: f.source.clone(),
        gets: Default::default(),
        oversized: false,
        listings: Default::default(),
        late_change: Some((
            f.dest.clone(),
            format!("data/{}", digest(&snapshot)),
            changed.clone(),
        )),
    });
    create(&f.args(), &source, "", &f.dest, "").await.unwrap();
    assert!(changed.load(Ordering::SeqCst));
    let id = latest(&f.dest, "").await.unwrap().unwrap();
    verify_now(&f.dest, "", &id, None).await.unwrap();
    let run = load(&f.dest, "", &id).await.unwrap();
    assert!(array(&run.complete, "failed").unwrap().is_empty());
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    restore::execute(
        &restore_args(&id, false),
        &f.dest,
        "",
        &target,
        "",
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();
    let db = f._dir.path().join("restored.db");
    history::replay(&target, "state/acme/shop/actors/counter/alice/", &db, MAX)
        .await
        .unwrap();
    let conn = rusqlite::Connection::open(db).unwrap();
    let row: i64 = conn
        .query_row("SELECT n FROM counts", [], |r| r.get(0))
        .unwrap();
    assert_eq!(row, 1);
    let epoch = restored_epoch(&target).await;
    assert_eq!(
        file_at(
            &target,
            &format!("state/acme/shop/blobs/{epoch}/{}/value", alice_ns("0"))
        )
        .await,
        Some((b"2".to_vec(), Some("text/plain".into())))
    );
}

#[tokio::test]
async fn legacy_backup_with_blob_imports_restores_successfully() {
    const CHILD: &str = "WASMKEEP_TEST_LEGACY_BLOB_FRONT";
    if std::env::var_os(CHILD).is_none() {
        for front in ["false", "true"] {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "backup::tests::legacy_backup_with_blob_imports_restores_successfully",
                    "--nocapture",
                ])
                .env(CHILD, front)
                .output()
                .unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                output.status.success(),
                "{}\n{stderr}",
                String::from_utf8_lossy(&output.stdout)
            );
            assert_eq!(
                stderr
                    .lines()
                    .filter(|line| line.starts_with("warning:"))
                    .count(),
                1,
                "{stderr}"
            );
        }
        return;
    }
    let front = std::env::var(CHILD).unwrap() == "true";
    let f = Fixture::new().await;
    let wasm = wat::parse_str(
        r#"(component
            (import "wasmkeep:actor/blobs@0.2.0" (instance)))"#,
    )
    .unwrap();
    let class = if front { "_front" } else { "counter" };
    let line = if front {
        format!("front main {}", digest(&wasm))
    } else {
        format!("class counter {}", digest(&wasm))
    };
    put(
        &f.source,
        "apps/acme/shop/v1/manifest",
        format!("wasmkeep-manifest 3\n{line}\n").into_bytes(),
        true,
    )
    .await
    .unwrap();
    put(
        &f.source,
        &format!("apps/acme/shop/v1/{class}.wasm"),
        wasm,
        false,
    )
    .await
    .unwrap();
    let id = f.create().await;
    let app = archive_before_files(&f, &id).await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    let imported = restore::imports_blobs(
        &f.dest,
        "",
        &app,
        "apps/acme/shop/",
        &target,
        "apps/acme/shop",
        DeployChoice::Backup,
    )
    .await
    .unwrap();
    assert!(imported);
    assert_eq!(
        restore::missing_files_warning(imported, &app)
            .unwrap()
            .lines()
            .count(),
        1
    );
    restore::execute(
        &restore_args(&id, false),
        &f.dest,
        "",
        &target,
        "",
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();
    assert!(
        restore::imports_blobs(
            &f.dest,
            "",
            &app,
            "apps/acme/shop/",
            &target,
            "apps/acme/shop",
            DeployChoice::Keep
        )
        .await
        .unwrap()
    );
}

// ADR 0043, section 3, "A restore": the upgrade floor in a backup, and the
// gate a whole-app restore goes through.

use wasmkeep_cluster::app_format::floor::{self as upgrade_floor, Minor};

const FLOOR_KEY: &str = "formats/acme/shop/floor";
/// Below the oldest floor this version takes over.
const EIGHTEEN: Minor = Minor {
    major: 0,
    minor: 18,
};
const NINETEEN: Minor = upgrade_floor::OLDEST;
const TWENTY: Minor = Minor {
    major: 0,
    minor: 20,
};

pub(super) async fn set_floor(store: &Store, floor: Minor) {
    put(store, FLOOR_KEY, upgrade_floor::encode(floor), true)
        .await
        .unwrap();
}

/// As an app that was never finalized.
async fn no_floor(store: &Store) {
    store.delete(&Key::from(FLOOR_KEY)).await.unwrap();
}

async fn floor_at(store: &Store) -> Option<Minor> {
    upgrade_floor::decode(optional(store, FLOOR_KEY).await.unwrap().as_deref()).unwrap()
}

/// The fixture's app on a version with `spread` (manifest format 8) that
/// keeps the first version, as a deploy leaves it.
async fn deploy_format_8(source: &Store) {
    let wasm = b"not read by a backup".to_vec();
    let manifest = format!(
        "wasmkeep-manifest 8\nclass counter {}\nprevious v1\nspread counter on\n",
        digest(&wasm)
    );
    assert_eq!(
        wasmkeep_server::apps::Manifest::parse(&manifest)
            .unwrap()
            .format_number(),
        8
    );
    put(source, "apps/acme/shop/v8/counter.wasm", wasm, false)
        .await
        .unwrap();
    put(
        source,
        "apps/acme/shop/v8/manifest",
        manifest.into_bytes(),
        false,
    )
    .await
    .unwrap();
    put(source, "apps/acme/shop/current", b"v8 2 3\n".to_vec(), true)
        .await
        .unwrap();
}

/// A live node of another app under the prefix, on `version`.
async fn live_neighbour(store: &Store, version: &str) {
    let stamp = now_ms().unwrap() / 1000 * 1000;
    let body = format!(
        "wasmkeep-node 3\nlive test\n{stamp}\nold\nhttp://127.0.0.1:9\n{version}\nacme/blog\n"
    );
    put(store, "nodes/old", body.into_bytes(), true)
        .await
        .unwrap();
}

async fn restore_as(
    f: &Fixture,
    id: &str,
    target: &Store,
    in_place: bool,
    writer: Option<Minor>,
) -> anyhow::Result<()> {
    let mut args = restore_args(id, in_place);
    args.writer = writer;
    restore::execute(&args, &f.dest, "", target, "", std::time::Duration::ZERO).await
}

/// This machine's clock, which is the bucket's in most tests.
fn this_clock() -> u64 {
    u64::try_from(now_ms().unwrap()).unwrap()
}

async fn keys_of(store: &Store) -> Vec<String> {
    list_bounded(store, "").await.unwrap().into_keys().collect()
}

/// Every run says which version of `wasmkeep` wrote it, in its `complete`, which
/// `root` and `latest` name by digest. It is information: a run without it, or
/// with something else there, is read as any other, and nothing of it is printed.
#[tokio::test]
async fn a_run_says_which_version_wrote_it() {
    let f = Fixture::new().await;
    no_floor(&f.source).await;
    let plain = f.create().await;
    set_floor(&f.source, EIGHTEEN).await;
    let floor = f.create().await;
    let says = format!("written by {}", wasmkeep_cluster::VERSION);
    for (id, format) in [(&plain, 1), (&floor, 2)] {
        let run = load(&f.dest, "", id).await.unwrap();
        assert_eq!(run.complete["format"], format);
        assert_eq!(run.complete["written_by"], wasmkeep_cluster::VERSION);
        assert_eq!(written_by(&run.complete), says);
    }

    let whole = load(&f.dest, "", &floor).await.unwrap().complete;
    for (value, says) in [
        (None, "written by a version before 0.19"),
        (Some(json!("0.19.0")), "written by 0.19.0"),
        (Some(json!("1.20.3-rc.1+b5")), "written by 1.20.3-rc.1+b5"),
        (
            Some(json!("0.19")),
            "written by a version that is not known",
        ),
        (Some(json!("")), "written by a version that is not known"),
        (Some(json!(19)), "written by a version that is not known"),
        (Some(json!(null)), "written by a version that is not known"),
        (
            Some(json!("0.19.0\u{1b}[2J")),
            "written by a version that is not known",
        ),
        (
            Some(json!(format!("0.19.{}", "0".repeat(100)))),
            "written by a version that is not known",
        ),
    ] {
        let mut complete = whole.clone();
        match value {
            Some(value) => complete["written_by"] = value,
            None => drop(complete.as_object_mut().unwrap().remove("written_by")),
        }
        assert_eq!(written_by(&complete), says);
        let hash = json_put(&f.dest, &format!("runs/{floor}/complete"), &complete, true)
            .await
            .unwrap();
        let root = json!({"run":floor,"sha256":hash});
        for path in [format!("runs/{floor}/root"), "latest".to_owned()] {
            json_put(&f.dest, &path, &root, true).await.unwrap();
        }
        verify_now(&f.dest, "", &floor, None).await.unwrap();
        // The next run is made on top of it.
        f.create().await;
    }
}

/// `verify` says who wrote a run also when it refuses it: of a part that is
/// damaged, and of a format it does not know. Of a run whose `complete` is not
/// what its root names, or that has none, it says nothing.
#[tokio::test]
async fn who_wrote_a_run_is_known_though_it_is_refused() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let run = load(&f.dest, "", &id).await.unwrap();
    let says = Some(format!("written by {}", wasmkeep_cluster::VERSION));
    let chunk = text(&run.complete["chunks"][0], "key").unwrap().to_owned();
    put(&f.dest, &chunk, b"[]".to_vec(), true).await.unwrap();
    assert!(verify_now(&f.dest, "", &id, None).await.is_err());
    assert_eq!(writer_of(&f.dest, "", &id).await, says);

    let write = async |complete: &Value| {
        let at = format!("runs/{id}/complete");
        json_put(&f.dest, &at, complete, true).await.unwrap()
    };
    let mut later = run.complete.clone();
    later["format"] = json!(5);
    let hash = write(&later).await;
    // Not yet what the root names.
    assert_eq!(writer_of(&f.dest, "", &id).await, None);
    let root = json!({"run":id,"sha256":hash});
    let at = format!("runs/{id}/root");
    json_put(&f.dest, &at, &root, true).await.unwrap();
    assert!(verify_now(&f.dest, "", &id, None).await.is_err());
    assert_eq!(writer_of(&f.dest, "", &id).await, says);

    f.dest.delete(&Key::from(at)).await.unwrap();
    assert_eq!(writer_of(&f.dest, "", &id).await, None);
    assert_eq!(writer_of(&f.dest, "", "../other").await, None);
}

/// A run carries the floor of an app that has one, and only then is format
/// 2: a `wasmkeep` of 0.8 reads every other run, and refuses this one
/// instead of restoring the app without its floor.
#[tokio::test]
async fn a_run_with_a_floor_is_format_2_and_one_without_stays_format_1() {
    let f = Fixture::new().await;
    no_floor(&f.source).await;
    let plain = f.create().await;
    let run = load(&f.dest, "", &plain).await.unwrap();
    assert_eq!(run.complete["format"], 1);
    assert!(run.apps[0].get("floor").is_none());

    set_floor(&f.source, EIGHTEEN).await;
    let id = f.create().await;
    verify_now(&f.dest, "", &id, None).await.unwrap();
    verify_now(&f.dest, "", &plain, None).await.unwrap();
    let run = load(&f.dest, "", &id).await.unwrap();
    assert_eq!(run.complete["format"], 2);
    assert_eq!(run.apps[0]["floor"], "0.18");
    assert_eq!(archived_floor(&run.apps[0]).unwrap(), Some(EIGHTEEN));

    // The number and the field go together: neither is read without the
    // other, whatever the digests say.
    let root_key = format!("runs/{id}/root");
    let root: Value =
        serde_json::from_slice(&read(&f.dest, &root_key, META_MAX).await.unwrap()).unwrap();
    let mut as_one = run.complete.clone();
    as_one["format"] = json!(1);
    let hash = json_put(&f.dest, &format!("runs/{id}/complete"), &as_one, true)
        .await
        .unwrap();
    let mut edited = root.clone();
    edited["sha256"] = json!(hash);
    json_put(&f.dest, &root_key, &edited, true).await.unwrap();
    let refused = load(&f.dest, "", &id).await.map(drop).unwrap_err();
    assert!(
        format!("{refused:#}").contains("unknown or inconsistent backup format"),
        "{refused:#}"
    );
    for (value, refused) in [
        (json!("0.9"), false),
        (json!("0.09"), true),
        (json!("0.9.0"), true),
        (json!(9), true),
        (Value::Null, false),
    ] {
        assert_eq!(archived_floor(&json!({ "floor": value })).is_err(), refused);
    }

    json_put(&f.dest, &format!("runs/{id}/complete"), &run.complete, true)
        .await
        .unwrap();
    json_put(&f.dest, &root_key, &root, true).await.unwrap();
    load(&f.dest, "", &id).await.unwrap();

    // An unreadable record is not archived as "no floor".
    put(
        &f.source,
        FLOOR_KEY,
        b"wasmkeep-floor 2\n1\n".to_vec(),
        true,
    )
    .await
    .unwrap();
    let e = create(&f.args(), &f.source, "", &f.dest, "")
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("unreadable"), "{e:#}");
}

/// The floor is written before the app's state and deploy: a restore that
/// fails later has left the floor, and its retry writes it once.
#[tokio::test]
async fn the_restored_floor_precedes_the_apps_state_and_deploy() {
    let f = Fixture::new().await;
    set_floor(&f.source, NINETEEN).await;
    deploy_format_8(&f.source).await;
    let id = f.create().await;
    for fail in 1..200 {
        let inner: Store = Arc::new(object_store::memory::InMemory::new());
        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let failing: Store = Arc::new(FailMutation {
            inner: Arc::clone(&inner),
            count: Arc::clone(&count),
            fail,
            lost: false,
            stray: false,
        });
        let done = restore_as(&f, &id, &failing, false, Some(NINETEEN)).await;
        let keys = keys_of(&inner).await;
        let app_written = keys.iter().any(|k| {
            k.starts_with("state/") || k == "apps/acme/shop/current" || k.contains("/v8/")
        });
        assert!(
            !app_written || floor_at(&inner).await == Some(NINETEEN),
            "mutation {fail}: {keys:?}"
        );
        if done.is_ok() {
            assert_eq!(floor_at(&inner).await, Some(NINETEEN));
            return;
        }
        // Only its unlock failed: the restore is done.
        if app_written
            && optional(&inner, "apps/acme/shop/restoring")
                .await
                .unwrap()
                .is_none()
        {
            continue;
        }
        // The retry goes through, on the floor it finds or creates.
        restore_as(&f, &id, &inner, false, Some(NINETEEN))
            .await
            .unwrap();
        assert_eq!(floor_at(&inner).await, Some(NINETEEN));
    }
    panic!("the restore never ran out of mutations");
}

/// The floor is the app's own: beside live nodes of 0.18 under the target
/// prefix that serve another app, it is raised all the same (as `finalize`
/// raises it), and the restore names them: they cannot serve this app.
#[tokio::test]
async fn restore_beside_older_nodes_of_another_app_raises_the_floor_and_names_them() {
    let f = Fixture::new().await;
    set_floor(&f.source, NINETEEN).await;
    deploy_format_8(&f.source).await;
    let id = f.create().await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    live_neighbour(&target, "0.18.6").await;
    let check = wasmkeep_server::apps::AppRef::new(Arc::clone(&target), "", "acme", "shop")
        .as_version(NINETEEN)
        .check_restore(Some(NINETEEN), &[], false, this_clock())
        .await
        .unwrap();
    assert_eq!(check.raise, Some(NINETEEN));
    assert_eq!(check.shut_out, ["old (acme/blog, 0.18.6)"]);
    assert_eq!(check.left_behind, None);
    assert_eq!(
        keys_of(&target).await,
        ["nodes/old"],
        "the check reads only"
    );
    restore_as(&f, &id, &target, false, Some(NINETEEN))
        .await
        .unwrap();
    assert_eq!(floor_at(&target).await, Some(NINETEEN));
    assert!(
        read(&target, "apps/acme/shop/v8/manifest", MAX)
            .await
            .unwrap()
            .starts_with(b"wasmkeep-manifest 8\n")
    );
}

/// `--deploy keep` installs no version, and the floor still goes with the
/// state: raised to the backup's, and refused from a `wasmkeep` below it.
#[tokio::test]
async fn restore_with_deploy_keep_still_carries_the_floor() {
    let f = Fixture::new().await;
    set_floor(&f.source, NINETEEN).await;
    deploy_format_8(&f.source).await;
    let id = f.create().await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    put(
        &target,
        "apps/acme/shop/current",
        b"v1 1 3\n".to_vec(),
        false,
    )
    .await
    .unwrap();
    let keep = async |writer| {
        let mut args = restore_args(&id, false);
        args.writer = Some(writer);
        args.deploy = Some(DeployChoice::Keep);
        restore::execute(&args, &f.dest, "", &target, "", std::time::Duration::ZERO).await
    };
    let e = keep(upgrade_floor::ABSENT).await.unwrap_err();
    let text = format!("{e:#}");
    assert!(
        text.contains("older than the app in the backup")
            && text.contains("finalized at 0.19 and this is 0.8"),
        "{text}"
    );
    assert_eq!(keys_of(&target).await, ["apps/acme/shop/current"]);
    // A kept version must be readable before the restore can proceed.
    put(
        &target,
        "apps/acme/shop/v1/manifest",
        b"wasmkeep-manifest 1\n".to_vec(),
        false,
    )
    .await
    .unwrap();
    keep(NINETEEN).await.unwrap();
    assert_eq!(floor_at(&target).await, Some(NINETEEN));
    assert_eq!(
        read(&target, "apps/acme/shop/current", MAX).await.unwrap(),
        b"v1 1 3\n",
        "the target's deploy is kept"
    );
    assert!(
        optional(&target, "apps/acme/shop/v8/manifest")
            .await
            .unwrap()
            .is_none()
    );
}

/// A restore in place that has to raise the floor lists the app's
/// registered nodes first, as `finalize` does. An older one whose lease
/// was never released nor fenced is not stopped for sure: refused, naming
/// it, before the undo backup or any other write. Released, the restore
/// goes on, and the floor is raised.
#[tokio::test]
async fn an_in_place_raise_beside_an_older_node_not_stopped_for_sure_is_refused_first() {
    use wasmkeep_cluster::node_lease::NodeState;
    let f = Fixture::new().await;
    set_floor(&f.source, TWENTY).await;
    let id = f.create().await;
    // Another prefix that holds the app, never finalized.
    let other = Fixture::new().await;
    set_floor(&other.source, NINETEEN).await;
    let stale = u64::try_from(now_ms().unwrap()).unwrap() - 3_600_000;
    put(
        &other.source,
        "nodes/n1",
        app_node_lease("n1", NodeState::Live, stale),
        true,
    )
    .await
    .unwrap();
    let before = keys_of(&other.source).await;
    let archive_before = keys_of(&f.dest).await;
    let e = restore_as(&f, &id, &other.source, true, Some(TWENTY))
        .await
        .unwrap_err();
    let text = format!("{e:#}");
    assert!(
        text.contains("would raise the app's upgrade floor to 0.20")
            && text.contains("n1 (0.0.0)")
            && text.contains("cluster fence"),
        "{text}"
    );
    assert_eq!(keys_of(&other.source).await, before, "nothing written");
    assert_eq!(floor_at(&other.source).await, Some(NINETEEN));
    // The archive got its pin, and no undo run.
    let added: Vec<String> = keys_of(&f.dest)
        .await
        .into_iter()
        .filter(|k| !archive_before.contains(k))
        .collect();
    assert!(added.iter().all(|k| !k.starts_with("runs/")), "{added:?}");

    put(
        &other.source,
        "nodes/n1",
        app_node_lease("n1", NodeState::Released, stale),
        true,
    )
    .await
    .unwrap();
    let check = wasmkeep_server::apps::AppRef::new(Arc::clone(&other.source), "", "acme", "shop")
        .as_version(TWENTY)
        .check_restore(Some(TWENTY), &[], false, this_clock())
        .await
        .unwrap();
    assert_eq!(check.left_behind.as_deref(), Some("n1 (0.0.0)"));
    restore_as(&f, &id, &other.source, true, Some(TWENTY))
        .await
        .unwrap();
    assert_eq!(floor_at(&other.source).await, Some(TWENTY));
    // The undo run was made before the floor was raised: it carries 0.19.
    let undo = list_bounded(&f.dest, "before-restore/").await.unwrap();
    let undo = read(
        &f.dest,
        undo.values().next().unwrap().location.as_ref(),
        MAX,
    )
    .await
    .unwrap();
    let undo = load(&f.dest, "", std::str::from_utf8(&undo).unwrap())
        .await
        .unwrap();
    assert_eq!(undo.complete["format"], 2);
}

/// A rerun after the listing failed finds the floor written, and lists
/// again: it does not go on beside the older node.
#[tokio::test]
async fn a_rerun_lists_the_older_nodes_again_although_the_floor_is_written() {
    use wasmkeep_cluster::node_lease::NodeState;
    let f = Fixture::new().await;
    set_floor(&f.source, NINETEEN).await;
    let id = f.create().await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    // The floor as an earlier run left it, and an older node of the app
    // that is not stopped for sure.
    set_floor(&target, NINETEEN).await;
    let stale = u64::try_from(now_ms().unwrap()).unwrap() - 3_600_000;
    put(
        &target,
        "nodes/n1",
        node_lease_of("acme/shop", "n1", NodeState::Fenced, stale + 3_600_000),
        true,
    )
    .await
    .unwrap();
    let e = restore_as(&f, &id, &target, false, Some(NINETEEN))
        .await
        .unwrap_err();
    let text = format!("{e:#}");
    assert!(
        text.contains("upgrade floor is 0.19")
            && text.contains("n1 (0.0.0)")
            && text.contains("cluster fence"),
        "{text}"
    );
    assert!(
        !keys_of(&target)
            .await
            .iter()
            .any(|k| k.starts_with("state/") || k == "apps/acme/shop/current"),
        "nothing of the app written"
    );
    // Fenced for long enough: stopped for sure, and the same operation
    // goes on.
    put(
        &target,
        "nodes/n1",
        node_lease_of("acme/shop", "n1", NodeState::Fenced, stale),
        true,
    )
    .await
    .unwrap();
    restore_as(&f, &id, &target, false, Some(NINETEEN))
        .await
        .unwrap();
    assert_eq!(floor_at(&target).await, Some(NINETEEN));
}

/// An in-place restore of a run without a floor into an app that has one
/// since: the floor stays, and the undo run it makes first carries it, so
/// that run is format 2 and becomes the archive's latest.
#[tokio::test]
async fn an_in_place_restore_into_a_finalized_app_writes_a_format_2_undo_run() {
    let f = Fixture::new().await;
    no_floor(&f.source).await;
    let id = f.create().await;
    assert_eq!(load(&f.dest, "", &id).await.unwrap().complete["format"], 1);
    set_floor(&f.source, NINETEEN).await;
    restore_as(&f, &id, &f.source, true, Some(NINETEEN))
        .await
        .unwrap();
    assert_eq!(floor_at(&f.source).await, Some(NINETEEN));
    let newest = latest(&f.dest, "").await.unwrap().unwrap();
    assert_ne!(newest, id);
    let undo = load(&f.dest, "", &newest).await.unwrap();
    assert_eq!(undo.complete["format"], 2);
    assert_eq!(archived_floor(&undo.apps[0]).unwrap(), Some(NINETEEN));
}

/// The floor is only ever raised: a restore where one exists keeps the
/// higher of the target's and the backup's.
#[tokio::test]
async fn a_restore_where_a_floor_exists_keeps_the_higher_floor() {
    let f = Fixture::new().await;
    set_floor(&f.source, NINETEEN).await;
    let id = f.create().await;

    // In place, in the prefix the backup was made from: the floor has
    // since been raised, and stays.
    set_floor(&f.source, TWENTY).await;
    let e = restore_as(&f, &id, &f.source, true, Some(NINETEEN))
        .await
        .unwrap_err();
    assert!(
        format!("{e:#}").contains("older than the cluster"),
        "a `wasmkeep` below the target's floor: {e:#}"
    );
    assert_eq!(floor_at(&f.source).await, Some(TWENTY));
    restore_as(&f, &id, &f.source, true, Some(TWENTY))
        .await
        .unwrap();
    assert_eq!(floor_at(&f.source).await, Some(TWENTY));

    // The target's floor is the backup's already: nothing to write, so a
    // live node of 0.18 serving another app there does not matter.
    let same: Store = Arc::new(object_store::memory::InMemory::new());
    set_floor(&same, NINETEEN).await;
    live_neighbour(&same, "0.18.6").await;
    let before = same.head(&Key::from(FLOOR_KEY)).await.unwrap().e_tag;
    restore_as(&f, &id, &same, false, Some(NINETEEN))
        .await
        .unwrap();
    assert_eq!(
        same.head(&Key::from(FLOOR_KEY)).await.unwrap().e_tag,
        before,
        "the record was not written again"
    );

    // The target's floor is lower: raised to the backup's.
    let lower: Store = Arc::new(object_store::memory::InMemory::new());
    set_floor(&lower, upgrade_floor::ABSENT).await;
    restore_as(&f, &id, &lower, false, Some(NINETEEN))
        .await
        .unwrap();
    assert_eq!(floor_at(&lower).await, Some(NINETEEN));

    // An unreadable floor in the target: nothing is written.
    let unreadable: Store = Arc::new(object_store::memory::InMemory::new());
    put(&unreadable, FLOOR_KEY, b"9\n".to_vec(), false)
        .await
        .unwrap();
    let e = restore_as(&f, &id, &unreadable, false, Some(NINETEEN))
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("unreadable"), "{e:#}");
    assert_eq!(keys_of(&unreadable).await, [FLOOR_KEY]);
}

const GENERATION_FLOOR_KEY: &str = "state/acme/shop/generation-floor";

async fn generation_floor_at(
    store: &Store,
) -> Option<wasmkeep_cluster::generation_floor::GenerationFloor> {
    optional(store, GENERATION_FLOOR_KEY)
        .await
        .unwrap()
        .map(|body| wasmkeep_cluster::generation_floor::decode(Some(&body)).unwrap())
}

/// ADR 0045, section 3: a restore
/// in place writes one generation floor, the highest generation collected
/// plus one, with `markers none`, and no marker; a second restore in place
/// with no acquisition between reads the first one's floor and keeps it.
#[tokio::test]
async fn a_restore_in_place_writes_the_generation_floor_and_no_marker() {
    use wasmkeep_cluster::generation_floor::{GenerationFloor, Markers};
    let f = Fixture::new().await;
    set_floor(&f.source, NINETEEN).await;
    let id = f.create().await;
    // A marker left by a restore before the floor: the only carrier of an
    // absent actor's seed.
    put(
        &f.source,
        "state/acme/shop/leases/counter/absent",
        b"wasmkeep-lease 2\n42\n".to_vec(),
        false,
    )
    .await
    .unwrap();
    restore_as(&f, &id, &f.source, true, Some(NINETEEN))
        .await
        .unwrap();
    assert_eq!(
        generation_floor_at(&f.source).await,
        Some(GenerationFloor {
            generation: 43,
            markers: Markers::None
        })
    );
    assert!(
        list_bounded(&f.source, "state/acme/shop/leases/")
            .await
            .unwrap()
            .is_empty(),
        "no marker"
    );
    // Again, nothing acquired between: the floor is read and kept above.
    restore_as(&f, &id, &f.source, true, Some(NINETEEN))
        .await
        .unwrap();
    assert_eq!(
        generation_floor_at(&f.source).await,
        Some(GenerationFloor {
            generation: 44,
            markers: Markers::None
        })
    );
    // An unreadable one stops the next restore before it clears anything.
    put(&f.source, GENERATION_FLOOR_KEY, b"junk".to_vec(), true)
        .await
        .unwrap();
    let e = restore_as(&f, &id, &f.source, true, Some(NINETEEN))
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains(GENERATION_FLOOR_KEY), "{e:#}");
    assert!(
        !list_bounded(&f.source, "state/acme/shop/actors/")
            .await
            .unwrap()
            .is_empty()
    );
}

/// Into another prefix that held nothing: the object carries the
/// plans' highest generation plus one, `markers none`.
#[tokio::test]
async fn a_restore_into_an_empty_target_writes_the_generation_floor() {
    use wasmkeep_cluster::generation_floor::{GenerationFloor, Markers};
    let f = Fixture::new().await;
    set_floor(&f.source, NINETEEN).await;
    let id = f.create().await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    restore_as(&f, &id, &target, false, Some(NINETEEN))
        .await
        .unwrap();
    assert_eq!(floor_at(&target).await, Some(NINETEEN));
    assert_eq!(
        generation_floor_at(&target).await,
        Some(GenerationFloor {
            generation: 2,
            markers: Markers::None
        }),
        "alice's plan carries generation 1"
    );
    assert!(
        list_bounded(&target, "state/acme/shop/leases/")
            .await
            .unwrap()
            .is_empty()
    );
}

/// A node registered for acme/shop, stopped (its lease released long
/// ago; of 0.18): the app is not new to a
/// restore.
async fn registered_stopped(store: &Store) {
    put(
        store,
        "nodes/n9",
        b"wasmkeep-node 3\nreleased beef\n1000\nn9\nhttp://127.0.0.1:9\n0.18.6\nacme/shop\n\n\nserving\n\ntake restore\n"
            .to_vec(),
        true,
    )
    .await
    .unwrap();
}

/// The floors a backup from before 0.19 may carry (`None`: made by 0.8, or of
/// an app never finalized), and the oldest one this version takes over.
const ARCHIVED: [Option<Minor>; 5] = [
    None,
    Some(Minor { major: 0, minor: 9 }),
    Some(Minor {
        major: 0,
        minor: 17,
    }),
    Some(EIGHTEEN),
    Some(NINETEEN),
];

/// A run of the fixture's app on manifest format 8, whose floor was `archived`.
async fn archived_at(archived: Option<Minor>) -> (Fixture, String) {
    let f = Fixture::new().await;
    match archived {
        Some(floor) => set_floor(&f.source, floor).await,
        None => no_floor(&f.source).await,
    }
    deploy_format_8(&f.source).await;
    let id = f.create().await;
    assert_eq!(
        archived_floor(&load(&f.dest, "", &id).await.unwrap().apps[0]).unwrap(),
        archived
    );
    (f, id)
}

/// A backup of any age restores into an app that holds nothing, and the app
/// ends on a floor that a node of this version starts on: never below 0.19,
/// whatever floor the backup carries, the target has, or the nodes of other
/// apps run; and on the generation floor, without a marker.
#[tokio::test]
async fn a_backup_of_any_age_ends_on_the_floor_0_19_at_least() {
    use wasmkeep_cluster::generation_floor::Markers;
    for archived in ARCHIVED {
        let (f, id) = archived_at(archived).await;
        let old = archived != Some(NINETEEN);
        for (existing, neighbour, want) in [
            (None, None, if old { TWENTY } else { NINETEEN }),
            (Some(EIGHTEEN), None, if old { TWENTY } else { NINETEEN }),
            (Some(NINETEEN), None, NINETEEN),
            (Some(TWENTY), None, TWENTY),
            (None, Some("0.19.2"), NINETEEN),
            (None, Some("0.18.6"), NINETEEN),
            (None, Some("junk"), NINETEEN),
        ] {
            let case = format!("{archived:?} into {existing:?} beside {neighbour:?}");
            let target: Store = Arc::new(object_store::memory::InMemory::new());
            if let Some(floor) = existing {
                set_floor(&target, floor).await;
            }
            if let Some(version) = neighbour {
                live_neighbour(&target, version).await;
            }
            restore_as(&f, &id, &target, false, Some(TWENTY))
                .await
                .unwrap_or_else(|e| panic!("{case}: {e:#}"));
            assert_eq!(floor_at(&target).await, Some(want), "{case}");
            let generations = generation_floor_at(&target).await.unwrap();
            assert_eq!(generations.markers, Markers::None, "{case}");
            assert_eq!(generations.generation, 2, "{case}");
            assert!(
                list_bounded(&target, "state/acme/shop/leases/")
                    .await
                    .unwrap()
                    .is_empty(),
                "{case}"
            );
            assert_eq!(
                read(&target, "apps/acme/shop/current", MAX).await.unwrap(),
                b"v8 2 3\n",
                "{case}"
            );
        }
        // In place, over an app that is at 0.19: its floor stays.
        set_floor(&f.source, NINETEEN).await;
        restore_as(&f, &id, &f.source, true, Some(TWENTY))
            .await
            .unwrap();
        assert_eq!(floor_at(&f.source).await, Some(NINETEEN), "{archived:?}");
    }
}

/// The floor is there before anything of the app is: whichever write fails,
/// no state and no deploy is left under a floor below 0.19, and the same
/// restore run again goes through.
#[tokio::test]
async fn an_old_backup_raises_the_floor_before_it_writes_the_app() {
    for archived in [None, Some(EIGHTEEN)] {
        let (f, id) = archived_at(archived).await;
        let mut ended = false;
        for fail in 1..200 {
            let inner: Store = Arc::new(object_store::memory::InMemory::new());
            set_floor(&inner, EIGHTEEN).await;
            let failing: Store = Arc::new(FailMutation {
                inner: Arc::clone(&inner),
                count: Arc::default(),
                fail,
                lost: false,
                stray: false,
            });
            let done = restore_as(&f, &id, &failing, false, Some(TWENTY)).await;
            let keys = keys_of(&inner).await;
            let written = keys.iter().any(|k| {
                k.starts_with("state/") || k == "apps/acme/shop/current" || k.contains("/v8/")
            });
            assert!(
                !written || floor_at(&inner).await == Some(TWENTY),
                "{archived:?}, mutation {fail}: {keys:?}"
            );
            if done.is_ok() {
                ended = true;
                break;
            }
            let fenced = optional(&inner, "apps/acme/shop/restoring").await.unwrap();
            // Only its unlock failed: the restore is done.
            if written && fenced.is_none() {
                continue;
            }
            restore_as(&f, &id, &inner, false, Some(TWENTY))
                .await
                .unwrap_or_else(|e| panic!("{archived:?}, mutation {fail}: {e:#}"));
            assert_eq!(floor_at(&inner).await, Some(TWENTY));
        }
        assert!(ended, "the restore never ran out of mutations");
    }
}

/// An app below 0.19 that has actors in the bucket, or a registered node, is
/// not restored over, whatever the backup carries: refused before any write,
/// a lock or a journal included, naming the way out.
#[tokio::test]
async fn a_restore_over_an_app_below_0_19_is_refused_without_writes() {
    for archived in ARCHIVED {
        let (f, id) = archived_at(archived).await;
        for floor in [None, Some(EIGHTEEN)] {
            for (leases, state, in_place) in [
                (true, false, false),
                (true, false, true),
                (false, true, true),
                (true, true, true),
            ] {
                let target: Store = Arc::new(object_store::memory::InMemory::new());
                if let Some(floor) = floor {
                    set_floor(&target, floor).await;
                }
                if leases {
                    registered_stopped(&target).await;
                }
                if state {
                    let at = "state/acme/shop/owners/counter/alice";
                    put(&target, at, b"any".to_vec(), true).await.unwrap();
                }
                if in_place {
                    let current = b"v1 1 3\n".to_vec();
                    put(&target, "apps/acme/shop/current", current, true)
                        .await
                        .unwrap();
                }
                let before = keys_of(&target).await;
                let e = restore_as(&f, &id, &target, in_place, Some(TWENTY))
                    .await
                    .unwrap_err();
                let e = format!("{e:#}");
                assert!(
                    e.contains("takes over an app from 0.19 on")
                        && e.contains("wasmkeep cluster upgrade finalize")
                        && e.contains("another app or prefix"),
                    "{e}"
                );
                assert_eq!(keys_of(&target).await, before);
                assert_eq!(floor_at(&target).await, floor);
            }
        }
    }
}

/// ADR 0052, section 9: a whole-app restore refuses, before anything is
/// written, a component of the backup that imports a `wasmkeep:*`
/// interface this build does not link (one built for a newer `wasmkeep`),
/// whatever the target's nodes announce; a class or a front alike. A
/// component that imports only what this build links restores.
#[tokio::test]
async fn a_restore_refuses_a_component_importing_what_this_build_does_not_link() {
    for (class, line) in [("counter", "class counter"), ("_front", "front main")] {
        let f = Fixture::new().await;
        let wasm = wat::parse_str(
            r#"(component
                (import "wasmkeep:actor/storage@0.2.0" (instance))
                (import "wasmkeep:actor/storage-async@0.3.0" (instance)))"#,
        )
        .unwrap();
        put(
            &f.source,
            "apps/acme/shop/v1/manifest",
            format!("wasmkeep-manifest 3\n{line} {}\n", digest(&wasm)).into_bytes(),
            true,
        )
        .await
        .unwrap();
        put(
            &f.source,
            &format!("apps/acme/shop/v1/{class}.wasm"),
            wasm,
            false,
        )
        .await
        .unwrap();
        let id = f.create().await;
        let target: Store = Arc::new(object_store::memory::InMemory::new());
        let e = restore_as(&f, &id, &target, false, None).await.unwrap_err();
        let who = if class == "_front" {
            "the front".to_owned()
        } else {
            format!("class {class}")
        };
        assert!(
            format!("{e:#}").contains(&format!(
                "{who} imports `wasmkeep:actor/storage-async@0.3.0`, which this wasmkeep"
            )),
            "{e:#}"
        );
        assert_eq!(keys_of(&target).await, Vec::<String>::new());
    }
    // The same app with a component this build links: restored.
    let f = Fixture::new().await;
    let wasm = wat::parse_str(r#"(component (import "wasmkeep:actor/storage@0.2.0" (instance)))"#)
        .unwrap();
    put(
        &f.source,
        "apps/acme/shop/v1/manifest",
        format!("wasmkeep-manifest 3\nclass counter {}\n", digest(&wasm)).into_bytes(),
        true,
    )
    .await
    .unwrap();
    put(&f.source, "apps/acme/shop/v1/counter.wasm", wasm, false)
        .await
        .unwrap();
    let id = f.create().await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    restore_as(&f, &id, &target, false, None).await.unwrap();
}

/// #563: a restore that writes the deploy back waits, after its fence,
/// as long as a collector's delete sent before the fence may take to
/// land, before it writes any version; and once `current` is written,
/// writes again any object of the backup a delete took (one landing
/// right after the write of `current` here).
#[tokio::test]
async fn an_in_place_restore_writes_again_what_a_late_delete_took() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let late = std::time::Duration::from_millis(1_500);
    let store = Arc::new(LateDelete {
        inner: Arc::clone(&f.source),
        armed: std::sync::atomic::AtomicBool::new(true),
        fenced: std::sync::Mutex::new(None),
        version_written: std::sync::Mutex::new(None),
    });
    let target: Store = store.clone();
    let mut args = restore_args(&id, true);
    args.deploy = Some(DeployChoice::Backup);
    restore::execute(&args, &f.dest, "", &target, "", late)
        .await
        .unwrap();
    assert!(
        !store.armed.load(std::sync::atomic::Ordering::SeqCst),
        "the delete landed"
    );
    assert_eq!(
        read(&f.source, "apps/acme/shop/v1/manifest", MAX)
            .await
            .unwrap(),
        b"wasmkeep-manifest 1\n"
    );
    let fenced = store.fenced.lock().unwrap().unwrap();
    let written = store.version_written.lock().unwrap().unwrap();
    assert!(
        written.duration_since(fenced) >= late,
        "a version was written {:?} after the fence",
        written.duration_since(fenced)
    );
}

/// The target of [`an_in_place_restore_writes_again_what_a_late_delete_took`]:
/// records when the restore fence and the first version object are
/// written, and, once, deletes `v1/manifest` right after a write of
/// `current`.
#[derive(Debug)]
struct LateDelete {
    inner: Store,
    armed: std::sync::atomic::AtomicBool,
    fenced: std::sync::Mutex<Option<tokio::time::Instant>>,
    version_written: std::sync::Mutex<Option<tokio::time::Instant>>,
}
impl std::fmt::Display for LateDelete {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("late delete")
    }
}
#[async_trait::async_trait]
impl ObjectStore for LateDelete {
    async fn put_opts(
        &self,
        key: &Key,
        payload: object_store::PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let now = tokio::time::Instant::now();
        match key.as_ref() {
            "apps/acme/shop/restoring" => {
                self.fenced.lock().unwrap().get_or_insert(now);
            }
            k if k.starts_with("apps/acme/shop/v1/") => {
                self.version_written.lock().unwrap().get_or_insert(now);
            }
            _ => {}
        }
        let result = self.inner.put_opts(key, payload, opts).await?;
        if key.as_ref() == "apps/acme/shop/current"
            && self.armed.swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            self.inner
                .delete(&Key::from("apps/acme/shop/v1/manifest"))
                .await?;
        }
        Ok(result)
    }
    async fn put_multipart_opts(
        &self,
        key: &Key,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(key, opts).await
    }
    async fn get_opts(
        &self,
        key: &Key,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(key, opts).await
    }
    fn list(
        &self,
        prefix: Option<&Key>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    fn delete_stream(
        &self,
        keys: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        self.inner.delete_stream(keys)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&Key>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &Key,
        to: &Key,
        opts: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
}

/// #547 (ADR 0048, amendment of 2026-12-05, section 6): a whole-app
/// restore whose deployed version holds a component built for WASI 0.3 is
/// refused, before anything is written, while a registered node of the
/// app does not announce `wasi3`, as a deploy is refused on its live
/// nodes. No node of the app is live during a restore: the node here is
/// registered and stopped, the one that would start on the version. With
/// the word, the restore goes through.
#[tokio::test]
async fn a_restore_of_a_0_3_component_needs_wasi3_on_every_registered_node() {
    let f = Fixture::new().await;
    let wasm =
        wat::parse_str(r#"(component (import "wasi:cli/stdout@0.3.0" (instance)))"#).unwrap();
    put(
        &f.source,
        "apps/acme/shop/v1/manifest",
        format!("wasmkeep-manifest 3\nclass counter {}\n", digest(&wasm)).into_bytes(),
        true,
    )
    .await
    .unwrap();
    put(&f.source, "apps/acme/shop/v1/counter.wasm", wasm, false)
        .await
        .unwrap();
    let id = f.create().await;
    for (words, refused) in [("take restore", true), ("take restore wasi3", false)] {
        let target: Store = Arc::new(object_store::memory::InMemory::new());
        set_floor(&target, NINETEEN).await;
        put(
            &target,
            "nodes/n9",
            format!(
                "wasmkeep-node 3\nreleased beef\n1000\nn9\nhttp://127.0.0.1:9\n0.14.0\nacme/shop\n\n\nserving\n\n{words}\n"
            )
            .into_bytes(),
            true,
        )
        .await
        .unwrap();
        let before = keys_of(&target).await;
        let result = restore_as(&f, &id, &target, false, None).await;
        if refused {
            let e = format!("{:#}", result.unwrap_err());
            assert!(
                e.contains("registered nodes of acme/shop do not run WASI 0.3 components (n9)")
                    && e.contains("class counter targets")
                    && e.contains("--experimental-wasi-0-3"),
                "{e}"
            );
            assert_eq!(keys_of(&target).await, before);
        } else {
            result.unwrap();
        }
    }
}

#[path = "../../../wasmkeep-server/tests/support/guests.rs"]
mod guests;

/// #574: a backup with no file manifest has the restore compile the
/// current version's components to find whether they import blobs. A
/// component built for WASI 0.3 (examples/counter-p3) compiles there too,
/// whatever the machine running the restore opted into: it only reads
/// imports, as a deploy does.
#[tokio::test]
async fn a_restore_without_a_file_manifest_reads_a_0_3_component() {
    let f = Fixture::new().await;
    let wasm = guests::build_guest("../../examples/counter-p3", "counter_p3");
    put(
        &f.source,
        "apps/acme/shop/v1/manifest",
        format!("wasmkeep-manifest 3\nclass counter {}\n", digest(&wasm)).into_bytes(),
        true,
    )
    .await
    .unwrap();
    put(&f.source, "apps/acme/shop/v1/counter.wasm", wasm, false)
        .await
        .unwrap();
    let id = f.create().await;
    let run = load(&f.dest, "", &id).await.unwrap();
    let mut app = run.apps[0].clone();
    for field in ["files", "file_count", "blob_epoch"] {
        app.as_object_mut().unwrap().remove(field);
    }
    let mut complete = run.complete.clone();
    let app_key = complete["apps"][0]["key"].as_str().unwrap().to_owned();
    complete["apps"][0]["sha256"] = json!(json_put(&f.dest, &app_key, &app, true).await.unwrap());
    let hash = json_put(&f.dest, &format!("runs/{id}/complete"), &complete, true)
        .await
        .unwrap();
    json_put(
        &f.dest,
        &format!("runs/{id}/root"),
        &json!({"run":id,"sha256":hash}),
        true,
    )
    .await
    .unwrap();
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    let imported = restore::imports_blobs(
        &f.dest,
        "",
        &app,
        "apps/acme/shop/",
        &target,
        "apps/acme/shop",
        DeployChoice::Backup,
    )
    .await
    .unwrap();
    assert!(!imported);
    restore::execute(
        &restore_args(&id, false),
        &f.dest,
        "",
        &target,
        "",
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();
    assert!(
        !restore::imports_blobs(
            &f.dest,
            "",
            &app,
            "apps/acme/shop/",
            &target,
            "apps/acme/shop",
            DeployChoice::Keep
        )
        .await
        .unwrap()
    );
}

/// A source whose actor `prefix` loses its whole history at the first read
/// of one of its keys, as the removal of an ended actor deletes it (ADR
/// 0054), the read answered as missing.
#[derive(Debug)]
struct Removing {
    inner: Store,
    prefix: String,
    removed: std::sync::atomic::AtomicBool,
}
impl std::fmt::Display for Removing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("source removing an actor")
    }
}
#[async_trait::async_trait]
impl ObjectStore for Removing {
    async fn put_opts(
        &self,
        _: &Key,
        _: object_store::PutPayload,
        _: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        panic!("source PUT")
    }
    async fn put_multipart_opts(
        &self,
        _: &Key,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        panic!("source multipart")
    }
    async fn get_opts(
        &self,
        path: &Key,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if path.as_ref().starts_with(&self.prefix)
            && !self.removed.swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            for key in list_bounded(&self.inner, &self.prefix)
                .await
                .unwrap()
                .into_values()
            {
                self.inner.delete(&key.location).await.unwrap();
            }
        }
        self.inner.get_opts(path, opts).await
    }
    fn list(
        &self,
        prefix: Option<&Key>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        futures_util::stream::unfold(self.inner.list(prefix), |mut stream| async {
            stream.next().await.map(|meta| (meta, stream))
        })
        .boxed()
    }
    fn delete_stream(
        &self,
        _: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        panic!("source DELETE")
    }
    async fn list_with_delimiter(
        &self,
        _: Option<&Key>,
    ) -> object_store::Result<object_store::ListResult> {
        panic!("unexpected delimiter list")
    }
    async fn copy_opts(
        &self,
        _: &Key,
        _: &Key,
        _: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        panic!("source COPY")
    }
}

/// ADR 0054, to verify in the build: a backup running while an ended
/// actor's last two objects go with its record reports the actor as
/// removed and completes, as if the removal had run before its listing.
/// The other actor is copied, and the run verifies.
#[tokio::test]
async fn a_history_removed_during_a_backup_leaves_the_actor_out() {
    let f = Fixture::new().await;
    let prefix = "state/acme/shop/actors/counter/bob/";
    let reset = SegmentId {
        generation: 3,
        txid: 4,
    };
    for key in [
        segment_key(&Segment {
            id: reset,
            parent_generation: 2,
        }),
        snapshot_key(reset),
    ] {
        put(&f.source, &format!("{prefix}{key}"), b"x".to_vec(), false)
            .await
            .unwrap();
    }
    let source: Store = Arc::new(Removing {
        inner: f.source.clone(),
        prefix: prefix.to_owned(),
        removed: Default::default(),
    });
    let run_id = create(&f.args(), &source, "", &f.dest, "")
        .await
        .unwrap_or_else(|e| panic!("{e:#}"));
    verify_now(&f.dest, "", &run_id, None).await.unwrap();
    let run = load(&f.dest, "", &run_id).await.unwrap();
    let actors: Vec<String> = run
        .actors
        .iter()
        .map(|a| {
            disk_actor(a).unwrap()["prefix"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(actors.len(), 1, "{actors:?}");
    assert!(actors[0].contains("/alice"), "{actors:?}");
}

/// ADR 0054: a restore in place collects the generation of a removal's
/// mark left under `owners/`, as it collects a record's: the app's
/// generation floor goes above it.
#[tokio::test]
async fn a_restore_in_place_collects_a_removal_marks_generation() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let mark = wasmkeep_cluster::removal::Mark {
        generation: 42,
        at_ms: 1,
    };
    put(
        &f.source,
        "state/acme/shop/owners/counter/gone",
        mark.encode(),
        false,
    )
    .await
    .unwrap();
    restore::execute(
        &restore_args(&id, true),
        &f.dest,
        "",
        &f.source,
        "",
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();
    assert_eq!(
        generation_floor_at(&f.source)
            .await
            .map(|f| (f.generation, f.markers)),
        Some((43, wasmkeep_cluster::generation_floor::Markers::None))
    );
}

/// Fails every write of the app's change marker made while the restore
/// fence is gone: the marker writes after the fence's removal.
#[derive(Debug)]
struct MarkerLostAfterFence {
    inner: Store,
    refused: Arc<std::sync::atomic::AtomicUsize>,
}
impl std::fmt::Display for MarkerLostAfterFence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("marker fault injection")
    }
}
#[async_trait::async_trait]
impl ObjectStore for MarkerLostAfterFence {
    async fn put_opts(
        &self,
        key: &Key,
        payload: object_store::PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if key.as_ref() == "apps/acme/shop/changed"
            && optional(&self.inner, "apps/acme/shop/restoring")
                .await
                .unwrap()
                .is_none()
        {
            self.refused
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            return Err(object_store::Error::Generic {
                store: "test",
                source: "injected marker failure".into(),
            });
        }
        self.inner.put_opts(key, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        _: &Key,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        unreachable!()
    }
    async fn get_opts(
        &self,
        key: &Key,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(key, opts).await
    }
    fn list(
        &self,
        prefix: Option<&Key>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    fn delete_stream(
        &self,
        keys: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        self.inner.delete_stream(keys)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&Key>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        _: &Key,
        _: &Key,
        _: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        unreachable!()
    }
}

/// Once the fence is removed the restore is done: a failed marker write
/// after it is a warning (nodes see the restore within the minute), never
/// a failure that would make a rerun start a second restore.
#[tokio::test]
async fn a_marker_write_after_the_fence_is_gone_does_not_fail_the_restore() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let inner: Store = Arc::new(object_store::memory::InMemory::new());
    let refused = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let target: Store = Arc::new(MarkerLostAfterFence {
        inner: inner.clone(),
        refused: refused.clone(),
    });
    restore::execute(
        &restore_args(&id, false),
        &f.dest,
        "",
        &target,
        "",
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();
    assert_eq!(refused.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(
        optional(&inner, "apps/acme/shop/restoring")
            .await
            .unwrap()
            .is_none()
    );
    // The marker written while the fence stood is there.
    assert!(
        optional(&inner, "apps/acme/shop/changed")
            .await
            .unwrap()
            .is_some()
    );
}

/// The same for `--abort`: its fence is gone, so a rerun of `--abort`
/// would find nothing to cancel.
#[tokio::test]
async fn a_marker_write_after_an_aborts_fence_removal_does_not_fail_the_abort() {
    let inner: Store = Arc::new(object_store::memory::InMemory::new());
    json_put(
        &inner,
        "apps/acme/shop/restoring",
        &json!({"phase":"prepare", "run":"lost", "binding":{"in_place":false, "deploy":"Backup"}}),
        false,
    )
    .await
    .unwrap();
    let refused = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let target: Store = Arc::new(MarkerLostAfterFence {
        inner: inner.clone(),
        refused: refused.clone(),
    });
    let archive: Store = Arc::new(object_store::memory::InMemory::new());
    let mut args = restore_args("lost", false);
    args.run = None;
    args.abort = true;
    restore::execute(&args, &archive, "", &target, "", std::time::Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(refused.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(
        optional(&inner, "apps/acme/shop/restoring")
            .await
            .unwrap()
            .is_none()
    );
}

/// A bucket whose clock is ten minutes behind that of the machine that makes the
/// backup, or a machine whose own is ahead.
#[derive(Debug)]
struct Behind(Store);
const BEHIND_MS: i64 = 600_000;
impl std::fmt::Display for Behind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("behind")
    }
}
#[async_trait::async_trait]
impl ObjectStore for Behind {
    async fn put_opts(
        &self,
        key: &Key,
        payload: object_store::PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.0.put_opts(key, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        key: &Key,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.0.put_multipart_opts(key, opts).await
    }
    async fn get_opts(
        &self,
        key: &Key,
        opts: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let mut got = self.0.get_opts(key, opts).await?;
        got.meta.last_modified -= chrono::Duration::milliseconds(BEHIND_MS);
        Ok(got)
    }
    fn delete_stream(
        &self,
        keys: futures_util::stream::BoxStream<'static, object_store::Result<Key>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Key>> {
        self.0.delete_stream(keys)
    }
    fn list(
        &self,
        prefix: Option<&Key>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.0.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&Key>,
    ) -> object_store::Result<object_store::ListResult> {
        self.0.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &Key,
        to: &Key,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.0.copy_opts(from, to, options).await
    }
}

/// A run began when the bucket says: the clock of the machine that makes it may be
/// wrong. A run of an older version has its id alone.
#[tokio::test]
async fn a_run_says_when_it_began_by_the_clock_of_the_bucket() {
    let mut f = Fixture::new().await;
    f.dest = Arc::new(Behind(Arc::clone(&f.dest)));
    let now = || i64::try_from(now_ms().unwrap()).unwrap() - BEHIND_MS;
    let before = now();
    let id = f.create().await;
    let complete = load(&f.dest, "", &id).await.unwrap().complete;
    let began = complete["began_ms"].as_i64().unwrap();
    assert!(before <= began && began <= now(), "{before} {began}");

    let id = "20261220T030000Z-1f0c2d3e";
    let by_its_id = Some(1_797_735_600_000);
    let said = |value| json!({ "began_ms": value });
    assert_eq!(began_ms(id, &said(json!(7))), Some(7));
    for not_one in [json!(null), json!("7"), json!(-7), json!(0), json!(7.5)] {
        assert_eq!(began_ms(id, &said(not_one)), by_its_id);
    }
    assert_eq!(began_ms(id, &json!({})), by_its_id);
    for not_one in ["", "20261220", "x0261220T030000Z-1f0c2d3e"] {
        assert_eq!(began_ms(not_one, &json!({})), None);
    }
}

const JOB_MANIFEST: &[u8] = include_bytes!("../../../../scripts/mixed-version/manifest-11");

async fn with_scheduled_job(f: &Fixture) {
    set_floor(
        &f.source,
        Minor {
            major: 0,
            minor: 26,
        },
    )
    .await;
    put(
        &f.source,
        "apps/acme/shop/v1/counter.wasm",
        b"\0asm\r\0\x01\0".to_vec(),
        false,
    )
    .await
    .unwrap();
    put(
        &f.source,
        "apps/acme/shop/v1/manifest",
        JOB_MANIFEST.to_vec(),
        true,
    )
    .await
    .unwrap();
}

// Backup preserves decodable schedules even when this build cannot run them.
// Keep the ordinary manifest supported; refusal tests need a future timeout.
fn unsupported_job_manifest() -> Vec<u8> {
    let bytes = std::str::from_utf8(JOB_MANIFEST)
        .unwrap()
        .replacen("12 25", "12 3600", 1)
        .into_bytes();
    let manifest = wasmkeep_server::apps::Manifest::decode(&bytes).unwrap();
    let job = &manifest.jobs["nightly"];
    assert_eq!(job.timeout_seconds, 3600);
    assert!(!job.supported_timeout());
    bytes
}

async fn with_unsupported_scheduled_job(f: &Fixture) -> Vec<u8> {
    with_scheduled_job(f).await;
    let manifest = unsupported_job_manifest();
    put(
        &f.source,
        "apps/acme/shop/v1/manifest",
        manifest.clone(),
        true,
    )
    .await
    .unwrap();
    manifest
}

#[tokio::test]
async fn backup_preserves_unsupported_job_rules_and_restore_refuses_before_writing() {
    let f = Fixture::new().await;
    let manifest = with_unsupported_scheduled_job(&f).await;
    let id = f.create().await;
    verify_now(&f.dest, "", &id, None).await.unwrap();
    assert_eq!(
        read(&f.dest, &format!("data/{}", digest(&manifest)), MAX)
            .await
            .unwrap(),
        manifest
    );
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    let mut args = restore_args(&id, false);
    args.writer = Some(Minor {
        major: 0,
        minor: 26,
    });
    let err = restore::execute(&args, &f.dest, "", &target, "", std::time::Duration::ZERO)
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("job nightly: this build supports timeout_seconds"),
        "{err:#}"
    );
    assert!(history::list_objects(&target, "").await.unwrap().is_empty());
}

#[tokio::test]
async fn backup_keeps_a_timeout_beyond_this_build() {
    let f = Fixture::new().await;
    let manifest = with_unsupported_scheduled_job(&f).await;
    let id = f.create().await;
    verify_now(&f.dest, "", &id, None).await.unwrap();
    assert_eq!(
        read(&f.dest, &format!("data/{}", digest(&manifest)), MAX)
            .await
            .unwrap(),
        manifest
    );
}

#[tokio::test]
async fn prune_keeps_job_rules_of_a_retained_previous_deploy() {
    let f = Fixture::new().await;
    with_scheduled_job(&f).await;
    let old = f.create().await;
    put(
        &f.source,
        "apps/acme/shop/v2/manifest",
        b"wasmkeep-manifest 1\nprevious v1\n".to_vec(),
        false,
    )
    .await
    .unwrap();
    put(
        &f.source,
        "apps/acme/shop/current",
        b"v2 2 3\n".to_vec(),
        true,
    )
    .await
    .unwrap();
    let kept = f.create().await;
    prune::execute(&f.dest, "", 0, prune_time()).await.unwrap();
    assert!(load(&f.dest, "", &old).await.is_err());
    verify_now(&f.dest, "", &kept, None).await.unwrap();
    assert_eq!(
        read(&f.dest, &format!("data/{}", digest(JOB_MANIFEST)), MAX)
            .await
            .unwrap(),
        JOB_MANIFEST
    );
}

#[tokio::test]
async fn restore_cannot_keep_a_deploy_with_an_unsupported_job() {
    let f = Fixture::new().await;
    let id = f.create().await;
    with_unsupported_scheduled_job(&f).await;
    let before = history::list_objects(&f.source, "").await.unwrap();
    let mut args = restore_args(&id, true);
    args.writer = Some(Minor {
        major: 0,
        minor: 26,
    });
    let err = restore::execute(&args, &f.dest, "", &f.source, "", std::time::Duration::ZERO)
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("job nightly: this build supports timeout_seconds"),
        "{err:#}"
    );
    assert_eq!(history::list_objects(&f.source, "").await.unwrap(), before);
}

#[tokio::test]
async fn resume_in_clear_names_the_pinned_undo_if_keep_cannot_run() {
    let f = Fixture::new().await;
    let id = f.create().await;
    with_unsupported_scheduled_job(&f).await;
    let nonce = wasmkeep_cluster::control::new_request_id();
    let fence = "apps/acme/shop/restoring";
    let journal = json!({
        "phase":"clear", "nonce":nonce, "run":id, "before_restore":"saved-run",
        "binding":{"in_place":true, "deploy":"Keep"}
    });
    json_put(&f.source, fence, &journal, false).await.unwrap();
    let mut args = restore_args(&id, true);
    args.resume = Some(nonce);
    args.writer = Some(Minor {
        major: 0,
        minor: 26,
    });
    let err = restore::execute(&args, &f.dest, "", &f.source, "", std::time::Duration::ZERO)
        .await
        .unwrap_err();
    let message = format!("{err:#}");
    for part in [
        "job nightly: this build supports timeout_seconds",
        "clear",
        "before_restore",
        "--run saved-run",
        "--in-place --deploy backup",
    ] {
        assert!(message.contains(part), "{message}");
    }
    assert!(!message.contains("--abort"), "{message}");
    assert_eq!(
        serde_json::from_slice::<Value>(&read(&f.source, fence, META_MAX).await.unwrap()).unwrap(),
        journal
    );
}

#[tokio::test]
async fn backup_and_prune_preserve_tzif1() {
    let f = Fixture::new().await;
    with_scheduled_job(&f).await;
    let body = include_bytes!("../../../../scripts/mixed-version/manifest-11-tzif1");
    put(&f.source, "apps/acme/shop/v1/manifest", body.to_vec(), true)
        .await
        .unwrap();
    let id = f.create().await;
    prune::execute(&f.dest, "", 0, prune_time()).await.unwrap();
    verify_now(&f.dest, "", &id, None).await.unwrap();
    assert_eq!(
        read(&f.dest, &format!("data/{}", digest(body)), MAX)
            .await
            .unwrap(),
        body
    );
}

#[tokio::test(start_paused = true)]
async fn a_late_deploy_with_an_unsupported_job_leaves_keep_abortable() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let mut args = restore_args(&id, true);
    args.writer = Some(Minor {
        major: 0,
        minor: 26,
    });
    args.force = true; // Wait for late writes even with no nodes.
    let late = wasmkeep_server::apps::LATE_WRITES;
    let fence = "apps/acme/shop/restoring";
    let current = "apps/acme/shop/current";
    let err = {
        let restore = restore::execute(&args, &f.dest, "", &f.source, "", late);
        tokio::pin!(restore);
        while optional(&f.source, fence).await.unwrap().is_none() {
            tokio::select! {
                result = &mut restore => panic!("restore ended before the fence: {result:?}"),
                () = tokio::time::sleep(std::time::Duration::from_millis(1)) => {}
            }
        }
        put(
            &f.source,
            "apps/acme/shop/v2/counter.wasm",
            b"\0asm\r\0\x01\0".to_vec(),
            false,
        )
        .await
        .unwrap();
        put(
            &f.source,
            "apps/acme/shop/v2/manifest",
            unsupported_job_manifest(),
            false,
        )
        .await
        .unwrap();
        put(&f.source, current, b"v2 2 3\n".to_vec(), true)
            .await
            .unwrap();
        restore.await.unwrap_err()
    };
    assert!(
        format!("{err:#}").contains("job nightly: this build supports timeout_seconds"),
        "{err:#}"
    );
    let journal: Value =
        serde_json::from_slice(&read(&f.source, fence, META_MAX).await.unwrap()).unwrap();
    assert_eq!(journal["phase"], "prepare");
    args.abort = true;
    restore::execute(&args, &f.dest, "", &f.source, "", late)
        .await
        .unwrap();
    assert!(optional(&f.source, fence).await.unwrap().is_none());
    assert_eq!(read(&f.source, current, MAX).await.unwrap(), b"v2 2 3\n");
}

async fn archive_before_files(f: &Fixture, id: &str) -> Value {
    let run = load(&f.dest, "", id).await.unwrap();
    let mut app = run.apps[0].clone();
    for field in ["files", "file_count", "blob_epoch"] {
        app.as_object_mut().unwrap().remove(field);
    }
    let mut complete = run.complete.clone();
    let app_key = complete["apps"][0]["key"].as_str().unwrap().to_owned();
    complete["apps"][0]["sha256"] = json!(json_put(&f.dest, &app_key, &app, true).await.unwrap());
    let hash = json_put(&f.dest, &format!("runs/{id}/complete"), &complete, true)
        .await
        .unwrap();
    json_put(
        &f.dest,
        &format!("runs/{id}/root"),
        &json!({"run":id,"sha256":hash}),
        true,
    )
    .await
    .unwrap();
    app
}

#[tokio::test]
async fn keep_needs_a_deploy_before_checking_the_restore_floor() {
    let f = Fixture::new().await;
    set_floor(&f.source, NINETEEN).await;
    let id = f.create().await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    let mut args = restore_args(&id, false);
    args.deploy = Some(DeployChoice::Keep);
    args.writer = Some(upgrade_floor::ABSENT);
    let error = restore::execute(&args, &f.dest, "", &target, "", std::time::Duration::ZERO)
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "--deploy keep needs an existing deploy");
    assert!(keys_of(&target).await.is_empty());
}

#[tokio::test]
async fn keep_needs_a_deploy_even_before_reading_imports() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    archive_before_files(&f, &id).await;
    let mut args = restore_args(&id, true);
    args.deploy = Some(DeployChoice::Keep);
    let err = restore::execute(&args, &f.dest, "", &target, "", std::time::Duration::ZERO)
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "--deploy keep needs an existing deploy");
}

#[tokio::test]
async fn scheduler_history_and_alarm_require_a_matching_or_newer_deploy() {
    let f = Fixture::new().await;
    let storage = Storage::new(
        StorageConfig::new(f._dir.path()),
        StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: "acme".into(),
        },
    );
    let mut db = storage.open("_jobs", "digest").unwrap();
    db.exec(
        "CREATE TABLE scheduler(id INTEGER PRIMARY KEY, form INTEGER, app TEXT, seq TEXT, encoding INTEGER, digest BLOB)",
        &[],
    )
    .unwrap();
    db.exec(
        "INSERT INTO scheduler VALUES(1,1,'shop','7',2,zeroblob(32))",
        &[],
    )
    .unwrap();
    // A later deploy can have opened this actor before it saved a row.
    db.set_meta("deploy_seq", "8").unwrap();
    db.set_alarm(123456).unwrap();
    db.start_capture().unwrap();
    let bytes = db.snapshot().unwrap().to_ltx(1, 1, 100).unwrap();
    let key = format!(
        "state/acme/shop/actors/_jobs/digest/{}",
        snapshot_key(SegmentId {
            generation: 1,
            txid: 1
        })
    );
    put(&f.source, &key, bytes, false).await.unwrap();
    // A deleted job can retain host metadata with no guest tables.
    let mut deleted = storage.open("_jobs", "deleted").unwrap();
    deleted.set_meta("deploy_seq", "1").unwrap();
    deleted.start_capture().unwrap();
    let boundary = deleted.snapshot().unwrap().to_ltx(1, 1, 100).unwrap();
    put(
        &f.source,
        &key.replace("/digest/", "/deleted/"),
        boundary,
        false,
    )
    .await
    .unwrap();
    let behind = f.create().await;
    let empty: Store = Arc::new(object_store::memory::InMemory::new());
    let err = restore::execute(
        &restore_args(&behind, false),
        &f.dest,
        "",
        &empty,
        "",
        std::time::Duration::ZERO,
    )
    .await
    .unwrap_err();
    assert!(format!("{err:#}").contains("sequence 8"), "{err:#}");
    assert!(optional(&empty, &key).await.unwrap().is_none());
    put(
        &f.source,
        "apps/acme/shop/current",
        b"v1 8 3\n".to_vec(),
        true,
    )
    .await
    .unwrap();
    let id = f.create().await;
    let older = Fixture::new().await;
    let err = restore::execute(
        &restore_args(&id, true),
        &f.dest,
        "",
        &older.source,
        "",
        std::time::Duration::ZERO,
    )
    .await
    .unwrap_err();
    assert!(format!("{err:#}").contains("sequence 8"), "{err:#}");
    assert!(
        optional(&older.source, "apps/acme/shop/restoring")
            .await
            .unwrap()
            .is_none()
    );
    let target: Store = Arc::new(object_store::memory::InMemory::new());
    restore::execute(
        &restore_args(&id, false),
        &f.dest,
        "",
        &target,
        "",
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();
    assert!(optional(&target, &key).await.unwrap().is_some());
    let alarms = list_bounded(&target, "state/acme/shop/alarms/")
        .await
        .unwrap();
    assert!(
        alarms
            .keys()
            .filter_map(|k| wasmkeep_cluster::alarm_index::parse_listed(k))
            .any(|a| a.class == "_jobs" && a.name == "digest" && a.entry.at == 123456),
        "{alarms:?}"
    );
}

#[test]
fn scheduler_restore_identity_uses_row_sequence_separately_from_host_fence() {
    let manifest = wasmkeep_server::apps::Manifest::parse("wasmkeep-manifest 3\n").unwrap();
    let state = SchedulerState {
        required_deploy: 8,
        row: Some(SchedulerRow {
            seq: 7,
            digest: vec![1; 32],
        }),
    };
    state.check("nightly", &manifest, 8).unwrap();
    assert!(
        state
            .check("nightly", &manifest, 7)
            .unwrap_err()
            .to_string()
            .contains("sequence 8")
    );
    let equal = SchedulerState {
        required_deploy: 8,
        row: Some(SchedulerRow {
            seq: 8,
            digest: vec![1; 32],
        }),
    };
    assert!(
        equal
            .check("nightly", &manifest, 8)
            .unwrap_err()
            .to_string()
            .contains("same sequence")
    );
    let absent = SchedulerState {
        required_deploy: 8,
        row: Some(SchedulerRow {
            seq: 8,
            digest: Vec::new(),
        }),
    };
    absent.check("nightly", &manifest, 8).unwrap();
    let deleted = SchedulerState {
        required_deploy: 8,
        row: None,
    };
    deleted.check("nightly", &manifest, 8).unwrap();
    let mut present = wasmkeep_server::apps::Manifest::decode(JOB_MANIFEST).unwrap();
    let job = &present.jobs["nightly"];
    let digest = wasmkeep_server::apps::jobs::definition_digest(Some((
        present.job_continuity["nightly"],
        job,
        &present.zones[&job.timezone],
    )));
    let matching = SchedulerState {
        required_deploy: 8,
        row: Some(SchedulerRow { seq: 8, digest }),
    };
    matching.check("nightly", &present, 8).unwrap();
    present.job_continuity.insert("nightly".into(), 8);
    assert!(
        matching
            .check("nightly", &present, 8)
            .unwrap_err()
            .to_string()
            .contains("same sequence")
    );
    matching.check("nightly", &present, 9).unwrap();
    present.job_continuity.insert("nightly".into(), 10);
    assert!(
        matching
            .check("nightly", &present, 9)
            .unwrap_err()
            .to_string()
            .contains("exceeds deploy 9")
    );

    let reading = Reading::of_plain_app("acme/shop");
    reading
        .record_scheduler("nightly".into(), state.clone())
        .unwrap();
    reading.record_scheduler("nightly".into(), state).unwrap();
    assert!(
        reading
            .record_scheduler("nightly".into(), equal)
            .unwrap_err()
            .to_string()
            .contains("conflicting")
    );
}

#[tokio::test]
async fn scheduler_same_sequence_identity_is_refused_before_restore_mutation() {
    let f = Fixture::new().await;
    let storage = Storage::new(
        StorageConfig::new(f._dir.path()),
        StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: "acme".into(),
        },
    );
    let mut db = storage.open("_jobs", "nightly").unwrap();
    db.exec("CREATE TABLE scheduler(id INTEGER PRIMARY KEY, form INTEGER, app TEXT, seq TEXT, encoding INTEGER, digest BLOB)", &[]).unwrap();
    db.exec(
        "INSERT INTO scheduler VALUES(1,1,'shop','1',2,zeroblob(32))",
        &[],
    )
    .unwrap();
    db.start_capture().unwrap();
    let bytes = db.snapshot().unwrap().to_ltx(1, 1, 100).unwrap();
    let key = format!(
        "state/acme/shop/actors/_jobs/nightly/{}",
        snapshot_key(SegmentId {
            generation: 1,
            txid: 1
        })
    );
    put(&f.source, &key, bytes, false).await.unwrap();
    let id = f.create().await;
    for keep in [false, true] {
        let target = Fixture::new().await;
        let before = list_bounded(&target.source, "").await.unwrap();
        let error = restore::execute(
            &restore_args(&id, keep),
            &f.dest,
            "",
            &target.source,
            "",
            std::time::Duration::ZERO,
        )
        .await
        .unwrap_err();
        assert!(format!("{error:#}").contains("same sequence"), "{error:#}");
        assert_eq!(list_bounded(&target.source, "").await.unwrap(), before);
    }
}

#[tokio::test]
async fn actor_copies_counts_sealed_runs_and_pins_without_a_key() {
    let app = sealed::App::sealed(wasmkeep_server::state_keys::Use::SealedOnly).await;
    let first = app.create(&[&app.file]).await.unwrap();
    prune::pin(&app.f.dest, "", &first).await.unwrap();
    let second = app.create(&[&app.file]).await.unwrap();
    let actor = wasmkeep_runtime::ActorAddress::new("acme", "counter", "alice").unwrap();
    let report = crate::actor_copies::inspect(
        &app.f.source,
        &sealed::root(),
        &actor,
        Some((&app.f.dest, "")),
        None,
        None,
    )
    .await
    .json();
    assert_eq!(report["failed"], false, "{report:#}");
    let kinds = &report["kinds"];
    assert_eq!(kinds["delete_marker"]["verdict"], "not_known");
    assert!(
        kinds["delete_marker"]["note"]
            .as_str()
            .unwrap()
            .contains("--secrets-key")
    );
    assert_eq!(kinds["history"]["count"], 2);
    let runs = &kinds["archive"];
    assert_eq!(runs["count"], 2);
    assert_eq!(runs["detail"]["names_only"], 0);
    let mut ids = [&first, &second];
    ids.sort();
    assert_eq!(runs["detail"]["runs"], json!(ids));
    assert_eq!(runs["detail"]["pinned_runs"], json!([first]));
    assert_eq!(runs["detail"]["latest"], second);
    assert!(runs["oldest_ms"].as_i64().unwrap() <= runs["newest_ms"].as_i64().unwrap());
    sealed::flip(&app.f.dest, &Key::from(format!("runs/{first}/complete")), 1).await;
    assert!(copies(&app.f.dest, "", "shop", &actor).await.is_err());
}

#[tokio::test(start_paused = true)]
async fn trial_never_publishes_an_ordinary_or_partial_deploy() {
    use parallel::{Traffic, clear_locks, journal, killed, restore_now};
    let f = Fixture::new().await;
    let run = f.create().await;
    let mut args = restore_args(&run, false);
    args.trial = true;
    let (mut resumed, mut aborted, mut published) = (false, false, false);
    for stop in 0.. {
        let target: Store = Arc::new(object_store::memory::InMemory::new());
        let app = wasmkeep_server::apps::AppRef::new(target.clone(), "", "acme", "shop");
        let traffic = Traffic::new(stop as u64, Some(stop), None, false);
        let died = killed(&args, &f.dest, &target, &traffic).await.unwrap();
        clear_locks(&f.dest, &target).await;
        let current = app.current().await.unwrap();
        if let Some(pointer) = &current {
            assert_eq!(pointer.trial.as_ref().unwrap().run, run);
        }
        if let Some(j) = journal(&target).await {
            assert_eq!(j["binding"]["trial"], true);
            let dir = tempfile::tempdir().unwrap();
            assert!(app.prepare_local(dir.path()).await.is_err());
            let copying = !list_bounded(&target, "state/acme/shop/actors/")
                .await
                .unwrap()
                .is_empty();
            if let Some(pointer) = current {
                assert!(app.deployed_version(pointer).await.is_err());
                if published {
                    continue;
                }
                published = true;
            } else if !copying || (resumed && aborted) {
                continue;
            }
            let mut resume = restore_args(&run, false);
            resume.resume = Some(text(&j, "nonce").unwrap().into());
            assert!(restore_now(&resume, &f.dest, &target).await.is_err());
            resume.trial = true;
            if resumed && !published {
                resume.abort = true;
                resume.run = None;
                restore_now(&resume, &f.dest, &target).await.unwrap();
                assert!(app.current().await.unwrap().is_none());
                assert!(journal(&target).await.is_none());
                aborted = true;
                continue;
            }
            restore_now(&resume, &f.dest, &target).await.unwrap();
            let installed = app.current().await.unwrap().unwrap().trial.unwrap();
            assert_eq!(installed.run, run);
            assert_eq!(
                floor_at(&target).await,
                Some(wasmkeep_cluster::upgrade::this_minor().unwrap())
            );
            assert_eq!(floor_at(&f.source).await, Some(NINETEEN));
            assert_eq!(installed.started_ms, number(&j, "started_ms").unwrap());
            assert!(journal(&target).await.is_none());
            assert!(app.prepare_local(dir.path()).await.is_ok());
            let why = restore_now(&restore_args(&run, true), &f.dest, &target)
                .await
                .unwrap_err();
            assert!(
                why.to_string().contains("cannot restore over a trial"),
                "{why:#}"
            );
            resumed = true;
        }
        if !died {
            break;
        }
    }
    assert!(resumed && aborted && published);
}

#[tokio::test(start_paused = true)]
async fn trial_requires_both_roots_empty() {
    let f = Fixture::new().await;
    let mut args = restore_args(&f.create().await, false);
    args.trial = true;
    for path in [
        "apps/acme/shop/current",
        "apps/acme/shop/secrets/current",
        "state/acme/shop/left",
    ] {
        let target: Store = Arc::new(object_store::memory::InMemory::new());
        set_floor(&target, NINETEEN).await;
        put(&target, path, b"existing".to_vec(), false)
            .await
            .unwrap();
        let err = parallel::restore_now(&args, &f.dest, &target)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("empty app root"), "{err:#}");
        assert_eq!(optional(&target, path).await.unwrap().unwrap(), b"existing");
        assert!(parallel::journal(&target).await.is_none());
    }
}
