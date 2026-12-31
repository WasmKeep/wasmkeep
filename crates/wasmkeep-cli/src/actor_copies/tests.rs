use super::*;
use crate::changes::{Actor, Change, Operation};

const KINDS: [&str; 16] = [
    "ownership",
    "old_lease",
    "history",
    "delete_marker",
    "ended_index",
    "deletes",
    "restores",
    "moves",
    "alarms",
    "files",
    "file_sweeps",
    "changes",
    "archive",
    "feed",
    "disk",
    "witness",
];

#[test]
fn each_kind_can_block_gone_or_move_the_date() {
    assert_eq!(Report::default().json()["overall"], "not_known");
    for kind in KINDS {
        let mut report = Report::default();
        for key in KINDS {
            report.record(key, Ok(Found::default()), "");
        }
        assert_eq!(report.json()["overall"], "gone");
        report.record(kind, Ok(Found::unknown("missing")), "");
        assert_eq!(report.json()["overall"], "not_known");
        assert_eq!(report.json()["remaining"], json!([kind]));
        assert!(!report.failed);
        report.record(kind, Err(anyhow::anyhow!("denied")), "Retry.");
        assert!(report.failed);
        assert_eq!(report.json()["overall"], "not_known");
        assert!(report.kinds[kind].note.contains("Retry."));
        let found = |by| Found {
            count: 1,
            by,
            ..Found::default()
        };
        report.record(kind, Ok(found(Some(100))), "");
        assert_eq!(report.json()["overall"], "expected_gone_by");
        let other = if kind == "files" { "disk" } else { "files" };
        report.record(other, Ok(found(Some(80))), "");
        assert_eq!(report.json()["expected_gone_by_ms"], 100);
        report.record(other, Ok(Found::unknown("missing")), "");
        assert_eq!(report.json()["overall"], "not_known");
        assert!(report.json()["expected_gone_by_ms"].is_null());
        report.record(kind, Ok(found(None)), "");
        assert_eq!(report.json()["overall"], "there");
    }
}

#[tokio::test]
async fn omitted_sources_are_unknown_and_errors_are_distinct() {
    let store: Store = Arc::new(object_store::memory::InMemory::new());
    let root = StateRoot::new("p", "t", "app");
    let actor = ActorAddress::new("t", "c", "u").unwrap();
    let omitted = inspect(&store, &root, &actor, None, None, None)
        .await
        .json();
    assert_eq!(omitted["overall"], "not_known");
    assert_eq!(omitted["failed"], false);
    assert_eq!(
        omitted["remaining"],
        json!(["archive", "disk", "feed", "witness"])
    );
    let mut expected = KINDS.to_vec();
    assert_eq!(omitted["actor"], "c/u");
    assert_eq!(omitted["app"], "t/app");
    assert!(omitted["kinds"]["archive"]["count"].is_null());
    expected.sort_unstable();
    assert_eq!(
        omitted["kinds"]
            .as_object()
            .unwrap()
            .keys()
            .collect::<Vec<_>>(),
        expected
    );
    for (key, flag) in [
        ("disk", "--data-dir"),
        ("feed", "--out"),
        ("archive", "--from"),
    ] {
        assert!(
            omitted["kinds"][key]["note"]
                .as_str()
                .unwrap()
                .contains(flag)
        );
    }
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing");
    let failed = inspect(
        &store,
        &root,
        &actor,
        Some((&store, "archive")),
        Some(("s3://live", &missing)),
        Some(&missing),
    )
    .await
    .json();
    assert_eq!(failed["failed"], true);
    assert_eq!(failed["overall"], "not_known");
    assert!(!missing.exists());
}

#[tokio::test]
async fn escaped_names_stages_alarms_and_operator_intents() {
    let store: Store = Arc::new(object_store::memory::InMemory::new());
    let root = StateRoot::new("p", "t", "app");
    let actor = ActorAddress::new("t", "c", "U 17").unwrap();
    let id = "0123456789abcdef";
    let restore = control::checked_restore_key(&root, "c", actor.name(), id).unwrap();
    let delete = control::checked_delete_key(&root, "c", actor.name(), id).unwrap();
    let alarm = alarm_index::key_tail("c", actor.name(), &alarm_index::Entry::legacy(9));
    let tail = history::actor_tail("c", actor.name());
    for key in [
        restore.clone(),
        format!("{restore}.ltx"),
        delete,
        root.key(Family::Alarms, &alarm).into(),
        root.key(Family::History, &format!("{tail}/extra")).into(),
        root.key(Family::Owners, &tail).into(),
        removal::ended_key(&root, "c", &encode_segment(actor.name()), 2),
    ] {
        store
            .put(&Key::from(root.whole(&key)), "abc".into())
            .await
            .unwrap();
    }
    let change = Change::new(
        &store,
        "p",
        Some(("t", "app")),
        Operation::ActorDelete(Actor("c".into(), actor.name().into())),
        Some("tester"),
    );
    change.begin().await.unwrap();
    let value = inspect(&store, &root, &actor, None, None, None)
        .await
        .json();
    assert_eq!(value["failed"], false, "{value:#}");
    let kinds = &value["kinds"];
    for key in ["alarms", "ownership", "history", "ended_index", "changes"] {
        assert_eq!(kinds[key]["count"], 1, "{key} {value:#}");
    }
    assert_eq!(kinds["history"]["detail"]["other"], 1);
    assert_eq!(kinds["restores"]["detail"]["staged"], 1);
    for (key, bytes, ttl) in [
        ("restores", 6, control::RESTORE_TTL_MS),
        ("deletes", 3, control::DELETE_TTL_MS),
    ] {
        let v = &kinds[key];
        assert_eq!(v["verdict"], "expected_gone_by");
        assert_eq!(v["bytes"], bytes);
        assert_eq!(
            v["expected_gone_by_ms"],
            v["newest_ms"].as_u64().unwrap() + ttl + 1
        );
    }
    let other = ActorAddress::new("t", "c", "U 1").unwrap();
    let other = inspect(&store, &root, &other, None, None, None)
        .await
        .json();
    assert_eq!(other["overall"], "not_known");
    assert_eq!(other["kinds"]["changes"]["count"], 0);
}

/// An entry of the ended index stays for a while when its actor is used again: only the
/// ownership record says whether it is still true.
#[tokio::test]
async fn an_actor_that_was_created_again_is_not_told_as_deleted() {
    use wasmkeep_cluster::node_lease::OwnerRecord;
    let root = StateRoot::new("p", "t", "app");
    let actor = ActorAddress::new("t", "c", "u").unwrap();
    let owner = root.key(Family::Owners, &history::actor_tail("c", "u"));
    let record = |generation, holder: Option<&str>| {
        let holder = holder.map(|id| (id.to_owned(), "instance".to_owned()));
        let record = OwnerRecord {
            holder,
            generation,
            recorded: None,
        };
        Some(record.encode())
    };
    let mark = removal::Mark {
        generation: 5,
        at_ms: 1,
    };
    let (deleted, used, unknown) = ("Deleted", "an earlier end", "is not known");
    for (body, says) in [
        (None, deleted),
        (record(4, None), deleted),
        (Some(mark.encode()), deleted),
        (record(5, Some("a")), used),
        (record(4, Some("a")), used),
        (record(6, None), used),
        (record(3, None), unknown),
        (Some(b"wasmkeep-owner 99\n".to_vec()), unknown),
    ] {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        for generation in [2, 4] {
            let key = removal::ended_key(&root, "c", "u", generation);
            let key = Key::from(root.whole(&key));
            store.put(&key, "".into()).await.unwrap();
        }
        let shown = format!("{:?}", body.as_deref().map(String::from_utf8_lossy));
        if let Some(body) = body {
            let key = Key::from(root.whole(&owner));
            store.put(&key, body.into()).await.unwrap();
        }
        let report = inspect(&store, &root, &actor, None, None, None).await;
        let note = &report.kinds["ended_index"].note;
        for word in [deleted, used, unknown] {
            assert_eq!(note.contains(word), word == says, "{shown}: {note}");
        }
        assert_eq!(note.contains("a day after"), says == deleted, "{note}");
        assert_eq!(report.kinds["ended_index"].count, 2);
    }
}

/// A node takes a deleted actor again to clear late files, each time as a new generation of
/// its record. Nobody used it: the newest of its history is still the delete.
#[tokio::test]
async fn a_node_that_clears_a_deleted_actor_is_not_told_as_use() {
    use replication::{Segment, SegmentId};
    use wasmkeep_cluster::node_lease::OwnerRecord;
    let root = StateRoot::new("p", "t", "app");
    let actor = ActorAddress::new("t", "c", "u").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut db = Storage::new(
        StorageConfig::new(dir.path()),
        wasmkeep_storage::StateDir {
            dir: "actors".into(),
            scratch: "scratch".into(),
            tenant: "t".into(),
        },
    )
    .open("c", "u")
    .unwrap();
    db.set_meta("replaced", "delete 1 5 4").unwrap();
    db.start_capture().unwrap();
    let emptied: Vec<u8> = db.snapshot().unwrap().to_ltx(1, 1, 5).unwrap();
    let reset = SegmentId {
        generation: 4,
        txid: 1,
    };
    let later = Segment {
        id: SegmentId {
            generation: 6,
            txid: 2,
        },
        parent_generation: 4,
    };
    let (kept, held, used) = ("Deleted, or", "has held the actor since", "an earlier end");
    for (generation, holder, written, says) in [
        (4, None, false, kept),
        (6, None, false, held),
        (6, Some("a"), false, held),
        (4, Some("a"), false, held),
        (6, None, true, used),
        (6, Some("a"), true, used),
    ] {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let put = async |key: String, body: Vec<u8>| {
            let key = Key::from(root.whole(&key));
            store.put(&key, body.into()).await.unwrap();
        };
        let tail = history::actor_tail("c", "u");
        let object = |key: &str| root.key(Family::History, &format!("{tail}/{key}"));
        put(
            object(&replication::snapshot_key(reset)).to_string(),
            emptied.clone(),
        )
        .await;
        if written {
            let key = object(&replication::segment_key(&later)).to_string();
            put(key, b"a write".to_vec()).await;
        }
        let record = OwnerRecord {
            holder: holder.map(|id| (id.to_owned(), "instance".to_owned())),
            generation,
            recorded: None,
        };
        put(root.key(Family::Owners, &tail).to_string(), record.encode()).await;
        put(
            removal::ended_key(&root, "c", "u", 4).to_string(),
            Vec::new(),
        )
        .await;
        let report = inspect(&store, &root, &actor, None, None, None).await;
        let case = format!("generation {generation}, holder {holder:?}, written {written}");
        assert!(!report.failed, "{case}: {:#}", report.json());
        assert_eq!(report.kinds["delete_marker"].count, 1, "{case}");
        let note = &report.kinds["ended_index"].note;
        for word in [kept, held, used] {
            assert_eq!(note.contains(word), word == says, "{case}: {note}");
        }
    }
}

#[test]
fn long_name_and_numbered_replacements_without_a_database() {
    let dir = tempfile::tempdir().unwrap();
    let root = StateRoot::new("", "t", "app");
    let actor = ActorAddress::new("t", "c", "X".repeat(200)).unwrap();
    let db = ActorFiles::new(
        Storage::new(
            StorageConfig::new(dir.path()),
            wasmkeep_server::state_dir(&root),
        )
        .db_path(actor.class(), actor.name()),
    );
    fs::create_dir_all(db.db().parent().unwrap()).unwrap();
    for suffix in [
        files::WAL,
        files::SIDECAR,
        files::REPLACED,
        ".replaced.200",
        ".replaced.200-wal",
        ".replaced.bad",
    ] {
        fs::write(db.with(suffix), "ab").unwrap();
    }
    let found = local(dir.path(), &root, &actor, false).unwrap();
    assert_eq!((found.count, found.bytes), (5, 10));
    assert!(!db.db().exists());
}

#[test]
fn a_disk_is_gone_only_if_it_is_a_nodes_and_nothing_is_left_of_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    let root = StateRoot::new("", "t", "app");
    let actor = ActorAddress::new("t", "c", "u").unwrap();
    let look = |witness| local(dir.path(), &root, &actor, witness).unwrap();
    for witness in [false, true] {
        assert_eq!(look(witness).verdict(), "not_known");
    }
    let put = |path: PathBuf| {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, "abc").unwrap();
        path
    };
    let app = dir.path().join("state/t/app");
    fs::create_dir_all(&app).unwrap();
    for witness in [false, true] {
        assert_eq!(look(witness).verdict(), "gone");
    }
    for left in [".blob-spool/half", ".deleting/scratch-1/new.db"] {
        let path = put(app.join(left));
        let found = look(false);
        assert_eq!(found.verdict(), "not_known", "{left}");
        assert_eq!(found.detail["unfinished"], 1);
        assert!(found.note.contains("start of the node"));
        assert_eq!(look(true).verdict(), "gone");
        fs::remove_file(path).unwrap();
        assert_eq!(look(false).verdict(), "gone");
    }
    let of = blobs::actor_folder("c", "u");
    put(app.join(format!("blobs/epoch/{of}/0/f/1")));
    put(app.join(format!(
        "blobs/epoch/{}/0/f/1",
        blobs::actor_folder("c", "v")
    )));
    let found = look(false);
    assert_eq!((found.verdict(), found.count, found.bytes), ("there", 1, 3));
    // What is there is said, whatever else is left.
    put(app.join(".blob-spool/half"));
    assert_eq!(look(false).verdict(), "there");
}

#[test]
fn a_command_to_copy_is_quoted_where_a_shell_needs_it() {
    for (word, shown) in [
        ("cart/u-1842", "cart/u-1842"),
        ("s3://b/p", "s3://b/p"),
        ("c/it's $HOME", r"'c/it'\''s $HOME'"),
        ("", "''"),
    ] {
        assert_eq!(crate::shell_word(word), shown);
    }
}
