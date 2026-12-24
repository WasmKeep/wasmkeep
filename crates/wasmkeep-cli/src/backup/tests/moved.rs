//! An archive copied under another prefix (#892). `complete` and the app
//! records name their chunks with the prefix the run was written under:
//! the copy's own are read, under every check of a run read in place.
use super::*;

/// The keys of `from` under `fleet`, copied under `prefix` in `to`.
async fn copy_archive(from: &Store, to: &Store, prefix: &str) {
    for (tail, meta) in list_bounded(from, "fleet/").await.unwrap() {
        let bytes = read(from, meta.location.as_ref(), MAX).await.unwrap();
        put(to, &key(prefix, &tail), bytes, true).await.unwrap();
    }
}
async fn create_under(f: &Fixture, dest: &Store, prefix: &str) -> String {
    create(&f.args(), &f.source, "", dest, prefix)
        .await
        .unwrap()
}
/// An app with a file and an asset, and its archive under `fleet`.
async fn archived() -> (Fixture, String) {
    let f = Fixture::new().await;
    put_file(
        &f.source,
        &fresh_epoch(),
        &alice_ns("0"),
        "photos/a.jpg",
        b"jpeg",
        "image/jpeg",
    )
    .await;
    deploy_assets(&f.source).await;
    let id = create_under(&f, &f.dest, "fleet").await;
    (f, id)
}
/// Replaces `complete`, and the root that names its digest.
async fn rewrite_complete(store: &Store, prefix: &str, id: &str, complete: &Value) {
    let base = key(prefix, &format!("runs/{id}"));
    let hash = json_put(store, &key(&base, "complete"), complete, true)
        .await
        .unwrap();
    json_put(
        store,
        &key(&base, "root"),
        &json!({"run":id,"sha256":hash}),
        true,
    )
    .await
    .unwrap();
}
async fn refusal(store: &Store, prefix: &str, id: &str) -> String {
    format!("{:#}", load(store, prefix, id).await.map(drop).unwrap_err())
}

#[tokio::test]
async fn an_archive_copied_under_another_prefix_verifies_and_restores() {
    let (f, id) = archived().await;
    for prefix in ["", "elsewhere", "fleet/nested", "a/b"] {
        let copy: Store = Arc::new(object_store::memory::InMemory::new());
        copy_archive(&f.dest, &copy, prefix).await;
        verify_now(&copy, prefix, &id, None).await.unwrap();
        let target: Store = Arc::new(object_store::memory::InMemory::new());
        restore::execute(
            &restore_args(&id, false),
            &copy,
            prefix,
            &target,
            "",
            std::time::Duration::ZERO,
        )
        .await
        .unwrap();
        let epoch = restored_epoch(&target).await;
        let file = format!(
            "state/acme/shop/blobs/{epoch}/{}/photos/a.jpg",
            alice_ns("0")
        );
        assert_eq!(file_at(&target, &file).await.unwrap().0, b"jpeg");
        assert_eq!(
            read(&target, "apps/acme/shop/current", MAX).await.unwrap(),
            b"v2 2 3\n"
        );
        let tmp = tempfile::tempdir().unwrap();
        export_actor(
            &actor_archive(&copy, prefix),
            Some(&id),
            "acme",
            "shop",
            "counter",
            "alice",
            history::Point::Head,
            &tmp.path().join("actor.db"),
            &[],
            (&f.source, ""),
            &ActorScratch::new().unwrap(),
        )
        .await
        .unwrap();
    }
}

/// The copy stands on its own: the original beside it, which its records
/// name, is never read, whether it is damaged or whole.
#[tokio::test]
async fn a_copy_never_reads_the_archive_it_was_copied_from() {
    let (f, id) = archived().await;
    copy_archive(&f.dest, &f.dest, "copy").await;
    let families = ["actors", "app", "files"];
    let mut chunks = Vec::new();
    for family in families {
        let listed = list_bounded(&f.dest, &format!("fleet/runs/{id}/{family}/"))
            .await
            .unwrap();
        assert!(!listed.is_empty(), "{family}");
        chunks.extend(listed.into_keys().map(|tail| format!("{family}/{tail}")));
    }
    // Each chunk damaged, then gone, in the copy alone: refused, though the
    // original's is whole.
    for chunk in &chunks {
        let path = format!("copy/runs/{id}/{chunk}");
        let whole = read(&f.dest, &path, META_MAX).await.unwrap();
        put(&f.dest, &path, b"[]".to_vec(), true).await.unwrap();
        let error = verify_now(&f.dest, "copy", &id, None).await.unwrap_err();
        assert!(
            error.to_string().contains("manifest digest mismatch"),
            "{chunk}: {error:#}"
        );
        f.dest.delete(&Key::from(path.as_str())).await.unwrap();
        assert!(
            verify_now(&f.dest, "copy", &id, None).await.is_err(),
            "{chunk}"
        );
        put(&f.dest, &path, whole, true).await.unwrap();
    }
    // The original gone: the copy verifies.
    for meta in list_bounded(&f.dest, "fleet/").await.unwrap().values() {
        f.dest.delete(&meta.location).await.unwrap();
    }
    verify_now(&f.dest, "copy", &id, None).await.unwrap();
}

/// Moved or not, a run's chunks are its own: one name each, under the one
/// prefix the run was written under, in their own family.
#[tokio::test]
async fn a_moved_run_keeps_every_membership_check() {
    let (f, id) = archived().await;
    copy_archive(&f.dest, &f.dest, "copy").await;
    let whole = load(&f.dest, "fleet", &id).await.unwrap().complete;
    let chunk = text(&whole["chunks"][0], "key").unwrap().to_owned();
    let app = text(&whole["apps"][0], "key").unwrap().to_owned();
    let mut cases = Vec::new();
    for other in [
        // Under the given prefix, while the run was written under another.
        format!("copy/runs/{id}/actors/00000000"),
        format!("runs/{id}/actors/00000000"),
        // Another run's, and another family's.
        "fleet/runs/other/actors/00000000".to_owned(),
        app.clone(),
        format!("fleet/runs/{id}/actors/"),
        format!("fleet/runs/{id}/started"),
    ] {
        let mut complete = whole.clone();
        complete["chunks"][0]["key"] = json!(other);
        cases.push((complete, "invalid/duplicate chunk"));
    }
    let mut twice = whole.clone();
    let first = twice["chunks"][0].clone();
    twice["chunks"].as_array_mut().unwrap().push(first);
    cases.push((twice, "invalid/duplicate chunk"));
    for other in [
        chunk,
        "fleet/runs/other/app/acme/shop".to_owned(),
        format!("fleet/runs/{id}/app/"),
        "app/acme/shop".to_owned(),
    ] {
        let mut complete = whole.clone();
        complete["apps"][0]["key"] = json!(other);
        cases.push((complete, "invalid/duplicate"));
    }
    let mut twice = whole.clone();
    let first = twice["apps"][0].clone();
    twice["apps"].as_array_mut().unwrap().push(first);
    cases.push((twice, "invalid/duplicate app record"));
    // Every key under one base, that of another run.
    let base = format!("fleet/runs/{id}/");
    for other in ["fleet/runs/other/", "fleet/other/", "elsewhere/"] {
        let mut complete = whole.clone();
        for family in ["chunks", "apps"] {
            for entry in complete[family].as_array_mut().unwrap() {
                let moved = text(entry, "key").unwrap().replace(&base, other);
                entry["key"] = json!(moved);
            }
        }
        cases.push((complete, "is not of run"));
    }
    for (complete, why) in &cases {
        for prefix in ["fleet", "copy"] {
            rewrite_complete(&f.dest, prefix, &id, complete).await;
            let error = refusal(&f.dest, prefix, &id).await;
            assert!(error.contains(why), "{prefix}: {error}");
            rewrite_complete(&f.dest, prefix, &id, &whole).await;
        }
    }
    for prefix in ["fleet", "copy"] {
        verify_now(&f.dest, prefix, &id, None).await.unwrap();
    }
}

/// A file chunk outside the run's recorded prefix is refused with the run.
#[tokio::test]
async fn a_moved_runs_file_chunks_stay_under_its_recorded_prefix() {
    let (f, id) = archived().await;
    copy_archive(&f.dest, &f.dest, "copy").await;
    let whole = load(&f.dest, "fleet", &id).await.unwrap().complete;
    for prefix in ["fleet", "copy"] {
        for other in [
            format!("copy/runs/{id}/files/acme/shop/00000000"),
            "fleet/runs/other/files/acme/shop/00000000".to_owned(),
            format!("fleet/runs/{id}/files/acme/other/00000000"),
        ] {
            let path = format!("{prefix}/runs/{id}/app/acme/shop");
            let bytes = read(&f.dest, &path, META_MAX).await.unwrap();
            let mut app: Value = serde_json::from_slice(&bytes).unwrap();
            app["files"][0]["key"] = json!(other);
            let hash = json_put(&f.dest, &path, &app, true).await.unwrap();
            let mut complete = whole.clone();
            complete["apps"][0]["sha256"] = json!(hash);
            rewrite_complete(&f.dest, prefix, &id, &complete).await;
            let error = verify_now(&f.dest, prefix, &id, None).await.unwrap_err();
            assert!(
                error.to_string().contains("invalid/duplicate file chunk"),
                "{prefix}, {other}: {error:#}"
            );
            put(&f.dest, &path, bytes, true).await.unwrap();
            rewrite_complete(&f.dest, prefix, &id, &whole).await;
        }
    }
}

/// The copy is an archive like another: `create` continues it, `prune`
/// collects it. What `create` writes names the archive's own prefix, as
/// every version before 0.17.5 requires.
#[tokio::test]
async fn a_copy_is_continued_and_pruned() {
    let (mut f, old) = archived().await;
    copy_archive(&f.dest, &f.dest, "copy").await;
    f.increment().await;
    let new = create_under(&f, &f.dest, "copy").await;
    let run = load(&f.dest, "copy", &new).await.unwrap();
    for (family, chunk) in [("chunks", "actors"), ("apps", "app")] {
        for entry in array(&run.complete, family).unwrap() {
            assert!(
                text(entry, "key")
                    .unwrap()
                    .starts_with(&format!("copy/runs/{new}/{chunk}/"))
            );
        }
    }
    let record = read(&f.dest, &format!("copy/runs/{new}/app/acme/shop"), META_MAX)
        .await
        .unwrap();
    let record: Value = serde_json::from_slice(&record).unwrap();
    assert!(
        text(&record["files"][0], "key")
            .unwrap()
            .starts_with(&format!("copy/runs/{new}/files/"))
    );
    verify_now(&f.dest, "copy", &old, None).await.unwrap();
    verify_now(&f.dest, "copy", &new, None).await.unwrap();
    // Both runs kept, every reference of the moved one followed: nothing of
    // it is collected.
    prune::pin(&f.dest, "copy", &old).await.unwrap();
    prune::execute(&f.dest, "copy", 1, prune_time())
        .await
        .unwrap();
    verify_now(&f.dest, "copy", &old, None).await.unwrap();
    verify_now(&f.dest, "copy", &new, None).await.unwrap();
    // The original is untouched by the copy's life.
    verify_now(&f.dest, "fleet", &old, None).await.unwrap();
}

/// `prune` on a copy deletes what no kept run names, and only that: the
/// moved run's own content is named by records of another prefix.
#[tokio::test]
async fn prune_deletes_junk_beside_a_moved_run_and_keeps_the_run() {
    let (mut f, old) = archived().await;
    f.increment().await;
    put(
        &f.source,
        "apps/acme/shop/current",
        b"v1 3 3\n".to_vec(),
        true,
    )
    .await
    .unwrap();
    let kept = create_under(&f, &f.dest, "fleet").await;
    copy_archive(&f.dest, &f.dest, "copy").await;
    let junk = format!("copy/data/{}", digest(b"junk"));
    put(&f.dest, &junk, b"junk".to_vec(), false).await.unwrap();
    // Named by the older run alone, which is not kept.
    let dropped = format!("copy/data/{}", digest(b"v2 2 3\n"));
    assert!(optional(&f.dest, &dropped).await.unwrap().is_some());
    let original = list_bounded(&f.dest, "fleet/").await.unwrap().len();
    prune::execute(&f.dest, "copy", 0, prune_time())
        .await
        .unwrap();
    for gone in [&junk, &dropped] {
        assert!(optional(&f.dest, gone).await.unwrap().is_none(), "{gone}");
    }
    assert!(load(&f.dest, "copy", &old).await.is_err());
    verify_now(&f.dest, "copy", &kept, None).await.unwrap();
    assert_eq!(
        list_bounded(&f.dest, "fleet/").await.unwrap().len(),
        original
    );
    verify_now(&f.dest, "fleet", &old, None).await.unwrap();
}
