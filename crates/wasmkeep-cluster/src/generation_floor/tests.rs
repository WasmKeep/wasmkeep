use super::*;

const fn floor(generation: u64, markers: Markers) -> GenerationFloor {
    GenerationFloor {
        generation,
        markers,
    }
}

#[test]
fn the_generation_floor_is_absent_exact_or_refused() {
    assert_eq!(decode(None), Ok(GenerationFloor::ABSENT));
    assert_eq!(
        floor(7, Markers::Kept).encode(),
        b"wasmkeep-generation-floor 1\n7\nmarkers kept\n"
    );
    for f in [
        floor(0, Markers::Kept),
        floor(1, Markers::None),
        floor(u64::MAX, Markers::None),
    ] {
        assert_eq!(decode(Some(&f.encode())), Ok(f));
    }
    for bad in [
        &b""[..],
        b"wasmkeep-generation-floor 1\n",
        b"wasmkeep-generation-floor 1\n7\n",
        b"wasmkeep-generation-floor 1\n7\nmarkers kept",
        b"wasmkeep-generation-floor 1\n7\nmarkers kept\n\n",
        b"wasmkeep-generation-floor 1\n7\nmarkers some\n",
        b"wasmkeep-generation-floor 1\n07\nmarkers kept\n",
        b"wasmkeep-generation-floor 1\n+7\nmarkers kept\n",
        b"wasmkeep-generation-floor 1\n-7\nmarkers kept\n",
        b"wasmkeep-generation-floor 1\n7 \nmarkers kept\n",
        b"wasmkeep-generation-floor 1\n18446744073709551616\nmarkers kept\n",
        b"wasmkeep-generation-floor 1\r\n7\nmarkers kept\n",
        b"wasmkeep-generation-floor 2\n7\nmarkers kept\n",
        b" wasmkeep-generation-floor 1\n7\nmarkers kept\n",
    ] {
        assert_eq!(
            decode(Some(bad)),
            Err(Unreadable { len: bad.len() }),
            "{:?}",
            String::from_utf8_lossy(bad)
        );
    }
}

/// From 0.15 no `wasmkeep` but 0.14's cleans markers: every refusal of
/// an app whose markers are not cleaned names that cleanup and the
/// release to run it with.
#[test]
fn a_refusal_names_the_cleanup_of_0_14() {
    let app = |upgrade: Minor| AppMarkers {
        app: "t/a".into(),
        upgrade_floor: Ok(Some(upgrade)),
        floor: Ok(Some(floor(3, Markers::Kept))),
        has_state: Some(true),
        deleted: false,
        registered: false,
    };
    let cleaned = app(CLEANED_BY);
    assert_eq!(cleaned.state(), "not cleaned");
    let below = app(Minor { major: 0, minor: 9 });
    for why in [
        SeedError::MarkersKept { key: "k".into() }.to_string(),
        cleaned.detail("s3://b"),
        below.detail("s3://b"),
    ] {
        assert!(
            why.contains("wasmkeep cluster markers clean")
                && why.contains("with a `wasmkeep` of 0.14")
                && why.contains("removed in 0.15"),
            "{why}"
        );
    }
    assert!(
        cleaned
            .detail("s3://b")
            .contains("--bucket s3://b --app t/a --yes")
    );
}

#[test]
fn the_floor_only_goes_up() {
    let a = floor(5, Markers::None);
    let b = floor(9, Markers::Kept);
    assert_eq!(a.max(b), floor(9, Markers::None));
    assert_eq!(b.max(a), floor(9, Markers::None));
    assert_eq!(GenerationFloor::ABSENT.max(a), a);
}

#[cfg(feature = "object-store")]
mod bucket {
    use std::sync::Arc;

    use object_store::memory::InMemory;

    use super::*;
    use crate::object_store::ObjectStoreBucket;

    fn bucket() -> ObjectStoreBucket {
        ObjectStoreBucket::new(Arc::new(InMemory::new()), String::new())
    }

    fn root() -> StateRoot {
        StateRoot::new("", "t", "a")
    }

    async fn body(b: &ObjectStoreBucket, key: &str) -> Option<Vec<u8>> {
        b.get(key).await.unwrap().map(|(body, _)| body)
    }

    #[tokio::test]
    async fn raise_creates_replaces_upward_and_never_over_junk() {
        let b = bucket();
        let k = key(&root());
        assert_eq!(k, "state/t/a/generation-floor");
        let to = floor(4, Markers::Kept);
        assert_eq!(raise(&b, &k, to).await.unwrap(), to);
        assert_eq!(raise(&b, &k, floor(2, Markers::Kept)).await.unwrap(), to);
        assert_eq!(
            raise(&b, &k, floor(0, Markers::None)).await.unwrap(),
            floor(4, Markers::None)
        );
        assert_eq!(
            raise(&b, &k, floor(9, Markers::Kept)).await.unwrap(),
            floor(9, Markers::None),
            "none is never turned back to kept"
        );
        crate::store::Store::put(&b, &k, b"junk".to_vec())
            .await
            .unwrap();
        let err = raise(&b, &k, to).await.unwrap_err();
        assert!(err.to_string().contains(&k), "{err}");
        assert_eq!(body(&b, &k).await.unwrap(), b"junk");
    }

    /// The seed reads the generation floor alone and fails closed,
    /// whatever version the build reports: an app with state and no
    /// floor, or `markers kept`, gives no seed; under `markers none`
    /// the highest of the keys and the floor, nothing written, a marker
    /// under the app never read. An unreadable floor gives none.
    #[tokio::test]
    async fn the_seed_reads_the_floor_alone_and_fails_closed() {
        let b = bucket();
        let r = root();
        let fk = key(&r);
        let lk = "state/t/a/leases/c/x";
        let open = async || Ok(true);
        // State and no floor: refused, nothing written.
        crate::store::Store::put(&b, lk, b"wasmkeep-lease 2\n50\n".to_vec())
            .await
            .unwrap();
        assert_eq!(
            seed(&b, &r, 3, open).await,
            Err(SeedError::MarkersKept { key: fk.clone() })
        );
        assert_eq!(body(&b, &fk).await, None);
        raise(&b, &fk, floor(8, Markers::Kept)).await.unwrap();
        assert!(matches!(
            seed(&b, &r, 3, open).await,
            Err(SeedError::MarkersKept { .. })
        ));
        // A marker above both is not read: the cleanup folded it into
        // the floor before `none` was written.
        raise(&b, &fk, floor(0, Markers::None)).await.unwrap();
        assert_eq!(seed(&b, &r, 3, open).await, Ok(8), "the floor above");
        assert_eq!(seed(&b, &r, 20, open).await, Ok(20), "the keys above");
        assert_eq!(
            body(&b, lk).await.unwrap(),
            b"wasmkeep-lease 2\n50\n".to_vec(),
            "left"
        );
        crate::store::Store::put(&b, &fk, b"junk".to_vec())
            .await
            .unwrap();
        assert!(matches!(
            seed(&b, &r, 3, open).await,
            Err(SeedError::Unreadable { ref key, len: 4 }) if *key == fk
        ));
    }

    /// An app that holds nothing gets `markers none` at its first seed
    /// once its gate is open (then it is found); a closed gate, or no
    /// answer from it, writes nothing; one with state gets nothing; a
    /// deleted app and one being restored get nothing; an existing
    /// floor is read and never merged.
    #[tokio::test]
    async fn an_empty_app_gets_markers_none_and_no_other_does() {
        use crate::store::Store as _;
        let b = bucket();
        let r = root();
        assert_eq!(read_or_absent(&b, &r).await, Ok(Empty::Creatable));
        assert_eq!(
            create_if_empty(&b, &r, async || Ok(false)).await,
            Ok(Empty::Gated)
        );
        assert_eq!(
            seed(&b, &r, 0, async || Ok(false)).await,
            Err(SeedError::Gated)
        );
        assert!(matches!(
            create_if_empty(&b, &r, async || Err(FloorError::Bucket("x".into()))).await,
            Err(FloorError::Bucket(_))
        ));
        assert_eq!(body(&b, &key(&r)).await, None, "nothing written");
        assert_eq!(seed(&b, &r, 2, async || Ok(true)).await, Ok(2));
        assert_eq!(read_or_absent(&b, &r).await, Ok(Empty::Found(EMPTY)));
        assert_eq!(
            create_if_empty(&b, &r, async || Ok(true)).await,
            Ok(Empty::Found(EMPTY))
        );
        // Another app whose name starts with this one's is not state.
        let other = StateRoot::new("", "t", "ab");
        b.put(
            "state/t/a/owners/c/x",
            b"wasmkeep-owner 1\n- -\n4\n".to_vec(),
        )
        .await
        .unwrap();
        b.delete(&key(&r)).await.unwrap();
        assert_eq!(
            create_if_empty(&b, &r, async || Ok(true)).await,
            Ok(Empty::HasState)
        );
        assert_eq!(body(&b, &key(&r)).await, None, "nothing written");
        assert_eq!(
            create_if_empty(&b, &other, async || Ok(true)).await,
            Ok(Empty::Created(EMPTY))
        );
        // A front's files are not state a marker accompanies.
        let files = StateRoot::new("", "t", "files");
        b.put("state/t/files/blobs/f/x", b"x".to_vec())
            .await
            .unwrap();
        b.put("state/t/files/blob-usage/u", b"x".to_vec())
            .await
            .unwrap();
        assert_eq!(
            create_if_empty(&b, &files, async || Ok(true)).await,
            Ok(Empty::Created(EMPTY))
        );
        // Deleted, or being restored: nothing written.
        for (app, marker, want) in [
            ("gone", "deleted", Empty::Deleted),
            ("back", "restoring", Empty::Restoring),
        ] {
            let fenced = StateRoot::new("", "t", app);
            b.put(&format!("apps/t/{app}/{marker}"), b"x".to_vec())
                .await
                .unwrap();
            assert_eq!(
                create_if_empty(&b, &fenced, async || Ok(true)).await,
                Ok(want)
            );
            assert_eq!(
                seed(&b, &fenced, 0, async || Ok(true)).await,
                Err(SeedError::Fenced)
            );
            assert_eq!(body(&b, &key(&fenced)).await, None);
        }
        // A tombstone written between the checks and the create: the
        // object just created is removed.
        let late = StateRoot::new("", "t", "late");
        let gate = async || {
            b.put("apps/t/late/deleted", b"x".to_vec()).await.unwrap();
            Ok(true)
        };
        assert_eq!(create_if_empty(&b, &late, gate).await, Ok(Empty::Deleted));
        assert_eq!(body(&b, &key(&late)).await, None, "removed");
        // A restore fence: the object is left (by then it may be the
        // restore's, which raises or clears a floor it finds).
        let fenced_late = StateRoot::new("", "t", "fenced-late");
        let gate = async || {
            b.put("apps/t/fenced-late/restoring", b"x".to_vec())
                .await
                .unwrap();
            Ok(true)
        };
        assert_eq!(
            create_if_empty(&b, &fenced_late, gate).await,
            Ok(Empty::Restoring)
        );
        assert_eq!(
            body(&b, &key(&fenced_late)).await,
            Some(EMPTY.encode()),
            "left"
        );
        // A floor another writer left between the read and the create
        // is found as it is: `kept` is never turned to `none`.
        let raced = StateRoot::new("", "t", "raced");
        let gate = async || {
            raise(&b, &key(&raced), floor(9, Markers::Kept))
                .await
                .unwrap();
            Ok(true)
        };
        assert_eq!(
            create_if_empty(&b, &raced, gate).await,
            Ok(Empty::Found(floor(9, Markers::Kept)))
        );
        assert_eq!(
            read(&b, &key(&raced)).await.unwrap().0,
            floor(9, Markers::Kept)
        );
    }
}
