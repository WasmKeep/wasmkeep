//! The throttle on an actor's collection passes (ADR 0012): a pass after
//! a periodic snapshot lists the actor's history only when something in
//! it can be old enough to delete, and nothing due is ever skipped, across
//! a restart included.

#![allow(clippy::unwrap_used, clippy::expect_used)] // test code

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::{StreamExt as _, TryStreamExt as _};
use object_store::path::Path as StorePath;
use object_store::{ObjectStore, ObjectStoreExt as _, PutOptions, PutPayload};
use wasmkeep_cluster::replication::{Segment, SegmentId, segment_key, snapshot_key};

use super::*;
use crate::cluster::LeaseView;

const PREFIX: &str = "actors/t/c/a/";
const HOUR: Duration = Duration::from_secs(3_600);

/// A bucket that counts its listings, and lists every object as written
/// `age_ms` earlier than it was (time passing for the bucket).
#[derive(Debug, Default)]
struct Aging {
    inner: object_store::memory::InMemory,
    lists: AtomicUsize,
    age_ms: AtomicI64,
    /// Listed two hours older still (a late landing with an early time).
    backdated: std::sync::Mutex<std::collections::HashSet<String>>,
}

impl std::fmt::Display for Aging {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Aging")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Aging {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &StorePath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.lists.fetch_add(1, Ordering::SeqCst);
        let age = Duration::from_millis(u64::try_from(self.age_ms.load(Ordering::SeqCst)).unwrap());
        let backdated = self.backdated.lock().unwrap().clone();
        self.inner
            .list(prefix)
            .map(move |m| {
                m.map(|mut m| {
                    m.last_modified -= age;
                    if backdated.contains(m.location.as_ref()) {
                        m.last_modified -= 2 * HOUR;
                    }
                    m
                })
            })
            .boxed()
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.lists.fetch_add(1, Ordering::SeqCst);
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

impl Aging {
    fn listings(&self) -> usize {
        self.lists.load(Ordering::SeqCst)
    }

    /// Time passes: for the bucket's objects, and for `collection`'s clock.
    fn pass_time(&self, collection: &Collection, by: Duration) {
        let ms = i64::try_from(by.as_millis()).unwrap();
        self.age_ms.fetch_add(ms, Ordering::SeqCst);
        collection.clock_ahead_ms.fetch_add(ms, Ordering::SeqCst);
    }

    async fn keys(&self) -> Vec<String> {
        self.inner
            .list(Some(&StorePath::from(PREFIX.trim_end_matches('/'))))
            .map_ok(|m| m.location.to_string())
            .try_collect()
            .await
            .unwrap()
    }
}

fn id(txid: u64) -> SegmentId {
    SegmentId {
        generation: 1,
        txid,
    }
}

/// Generation 1 writes segments `from..=to` and a snapshot at `to`.
async fn write(store: &Aging, from: u64, to: u64) {
    for txid in from..=to {
        let key = segment_key(&Segment {
            id: id(txid),
            parent_generation: 1,
        });
        store
            .inner
            .put(&StorePath::from(format!("{PREFIX}{key}")), vec![1].into())
            .await
            .unwrap();
    }
    store
        .inner
        .put(
            &StorePath::from(format!("{PREFIX}{}", snapshot_key(id(to)))),
            vec![1].into(),
        )
        .await
        .unwrap();
}

/// Every segment below `txid` and every snapshot before it are gone; the
/// snapshot at `txid` is there.
async fn assert_collected_below(store: &Aging, txid: u64) {
    let keys = store.keys().await;
    let key = |k: String| format!("{PREFIX}{k}");
    assert!(keys.contains(&key(snapshot_key(id(txid)))), "{keys:?}");
    for t in 1..txid {
        let segment = key(segment_key(&Segment {
            id: id(t),
            parent_generation: 1,
        }));
        assert!(!keys.contains(&segment), "{segment} kept: {keys:?}");
        assert!(!keys.contains(&key(snapshot_key(id(t)))), "{keys:?}");
    }
}

/// One request for a pass after the snapshot at `snapshot`, as a periodic
/// snapshot asks for it, and its end.
async fn pass(store: &Arc<Aging>, collection: &Arc<Collection>, generation: u64, snapshot: u64) {
    let collector = crate::replica::Collector::for_tests(
        Arc::clone(store) as Arc<dyn ObjectStore>,
        PREFIX,
        generation,
        LeaseView::always_valid(generation),
    );
    spawn_collection(
        ActorAddress::new("t", "c", "a").unwrap(),
        Arc::clone(collection),
        CollectRequest {
            collector,
            snapshot: SegmentId {
                generation,
                txid: snapshot,
            },
            retention: HOUR,
            erase: false,
        },
    );
    for _ in 0..500 {
        if !collection.state.lock().unwrap().running {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the pass did not end");
}

/// Nothing old enough: the first pass lists and deletes nothing, and the
/// passes after it, the same snapshot's or a newer one's, list nothing
/// while nothing can have aged past the retention window.
#[tokio::test]
async fn a_pass_with_nothing_old_enough_does_not_list() {
    let store = Arc::new(Aging::default());
    let collection = Arc::new(Collection::default());
    write(&store, 1, 3).await;
    pass(&store, &collection, 1, 3).await;
    assert_eq!(store.listings(), 1, "the first pass lists");
    assert_eq!(store.keys().await.len(), 4, "nothing deleted");
    pass(&store, &collection, 1, 3).await;
    write(&store, 4, 6).await;
    pass(&store, &collection, 1, 6).await;
    store.pass_time(&collection, Duration::from_secs(240));
    pass(&store, &collection, 1, 6).await;
    assert_eq!(store.listings(), 1, "nothing could be deleted: no listing");
    assert_eq!(store.keys().await.len(), 8);
    // However: once [`COLLECT_RELIST_AFTER`] has passed since the last
    // pass, one lists again (an object that became visible late), and
    // the time runs again from it.
    store.pass_time(&collection, Duration::from_secs(61));
    pass(&store, &collection, 1, 6).await;
    assert_eq!(store.listings(), 2, "listed after five minutes");
    pass(&store, &collection, 1, 6).await;
    assert_eq!(store.listings(), 2);
}

/// An object that becomes visible only after a pass's listing, with a
/// `last_modified` older than that pass's bound (an upload given up that
/// lands long after), is collected within [`COLLECT_RELIST_AFTER`] of the
/// last pass, never held for a whole window.
#[tokio::test]
async fn a_late_object_older_than_the_bound_is_collected_soon() {
    let store = Arc::new(Aging::default());
    // Five minutes, as 300 ms here.
    let collection = Arc::new(Collection {
        relist_after: Duration::from_millis(300),
        ..Collection::default()
    });
    write(&store, 1, 3).await;
    pass(&store, &collection, 1, 3).await;
    assert_eq!(store.listings(), 1);
    // Segment 4 lands late, carrying a time two hours back.
    write(&store, 4, 5).await;
    let late = format!(
        "{PREFIX}{}",
        segment_key(&Segment {
            id: id(4),
            parent_generation: 1,
        })
    );
    store.backdated.lock().unwrap().insert(late.clone());
    pass(&store, &collection, 1, 5).await;
    assert_eq!(store.listings(), 1, "held back by the bound");
    assert!(
        collection.state.lock().unwrap().deferred.is_some(),
        "deferred"
    );
    // No other request comes: the deferred one runs on its own.
    for _ in 0..300 {
        if store.listings() == 2 && !collection.state.lock().unwrap().running {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(store.listings(), 2, "listed again after five minutes");
    let keys = store.keys().await;
    assert!(!keys.contains(&late), "the late segment went: {keys:?}");
    assert_eq!(
        keys.len(),
        6,
        "the rest is younger than the window: {keys:?}"
    );
}

/// A steady writer older than the window: every pass leaves objects just
/// inside it, so the bound alone would let a pass run after every
/// snapshot. The floor holds the next one back until five minutes after
/// the last, and the deferred pass then collects what is due.
#[tokio::test]
async fn a_steady_writer_past_its_first_window_is_listed_at_the_floor() {
    let store = Arc::new(Aging::default());
    // Five minutes, as 300 ms here.
    let collection = Arc::new(Collection {
        relist_after: Duration::from_millis(300),
        ..Collection::default()
    });
    // Everything the bucket holds is two hours old.
    let ms = i64::try_from((2 * HOUR).as_millis()).unwrap();
    store.age_ms.store(ms, Ordering::SeqCst);
    write(&store, 1, 3).await;
    pass(&store, &collection, 1, 3).await;
    assert_eq!(store.listings(), 1);
    assert_collected_below(&store, 3).await;
    write(&store, 4, 6).await;
    pass(&store, &collection, 1, 6).await;
    assert_eq!(store.listings(), 1, "held back by the floor");
    for _ in 0..300 {
        if store.listings() == 2 && !collection.state.lock().unwrap().running {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(store.listings(), 2, "the deferred pass ran at the floor");
    assert_collected_below(&store, 6).await;
}

/// Once the oldest object kept has aged past the retention window, the
/// next pass lists and collects what is due, the history a newer snapshot
/// made unneeded since the last listing included.
#[tokio::test]
async fn a_pass_after_the_retention_window_collects_what_is_due() {
    let store = Arc::new(Aging::default());
    let collection = Arc::new(Collection::default());
    write(&store, 1, 3).await;
    pass(&store, &collection, 1, 3).await;
    write(&store, 4, 6).await;
    store.pass_time(&collection, HOUR + Duration::from_secs(60));
    pass(&store, &collection, 1, 6).await;
    assert_eq!(store.listings(), 2, "due: listed");
    assert_collected_below(&store, 6).await;
}

/// The throttle is in memory: a restarted node (a fresh `Collection`) lists
/// at its first pass and collects what is due, and so does a new
/// generation's hold on the same `Collection`.
#[tokio::test]
async fn a_restart_or_a_new_hold_does_not_lose_a_due_collection() {
    let store = Arc::new(Aging::default());
    let before = Arc::new(Collection::default());
    write(&store, 1, 3).await;
    pass(&store, &before, 1, 3).await;
    assert_eq!(store.listings(), 1);
    // The node restarts after the window: the bucket's objects aged, and
    // the new process starts with no throttle.
    let ms = i64::try_from((HOUR + Duration::from_secs(60)).as_millis()).unwrap();
    store.age_ms.fetch_add(ms, Ordering::SeqCst);
    let after = Arc::new(Collection::default());
    pass(&store, &after, 1, 3).await;
    assert_eq!(store.listings(), 2, "listed at once");
    assert_collected_below(&store, 3).await;

    // A new hold, generation 2, on the old `Collection` whose clock never
    // moved: not throttled by what generation 1's pass recorded.
    write(&store, 4, 4).await;
    pass(&store, &before, 2, 4).await;
    assert_eq!(store.listings(), 3, "another generation's pass lists");
}
