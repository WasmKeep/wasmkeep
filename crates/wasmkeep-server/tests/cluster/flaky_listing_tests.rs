//! The fault-injecting store preserves offset pushdown and its listing behavior.
use super::*;
use futures_util::{StreamExt as _, TryStreamExt as _};
use object_store::path::Path as StorePath;

/// Records whether a range reached the bucket, rather than being filtered by
/// the wrapper after listing every preceding page.
#[derive(Debug, Default)]
struct Listed {
    offsets: std::sync::Mutex<Vec<Option<StorePath>>>,
}

impl Listed {
    fn objects(
        &self,
        prefix: Option<&StorePath>,
        offset: Option<&StorePath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.offsets.lock().unwrap().push(offset.cloned());
        let objects = [
            "p/history/a",
            "p/history/b",
            "p/deletes/a",
            "p/owners/t/a",
            "p/owners/t/b",
            "nodes/a",
            "nodes/b",
        ]
        .into_iter()
        .map(StorePath::from)
        .filter(|key| prefix.is_none_or(|p| key.prefix_match(p).is_some()))
        .filter(|key| offset.is_none_or(|o| key > o))
        .map(|location| {
            Ok(object_store::ObjectMeta {
                location,
                last_modified: std::time::SystemTime::now().into(),
                size: 1,
                e_tag: None,
                version: None,
            })
        })
        .collect::<Vec<_>>();
        futures_util::stream::iter(objects).boxed()
    }
}

impl std::fmt::Display for Listed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Listed")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Listed {
    async fn put_opts(
        &self,
        _: &StorePath,
        _: object_store::PutPayload,
        _: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        unreachable!()
    }
    async fn put_multipart_opts(
        &self,
        _: &StorePath,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        unreachable!()
    }
    async fn get_opts(
        &self,
        _: &StorePath,
        _: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        unreachable!()
    }
    fn delete_stream(
        &self,
        _: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
        unreachable!()
    }
    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.objects(prefix, None)
    }
    fn list_with_offset(
        &self,
        prefix: Option<&StorePath>,
        offset: &StorePath,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.objects(prefix, Some(offset))
    }
    async fn list_with_delimiter(
        &self,
        _: Option<&StorePath>,
    ) -> object_store::Result<object_store::ListResult> {
        unreachable!()
    }
    async fn copy_opts(
        &self,
        _: &StorePath,
        _: &StorePath,
        _: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        unreachable!()
    }
}

#[tokio::test]
async fn offsets_reach_the_bucket_without_reading_earlier_pages() {
    let inner = Arc::new(Listed::default());
    let flaky = Flaky::new(inner.clone(), Arc::default());
    let prefix = StorePath::from("p/history");
    let offset = StorePath::from("p/history/a");
    let all: Vec<_> = flaky.list(Some(&prefix)).try_collect().await.unwrap();
    assert_eq!(all.len(), 2);
    let later: Vec<_> = flaky
        .list_with_offset(Some(&prefix), &offset)
        .try_collect()
        .await
        .unwrap();
    assert_eq!(later.len(), 1);
    assert_eq!(later[0].location.as_ref(), "p/history/b");
    assert_eq!(*inner.offsets.lock().unwrap(), vec![None, Some(offset)]);
}

#[tokio::test]
async fn offsets_keep_listing_failures_hidden_deletes_and_ages() {
    let inner = Arc::new(Listed::default());
    let flaky = Flaky::new(inner.clone(), Arc::default());
    let prefix = StorePath::from("p");
    let offset = StorePath::from("p/0");
    *flaky.fail_next_list_of.lock().unwrap() = Some("p".into());
    assert!(
        flaky
            .list_with_offset(Some(&prefix), &offset)
            .next()
            .await
            .unwrap()
            .is_err()
    );
    assert!(flaky.fail_next_list_of.lock().unwrap().is_none());
    for (name, flag) in [
        ("control", &flaky.fail_control_list),
        ("nodes", &flaky.fail_node_list),
    ] {
        flag.store(true, Ordering::SeqCst);
        assert!(
            flaky
                .list_with_offset(Some(&StorePath::from(name)), &offset)
                .next()
                .await
                .unwrap()
                .is_err()
        );
        flag.store(false, Ordering::SeqCst);
    }
    assert!(
        inner.offsets.lock().unwrap().is_empty(),
        "failed listings never reach the bucket"
    );
    flaky.hide_delete_requests.store(true, Ordering::SeqCst);
    *flaky.listed_aged.lock().unwrap() = Some(("p/history/a".into(), Duration::from_secs(3600)));
    flaky
        .aged_history
        .lock()
        .unwrap()
        .insert("p/history/b".into());
    let listed: Vec<_> = flaky
        .list_with_offset(Some(&prefix), &offset)
        .try_collect()
        .await
        .unwrap();
    assert_eq!(listed.len(), 4);
    assert!(
        listed
            .iter()
            .all(|m| !m.location.as_ref().contains("/deletes/"))
    );
    for (key, seconds) in [("p/history/a", 3600), ("p/history/b", 7200)] {
        let meta = listed.iter().find(|m| m.location.as_ref() == key).unwrap();
        let age = std::time::SystemTime::now()
            .duration_since(meta.last_modified.into())
            .unwrap();
        assert!(
            (seconds..seconds + 2).contains(&age.as_secs()),
            "{key}: {age:?}"
        );
    }
    assert_eq!(*inner.offsets.lock().unwrap(), vec![Some(offset)]);
}

#[tokio::test(start_paused = true)]
async fn offsets_keep_held_and_delayed_listings() {
    let inner = Arc::new(Listed::default());
    let flaky = Flaky::new(inner.clone(), Arc::default());
    let prefix = StorePath::from("p/history");
    let offset = StorePath::from("p/history/a");
    let (entered, seen) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    *flaky.hold_next_list_of.lock().unwrap() = Some(HeldListing {
        prefix: prefix.to_string(),
        entered,
        release: wait,
    });
    let listing = flaky.list_with_offset(Some(&prefix), &offset);
    let held = tokio::spawn(async move { listing.try_collect::<Vec<_>>().await.unwrap() });
    seen.await.unwrap();
    assert!(!held.is_finished());
    assert!(inner.offsets.lock().unwrap().is_empty());
    release.send(()).unwrap();
    assert_eq!(held.await.unwrap()[0].location.as_ref(), "p/history/b");
    for (prefix, offset, kind) in [
        ("p/history", "p/history/a", 0),
        ("nodes", "nodes/a", 1),
        ("p/owners/t", "p/owners/t/a", 2),
    ] {
        *flaky.delay_lists_of.lock().unwrap() =
            (kind == 0).then(|| (prefix.into(), Duration::from_secs(2)));
        flaky
            .delay_node_lists_ms
            .store(if kind == 1 { 2000 } else { 0 }, Ordering::SeqCst);
        flaky
            .delay_owner_lists_ms
            .store(if kind == 2 { 2000 } else { 0 }, Ordering::SeqCst);
        let started = tokio::time::Instant::now();
        let listed: Vec<_> = flaky
            .list_with_offset(Some(&StorePath::from(prefix)), &StorePath::from(offset))
            .try_collect()
            .await
            .unwrap();
        assert_eq!(listed.len(), 1);
        assert!(started.elapsed() >= Duration::from_secs(2));
        assert_eq!(
            inner.offsets.lock().unwrap().last(),
            Some(&Some(StorePath::from(offset)))
        );
    }
    assert_eq!(flaky.owner_lists_taken.lock().unwrap().len(), 1);
    assert_eq!(flaky.owner_lists_done.load(Ordering::SeqCst), 1);
}
