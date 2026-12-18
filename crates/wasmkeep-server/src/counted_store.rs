//! A bucket wrapper that counts requests by operation, key family and
//! outcome for `wasmkeep_bucket_requests_total`. Every bucket access of a node goes
//! through it: leases, heartbeats, the alarm index, replication, restore and
//! the deployed app it follows.
//!
//! One call is one count, under the family of its key (a listing: of its
//! prefix; a copy or rename: of its source), from the fixed set
//! [`FAMILIES`] that the trace spans also use. A listing counts once however many pages the
//! store fetches (S3 returns 1,000 keys per page), and a multipart upload
//! counts once when it starts.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt as _;
use futures_util::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
};

use crate::metrics::{METRICS, inc};

/// `store`, with each request counted.
pub(crate) fn counted(store: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    Arc::new(Counted { inner: store })
}

#[derive(Debug)]
struct Counted {
    inner: Arc<dyn ObjectStore>,
}

impl fmt::Display for Counted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.inner, f)
    }
}

/// The outcome label. Lost races for a conditional write (`precondition`)
/// and missing objects (`not_found`) are how the lease protocol and the
/// readers work, so they are kept apart from failures (`error`).
fn status<T>(result: &Result<T>) -> &'static str {
    match result {
        Ok(_) => "ok",
        Err(object_store::Error::NotFound { .. }) => "not_found",
        Err(
            object_store::Error::AlreadyExists { .. }
            | object_store::Error::Precondition { .. }
            | object_store::Error::NotModified { .. },
        ) => "precondition",
        Err(_) => "error",
    }
}

fn count(operation: &str, family: &str, status: &str, took: Duration) {
    inc(&METRICS.bucket_requests.get(&[
        ("operation", operation),
        ("status", status),
        ("family", family),
    ]));
    METRICS
        .bucket_request_seconds
        .get(&[("operation", operation), ("status", status)])
        .observe(took);
}

/// `family` of `wasmkeep_bucket_requests_total` and of the `bucket` trace
/// span: what a key holds. Every value [`key_family`] returns.
pub(crate) const FAMILIES: [&str; 17] = [
    "nodes", "control", "formats", "apps", "assets", "wal", "snapshot", "history", "owners",
    "leases", "alarms", "moves", "deletes", "restores", "ended", "blobs", "other",
];

/// What a key holds, read at the place the layout puts it: the first
/// segment that is one of the bucket's roots (only the operator's prefix
/// comes before it), then the folder at its fixed depth. A tenant, app,
/// class or actor named like a family is never read as one. A listing's
/// prefix is read the same way, so a listing of a whole root or of no
/// prefix, and a delete that failed before naming its key, are `other`.
pub(crate) fn key_family(key: &str) -> &'static str {
    let mut parts = key.split('/').skip_while(|p| !ROOTS.contains(p));
    match parts.next() {
        Some("nodes") => "nodes",
        // `control/changed`, `control/drain/<node>`: the operator's
        // cluster-wide requests and their change marker.
        Some("control") => "control",
        Some("formats") => "formats",
        // `apps/<tenant>/<app>/...`: a deploy, or its static assets.
        Some("apps") => match parts.nth(2) {
            Some("_assets") => "assets",
            _ => "apps",
        },
        // `state/<tenant>/<app>/<folder>/...`
        Some("state") => match parts.nth(2) {
            // `actors/<class>/<name>/{wal,snapshot}/...`
            Some("actors") => match parts.nth(2) {
                Some("wal") => "wal",
                Some("snapshot") => "snapshot",
                _ => "history",
            },
            Some("owners") => "owners",
            Some("leases") => "leases",
            Some("alarms") => "alarms",
            Some("moves") => "moves",
            Some("deletes") => "deletes",
            Some("restores") => "restores",
            // The ended index (ADR 0054).
            Some("ended") => "ended",
            // The files, their usage and the records of their sweeps.
            Some("blobs" | "blob-usage" | "blob-sweeps") => "blobs",
            _ => "other",
        },
        _ => "other",
    }
}
const ROOTS: [&str; 5] = ["state", "apps", "nodes", "control", "formats"];

/// Counts and times the call that began at `started`.
fn record<T>(
    operation: &str,
    family: &'static str,
    started: Instant,
    mut trace: crate::traces::Span,
    result: Result<T>,
) -> Result<T> {
    trace.attribute("outcome", status(&result));
    count(operation, family, status(&result), started.elapsed());
    result
}

/// Counts a listing once: as an error at its first failed item, otherwise
/// as ok when it ends or is dropped.
fn counted_listing<T: Send + 'static>(
    prefix: Option<&Path>,
    trace: crate::traces::Span,
    stream: BoxStream<'static, Result<T>>,
) -> BoxStream<'static, Result<T>> {
    struct Once(
        Option<&'static str>,
        Instant,
        crate::traces::Span,
        &'static str,
    );
    impl Drop for Once {
        fn drop(&mut self) {
            self.2.attribute("outcome", self.0.unwrap_or("ok"));
            count("list", self.3, self.0.unwrap_or("ok"), self.1.elapsed());
        }
    }
    let family = key_family(prefix.map_or("", |p| p.as_ref()));
    let mut once = Once(None, Instant::now(), trace, family);
    stream
        .map(move |item| {
            if once.0.is_none()
                && let Err(_) = &item
            {
                once.0 = Some(status(&item));
            }
            item
        })
        .boxed()
}

#[async_trait]
#[deny(clippy::missing_trait_methods)]
impl ObjectStore for Counted {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let started = Instant::now();
        record(
            "put",
            key_family(location.as_ref()),
            started,
            crate::traces::bucket("put", location.as_ref()),
            self.inner.put_opts(location, payload, opts).await,
        )
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let started = Instant::now();
        record(
            "multipart",
            key_family(location.as_ref()),
            started,
            crate::traces::bucket("multipart", location.as_ref()),
            self.inner.put_multipart_opts(location, opts).await,
        )
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let operation = if options.head { "head" } else { "get" };
        let started = Instant::now();
        record(
            operation,
            key_family(location.as_ref()),
            started,
            crate::traces::bucket(operation, location.as_ref()),
            self.inner.get_opts(location, options).await,
        )
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let started = Instant::now();
        record(
            "get",
            key_family(location.as_ref()),
            started,
            crate::traces::bucket("get", location.as_ref()),
            self.inner.get_ranges(location, ranges).await,
        )
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        // Each item is timed from the one before it (the first from the
        // call), so a batched delete's time is shared out, not repeated.
        let mut last = Instant::now();
        let context = crate::traces::current();
        self.inner
            .delete_stream(locations)
            .map(move |r| {
                let started = std::mem::replace(&mut last, Instant::now());
                crate::traces::with_context(context, || {
                    let key = r.as_ref().map_or("", |p| p.as_ref());
                    let trace = crate::traces::bucket_delete(started, key);
                    let family = key_family(key);
                    record("delete", family, started, trace, r)
                })
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        counted_listing(
            prefix,
            crate::traces::bucket("list", prefix.map_or("", |p| p.as_ref())),
            self.inner.list(prefix),
        )
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        counted_listing(
            prefix,
            crate::traces::bucket("list", prefix.map_or("", |p| p.as_ref())),
            self.inner.list_with_offset(prefix, offset),
        )
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let started = Instant::now();
        record(
            "list",
            key_family(prefix.map_or("", |p| p.as_ref())),
            started,
            crate::traces::bucket("list", prefix.map_or("", |p| p.as_ref())),
            self.inner.list_with_delimiter(prefix).await,
        )
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        let started = Instant::now();
        record(
            "copy",
            key_family(from.as_ref()),
            started,
            crate::traces::bucket("copy", from.as_ref()),
            self.inner.copy_opts(from, to, options).await,
        )
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        let started = Instant::now();
        record(
            "rename",
            key_family(from.as_ref()),
            started,
            crate::traces::bucket("rename", from.as_ref()),
            self.inner.rename_opts(from, to, options).await,
        )
    }
}

#[cfg(test)]
mod tests {
    use object_store::memory::InMemory;
    use object_store::{ObjectStoreExt as _, PutMode};

    use super::*;
    use crate::metrics::{Gauges, render};

    fn line(page: &str, labels: &str) -> u64 {
        let prefix = format!("wasmkeep_bucket_requests_total{{{labels}}} ");
        page.lines()
            .find_map(|l| l.strip_prefix(&prefix))
            .map_or(0, |v| v.parse().unwrap())
    }

    #[tokio::test]
    async fn requests_are_counted_by_operation_status_and_family() {
        let store = counted(Arc::new(InMemory::new()));
        let key = Path::from("nodes/a");
        store.put(&key, PutPayload::from("x")).await.unwrap();
        let create = PutOptions {
            mode: PutMode::Create,
            ..PutOptions::default()
        };
        assert!(
            store
                .put_opts(&key, PutPayload::from("y"), create)
                .await
                .is_err()
        );
        store.get(&key).await.unwrap();
        store.head(&key).await.unwrap();
        assert!(store.get(&Path::from("control/changed")).await.is_err());
        assert!(
            store
                .get(&Path::from("pre/apps/acme/shop/deleted"))
                .await
                .is_err()
        );
        let listed: Vec<_> = store.list(Some(&Path::from("nodes"))).collect().await;
        assert_eq!(listed.len(), 1);
        store
            .list_with_delimiter(Some(&Path::from("state/acme/shop/moves")))
            .await
            .unwrap();
        store
            .copy(&key, &Path::from("state/acme/shop/owners/c/1"))
            .await
            .unwrap();
        store.delete(&key).await.unwrap();
        let unlabelled: Vec<_> = store.list(None).collect().await;
        assert_eq!(unlabelled.len(), 1);

        let page = render(Gauges::default());
        assert!(
            page.contains("# TYPE wasmkeep_bucket_requests_total counter\n"),
            "{page}"
        );
        for (labels, n) in [
            ("operation=\"put\",status=\"ok\",family=\"nodes\"", 1),
            (
                "operation=\"put\",status=\"precondition\",family=\"nodes\"",
                1,
            ),
            ("operation=\"get\",status=\"ok\",family=\"nodes\"", 1),
            (
                "operation=\"get\",status=\"not_found\",family=\"control\"",
                1,
            ),
            ("operation=\"get\",status=\"not_found\",family=\"apps\"", 1),
            ("operation=\"head\",status=\"ok\",family=\"nodes\"", 1),
            ("operation=\"list\",status=\"ok\",family=\"nodes\"", 1),
            ("operation=\"list\",status=\"ok\",family=\"moves\"", 1),
            ("operation=\"list\",status=\"ok\",family=\"other\"", 1),
            ("operation=\"copy\",status=\"ok\",family=\"nodes\"", 1),
            ("operation=\"delete\",status=\"ok\",family=\"nodes\"", 1),
        ] {
            assert_eq!(line(&page, labels), n, "{labels} in\n{page}");
        }
        // The latency histogram stays by operation and status alone.
        assert!(
            page.contains(
                "wasmkeep_bucket_request_seconds_count{operation=\"get\",status=\"not_found\"} 2"
            ),
            "{page}"
        );
    }

    #[test]
    fn key_family_is_read_at_its_place() {
        for (key, family) in [
            ("state/acme/shop/actors/cart/42/wal/0001.ltx", "wal"),
            (
                "pre/fix/state/acme/shop/actors/cart/42/snapshot/1.ltx",
                "snapshot",
            ),
            ("state/acme/shop/actors/cart/42/head", "history"),
            ("state/acme/shop/owners/cart/42", "owners"),
            ("state/acme/shop/alarms/0001", "alarms"),
            (
                "state/acme/shop/ended/cart/42/00000000000000000007",
                "ended",
            ),
            ("state/acme/shop/blobs/1/abc", "blobs"),
            ("apps/acme/shop/_assets/content/abc", "assets"),
            ("apps/acme/shop/current", "apps"),
            ("nodes/a", "nodes"),
            ("control/changed", "control"),
            ("pre/control/drain/node-b", "control"),
            ("state/acme/shop/blob-usage", "blobs"),
            ("state/acme/shop/blob-sweeps/c/1/2", "blobs"),
            ("formats/acme/shop/recorded-head", "formats"),
            // Names an app chooses, where a family's name would be.
            ("state/wal/owners/actors/snapshot/wal/head", "history"),
            ("state/acme/shop/owners/wal/snapshot", "owners"),
            ("apps/nodes/wal/current", "apps"),
            ("elsewhere/wal/1", "other"),
            ("", "other"),
        ] {
            assert_eq!(key_family(key), family, "{key}");
        }
    }

    #[test]
    fn every_family_is_in_the_fixed_set() {
        for key in [
            "nodes/a",
            "control/x",
            "formats/a",
            "apps/t/a/current",
            "apps/t/a/_assets/x",
            "state/t/a/actors/c/n/wal/1",
            "state/t/a/actors/c/n/snapshot/1",
            "state/t/a/actors/c/n/head",
            "state/t/a/owners/c/n",
            "state/t/a/leases/x",
            "state/t/a/alarms/x",
            "state/t/a/moves/x",
            "state/t/a/deletes/x",
            "state/t/a/restores/x",
            "state/t/a/ended/x",
            "state/t/a/blobs/x",
            "state/t/a/generation-floor",
            "",
        ] {
            assert!(FAMILIES.contains(&key_family(key)), "{key}");
        }
        let mut seen: Vec<_> = FAMILIES.to_vec();
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(seen.len(), FAMILIES.len());
    }

    /// Each request's time reaches the page, by operation and status.
    #[tokio::test]
    async fn request_latency_reaches_the_page() {
        let store = counted(Arc::new(InMemory::new()));
        let key = Path::from("lat/b");
        store.put(&key, PutPayload::from("x")).await.unwrap();
        assert!(store.get(&Path::from("lat/missing")).await.is_err());
        let page = render(Gauges::default());
        assert!(
            page.contains("# TYPE wasmkeep_bucket_request_seconds histogram\n"),
            "{page}"
        );
        for want in [
            "wasmkeep_bucket_request_seconds_count{operation=\"put\",status=\"ok\"} 1",
            "wasmkeep_bucket_request_seconds_count{operation=\"get\",status=\"not_found\"} 1",
        ] {
            assert!(page.contains(want), "{want} in\n{page}");
        }
    }
}
