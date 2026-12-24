//! The bucket prefix every node of this suite runs under.
//!
//! A test names keys as if the cluster had the bucket to itself
//! (`state/default/default/...`), while its nodes are configured with
//! [`PREFIX`], as a cluster that shares a bucket is. [`Prefixed`] stands
//! between the two: it takes the prefix off what a node asks for, and puts
//! it on what a node is answered. A key a node asks for without its prefix
//! is a bug, which reads as an absent object on a real bucket: here it ends
//! the test at once, whichever task asked.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures_util::StreamExt as _;
use futures_util::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
};
use wasmkeep_server::ClusterConfig;

/// Two segments: neither alone is the prefix.
pub(crate) const PREFIX: &str = "wk/prod";

/// A node's cluster settings on `store`, which the test sees without
/// [`PREFIX`]. Every node of the suite is configured from here.
pub(crate) fn cluster_config(
    node: impl Into<String>,
    advertise: impl Into<String>,
    store: Arc<dyn ObjectStore>,
) -> ClusterConfig {
    let mut config = ClusterConfig::over_one_client(node, advertise, Arc::new(Prefixed(store)));
    config.prefix = PREFIX.to_owned();
    config
}

#[derive(Debug)]
pub(crate) struct Prefixed(pub(crate) Arc<dyn ObjectStore>);

impl std::fmt::Display for Prefixed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{PREFIX} of {}", self.0)
    }
}

/// `asked`, a node's key, as the test names it.
fn bare(asked: &Path) -> Path {
    let under = asked
        .as_ref()
        .strip_prefix(PREFIX)
        .and_then(|rest| rest.strip_prefix('/'));
    match under {
        Some(key) => Path::parse(key).expect("a part of a path is one"),
        None => {
            eprintln!(
                "a node used the bucket key `{asked}`, which is not under its prefix `{PREFIX}`:\n{}",
                std::backtrace::Backtrace::force_capture()
            );
            // Not a panic: a task's would be lost, and the test pass.
            std::process::exit(101);
        }
    }
}

/// `listed`, a prefix to list: also the whole of the node's prefix.
fn bare_folder(listed: Option<&Path>) -> Option<Path> {
    match listed {
        Some(folder) if folder.as_ref() == PREFIX => None,
        Some(folder) => Some(bare(folder)),
        // The whole bucket, other clusters' keys included.
        None => Some(bare(&Path::default())),
    }
}

fn full(key: &Path) -> Path {
    Path::parse(format!("{PREFIX}/{key}")).expect("a key under a prefix is a path")
}

fn full_meta(mut meta: ObjectMeta) -> ObjectMeta {
    meta.location = full(&meta.location);
    meta
}

#[async_trait::async_trait]
impl ObjectStore for Prefixed {
    async fn put_opts(
        &self,
        key: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        self.0.put_opts(&bare(key), payload, options).await
    }
    async fn put_multipart_opts(
        &self,
        key: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.0.put_multipart_opts(&bare(key), options).await
    }
    async fn get_opts(&self, key: &Path, options: GetOptions) -> Result<GetResult> {
        let mut got = self.0.get_opts(&bare(key), options).await?;
        got.meta = full_meta(got.meta);
        Ok(got)
    }
    async fn get_ranges(&self, key: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.0.get_ranges(&bare(key), ranges).await
    }
    fn delete_stream(
        &self,
        keys: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let keys = keys.map(|key| key.map(|key| bare(&key))).boxed();
        self.0
            .delete_stream(keys)
            .map(|key| key.map(|key| full(&key)))
            .boxed()
    }
    fn list(&self, folder: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.0
            .list(bare_folder(folder).as_ref())
            .map(|meta| meta.map(full_meta))
            .boxed()
    }
    fn list_with_offset(
        &self,
        folder: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.0
            .list_with_offset(bare_folder(folder).as_ref(), &bare(offset))
            .map(|meta| meta.map(full_meta))
            .boxed()
    }
    async fn list_with_delimiter(&self, folder: Option<&Path>) -> Result<ListResult> {
        let mut listed = self
            .0
            .list_with_delimiter(bare_folder(folder).as_ref())
            .await?;
        listed.objects = listed.objects.into_iter().map(full_meta).collect();
        listed.common_prefixes = listed.common_prefixes.iter().map(full).collect();
        Ok(listed)
    }
    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.0.copy_opts(&bare(from), &bare(to), options).await
    }
    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.0.rename_opts(&bare(from), &bare(to), options).await
    }
}
