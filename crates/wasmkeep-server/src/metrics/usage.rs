//! App totals live for the process, even when a runtime restarts.
//! Resolve labels at setup. Requests and workers use the same handles.

use super::*;
use http_body::Body;
use std::pin::Pin;
use std::task::{Context, Poll};

#[derive(Debug, Default)]
pub(crate) struct Usage {
    pub requests: AtomicU64,
    pub actor_ns: Arc<AtomicU64>,
    pub front_ns: Arc<AtomicU64>,
    pub sql_ns: Arc<AtomicU64>,
    pub residence: Arc<wasmkeep_runtime::ResidentTime>,
    pub client: Traffic,
    pub service: Traffic,
    pub connector: Traffic,
    pub bucket: Arc<BucketUsage>,
}

#[derive(Debug, Default)]
pub(crate) struct BucketUsage {
    pub calls: [AtomicU64; BUCKET_OPERATIONS.len()],
    pub bytes: Traffic,
}

#[derive(Debug, Default)]
pub(crate) struct Traffic {
    pub sent: Arc<AtomicU64>,
    pub received: Arc<AtomicU64>,
}

pub(crate) fn usage(tenant: &str, app: &str) -> Arc<Usage> {
    METRICS.usage.get_in(&app_labels(tenant, app), &[])
}

pub(crate) fn for_service(actors: Option<&crate::ActorService>) -> &'_ Arc<Usage> {
    static DEFAULT: LazyLock<Arc<Usage>> =
        LazyLock::new(|| usage("default", crate::cluster::IMPLICIT_APP_NAME));
    actors.map_or_else(|| &*DEFAULT, crate::ActorService::usage)
}

/// Observe only data frames as they pass. Preserve trailers, errors,
/// end-of-stream and size hints, including through a forward.
#[derive(Debug)]
pub(crate) struct CountBody<B> {
    inner: B,
    total: Option<Arc<AtomicU64>>,
}

impl<B> CountBody<B> {
    pub(crate) fn new(inner: B, total: Option<Arc<AtomicU64>>) -> Self {
        Self { inner, total }
    }
}

impl<B: Body<Data = bytes::Bytes> + Unpin> Body for CountBody<B> {
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        let frame = Pin::new(&mut self.inner).poll_frame(cx);
        if let Poll::Ready(Some(Ok(frame))) = &frame
            && let Some(data) = frame.data_ref()
            && let Some(total) = &self.total
        {
            total.fetch_add(data.len() as u64, Ordering::Relaxed);
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }
    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}
