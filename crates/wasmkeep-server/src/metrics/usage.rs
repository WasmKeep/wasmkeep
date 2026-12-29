//! App totals live for the process, even when a runtime restarts.
//! Resolve labels at setup. Requests and workers use the same handles.

use super::*;
use http_body::Body;
use std::pin::Pin;
use std::task::{Context, Poll};

#[derive(Debug, Default)]
pub(crate) struct Usage {
    pub requests: AtomicU64,
    // Live limits and refusals are separate from saved usage.
    pub requests_per_second: AtomicU64,
    pub request_burst: AtomicU64,
    pub actor_cpu_ms: AtomicU64,
    pub sql_cpu_ms: AtomicU64,
    pub sql_queue: std::sync::RwLock<Option<Arc<crate::sql_queue::SqlQueue>>>,
    pub rate_refusals: AtomicU64,
    pub actor_ns: Arc<AtomicU64>,
    pub front_ns: Arc<AtomicU64>,
    pub sql_ns: Arc<AtomicU64>,
    pub residence: Arc<wasmkeep_runtime::ResidentTime>,
    pub client: Traffic,
    pub service: Traffic,
    pub connector: Traffic,
    pub bucket: Arc<BucketUsage>,
}

impl Usage {
    pub(crate) fn set_limits(&self, limits: &crate::AppLimits, cpu: Duration, sql: Duration) {
        let (rate, burst) = limits.request_caps().unwrap_or_default();
        *self.sql_queue.write().unwrap_or_else(|e| e.into_inner()) = limits.sql_queue.clone();
        self.sql_cpu_ms.store(
            u64::try_from(sql.as_millis()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.requests_per_second
            .store(rate as u64, Ordering::Relaxed);
        self.request_burst.store(burst as u64, Ordering::Relaxed);
        self.actor_cpu_ms.store(
            u64::try_from(cpu.as_millis()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }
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

/// Numeric fields of a process sample, in the order returned by [`usage_snapshot`].
pub const USAGE_FIELDS: [&str; 21] = [
    "requests",
    "actor_ns",
    "front_ns",
    "sql_ns",
    "resident_ns",
    "client_sent",
    "client_received",
    "service_sent",
    "service_received",
    "connector_sent",
    "connector_received",
    "bucket_sent",
    "bucket_received",
    "bucket_get",
    "bucket_head",
    "bucket_put",
    "bucket_delete",
    "bucket_list",
    "bucket_copy",
    "bucket_rename",
    "bucket_multipart",
];

/// Read the live counters without resetting them or rounding to seconds.
pub fn usage_snapshot(tenant: &str, app: &str) -> [u128; USAGE_FIELDS.len()] {
    let u = usage(tenant, app);
    let read = |n: &AtomicU64| u128::from(n.load(Ordering::Relaxed));
    let [get, head, put, delete, list, copy, rename, multipart] =
        u.bucket.calls.each_ref().map(read);
    [
        read(&u.requests),
        read(&u.actor_ns),
        read(&u.front_ns),
        read(&u.sql_ns),
        u.residence.elapsed().as_nanos(),
        read(&u.client.sent),
        read(&u.client.received),
        read(&u.service.sent),
        read(&u.service.received),
        read(&u.connector.sent),
        read(&u.connector.received),
        read(&u.bucket.bytes.sent),
        read(&u.bucket.bytes.received),
        get,
        head,
        put,
        delete,
        list,
        copy,
        rename,
        multipart,
    ]
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn residence_keeps_counting_past_u64_nanoseconds() {
    use wasmkeep_runtime::{ActorAddress, MailboxConfig, Mailboxes};
    let boxes = Mailboxes::new(
        MailboxConfig {
            idle_timeout: Duration::from_secs(300 * 86400),
            ..Default::default()
        },
        |_| async { Ok(()) },
    );
    boxes.count_residence(usage("long", "lived").residence.clone());
    for i in 0..800 {
        let address = ActorAddress::new("long", "counter", i.to_string()).unwrap();
        boxes
            .submit(&address, |_| Box::pin(async {}))
            .await
            .unwrap();
    }
    let elapsed = Duration::from_secs(268 * 86400);
    tokio::time::advance(elapsed).await;
    let sample = usage_snapshot("long", "lived");
    assert_eq!(sample[4], 800 * elapsed.as_nanos());
}
