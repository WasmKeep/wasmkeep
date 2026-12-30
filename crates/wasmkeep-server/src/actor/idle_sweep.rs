//! Recover first idle passes from released ownership records (ADR 0042).
//! This is discovery only: the mailbox pass still acquires unchanged and
//! checks the app incarnation before deleting anything.

use std::collections::HashSet;
use std::hash::BuildHasher as _;

use futures_util::StreamExt as _;
use object_store::{ObjectMeta, ObjectStoreExt as _, path::Path};
use wasmkeep_cluster::lease::Version;
use wasmkeep_cluster::node_lease::OwnerRecord;
use wasmkeep_cluster::object_store::written_key;
use wasmkeep_cluster::replication::{Listing, idle_collectable};
use wasmkeep_cluster::state_root::Family;

use crate::replica::list_listed;

use super::compaction::{Entry, PushAbsent, address_of};
use super::*;

pub(super) const PERIOD_MS: u64 = 30 * 60 * 1000;
pub(super) const MARGIN_MS: u64 = 10 * 60 * 1000;
pub(super) const SKIP_MAX: usize = 200_000;
const JUDGED_MAX: usize = 1_000;
const QUEUED_MAX: usize = 500;
const PARALLEL: usize = 4;

#[derive(Debug)]
pub(crate) struct Sweep {
    skipped: HashSet<(String, String)>,
    skip_max: usize,
    judged_max: usize,
    cursor: Option<(std::time::SystemTime, String)>,
}

impl Default for Sweep {
    fn default() -> Self {
        Self {
            skipped: HashSet::new(),
            skip_max: SKIP_MAX,
            judged_max: JUDGED_MAX,
            cursor: None,
        }
    }
}

enum Judged {
    Queue(Entry),
    Remember(&'static str, Option<String>),
    Young,
}

fn count(outcome: &str) {
    crate::metrics::inc(
        &crate::metrics::METRICS
            .idle_sweep
            .get(&[("outcome", outcome)]),
    );
}

fn modified(meta: &ObjectMeta) -> u64 {
    u64::try_from(meta.last_modified.timestamp_millis()).unwrap_or(u64::MAX)
}

impl Sweep {
    fn remember(&mut self, key: String, etag: Option<String>) {
        // Without an ETag we cannot know that a later listing is unchanged.
        if let Some(etag) = etag
            && self.skipped.len() < self.skip_max
        {
            self.skipped.insert((key, etag));
        }
    }

    pub(super) async fn round(&mut self, inner: &ServiceInner, cluster: &Cluster, now: u64) {
        if !cluster.idle_sweep || !cluster.idle_compaction || cluster.app_refusal().is_some() {
            return;
        }
        let window = u64::try_from(cluster.history_retention.as_millis())
            .unwrap_or(u64::MAX)
            .saturating_add(cluster.lease_config.max_skew_ms());
        let age = window.saturating_add(MARGIN_MS);
        let prefix = cluster.state_root().bucket_key(Family::Owners, "");
        // Object-store paths normalize slashes and encode segments when
        // keys are built; strip the prefix in that same representation.
        let bucket_prefix = Path::from(cluster.state_root().prefix());
        let bucket_prefix = if bucket_prefix.as_ref().is_empty() {
            String::new()
        } else {
            format!("{bucket_prefix}/")
        };
        // The listing is streamed (#473, ADR 0054 section 6): what a round
        // keeps is bounded by its caps, not by the records listed. A
        // listing that stalls is taken again from the start, and what the
        // stalled one gathered is dropped.
        let mut gathered = None;
        for _ in 0..LIST_ATTEMPTS {
            let mut g = Gathered::new(self.judged_max);
            let listed = stream_listing(cluster, &prefix, |meta| {
                g.add(self, inner, cluster, &bucket_prefix, meta, now, age);
            })
            .await;
            match listed {
                Ok(()) => {
                    gathered = Some(g);
                    break;
                }
                Err(Stopped::Stalled) => {}
                Err(Stopped::Failed) => break,
            }
        }
        let Some(gathered) = gathered else {
            count("failed");
            return;
        };
        // Keep cached judgments only while that exact record is listed.
        self.skipped = gathered.still;
        // Unvisited records come before repeaters (including records
        // without ETags and passes that never acquired). Wrap only after
        // the tail.
        let candidates: Vec<_> = gathered
            .past
            .into_sorted()
            .into_iter()
            .chain(gathered.wrapped.into_sorted())
            .take(self.judged_max)
            .map(|c| (c.key, c.address, c.meta))
            .collect();
        // Preserve circular oldest-first order even with concurrent reads.
        let mut judging = futures_util::stream::iter(candidates)
            .map(|(key, address, meta)| async move {
                let result = judge(cluster, &meta.location, &key, &address, now, window, age).await;
                (
                    key,
                    (meta.last_modified.into(), meta.location.to_string()),
                    result,
                )
            })
            .buffered(PARALLEL);
        let mut queued = 0;
        while let Some((key, cursor, result)) = judging.next().await {
            self.cursor = Some(cursor);
            match result {
                Ok(Judged::Queue(entry)) => match cluster.idle_passes.push_absent(entry) {
                    PushAbsent::Queued => {
                        count("queued");
                        queued += 1;
                    }
                    PushAbsent::Present => count("skipped"),
                    PushAbsent::Full => {
                        count("full");
                        break;
                    }
                },
                Ok(Judged::Remember(outcome, etag)) => {
                    count(outcome);
                    self.remember(key, etag);
                }
                Ok(Judged::Young) => count("young"),
                Err(_) => count("failed"),
            }
            if queued >= QUEUED_MAX {
                break;
            }
        }
    }
}

/// Listings of `owners/` a round makes before it gives up on one that
/// stalls.
pub(super) const LIST_ATTEMPTS: u32 = 3;

/// A record a round may judge, in the order the round judges them: oldest
/// first, by last-modified time and then location.
struct Candidate {
    order: (std::time::SystemTime, String),
    key: String,
    address: ActorAddress,
    meta: ObjectMeta,
}

impl PartialEq for Candidate {
    fn eq(&self, other: &Self) -> bool {
        self.order == other.order
    }
}

impl Eq for Candidate {}

impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.order.cmp(&other.order)
    }
}

/// The oldest `cap` candidates pushed, at most `cap` held at any time.
struct Oldest {
    cap: usize,
    heap: std::collections::BinaryHeap<Candidate>,
}

impl Oldest {
    fn new(cap: usize) -> Self {
        Self {
            cap,
            heap: std::collections::BinaryHeap::new(),
        }
    }

    fn push(&mut self, candidate: Candidate) {
        if self.heap.len() < self.cap {
            self.heap.push(candidate);
        } else if let Some(mut newest) = self.heap.peek_mut()
            && candidate < *newest
        {
            *newest = candidate;
        }
    }

    /// Oldest first.
    fn into_sorted(self) -> Vec<Candidate> {
        self.heap.into_sorted_vec()
    }
}

/// What a round keeps of its listing: the oldest candidates past the
/// cursor and up to it, and the cached judgments still listed as that
/// exact record (at most the cache: it keeps its capacity and rotates
/// through the uncached tail).
struct Gathered {
    past: Oldest,
    wrapped: Oldest,
    still: HashSet<(String, String)>,
}

impl Gathered {
    fn new(judged_max: usize) -> Self {
        Self {
            past: Oldest::new(judged_max),
            wrapped: Oldest::new(judged_max),
            still: HashSet::new(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn add(
        &mut self,
        sweep: &Sweep,
        inner: &ServiceInner,
        cluster: &Cluster,
        bucket_prefix: &str,
        meta: ObjectMeta,
        now: u64,
        age: u64,
    ) {
        // Keys are kept as written (each segment unescaped), the form a
        // release queues its entry under and `address_of` decodes: a
        // listed location escapes a `%` of an escaped name once more.
        let Some(key) = written_key(bucket_prefix, &meta.location) else {
            return;
        };
        let cached = match &meta.e_tag {
            Some(tag) => {
                let entry = (key.clone(), tag.clone());
                let cached = sweep.skipped.contains(&entry);
                if cached {
                    self.still.insert(entry);
                }
                cached
            }
            None => false,
        };
        if modified(&meta).saturating_add(age) >= now {
            return;
        }
        let Some(address) = address_of(inner, cluster, &key) else {
            count("skipped");
            return;
        };
        if !read(&inner.classes).contains_key(address.class())
            || inner
                .expiry
                .read()
                .unwrap_or_else(|p| p.into_inner())
                .contains_key(address.class())
            || cached
        {
            count("skipped");
            return;
        }
        let candidate = Candidate {
            order: (meta.last_modified.into(), meta.location.to_string()),
            key,
            address,
            meta,
        };
        if sweep.cursor.as_ref().is_some_and(|c| candidate.order <= *c) {
            self.wrapped.push(candidate);
        } else {
            self.past.push(candidate);
        }
    }
}

/// Why a listing ended early.
pub(super) enum Stopped {
    /// No key came for a request's limit: listed again.
    Stalled,
    /// The bucket refused it.
    Failed,
}

/// Each object under `prefix`, given to `each` as the listing streams
/// it, none kept here. Given up when no key comes for a request's limit
/// (a page of up to 1,000 keys is one request): a long listing is never
/// cut while keys keep coming. An empty prefix names no actor and lists
/// nothing.
pub(super) async fn stream_listing(
    cluster: &Cluster,
    prefix: &str,
    mut each: impl FnMut(ObjectMeta),
) -> Result<(), Stopped> {
    let base = prefix.trim_end_matches('/');
    if base.is_empty() {
        return Ok(());
    }
    let mut listing = cluster.store.list(Some(&Path::from(base)));
    loop {
        match tokio::time::timeout(cluster.lease_attempt, listing.next()).await {
            Err(_) => return Err(Stopped::Stalled),
            Ok(None) => return Ok(()),
            Ok(Some(Err(_))) => return Err(Stopped::Failed),
            Ok(Some(Ok(meta))) => each(meta),
        }
    }
}

// Bound the GET and its body together; LISTs instead bound gaps between keys.
async fn attempt<T>(
    cluster: &Cluster,
    request: impl std::future::Future<Output = object_store::Result<T>>,
) -> Result<T, String> {
    tokio::time::timeout(cluster.lease_attempt, request)
        .await
        .map_err(|_| "idle sweep bucket request timed out".to_owned())?
        .map_err(|e| e.to_string())
}

async fn judge(
    cluster: &Cluster,
    location: &Path,
    key: &str,
    address: &ActorAddress,
    now: u64,
    window: u64,
    age: u64,
) -> Result<Judged, String> {
    // Generation, version, and release time all come from this one GET.
    let (meta, body) = attempt(cluster, async {
        let got = cluster.store.get(location).await?;
        let meta = got.meta.clone();
        Ok((meta, got.bytes().await?))
    })
    .await?;
    let released_ms = modified(&meta);
    let version = Version(format!(
        "{}\n{}",
        meta.e_tag.as_deref().unwrap_or_default(),
        meta.version.as_deref().unwrap_or_default()
    ));
    // A removal's mark (ADR 0054): the actor is going, nothing to
    // compact; counted with the held records, which a later version of
    // the key (absent, or a new record) ends.
    if wasmkeep_cluster::removal::Mark::decode(&body).is_some() {
        return Ok(Judged::Remember("held", meta.e_tag));
    }
    let Some(record) = OwnerRecord::decode(&body) else {
        return Ok(Judged::Remember("failed", meta.e_tag));
    };
    // A witness or a tail (ADR 0046) points at acknowledged writes the
    // bucket may lack: the history is not judged before a hold resolves
    // them. Counted with the held records, which the same next hold ends.
    if record.holder.is_some() || record.carries() {
        return Ok(Judged::Remember("held", meta.e_tag));
    }
    if released_ms.saturating_add(age) >= now {
        return Ok(Judged::Young);
    }
    let prefix = format!("{}/", cluster.history_key(address));
    let listed = list_listed(&cluster.store, &prefix, Some(cluster.lease_attempt))
        .await
        .map_err(|e| e.to_string())?;
    let listing = Listing::from_keys(listed.iter().map(|(key, _)| key.as_str()));
    let gone =
        idle_collectable(&listing, record.generation).map_or_else(Vec::new, |(_, gone)| gone);
    if gone.is_empty() {
        return Ok(Judged::Remember("compact", meta.e_tag));
    }
    let gone: HashSet<_> = gone.into_iter().collect();
    if listed.iter().any(|(key, meta)| {
        gone.contains(key.as_str()) && modified(meta).saturating_add(window) >= now
    }) {
        return Ok(Judged::Young);
    }
    Ok(Judged::Queue(Entry::first_pass(
        key.to_owned(),
        record.generation,
        version,
        released_ms,
        now,
    )))
}

pub(super) async fn sweep_loop(
    service: std::sync::Weak<ServiceInner>,
    cluster: std::sync::Weak<Cluster>,
) {
    let random = std::collections::hash_map::RandomState::new();
    let mut round = 0_u64;
    let mut due = tokio::time::Instant::now() + Duration::from_millis(PERIOD_MS);
    loop {
        tokio::time::sleep_until(due).await;
        let Some(inner) = service.upgrade() else {
            return;
        };
        if inner.mailboxes.is_closed() {
            return;
        }
        let Some(cluster) = cluster.upgrade() else {
            return;
        };
        if !cluster.idle_sweep || !cluster.idle_compaction {
            return;
        }
        if cluster.sweeps_idle() {
            cluster
                .idle_sweeper
                .lock()
                .await
                .round(&inner, &cluster, now_ms())
                .await;
        }
        round = round.wrapping_add(1);
        due += Duration::from_millis(
            PERIOD_MS * 9 / 10 + random.hash_one(round) % (PERIOD_MS / 5 + 1),
        );
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use futures_util::TryStreamExt as _;
    use wasmkeep_cluster::replication::{Segment, SegmentId, segment_key, snapshot_key};

    pub(crate) fn fixture() -> (tempfile::TempDir, ActorService, Arc<Cluster>) {
        fixture_with(ClusterConfig::over_one_client(
            "b",
            "http://b",
            Arc::new(object_store::memory::InMemory::new()),
        ))
    }

    pub(crate) fn fixture_with(
        mut cluster: ClusterConfig,
    ) -> (tempfile::TempDir, ActorService, Arc<Cluster>) {
        cluster.history_retention = Duration::from_secs(60);
        fixture_as(cluster)
    }

    /// [`fixture_with`], with the window of `cluster`.
    pub(crate) fn fixture_as(
        cluster: ClusterConfig,
    ) -> (tempfile::TempDir, ActorService, Arc<Cluster>) {
        let dir = tempfile::tempdir().unwrap();
        let wasm = super::super::admission_tests::guests::build_guest(
            "tests/guests/test-actor",
            "test_actor",
        );
        let runtime = crate::test_runtime();
        let component = runtime.compile(&wasm).unwrap();
        let mut config = ActorConfig::new(dir.path());
        config.cluster = Some(cluster);
        let service =
            ActorService::new(runtime, config, vec![("t".into(), component, wasm)]).unwrap();
        let cluster = service.inner.cluster.clone().unwrap();
        cluster.idle_passes.pause(true);
        (dir, service, cluster)
    }

    pub(crate) async fn released(cluster: &Cluster, name: &str) -> String {
        let address = ActorAddress::new("default", "t", name).unwrap();
        let key = cluster.owner_key(&address);
        cluster
            .store
            .put(
                &cluster.location(&key),
                OwnerRecord {
                    holder: None,
                    generation: 1,
                    recorded: None,
                }
                .encode()
                .into(),
            )
            .await
            .unwrap();
        let prefix = format!("{}/", cluster.history_key(&address));
        let head = SegmentId {
            generation: 1,
            txid: 2,
        };
        for key in [
            segment_key(&Segment {
                id: SegmentId {
                    generation: 1,
                    txid: 1,
                },
                parent_generation: 0,
            }),
            segment_key(&Segment {
                id: head,
                parent_generation: 1,
            }),
            snapshot_key(head),
        ] {
            cluster
                .store
                .put(&Path::from(format!("{prefix}{key}")), vec![0].into())
                .await
                .unwrap();
        }
        key.into()
    }

    #[tokio::test]
    async fn a_full_queue_is_recovered_next_round() {
        let (_dir, service, cluster) = fixture();
        let key = released(&cluster, "full").await;
        for n in 0..super::super::compaction::QUEUE_MAX {
            cluster.idle_passes.push(Entry::first_pass(
                format!("filler/{n}"),
                1,
                Version("v".into()),
                0,
                u64::MAX,
            ));
        }
        let mut sweep = Sweep::default();
        let now = now_ms() + 3_600_000;
        sweep.round(&service.inner, &cluster, now).await;
        assert!(!cluster.idle_passes.entries().iter().any(|e| e.key == key));
        cluster.idle_passes.clear();
        sweep.round(&service.inner, &cluster, now).await;
        let entries = cluster.idle_passes.entries();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].key, key);
        assert_eq!(entries[0].generation, entries[0].snapshot_generation);
        assert_eq!(entries[0].continued, 0);
    }

    #[tokio::test]
    async fn a_round_queues_at_most_five_hundred_and_skips_existing_entries() {
        let (_dir, service, cluster) = fixture();
        for n in 0..505 {
            released(&cluster, &format!("n{n:04}")).await;
        }
        let mut sweep = Sweep::default();
        sweep
            .round(&service.inner, &cluster, now_ms() + 3_600_000)
            .await;
        assert_eq!(cluster.idle_passes.len(), 500);
        sweep
            .round(&service.inner, &cluster, now_ms() + 3_600_000)
            .await;
        assert_eq!(cluster.idle_passes.len(), 505);
    }

    /// #473: the two bounded heaps pick what sorting and rotating the
    /// whole listing picked (the oldest past the cursor, then the oldest up
    /// to it, `cap` in all), and never hold more than `cap` each, whatever
    /// the order the listing streams in.
    #[test]
    fn bounded_heaps_pick_what_the_whole_sorted_listing_picked() {
        let candidate = |at: u64, name: &str| {
            let meta = ObjectMeta {
                location: Path::from(format!("owners/t/{name}")),
                last_modified: (std::time::UNIX_EPOCH + Duration::from_millis(at)).into(),
                size: 0,
                e_tag: None,
                version: None,
            };
            Candidate {
                order: (meta.last_modified.into(), meta.location.to_string()),
                key: name.to_owned(),
                address: ActorAddress::new("t", "c", name).unwrap(),
                meta,
            }
        };
        let mut seed = 7_u64;
        let mut next = move |below: u64| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            (seed >> 33) % below
        };
        for _ in 0..200 {
            let n = usize::try_from(next(60)).unwrap();
            let cap = usize::try_from(next(12)).unwrap();
            let listed: Vec<(u64, String)> =
                (0..n).map(|i| (next(20), format!("n{i:02}"))).collect();
            let cursor = if n > 0 && next(2) == 0 {
                let (at, name) = &listed[usize::try_from(next(n as u64)).unwrap()];
                Some(candidate(*at, name).order)
            } else {
                None
            };
            // As the round did before: sort, rotate past the cursor, take.
            let mut all: Vec<Candidate> = listed
                .iter()
                .map(|(at, name)| candidate(*at, name))
                .collect();
            all.sort();
            if let Some(c) = &cursor {
                let split = all.partition_point(|x| x.order <= *c);
                all.rotate_left(split);
            }
            let want: Vec<String> = all.into_iter().take(cap).map(|c| c.key).collect();
            // Streamed into the heaps.
            let (mut past, mut wrapped) = (Oldest::new(cap), Oldest::new(cap));
            for (at, name) in &listed {
                let c = candidate(*at, name);
                if cursor.as_ref().is_some_and(|cur| c.order <= *cur) {
                    wrapped.push(c);
                } else {
                    past.push(c);
                }
                assert!(past.heap.len() <= cap && wrapped.heap.len() <= cap);
            }
            let got: Vec<String> = past
                .into_sorted()
                .into_iter()
                .chain(wrapped.into_sorted())
                .take(cap)
                .map(|c| c.key)
                .collect();
            assert_eq!(got, want, "{n} listed, cap {cap}");
        }
    }

    #[tokio::test]
    async fn a_round_judges_at_most_one_thousand_oldest_records() {
        let (_dir, service, cluster) = fixture();
        for n in 0..1_005 {
            let key = cluster
                .state_root()
                .key(Family::Owners, &format!("t/n{n:04}"));
            cluster
                .store
                .put(
                    &cluster.location(&key),
                    OwnerRecord {
                        holder: Some(("dead".into(), "old".into())),
                        generation: 1,
                        recorded: None,
                    }
                    .encode()
                    .into(),
                )
                .await
                .unwrap();
        }
        let mut sweep = Sweep::default();
        sweep
            .round(&service.inner, &cluster, now_ms() + 3_600_000)
            .await;
        assert_eq!(sweep.skipped.len(), 1_000);
        assert!(sweep.skipped.iter().all(|(key, _)| !key.ends_with("n1004")));
        sweep
            .round(&service.inner, &cluster, now_ms() + 3_600_000)
            .await;
        assert_eq!(sweep.skipped.len(), 1_005);
    }

    #[tokio::test]
    async fn young_objects_wait_and_changed_etags_are_judged_again() {
        let (_dir, service, cluster) = fixture();
        let key = released(&cluster, "young").await;
        let address = ActorAddress::new("default", "t", "young").unwrap();
        // Supply a future retention cutoff so the record qualifies but
        // one object below the snapshot is still young.
        let now = now_ms() + 3_600_000;
        let window = 3_700_000;
        assert!(matches!(
            judge(
                &cluster,
                &cluster.location(&key),
                &key,
                &address,
                now,
                window,
                0
            )
            .await
            .unwrap(),
            Judged::Young
        ));
        assert!(matches!(
            judge(&cluster, &cluster.location(&key), &key, &address, now, 0, 0)
                .await
                .unwrap(),
            Judged::Queue(_)
        ));
        let mut sweep = Sweep::default();
        sweep.remember(key.clone(), Some("old".into()));
        sweep.round(&service.inner, &cluster, now).await;
        assert_eq!(cluster.idle_passes.len(), 1);
    }

    /// A released record that keeps a tail (version 3, ADR 0046) points at
    /// acknowledged writes the bucket may lack: never queued, whatever its
    /// history's age.
    #[tokio::test]
    async fn a_record_with_a_tail_is_never_queued() {
        use wasmkeep_cluster::recorded_head::{NodeName, RecordedHead, StoreId, Tail};
        let (_dir, _service, cluster) = fixture();
        let key = released(&cluster, "tail").await;
        let address = ActorAddress::new("default", "t", "tail").unwrap();
        let now = now_ms() + 3_600_000;
        let with_tail = OwnerRecord {
            holder: None,
            generation: 1,
            recorded: Some(RecordedHead {
                tail: Some(Tail {
                    node: NodeName::new("w").unwrap(),
                    store: StoreId([3; 16]),
                    generation: 1,
                }),
                ..RecordedHead::UNKNOWN
            }),
        };
        let location = cluster.location(&key);
        cluster
            .store
            .put(&location, with_tail.encode().into())
            .await
            .unwrap();
        assert!(matches!(
            judge(&cluster, &location, &key, &address, now, 0, 0)
                .await
                .unwrap(),
            Judged::Remember("held", _)
        ));
    }

    #[tokio::test]
    async fn excluded_classes_and_hashed_names_need_no_record_get() {
        let (_dir, service, cluster) = fixture();
        // Invalid bodies prove excluded records never reach GET/decode:
        // no 'failed' outcome, and no skip-set entries from judging.
        let hashed = wasmkeep_storage::encode_segment(&"x".repeat(2_000));
        service
            .inner
            .expiry
            .write()
            .unwrap()
            .insert("t".into(), Duration::from_secs(60));
        for suffix in [
            "t/idle".to_owned(),
            "missing/name".to_owned(),
            format!("t/{hashed}"),
        ] {
            let key = cluster.state_root().key(Family::Owners, &suffix);
            cluster
                .store
                .put(&cluster.location(&key), vec![0].into())
                .await
                .unwrap();
        }
        let failed = || {
            crate::metrics::METRICS
                .idle_sweep
                .get(&[("outcome", "failed")])
                .load(std::sync::atomic::Ordering::Relaxed)
        };
        let before = failed();
        let mut sweep = Sweep::default();
        sweep
            .round(&service.inner, &cluster, now_ms() + 3_600_000)
            .await;
        assert_eq!(failed(), before);
        assert!(sweep.skipped.is_empty());
        assert!(cluster.idle_passes.entries().is_empty());
    }

    #[tokio::test]
    async fn idle_sweep_round_honours_bucket_prefix() {
        let mut config = ClusterConfig::over_one_client(
            "b",
            "http://b",
            Arc::new(object_store::memory::InMemory::new()),
        );
        config.prefix = "p".into();
        let (_dir, service, cluster) = fixture_with(config);
        let key = released(&cluster, "prefixed").await;
        let mut sweep = Sweep::default();
        sweep
            .round(&service.inner, &cluster, now_ms() + 3_600_000)
            .await;
        let entries = cluster.idle_passes.entries();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].key, key);
        assert!(!key.starts_with("p/"));
    }

    /// A name with an escaped byte (`Room` is written `%52oom`, which the
    /// store lists as `%2552oom`) is judged as itself, not as the actor
    /// `%52oom`, and queued under the key a release would use (#477).
    #[tokio::test]
    async fn idle_sweep_judges_a_name_with_an_escaped_byte_as_itself() {
        let mut config = ClusterConfig::over_one_client(
            "b",
            "http://b",
            Arc::new(object_store::memory::InMemory::new()),
        );
        config.prefix = "p".into();
        let (_dir, service, cluster) = fixture_with(config);
        let key = released(&cluster, "Room").await;
        assert!(key.ends_with("/%52oom"), "{key}");
        let mut sweep = Sweep::default();
        let now = now_ms() + 3_600_000;
        sweep.round(&service.inner, &cluster, now).await;
        let entries = cluster.idle_passes.entries();
        assert_eq!(entries.len(), 1, "the actor Room is queued");
        assert_eq!(entries[0].key, key);
        assert!(sweep.skipped.is_empty());
        // The release's own entry is recognised as the same one.
        cluster.idle_passes.clear();
        cluster.idle_passes.push(Entry::first_pass(
            key.clone(),
            1,
            Version("v".into()),
            0,
            now,
        ));
        sweep.round(&service.inner, &cluster, now).await;
        assert_eq!(cluster.idle_passes.len(), 1);
    }

    #[tokio::test]
    async fn idle_sweep_normalizes_bucket_prefix_for_queue_and_cache() {
        // The CLI trims outer slashes but preserves internal ones in
        // s3://b/p//q; an embedded server can also supply a leading slash.
        for prefix in ["/p", "p//q", "/p//q/"] {
            let mut config = ClusterConfig::over_one_client(
                "b",
                "http://b",
                Arc::new(object_store::memory::InMemory::new()),
            );
            config.prefix = prefix.into();
            let (_dir, service, cluster) = fixture_with(config);
            let key = released(&cluster, "prefixed").await;
            let bad = cluster.state_root().key(Family::Owners, "t/bad");
            cluster
                .store
                .put(&cluster.location(&bad), vec![0].into())
                .await
                .unwrap();
            let mut sweep = Sweep::default();
            let now = now_ms() + 3_600_000;
            sweep.round(&service.inner, &cluster, now).await;
            let entries = cluster.idle_passes.entries();
            assert_eq!(entries.len(), 1, "prefix {prefix}");
            assert_eq!(entries[0].key, key);
            assert!(sweep.skipped.iter().any(|(k, _)| **k == *bad));
            let cached = sweep.skipped.clone();
            // With no judgments, only retaining the normalized keys can
            // keep the cache populated on the next round.
            sweep.judged_max = 0;
            sweep.round(&service.inner, &cluster, now).await;
            assert_eq!(sweep.skipped, cached, "prefix {prefix}");
        }
    }

    #[tokio::test]
    async fn idle_sweep_small_cache_wraps_and_evicts_deleted_records() {
        let (_dir, service, cluster) = fixture();
        let mut keys = Vec::new();
        for n in 0..5 {
            let key = cluster.state_root().key(Family::Owners, &format!("t/n{n}"));
            cluster
                .store
                .put(
                    &cluster.location(&key),
                    OwnerRecord {
                        holder: Some(("dead".into(), "old".into())),
                        generation: 1,
                        recorded: None,
                    }
                    .encode()
                    .into(),
                )
                .await
                .unwrap();
            keys.push(key);
        }
        let mut sweep = Sweep {
            skip_max: 2,
            judged_max: 2,
            ..Sweep::default()
        };
        let now = now_ms() + 3_600_000;
        sweep.round(&service.inner, &cluster, now).await;
        let first = sweep.skipped.clone();
        sweep.round(&service.inner, &cluster, now).await;
        assert_eq!(
            sweep.skipped.len(),
            2,
            "must not clear the cache at capacity"
        );
        assert_eq!(sweep.skipped, first);
        sweep.judged_max = 1;
        cluster
            .store
            .delete(&cluster.location(&keys[0]))
            .await
            .unwrap();
        sweep.round(&service.inner, &cluster, now).await;
        assert!(!sweep.skipped.iter().any(|(key, _)| **key == *keys[0]));
        assert!(
            sweep.skipped.iter().any(|(key, _)| **key == *keys[4]),
            "cursor must reach the tail"
        );
        cluster
            .store
            .delete(&cluster.location(&keys[1]))
            .await
            .unwrap();
        sweep.round(&service.inner, &cluster, now).await;
        assert!(
            sweep.skipped.iter().any(|(key, _)| **key == *keys[2]),
            "cursor must wrap"
        );
    }

    #[tokio::test]
    async fn idle_sweep_undecodable_records_are_remembered() {
        let (_dir, service, cluster) = fixture();
        let key = cluster.state_root().key(Family::Owners, "t/bad");
        cluster
            .store
            .put(&cluster.location(&key), vec![0].into())
            .await
            .unwrap();
        let mut sweep = Sweep::default();
        sweep
            .round(&service.inner, &cluster, now_ms() + 3_600_000)
            .await;
        assert!(sweep.skipped.iter().any(|(k, _)| **k == *key));
    }

    #[tokio::test]
    async fn idle_sweep_repeating_passes_follow_unjudged_records() {
        let (_dir, service, cluster) = fixture();
        let first = released(&cluster, "first").await;
        let last = released(&cluster, "last").await;
        let mut sweep = Sweep {
            judged_max: 1,
            ..Sweep::default()
        };
        let now = now_ms() + 3_600_000;
        sweep.round(&service.inner, &cluster, now).await;
        assert_eq!(cluster.idle_passes.entries()[0].key, first);
        // A pass that ends before acquisition (busy, resident limit or
        // deploy_behind) leaves the same record and no queued entry.
        cluster.idle_passes.clear();
        sweep.round(&service.inner, &cluster, now).await;
        assert_eq!(cluster.idle_passes.entries()[0].key, last);
        cluster.idle_passes.clear();
        sweep.round(&service.inner, &cluster, now).await;
        assert_eq!(cluster.idle_passes.entries()[0].key, first);
    }
    #[derive(Debug, Default)]
    pub(crate) struct SweepStore {
        inner: object_store::memory::InMemory,
        pub(crate) old: bool,
        no_etag: bool,
        hang: std::sync::atomic::AtomicU8,
        slow_list: u8,
    }

    impl SweepStore {
        pub(crate) fn aged() -> Self {
            Self {
                old: true,
                ..Self::default()
            }
        }
    }

    impl std::fmt::Display for SweepStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "sweep test store")
        }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for SweepStore {
        async fn put_opts(
            &self,
            path: &Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(path, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            path: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(path, opts).await
        }
        async fn get_opts(
            &self,
            path: &Path,
            opts: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            let hang = self.hang.load(std::sync::atomic::Ordering::Relaxed);
            if path.as_ref().contains("/owners/") && hang == 2 {
                std::future::pending::<()>().await;
            }
            let mut got = self.inner.get_opts(path, opts).await?;
            if self.old && path.as_ref().starts_with("state/") {
                got.meta.last_modified = std::time::UNIX_EPOCH.into();
            }
            if self.no_etag {
                got.meta.e_tag = None;
            }
            if path.as_ref().contains("/owners/") && hang == 3 {
                got.payload =
                    object_store::GetResultPayload::Stream(futures_util::stream::pending().boxed());
            }
            Ok(got)
        }
        fn delete_stream(
            &self,
            locations: futures_util::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }
        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
            let hang = self.hang.load(std::sync::atomic::Ordering::Relaxed);
            if prefix.is_some_and(|p| {
                (hang == 1 && p.as_ref().ends_with("/owners"))
                    || (hang == 4 && p.as_ref().contains("/actors/"))
            }) {
                return self
                    .inner
                    .list(prefix)
                    .take(1)
                    .chain(futures_util::stream::pending())
                    .boxed();
            }
            let old = self.old;
            let no_etag = self.no_etag;
            let slow = prefix.is_some_and(|p| {
                (self.slow_list == 1 && p.as_ref().ends_with("/owners"))
                    || (self.slow_list == 4 && p.as_ref().contains("/actors/"))
            });
            self.inner
                .list(prefix)
                .then(move |item| async move {
                    if slow {
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                    item
                })
                .map_ok(move |mut meta| {
                    if old && meta.location.as_ref().starts_with("state/") {
                        meta.last_modified = std::time::UNIX_EPOCH.into();
                    }
                    if no_etag {
                        meta.e_tag = None;
                    }
                    meta
                })
                .boxed()
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    #[tokio::test(start_paused = true)]
    async fn idle_sweep_slow_owners_listing_keeps_progressing() {
        slow_listing_completes(1).await;
    }

    #[tokio::test(start_paused = true)]
    async fn idle_sweep_slow_history_listing_keeps_progressing() {
        slow_listing_completes(4).await;
    }

    async fn slow_listing_completes(stage: u8) {
        let store = Arc::new(SweepStore {
            slow_list: stage,
            ..SweepStore::default()
        });
        let (_dir, service, cluster) =
            fixture_with(ClusterConfig::over_one_client("b", "http://b", store));
        let mut keys = Vec::new();
        for name in ["first", "second", "third"] {
            keys.push(released(&cluster, name).await);
        }
        // Both listings take three seconds, exceeding lease_attempt,
        // but each next key arrives within that idle limit.
        assert!(cluster.lease_attempt < Duration::from_secs(3));
        assert!(cluster.lease_attempt > Duration::from_secs(1));
        let mut sweep = Sweep::default();
        sweep
            .round(&service.inner, &cluster, now_ms() + 3_600_000)
            .await;
        let entries = cluster.idle_passes.entries();
        assert_eq!(entries.len(), keys.len());
        assert!(keys.iter().all(|key| entries.iter().any(|e| &e.key == key)));
    }

    #[tokio::test(start_paused = true)]
    async fn idle_sweep_bounds_list_get_and_body_reads() {
        let store = Arc::new(SweepStore::default());
        let (_dir, service, cluster) = fixture_with(ClusterConfig::over_one_client(
            "b",
            "http://b",
            store.clone(),
        ));
        released(&cluster, "timeout").await;
        let failed = || {
            crate::metrics::METRICS
                .idle_sweep
                .get(&[("outcome", "failed")])
                .load(std::sync::atomic::Ordering::Relaxed)
        };
        for stage in 1..=4 {
            store
                .hang
                .store(stage, std::sync::atomic::Ordering::Relaxed);
            let before = failed();
            let mut sweep = Sweep::default();
            let result = tokio::time::timeout(
                // Listings retry a stalled stream before reporting failure.
                cluster.lease_attempt * 10,
                sweep.round(&service.inner, &cluster, now_ms() + 3_600_000),
            )
            .await;
            assert!(result.is_ok(), "sweep stalled at stage {stage}");
            assert_eq!(failed(), before + 1, "timeout must count as failed");
            assert!(cluster.idle_passes.entries().is_empty());
            assert!(sweep.skipped.is_empty());
        }
    }

    #[tokio::test]
    async fn idle_sweep_without_etags_reaches_unjudged_records() {
        let store = Arc::new(SweepStore {
            no_etag: true,
            ..SweepStore::default()
        });
        let (_dir, service, cluster) =
            fixture_with(ClusterConfig::over_one_client("b", "http://b", store));
        let bad = cluster.state_root().key(Family::Owners, "t/bad");
        cluster
            .store
            .put(&cluster.location(&bad), vec![0].into())
            .await
            .unwrap();
        let key = released(&cluster, "last").await;
        let mut sweep = Sweep {
            judged_max: 1,
            ..Sweep::default()
        };
        for _ in 0..2 {
            sweep
                .round(&service.inner, &cluster, now_ms() + 3_600_000)
                .await;
        }
        assert_eq!(cluster.idle_passes.entries().len(), 1);
        assert_eq!(cluster.idle_passes.entries()[0].key, key);
    }
}
