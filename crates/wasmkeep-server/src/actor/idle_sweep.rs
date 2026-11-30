//! Recover first idle passes from released ownership records (ADR 0042).
//! This is discovery only: the mailbox pass still acquires unchanged and
//! checks the app incarnation before deleting anything.

use std::collections::HashSet;
use std::hash::BuildHasher as _;

use futures_util::{StreamExt as _, TryStreamExt as _};
use object_store::{ObjectMeta, ObjectStoreExt as _, path::Path};
use wasmkeep_cluster::lease::Version;
use wasmkeep_cluster::node_lease::OwnerRecord;
use wasmkeep_cluster::replication::{Listing, idle_collectable};
use wasmkeep_cluster::state_root::Family;

use super::compaction::{Entry, PushAbsent, address_of};
use super::*;

const PERIOD_MS: u64 = 30 * 60 * 1000;
const MARGIN_MS: u64 = 10 * 60 * 1000;
const SKIP_MAX: usize = 200_000;
const JUDGED_MAX: usize = 1_000;
const QUEUED_MAX: usize = 500;
const PARALLEL: usize = 4;

#[derive(Debug, Default)]
pub(crate) struct Sweep {
    skipped: HashSet<(String, String)>,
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
        if let Some(etag) = etag {
            self.skipped.insert((key, etag));
            if self.skipped.len() > SKIP_MAX {
                self.skipped.clear();
            }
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
        let prefix = Path::from(cluster.state_root().key(Family::Owners, ""));
        let listed: Result<Vec<_>, _> = cluster.store.list(Some(&prefix)).try_collect().await;
        let mut listed = match listed {
            Ok(listed) => listed,
            Err(_) => {
                count("failed");
                return;
            }
        };
        listed.sort_by(|a, b| {
            a.last_modified
                .cmp(&b.last_modified)
                .then(a.location.cmp(&b.location))
        });
        let candidates: Vec<_> = listed
            .into_iter()
            .filter_map(|meta| {
                if modified(&meta).saturating_add(age) >= now {
                    return None;
                }
                let key = meta.location.to_string();
                let Some(address) = address_of(inner, cluster, &key) else {
                    count("skipped");
                    return None;
                };
                if !read(&inner.classes).contains_key(address.class())
                    || inner
                        .expiry
                        .read()
                        .unwrap_or_else(|p| p.into_inner())
                        .contains_key(address.class())
                    || meta
                        .e_tag
                        .as_ref()
                        .is_some_and(|tag| self.skipped.contains(&(key.clone(), tag.clone())))
                {
                    count("skipped");
                    return None;
                }
                Some((key, address))
            })
            .take(JUDGED_MAX)
            .collect();
        // Bounded, oldest first, including the order in which entries queue.
        let mut judging = futures_util::stream::iter(candidates)
            .map(|(key, address)| async move {
                let result = judge(cluster, &key, &address, now, window, age).await;
                (key, result)
            })
            .buffered(PARALLEL);
        let mut queued = 0;
        while let Some((key, result)) = judging.next().await {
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

async fn judge(
    cluster: &Cluster,
    key: &str,
    address: &ActorAddress,
    now: u64,
    window: u64,
    age: u64,
) -> Result<Judged, String> {
    // Generation, version, and release time all come from this one GET.
    let got = cluster
        .store
        .get(&Path::from(key))
        .await
        .map_err(|e| e.to_string())?;
    let meta = got.meta.clone();
    let released_ms = modified(&meta);
    let version = Version(format!(
        "{}\n{}",
        meta.e_tag.as_deref().unwrap_or_default(),
        meta.version.as_deref().unwrap_or_default()
    ));
    let body = got.bytes().await.map_err(|e| e.to_string())?;
    let record = OwnerRecord::decode(&body).ok_or("unreadable ownership record")?;
    if record.holder.is_some() {
        return Ok(Judged::Remember("held", meta.e_tag));
    }
    if released_ms.saturating_add(age) >= now {
        return Ok(Judged::Young);
    }
    let prefix = format!("{}/", cluster.history_key(address));
    let listed: Vec<ObjectMeta> = cluster
        .store
        .list(Some(&Path::from(prefix.as_str())))
        .try_collect()
        .await
        .map_err(|e| e.to_string())?;
    let listing = Listing::from_keys(
        listed
            .iter()
            .filter_map(|m| m.location.as_ref().strip_prefix(&prefix)),
    );
    let gone =
        idle_collectable(&listing, record.generation).map_or_else(Vec::new, |(_, gone)| gone);
    if gone.is_empty() {
        return Ok(Judged::Remember("compact", meta.e_tag));
    }
    let gone: HashSet<_> = gone.into_iter().collect();
    if listed.iter().any(|m| {
        m.location
            .as_ref()
            .strip_prefix(&prefix)
            .is_some_and(|k| gone.contains(k))
            && modified(m).saturating_add(window) >= now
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
pub(super) mod tests {
    use super::*;
    use wasmkeep_cluster::replication::{Segment, SegmentId, segment_key, snapshot_key};

    pub(crate) fn fixture() -> (tempfile::TempDir, ActorService, Arc<Cluster>) {
        let dir = tempfile::tempdir().unwrap();
        let wasm = super::super::admission_tests::guests::build_guest(
            "tests/guests/test-actor",
            "test_actor",
        );
        let runtime =
            wasmkeep_runtime::Runtime::new(&wasmkeep_runtime::RuntimeConfig::default()).unwrap();
        let component = runtime.compile(&wasm).unwrap();
        let store = Arc::new(object_store::memory::InMemory::new());
        let mut config = ActorConfig::new(dir.path());
        config.cluster = Some(ClusterConfig::new("b", "http://b", store));
        config.cluster.as_mut().unwrap().history_retention = Duration::from_secs(60);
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
                &Path::from(key.as_str()),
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
        key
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
                    &Path::from(key),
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
            judge(&cluster, &key, &address, now, window, 0)
                .await
                .unwrap(),
            Judged::Young
        ));
        assert!(matches!(
            judge(&cluster, &key, &address, now, 0, 0).await.unwrap(),
            Judged::Queue(_)
        ));
        let mut sweep = Sweep::default();
        sweep.remember(key.clone(), Some("old".into()));
        sweep.round(&service.inner, &cluster, now).await;
        assert_eq!(cluster.idle_passes.len(), 1);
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
                .put(&Path::from(key), vec![0].into())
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

    #[test]
    fn skip_cache_clears_when_over_two_hundred_thousand() {
        let mut sweep = Sweep::default();
        for n in 0..SKIP_MAX {
            sweep.remember(n.to_string(), Some("v".into()));
        }
        assert_eq!(sweep.skipped.len(), SKIP_MAX);
        sweep.remember("over".into(), Some("v".into()));
        assert!(sweep.skipped.is_empty());
        sweep.remember("no-etag".into(), None);
        assert!(sweep.skipped.is_empty());
    }
}
