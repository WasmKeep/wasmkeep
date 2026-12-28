//! Reading the history of an actor that somebody asks for here while the node
//! that holds it is suspected dead (ADR 0007, amendment of 2026-12-24).
//!
//! Nothing here decides anything, writes anything or opens anything: objects
//! are kept in memory as the bucket gave them (sealed ones sealed), and a
//! restore that comes uses one in place of a read only if its own listing
//! shows the very same object ([`EarlyObjects::take`]). A wrong suspicion
//! costs reads.

use std::sync::PoisonError;
use std::time::Duration;

use futures_util::StreamExt as _;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::Instant;
use wasmkeep_cluster::early_reads::{EarlyObjects, Shown};

use super::restore::{
    AbortOnDrop, RESTORE_READ_SLOTS, RESTORE_READS, ReadTime, early_get, list_likely, plan_keys,
};
use super::*;

/// What a node keeps of early reads at most, in KiB, whatever its apps.
const NODE_KIB: usize = 64 << 10;
/// What it keeps of one actor at most.
const ACTOR_BYTES: u64 = 8 << 20;
/// Most objects either of an actor's two listings may show for any of them to be
/// read: what a listing says is held in memory too, beside the room above, for
/// [`AT_ONCE`] actors at a time. About 2 MiB. They are its snapshots, and its
/// segments since the newest: how long its history is kept does not count.
pub(super) const ACTOR_OBJECTS: usize = 4_096;
/// Early reads under way at once on the node: 1,600 small objects at 90 ms
/// take 9 s, of the 15 s and more that a dead node's lease takes to run out.
const AT_ONCE: usize = 16;
/// How long the objects are kept: past the longest wait for a takeover.
const KEPT_FOR: Duration = Duration::from_secs(45);
/// How long an actor read early is not read early again, unless this node
/// restored it since: once for a suspicion, not every time somebody asks.
const NOT_AGAIN_FOR: Duration = Duration::from_secs(600);
/// Most actors remembered at once.
const MOST_ACTORS: usize = 4_096;

/// With less room than this left on the node (KiB), nothing is begun.
const LEAST_KIB: usize = 1 << 10;
/// Reads of one actor that may fail before the rest is left to the restore.
const FAILURES: usize = 3;

static ROOM: Semaphore = Semaphore::const_new(NODE_KIB);
/// The actors read at once, each from its listing to its last object, so that
/// what is begun is finished first when many are asked for.
static READERS: Semaphore = Semaphore::const_new(AT_ONCE);
/// The requests under way, listings included.
static SLOTS: Semaphore = Semaphore::const_new(AT_ONCE);

/// An object read early, and its room, given back when this goes: its bytes are
/// not needed any more, or were applied. Counted as used or as dropped once.
#[derive(Debug)]
pub(super) struct Kept {
    bytes: bytes::Bytes,
    used: bool,
    _room: SemaphorePermit<'static>,
}

impl Kept {
    /// The bytes, for the one who applies them and then lets the rest go.
    pub(super) fn bytes(&mut self) -> bytes::Bytes {
        std::mem::take(&mut self.bytes)
    }
}

impl Drop for Kept {
    fn drop(&mut self) {
        let metrics = &crate::metrics::METRICS;
        let outcome = if self.used { "used" } else { "dropped" };
        crate::metrics::inc(&metrics.early_objects.get(&[("outcome", outcome)]));
    }
}

type Objects = Arc<std::sync::Mutex<EarlyObjects<Kept>>>;

#[derive(Debug)]
struct Actor {
    begun: Instant,
    objects: Objects,
    /// Reads, then lets the objects go after [`KEPT_FOR`].
    _reading: AbortOnDrop<()>,
}

/// The actors of an app this node read early.
#[derive(Debug, Default)]
pub(crate) struct EarlyReads {
    actors: std::sync::Mutex<std::collections::HashMap<ActorAddress, Actor>>,
}

/// What was read early of one actor, for its restore.
#[derive(Debug)]
pub(super) struct Early(EarlyObjects<Kept>);

impl Early {
    /// The object at `key`, if it is the one the restore's own listing shows as
    /// `meta`.
    pub(super) fn take(&mut self, key: &str, meta: &object_store::ObjectMeta) -> Option<Kept> {
        let mut kept = self.0.take(key, &shown(meta))?;
        kept.used = true;
        Some(kept)
    }
}

impl Early {
    /// The object at `key` is read again whatever was read early.
    pub(super) fn leave(&mut self, key: &str) {
        self.0.leave(key);
    }
}

fn shown(meta: &object_store::ObjectMeta) -> Shown {
    Shown {
        size: meta.size,
        modified_ms: meta.last_modified.timestamp_millis(),
        // An empty one names nothing.
        etag: meta.e_tag.clone().filter(|tag| !tag.is_empty()),
    }
}

impl EarlyReads {
    fn lock(&self) -> std::sync::MutexGuard<'_, std::collections::HashMap<ActorAddress, Actor>> {
        self.actors.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Reads the history of `address`, under `prefix`, unless it was read
    /// early not long ago.
    pub(crate) fn read(
        &self,
        address: &ActorAddress,
        store: &Arc<dyn ObjectStore>,
        prefix: String,
    ) {
        let mut actors = self.lock();
        let lately = |a: &Actor| a.begun.elapsed() < NOT_AGAIN_FOR;
        if actors.get(address).is_some_and(lately) || full() {
            return;
        }
        // This actor's own old entry too.
        actors.retain(|_, a| lately(a));
        if actors.len() >= MOST_ACTORS {
            return;
        }
        let objects = Objects::default();
        let (store, into) = (Arc::clone(store), Arc::clone(&objects));
        let reading = tokio::spawn(async move {
            let until = tokio::time::Instant::now() + KEPT_FOR;
            let reading = tokio::time::timeout_at(until, read(&store, &prefix, &into));
            if let Ok(Err(e)) = reading.await {
                tracing::debug!(prefix = %crate::logging::text(&prefix), error = %e, "an early read ended; the restore reads what is missing");
            }
            tokio::time::sleep_until(until).await;
            drop(std::mem::take(
                &mut *into.lock().unwrap_or_else(PoisonError::into_inner),
            ));
        });
        actors.insert(
            address.clone(),
            Actor {
                begun: Instant::now(),
                objects,
                _reading: AbortOnDrop(reading),
            },
        );
    }

    /// What was read early of `address`, whose restore begins to read. An early
    /// read still under way ends.
    pub(super) fn take(&self, address: &ActorAddress) -> Option<Early> {
        let actor = self.lock().remove(address)?;
        let mut objects = actor.objects.lock().unwrap_or_else(PoisonError::into_inner);
        let objects = std::mem::take(&mut *objects);
        (!objects.is_empty()).then_some(Early(objects))
    }
}

/// Lists, plans and reads, as a restore would now, into `objects`.
async fn read(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    objects: &Objects,
) -> Result<(), ReplicaError> {
    // Never closed: a failed acquire would be a bug.
    let _reader = READERS.acquire().await.map_err(|_| closed())?;
    let listed = {
        let _turn = turn().await?;
        if full() {
            return Ok(());
        }
        list_likely(store, prefix, ACTOR_OBJECTS).await?
    };
    let keys: Vec<String> = listed.iter().map(|(k, _)| k.clone()).collect();
    let plan = plan_restore(&Listing::from_keys(keys.iter().map(String::as_str)))
        .map_err(|e| ReplicaError::Restore(e.to_string()))?;
    let metas: std::collections::HashMap<String, object_store::ObjectMeta> =
        listed.into_iter().collect();
    // Not the last segment, which the restore reads itself.
    let mut in_order = plan_keys(&plan, &keys)?;
    if !plan.segments.is_empty() {
        in_order.pop();
    }
    let mut reads = futures_util::stream::iter(worth_reading(in_order, &metas).into_iter().map(
        async |(key, meta)| {
            let kept = read_one(store, prefix, &key, &meta).await?;
            Ok::<_, ReplicaError>(kept.map(|kept| (key, meta, kept)))
        },
    ))
    .buffer_unordered(READ_AHEAD);
    let mut failures = 0;
    while let Some(read) = reads.next().await {
        let (key, meta, kept) = match read {
            Ok(Some(read)) => read,
            // No room left on the node.
            Ok(None) => return Ok(()),
            // Collected or changed since the listing, or the bucket's fault.
            Err(e) => {
                failures += 1;
                if failures >= FAILURES {
                    return Err(e);
                }
                continue;
            }
        };
        crate::metrics::inc(
            &crate::metrics::METRICS
                .early_objects
                .get(&[("outcome", "read")]),
        );
        objects
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key, shown(&meta), kept);
    }
    Ok(())
}

/// Those of `in_order`, the keys as they are applied, that are read: what one actor
/// may take, one too large leaving its place to others, and none that nothing names
/// (no `ETag`), which no restore could use.
fn worth_reading(
    in_order: Vec<String>,
    metas: &std::collections::HashMap<String, object_store::ObjectMeta>,
) -> Vec<(String, object_store::ObjectMeta)> {
    let mut room = ACTOR_BYTES;
    in_order
        .into_iter()
        .filter_map(|key| {
            let meta = metas.get(&key)?;
            shown(meta).etag?;
            room = room.checked_sub(meta.size)?;
            Some((key, meta.clone()))
        })
        .collect()
}

/// Whether the node has no room left for more.
fn full() -> bool {
    ROOM.available_permits() < LEAST_KIB
}

fn closed() -> ReplicaError {
    ReplicaError::Local("early read limit closed".into())
}

/// The place of one request, a listing or a read. Restores first: it waits
/// while they use more than half of the reads they may make at once.
async fn turn() -> Result<SemaphorePermit<'static>, ReplicaError> {
    let slot = SLOTS.acquire().await.map_err(|_| closed())?;
    while RESTORE_READ_SLOTS.available_permits() < RESTORE_READS / 2 {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(slot)
}

/// One object. `None`: no room for it on the node.
async fn read_one(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    key: &str,
    meta: &object_store::ObjectMeta,
) -> Result<Option<Kept>, ReplicaError> {
    let _turn = turn().await?;
    let kib = u32::try_from(meta.size.div_ceil(1 << 10).max(1)).unwrap_or(u32::MAX);
    let Ok(room) = ROOM.try_acquire_many(kib) else {
        return Ok(None);
    };
    let location = StorePath::from(format!("{prefix}{key}"));
    let time = ReadTime::new(meta.size, None);
    let bytes = early_get(store, &location, meta, &time).await?;
    Ok(Some(Kept {
        bytes,
        used: false,
        _room: room,
    }))
}

/// The node's whole room, taken while this lives.
#[cfg(test)]
#[allow(clippy::expect_used)]
pub(super) fn take_all_room() -> SemaphorePermit<'static> {
    ROOM.try_acquire_many(u32::try_from(NODE_KIB).unwrap_or(u32::MAX))
        .expect("nobody has any")
}

/// How much of the node's room is taken, in KiB.
#[cfg(test)]
pub(super) fn room_taken() -> usize {
    NODE_KIB - ROOM.available_permits()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// No request for an object that no restore could use.
    #[test]
    fn an_object_without_an_etag_is_not_read() {
        let meta = |tag: Option<&str>, size: u64| object_store::ObjectMeta {
            location: StorePath::from("k"),
            last_modified: Default::default(),
            size,
            e_tag: tag.map(str::to_owned),
            version: None,
        };
        let metas = std::collections::HashMap::from([
            ("none".to_owned(), meta(None, 1)),
            ("empty".to_owned(), meta(Some(""), 1)),
            ("large".to_owned(), meta(Some("a"), ACTOR_BYTES + 1)),
            ("named".to_owned(), meta(Some("b"), 1)),
        ]);
        let keys = ["none", "empty", "large", "named"].map(str::to_owned);
        let read = worth_reading(keys.to_vec(), &metas);
        assert_eq!(read, [("named".to_owned(), metas["named"].clone())]);
    }

    /// A store that answers an empty `ETag` names no object with it.
    #[test]
    fn an_empty_etag_is_none() {
        let meta = |tag: Option<&str>| object_store::ObjectMeta {
            location: StorePath::from("k"),
            last_modified: Default::default(),
            size: 7,
            e_tag: tag.map(str::to_owned),
            version: None,
        };
        for tag in [None, Some("")] {
            let shown = shown(&meta(tag));
            assert_eq!(shown.etag, None);
            let mut early = EarlyObjects::new();
            early.insert("k".into(), shown.clone(), ());
            assert_eq!(early.take("k", &shown), None, "{tag:?}");
        }
        assert_eq!(shown(&meta(Some("a"))).etag.as_deref(), Some("a"));
    }
}
