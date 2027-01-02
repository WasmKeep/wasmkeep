//! What this runtime keeps of the holds it gave up with writes that only
//! their witness was known to have, or with none such and a record that names
//! that witness all the same ([`wasmkeep_cluster::owner_tail`]): if that
//! witness is dead when the actor is taken again here, its takeover uploads
//! these (`replica::takeover`), and `actor::owed` starts that takeover though
//! nobody calls the actor.
//!
//! In memory: a process that ends has none. By runtime, so of one life of the
//! app: a runtime ends at the app's tombstone, and when its node lease was
//! replaced. At most [`MOST`] in the process, an actor's whole or not at all;
//! the oldest goes for a new one. For [`KEPT_FOR`] at most, which is less than
//! the age at which the record of an ended actor may be removed
//! (`wasmkeep_cluster::removal::MIN_AGE_MS`), though one that carries a tail
//! never is.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::time::Instant;
use wasmkeep_cluster::owner_tail::Kept;
use wasmkeep_cluster::recorded_head::Tail;
use wasmkeep_runtime::ActorAddress;

/// Bytes kept by all runtimes of the process, apart from the upload budget:
/// what is kept gave its share of that back.
const MOST: usize = 64 << 20;
/// How long.
pub(crate) const KEPT_FOR: Duration = Duration::from_secs(60 * 60);

/// Bytes kept now, for the gauge and the bound.
static KEPT_BYTES: AtomicUsize = AtomicUsize::new(0);

pub(crate) fn kept_bytes() -> usize {
    KEPT_BYTES.load(Ordering::Relaxed)
}

/// One actor's, its bytes counted while it lives.
#[derive(Debug)]
pub(crate) struct Entry {
    pub(crate) address: ActorAddress,
    pub(crate) kept: Kept,
    pub(crate) since: Instant,
    bytes: usize,
}

impl Drop for Entry {
    fn drop(&mut self) {
        KEPT_BYTES.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

#[derive(Debug, Default)]
pub(crate) struct OwnerTails {
    by_actor: Mutex<HashMap<ActorAddress, Arc<Entry>>>,
}

impl OwnerTails {
    fn map(&self) -> MutexGuard<'_, HashMap<ActorAddress, Arc<Entry>>> {
        self.by_actor.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keeps what `kept` makes, `bytes` long, for `address`, in place of what
    /// was kept of an earlier hold of it. The oldest of this runtime go for it;
    /// if that would not make room (other runtimes have it), it is not kept, and
    /// they stay.
    pub(crate) fn keep(
        &self,
        address: &ActorAddress,
        bytes: usize,
        kept: impl FnOnce() -> Kept,
    ) -> bool {
        self.keep_within(MOST, address, bytes, kept)
    }

    fn keep_within(
        &self,
        most: usize,
        address: &ActorAddress,
        bytes: usize,
        kept: impl FnOnce() -> Kept,
    ) -> bool {
        let mut map = self.map();
        map.remove(address);
        // Another runtime may take room at the same moment: counted first, given
        // back if it is too much.
        while KEPT_BYTES.fetch_add(bytes, Ordering::Relaxed) + bytes > most {
            let used = KEPT_BYTES.fetch_sub(bytes, Ordering::Relaxed) - bytes;
            // Nothing of its own goes in vain: what the others have stays.
            let own: usize = map.values().map(|e| e.bytes).sum();
            let room = used.saturating_sub(own) + bytes <= most;
            let oldest = map.values().min_by_key(|e| e.since).filter(|_| room);
            let Some(oldest) = oldest.map(|e| e.address.clone()) else {
                crate::metrics::owner_tail("no_room");
                return false;
            };
            map.remove(&oldest);
            crate::metrics::owner_tail("no_room");
        }
        let entry = Entry {
            address: address.clone(),
            kept: kept(),
            since: Instant::now(),
            bytes,
        };
        map.insert(address.clone(), Arc::new(entry));
        crate::metrics::owner_tail("kept");
        true
    }

    /// What is kept of the tenure that `tail` names, in the runtime `life`.
    pub(crate) fn of(&self, address: &ActorAddress, tail: &Tail, life: &str) -> Option<Arc<Entry>> {
        let entry = self.map().get(address).cloned()?;
        (entry.since.elapsed() < KEPT_FOR && entry.kept.is_of(tail, life)).then_some(entry)
    }

    /// The bucket has all that is kept for `address`, and its record still names the
    /// witness: the bytes go, and that this node needs no answer of it stays.
    pub(crate) fn landed(&self, address: &ActorAddress) {
        if let Some(entry) = self.map().get_mut(address) {
            *entry = Arc::new(Entry {
                address: entry.address.clone(),
                kept: entry.kept.all_landed(),
                since: entry.since,
                bytes: 0,
            });
        }
    }

    /// Nothing is owed for `address` any more.
    pub(crate) fn forget(&self, address: &ActorAddress) {
        self.map().remove(address);
    }

    /// [`Self::forget`], unless something else was kept since `entry`.
    pub(crate) fn forget_this(&self, entry: &Arc<Entry>) {
        let mut map = self.map();
        if map
            .get(&entry.address)
            .is_some_and(|e| Arc::ptr_eq(e, entry))
        {
            map.remove(&entry.address);
        }
    }

    /// Says once more that copies are kept here, `when` they stop being of
    /// use: only this process has them, and it is about to go. How many. Not
    /// of an actor that owes nothing: no write of it goes with this process, though
    /// it then waits for its witness, or for an operator.
    pub(crate) fn warn_left(&self, app: &str, when: &str) -> usize {
        let map = self.map();
        let copies = || map.values().filter(|e| !e.kept.is_empty());
        let Some(first) = copies().next() else {
            return 0;
        };
        let actors = copies().count();
        tracing::warn!(app = %crate::logging::named(app), actors, first = %crate::logging::actor(&first.address), first_witness = %first.kept.tail().node.as_str(), "{when}, and it keeps acknowledged writes in memory that otherwise only their witness has: they go with this process. If a witness is lost, undrain this node and wait until wasmkeep_owner_tails_bytes is 0 before you stop it; if its data directory is there, start that witness and keep the directory");
        actors
    }

    /// The app is gone.
    pub(crate) fn clear(&self) {
        self.map().clear();
    }

    /// All that is kept, those kept for too long dropped first.
    pub(crate) fn all(&self) -> Vec<Arc<Entry>> {
        let mut map = self.map();
        map.retain(|_, e| {
            let stays = e.since.elapsed() < KEPT_FOR;
            if !stays {
                crate::metrics::owner_tail("expired");
            }
            stays
        });
        map.values().cloned().collect()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use wasmkeep_cluster::recorded_head::{NodeName, StoreId};
    use wasmkeep_cluster::witness::{Append, Position};

    fn kept(name: &str, generation: u64) -> (ActorAddress, Kept) {
        let tail = Tail {
            node: NodeName::new("w").unwrap(),
            store: StoreId([7; 16]),
            generation,
        };
        let entry = Append {
            actor: format!("t/{name}"),
            generation,
            segment: Position {
                generation,
                txid: 1,
            },
            parent: Position::default(),
            bytes: vec![1; 40],
        };
        let address = ActorAddress::new("t", "t", name).unwrap();
        (address, Kept::new(tail, "r1".into(), None, vec![entry]))
    }

    /// The oldest goes for a new one, whole; one that never fits is not kept;
    /// what is kept is of one tenure in one runtime, and not for ever. One test:
    /// the count is the process's.
    #[tokio::test(start_paused = true)]
    async fn the_oldest_goes_and_nothing_is_kept_for_ever() {
        let tails = OwnerTails::default();
        let (most, bytes) = (100, 40);
        let keep = |name, generation| {
            let (address, kept) = kept(name, generation);
            assert!(tails.keep_within(most, &address, bytes, || kept));
        };
        let has = |name, generation, life| {
            let (address, kept) = kept(name, generation);
            tails.of(&address, kept.tail(), life).is_some()
        };
        for name in ["a", "b"] {
            keep(name, 1);
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        assert_eq!(kept_bytes(), 80);
        // A later hold of the same actor replaces it; its room is its own.
        keep("b", 2);
        assert_eq!(kept_bytes(), 80);
        assert!(has("a", 1, "r1") && has("b", 2, "r1"));
        assert!(!has("b", 1, "r1") && !has("a", 1, "r2"));
        keep("c", 1);
        assert_eq!(kept_bytes(), 80);
        assert!(!has("a", 1, "r1") && has("b", 2, "r1") && has("c", 1, "r1"));
        let (big, never) = kept("big", 1);
        assert!(!tails.keep_within(most, &big, most + 1, || never));
        assert_eq!((tails.all().len(), kept_bytes()), (2, 80));
        // Another runtime has the room: none of this one's goes for nothing.
        let other = OwnerTails::default();
        let (address, copy) = kept("x", 1);
        assert!(other.keep_within(most * 2, &address, 70, || copy));
        let (big, never) = kept("big", 1);
        assert!(!tails.keep_within(most, &big, bytes, || never));
        assert_eq!((tails.all().len(), kept_bytes()), (2, 150));
        drop(other);
        assert_eq!(kept_bytes(), 80);
        assert_eq!(tails.warn_left("t/a", "it stops"), 2);
        // One that owes nothing is found as the others are, with no copy to lose.
        let (address, full) = kept("none", 1);
        let none = || Kept::new(*full.tail(), "r1".into(), Some(1), Vec::new());
        assert!(tails.keep_within(most, &address, 0, none));
        assert!(has("none", 1, "r1"));
        assert_eq!(tails.warn_left("t/a", "it stops"), 2);
        tails.clear();
        assert_eq!(tails.warn_left("t/a", "it stops"), 0);
        assert_eq!((tails.all().len(), kept_bytes()), (0, 0));

        keep("a", 1);
        let first = tails.all().remove(0);
        keep("a", 2);
        tails.forget_this(&first);
        assert!(has("a", 2, "r1"));
        drop(first);
        tokio::time::advance(KEPT_FOR).await;
        assert!(!has("a", 2, "r1"));
        assert!(tails.all().is_empty());
        assert_eq!(kept_bytes(), 0);
        const { assert!(KEPT_FOR.as_millis() < wasmkeep_cluster::removal::MIN_AGE_MS as u128) };
    }
}
