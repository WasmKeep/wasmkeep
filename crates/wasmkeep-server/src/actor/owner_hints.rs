//! What this node remembers of the nodes that hold the actors it relays to,
//! so that relaying does not read the bucket for every request.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

use super::*;

/// How long a forgotten owner's place in the table is kept (ms): longer than
/// a read of a record lasts, so that one begun before still finds it.
const FORGOTTEN_MS: u64 = 60_000;

/// When something was asked, among all this node asked: what is asked later
/// says more. Taken before the question is sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Asked(u64);

#[derive(Debug)]
struct Known {
    /// `None`: what was remembered proved wrong, or is no longer to be used.
    owner: Option<String>,
    /// Until when this is used, or for a forgotten one, kept (ms).
    until: u64,
    asked: Asked,
}

#[derive(Debug, Default)]
struct Table {
    known: HashMap<ActorAddress, Known>,
    /// When the table was last emptied: an answer to something asked before
    /// is not remembered, since what it might contradict is gone.
    emptied: Option<Asked>,
}

/// At most [`MAX_OWNER_HINTS`] addresses. Any name can be asked for, so the
/// table can be filled from outside: at the bound, what is past its time
/// goes, and if half is still in use, everything. Relays then read their
/// actors' records once more, and nothing older than that moment comes back.
#[derive(Debug, Default)]
pub(super) struct OwnerHints {
    table: Mutex<Table>,
    asked: AtomicU64,
}

impl OwnerHints {
    fn table(&self) -> MutexGuard<'_, Table> {
        self.table.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A question asked now.
    pub(super) fn ask(&self) -> Asked {
        Asked(self.asked.fetch_add(1, Ordering::Relaxed))
    }

    /// The other node remembered as `address`'s owner.
    pub(super) fn owner(&self, address: &ActorAddress) -> Option<String> {
        let now = now_ms();
        let table = self.table();
        let hint = table.known.get(address).filter(|hint| now < hint.until)?;
        hint.owner.clone()
    }

    /// `owner` (another node) holds `address`, by the answer to `asked`:
    /// remembered for [`HINT_MS`], unless something asked later was answered
    /// since, or the owner forgotten. A slow read must not bring back a name
    /// that a quicker one, or a refused hop, has replaced.
    pub(super) fn learn(&self, address: &ActorAddress, owner: &str, asked: Asked) {
        let until = now_ms().saturating_add(HINT_MS);
        self.put(address, Some(owner.to_owned()), until, asked);
    }

    /// Whatever was remembered of `address` is not used again, nor what a
    /// read under way finds.
    pub(super) fn forget(&self, address: &ActorAddress) {
        let until = now_ms().saturating_add(FORGOTTEN_MS);
        self.put(address, None, until, self.ask());
    }

    fn put(&self, address: &ActorAddress, owner: Option<String>, until: u64, asked: Asked) {
        let mut table = self.table();
        let newer = table.known.get(address).map(|hint| hint.asked);
        if newer.max(table.emptied).is_some_and(|newer| asked < newer) {
            return;
        }
        if table.known.len() >= MAX_OWNER_HINTS {
            let now = now_ms();
            table.known.retain(|_, hint| now < hint.until);
            // Half, not all: else each new name could look through it whole.
            if table.known.len() >= MAX_OWNER_HINTS / 2 {
                table.known.clear();
                table.emptied = Some(self.ask());
            }
        }
        table.known.insert(
            address.clone(),
            Known {
                owner,
                until,
                asked,
            },
        );
    }

    /// Tests: `owner` remembered until `until`.
    #[cfg(feature = "test-hooks")]
    pub(super) fn set_for_tests(&self, address: &ActorAddress, owner: String, until: u64) {
        self.put(address, Some(owner), until, self.ask());
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code

    use super::*;

    /// What was asked first never replaces what was asked later, a forgotten
    /// owner included, in whatever order the answers come.
    #[test]
    fn an_older_answer_never_replaces_a_newer_one() {
        let hints = OwnerHints::default();
        let x = ActorAddress::new("default", "t", "x").unwrap();
        let named = |owner: &str| Some(owner.to_owned());
        let (slow, quick) = (hints.ask(), hints.ask());
        hints.learn(&x, "c", quick);
        hints.learn(&x, "a", slow);
        assert_eq!(hints.owner(&x), named("c"));

        // Refused by the owner it named, while a read is under way.
        let under_way = hints.ask();
        hints.forget(&x);
        assert_eq!(hints.owner(&x), None);
        hints.learn(&x, "c", under_way);
        assert_eq!(hints.owner(&x), None, "brought back by an older read");
        hints.learn(&x, "b", hints.ask());
        assert_eq!(hints.owner(&x), named("b"));

        // Never heard of before, forgotten all the same.
        let y = ActorAddress::new("default", "t", "y").unwrap();
        let under_way = hints.ask();
        hints.forget(&y);
        hints.learn(&y, "a", under_way);
        assert_eq!(hints.owner(&y), None);
    }

    /// Names nobody has, forgotten one after the other: the table stays
    /// within its bound, and a read begun before it was emptied still does
    /// not bring back a name forgotten since.
    #[test]
    fn a_table_filled_with_forgotten_names_stays_bounded_and_in_order() {
        let hints = OwnerHints::default();
        let x = ActorAddress::new("default", "t", "x").unwrap();
        let under_way = hints.ask();
        hints.forget(&x);
        for n in 0..=MAX_OWNER_HINTS {
            let address = ActorAddress::new("default", "t", format!("no{n}")).unwrap();
            hints.forget(&address);
            assert!(hints.table().known.len() <= MAX_OWNER_HINTS);
        }
        assert!(!hints.table().known.contains_key(&x), "never emptied");
        hints.learn(&x, "a", under_way);
        assert_eq!(hints.owner(&x), None);
        hints.learn(&x, "b", hints.ask());
        assert_eq!(hints.owner(&x), Some("b".to_owned()));
    }

    #[test]
    fn a_full_table_makes_room() {
        let hints = OwnerHints::default();
        for n in 0..=MAX_OWNER_HINTS {
            let address = ActorAddress::new("default", "t", format!("x{n}")).unwrap();
            hints.learn(&address, "a", hints.ask());
            assert_eq!(hints.owner(&address), Some("a".to_owned()));
        }
        assert!(hints.table().known.len() <= MAX_OWNER_HINTS);
    }
}
