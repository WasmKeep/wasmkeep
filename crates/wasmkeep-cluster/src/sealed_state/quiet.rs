//! When nothing older can come from any node any more ([ADR 0051], section 7):
//! what the pass that seals old history again waits for before it begins, and
//! `--finish` before it reads.
//!
//! Every request of an actor's history asks for its node's lease each time it goes
//! on, also in a process that was frozen meanwhile. So each node lease of the app is
//! done with a number once, for [`LATE`]:
//!
//! - it says that all it still sends is sealed under that number or a later one;
//! - or it was released;
//! - or it ended without a word: fenced, or not written for longer than it lasts. A
//!   process that comes back reads how the app stands in its new lease epoch, before
//!   it writes.
//!
//! All times are the bucket's: the last-modified times of the lease objects, and for
//! "now" the latest time that the bucket has shown. A clock of a machine plays no
//! part, and a "now" that is late only makes the wait longer.
//!
//! **Not covered: a machine whose clock stood still**, a virtual machine paused by its
//! host. By its own clock its lease is valid for a few seconds after it wakes, and one
//! small upload can land before its next lease write is refused. Whoever relies on this
//! names the nodes that [ended without a word](Quiet::silent).
//!
//! [ADR 0051]: ../../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md

use std::collections::BTreeMap;

use super::SealedState;
use crate::lease::LeaseConfig;
use crate::node_lease::NodeState;

/// How long what had left a process may still land. Longer than a bucket, or a
/// gateway before it, keeps a connection on which nothing comes.
pub const LATE_MS: u64 = 120_000;

/// One node lease of the app, as a listing shows it.
#[derive(Debug, Clone, Copy)]
pub struct LeaseSeen<'a> {
    /// The node's id.
    pub node: &'a str,
    /// The process that wrote it.
    pub instance: &'a str,
    /// Its state.
    pub state: NodeState,
    /// When the bucket took it (Unix ms, the bucket's clock).
    pub modified_ms: u64,
    /// What the node says of the app's encryption.
    pub said: Option<&'a SealedState>,
}

/// A node that is not done yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotQuiet {
    /// Its id.
    pub node: String,
    /// When it will be, by the bucket's clock, if nothing else comes. `None`: it runs,
    /// and still sends something older.
    pub until_ms: Option<u64>,
}

/// One process, as last seen.
#[derive(Debug, Clone)]
struct Known {
    state: NodeState,
    modified_ms: u64,
    /// Since when it says that it sends nothing older.
    said_ms: Option<u64>,
}

/// Follows the node leases of an app until all are done with what is older than a
/// data key number.
#[derive(Debug, Clone)]
pub struct Quiet {
    number: u64,
    /// How long a lease that is not written again lasts for everybody.
    lasts_ms: u64,
    /// By node and process. One whose lease object is gone, or another process's
    /// now, stays: nothing says that it ended but that time passes.
    known: BTreeMap<(String, String), Known>,
}

impl Quiet {
    /// For data key `number`, among nodes whose leases are `lease`'s.
    #[must_use]
    pub fn new(number: u64, lease: &LeaseConfig) -> Self {
        Self {
            number,
            lasts_ms: lease.ttl_ms().saturating_add(lease.grace_ms()),
            known: BTreeMap::new(),
        }
    }

    /// Takes a listing of every node lease of the app in, `now_ms` being the latest
    /// time that the bucket has shown. The nodes that are not done; none: nothing
    /// older comes any more, but from a machine whose clock stood still.
    pub fn look<'a>(
        &mut self,
        now_ms: u64,
        leases: impl IntoIterator<Item = LeaseSeen<'a>>,
    ) -> Vec<NotQuiet> {
        for lease in leases {
            let key = (lease.node.to_owned(), lease.instance.to_owned());
            let says = lease
                .said
                .is_some_and(|said| said.seals.is_some_and(|seals| seals >= self.number));
            let before = self.known.get(&key).and_then(|known| known.said_ms);
            let known = Known {
                state: lease.state,
                modified_ms: lease.modified_ms,
                // Since the write that said it first, as far as was seen.
                said_ms: says.then(|| before.unwrap_or(lease.modified_ms)),
            };
            self.known.insert(key, known);
        }
        let mut waiting = Vec::new();
        for ((node, _), known) in &self.known {
            let until_ms = self.done_ms(now_ms, known);
            if until_ms.is_none_or(|until| until > now_ms) {
                let node = node.clone();
                waiting.push(NotQuiet { node, until_ms });
            }
        }
        waiting
    }

    /// The nodes that ended without a word: done by the time that passed alone.
    #[must_use]
    pub fn silent(&self) -> Vec<&str> {
        let without =
            |known: &&Known| known.said_ms.is_none() && known.state != NodeState::Released;
        let ended = self.known.iter().filter(|(_, known)| without(known));
        ended.map(|((node, _), _)| node.as_str()).collect()
    }

    /// When `known` is done with all that is older.
    fn done_ms(&self, now_ms: u64, known: &Known) -> Option<u64> {
        let ended_ms = match known.state {
            NodeState::Released | NodeState::Fenced => known.modified_ms,
            NodeState::Live => {
                let ended = known.modified_ms.saturating_add(self.lasts_ms);
                match known.said_ms {
                    Some(said) => said.min(ended),
                    None if ended <= now_ms => ended,
                    // It is written again and again: no time is known.
                    None => return None,
                }
            }
        };
        Some(ended_ms.saturating_add(LATE_MS))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    const LASTS: u64 = 20_000;

    fn quiet() -> Quiet {
        let mut quiet = Quiet::new(2, &LeaseConfig::default_safe());
        quiet.lasts_ms = LASTS;
        quiet
    }

    fn seals(number: Option<u64>) -> SealedState {
        SealedState {
            seals: number,
            ..SealedState::default()
        }
    }

    fn lease<'a>(
        node: &'a str,
        state: NodeState,
        modified_ms: u64,
        said: Option<&'a SealedState>,
    ) -> LeaseSeen<'a> {
        LeaseSeen {
            node,
            instance: "one",
            state,
            modified_ms,
            said,
        }
    }

    /// The times at which `n` is waited for until, of one lease that stays as it is.
    fn until(state: NodeState, said: Option<&SealedState>, now_ms: u64) -> Option<Option<u64>> {
        let left = quiet().look(now_ms, [lease("n", state, 1_000, said)]);
        left.first().map(|one| one.until_ms)
    }

    #[test]
    fn each_way_to_be_done_has_its_time() {
        let (older, right) = (seals(Some(1)), seals(Some(2)));
        for said in [None, Some(&older)] {
            // It runs, as far as anybody can see.
            assert_eq!(until(NodeState::Live, said, 1_000 + LASTS - 1), Some(None));
            let ended = 1_000 + LASTS + LATE_MS;
            assert_eq!(
                until(NodeState::Live, said, 1_000 + LASTS),
                Some(Some(ended))
            );
            assert_eq!(until(NodeState::Live, said, ended - 1), Some(Some(ended)));
            assert_eq!(until(NodeState::Live, said, ended), None);
        }
        for (state, said) in [
            (NodeState::Live, Some(&right)),
            (NodeState::Released, None),
            (NodeState::Fenced, Some(&older)),
        ] {
            let done = 1_000 + LATE_MS;
            assert_eq!(until(state, said, done - 1), Some(Some(done)), "{state:?}");
            assert_eq!(until(state, said, done), None, "{state:?}");
        }
    }

    /// A node writes its lease every few seconds: the time counts from the first that
    /// said so, and anew once it says less again.
    #[test]
    fn a_node_that_goes_back_begins_again() {
        let (older, right) = (seals(None), seals(Some(3)));
        let mut quiet = quiet();
        let mut look = |now, said| {
            let left = quiet.look(now, [lease("n", NodeState::Live, now, Some(said))]);
            left.first().map(|one| one.until_ms)
        };
        assert_eq!(look(0, &right), Some(Some(LATE_MS)));
        assert_eq!(look(LATE_MS - 1, &right), Some(Some(LATE_MS)));
        assert_eq!(look(LATE_MS, &right), None);
        assert_eq!(look(LATE_MS + 1, &older), Some(None));
        let again = LATE_MS + 2;
        assert_eq!(look(again, &right), Some(Some(again + LATE_MS)));
    }

    /// A lease object that goes away, or becomes another process's, says nothing of
    /// the process before: it is waited for as one that fell silent.
    #[test]
    fn a_process_whose_lease_is_gone_is_waited_for() {
        let right = seals(Some(2));
        for replaced in [false, true] {
            let mut quiet = quiet();
            quiet.look(0, [lease("n", NodeState::Live, 0, None)]);
            let next = |now| {
                let mut lease = lease("n", NodeState::Live, now, Some(&right));
                lease.instance = "two";
                replaced.then_some(lease)
            };
            assert_eq!(quiet.look(1_000, next(1_000))[0].until_ms, None);
            let done = LASTS + LATE_MS;
            assert!(!quiet.look(done - 1, next(done - 1)).is_empty());
            assert_eq!(quiet.look(done, next(done)), []);
            assert_eq!(quiet.silent(), ["n"]);
        }
    }

    #[test]
    fn who_ended_without_a_word_is_named() {
        let (older, right) = (seals(Some(1)), seals(Some(2)));
        let mut quiet = quiet();
        let leases = [
            lease("said", NodeState::Live, 0, Some(&right)),
            lease("released", NodeState::Released, 0, None),
            lease("fenced", NodeState::Fenced, 0, Some(&older)),
            lease("silent", NodeState::Live, 0, None),
        ];
        assert_eq!(quiet.look(LASTS + LATE_MS, leases), []);
        assert_eq!(quiet.silent(), ["fenced", "silent"]);
        assert!(
            !Quiet::new(2, &LeaseConfig::default_safe())
                .look(0, leases)
                .is_empty()
        );
    }
}
