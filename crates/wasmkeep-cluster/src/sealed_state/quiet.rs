//! When nothing older can come from any node any more ([ADR 0051], section 7):
//! what the pass that seals old history again waits for before it begins, and
//! `--finish` before it reads.
//!
//! Every request of an actor's history asks for its node's lease each time it goes
//! on, also in a process that was frozen meanwhile. So each process of the app is
//! done with a number [`LATE_MS`] after:
//!
//! - it said first that all it still sends is sealed under that number or a later one;
//! - or it was released;
//! - or the last lease that it can have had was over: one that is not written again, one
//!   that is fenced (an operator's fence can come while the lease lasts), or one whose
//!   object is gone or another process's now. A process that comes back reads how the
//!   app stands in its new lease epoch, before it acquires an actor.
//!
//! All times are the bucket's: the last-modified times of the lease objects, and for
//! "now" the bucket's time at which the listing began. A clock of a machine plays no
//! part.
//!
//! **Whoever uses it** looks at a whole listing or not at all: a node that is left out
//! of one passes for gone. It takes the first empty answer for its number, reads
//! [`Quiet::silent`] then, and looks no more: that answer is final, and a later look
//! may name a node again. It is final since no actor is acquired in a lease epoch in
//! which the line was not read, since what a witness or an owner kept is sealed again
//! by whoever brings it home, and since the line does not go back.
//!
//! **Not covered: a machine whose clock stood still**, a virtual machine paused by its
//! host. By its own clock its lease is valid for a few seconds after it wakes, and one
//! small upload can land before its next lease write is refused. Whoever relies on this
//! names the nodes that [ended without a word](Quiet::silent).
//!
//! [ADR 0051]: ../../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md

use std::collections::{BTreeMap, BTreeSet};

use super::{Current, SealedState};
use crate::lease::LeaseConfig;
use crate::node_lease::NodeState;

/// How long what had left a process may still land. Longer than a bucket, or a
/// gateway before it, keeps a connection on which nothing comes.
pub const LATE_MS: u64 = 120_000;

/// How long after every process follows a step of an app's files the next one waits (ADR 0063,
/// section 8). As long as a link to the bucket lasts at most, which one gave out right before;
/// and longer than a file takes to be stored that one began to write in the clear right before,
/// since it asks once more before the last request of a large one.
pub const FILES_QUIET_MS: u64 = 3_600_000;

/// One node lease of the app: its object's body and time, of one answer.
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
    /// The first look that did not show it.
    gone_ms: Option<u64>,
}

/// What a process says once it is done with what is older.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Follows {
    /// All of the history that it still sends is sealed under this data key number, or a later
    /// one.
    Seals(u64),
    /// It serves the app by a line that says `links` of its files, or more.
    Links,
    /// By one that says that they are encrypted.
    Files,
}

impl Follows {
    fn is_said(self, said: Option<&SealedState>) -> bool {
        let line = said.and_then(SealedState::serves_by);
        let files = |line: &Current| line.files.is_some();
        match self {
            Self::Seals(number) => {
                said.is_some_and(|said| said.seals.is_some_and(|seals| seals >= number))
            }
            Self::Links => line.is_some_and(|line| line.turn.links.is_some() || files(&line)),
            Self::Files => line.as_ref().is_some_and(files),
        }
    }
}

/// Follows the node leases of an app until all are done with what is older than a
/// data key number, or than a step of its files.
#[derive(Debug, Clone)]
pub struct Quiet {
    follows: Follows,
    /// How long a lease that is not written again lasts for everybody.
    lasts_ms: u64,
    /// [`LATE_MS`].
    late_ms: u64,
    /// By node and process. One whose lease object is gone, or another process's
    /// now, stays: nothing says that it ended but that time passes.
    known: BTreeMap<(String, String), Known>,
    /// The latest time at which a listing began.
    now_ms: u64,
}

impl Quiet {
    /// For data key `number`, among nodes whose leases are `lease`'s.
    #[must_use]
    pub fn new(number: u64, lease: &LeaseConfig) -> Self {
        Self::of(Follows::Seals(number), lease)
    }

    /// Until every process says that it `follows`, or is gone.
    #[must_use]
    pub fn of(follows: Follows, lease: &LeaseConfig) -> Self {
        Self {
            follows,
            lasts_ms: lease.ttl_ms().saturating_add(lease.grace_ms()),
            late_ms: LATE_MS,
            known: BTreeMap::new(),
            now_ms: 0,
        }
    }

    /// Another time than [`LATE_MS`], for tests.
    #[doc(hidden)]
    #[must_use]
    pub fn with_late_ms(self, late_ms: u64) -> Self {
        Self { late_ms, ..self }
    }

    /// Takes a listing of every node lease of the app in, a whole one. `began_ms`: the
    /// bucket's time before it was asked for, never one from after it: a node that
    /// wrote in between would pass for silent. The nodes that are not done; none:
    /// nothing older comes any more, but from a machine whose clock stood still.
    pub fn look<'a>(
        &mut self,
        began_ms: u64,
        leases: impl IntoIterator<Item = LeaseSeen<'a>>,
    ) -> Vec<NotQuiet> {
        self.now_ms = self.now_ms.max(began_ms);
        let mut shown = BTreeSet::new();
        for lease in leases {
            let key = (lease.node.to_owned(), lease.instance.to_owned());
            shown.insert(key.clone());
            let before = self.known.get(&key);
            // An older answer than one that was had: it is there, and says nothing.
            if before.is_some_and(|known| known.modified_ms > lease.modified_ms) {
                continue;
            }
            let says = self.follows.is_said(lease.said);
            // Since the write that said it first, as far as was seen.
            let said_ms = before.and_then(|known| known.said_ms);
            let known = Known {
                state: lease.state,
                modified_ms: lease.modified_ms,
                said_ms: says.then(|| said_ms.unwrap_or(lease.modified_ms)),
                gone_ms: None,
            };
            self.known.insert(key, known);
        }
        for (key, known) in &mut self.known {
            if !shown.contains(key) {
                known.gone_ms.get_or_insert(self.now_ms);
            }
        }
        let mut waiting = Vec::new();
        for ((node, _), known) in &self.known {
            let until_ms = self.done_ms(known);
            if until_ms.is_none_or(|until| until > self.now_ms) {
                let node = node.clone();
                waiting.push(NotQuiet { node, until_ms });
            }
        }
        waiting
    }

    /// The live nodes that do not say so of `leases`, a later listing than the one that had
    /// the empty answer, though they wrote since: a process that began, or that took back
    /// what it had said. Neither sends anything older by itself (above). For whoever read
    /// for hours after that answer, and rests on it once more.
    pub fn unsaid_since<'a>(
        &self,
        leases: impl IntoIterator<Item = LeaseSeen<'a>>,
    ) -> BTreeSet<String> {
        let unsaid = leases.into_iter().filter(|lease| {
            let key = (lease.node.to_owned(), lease.instance.to_owned());
            let known = self.known.get(&key);
            lease.state == NodeState::Live
                && !self.follows.is_said(lease.said)
                && known.is_none_or(|known| lease.modified_ms > known.modified_ms)
        });
        unsaid.map(|lease| lease.node.to_owned()).collect()
    }

    /// The nodes of which a process ended without a word, each once: done by the time
    /// that passed alone. For whoever just had an empty answer.
    #[must_use]
    pub fn silent(&self) -> BTreeSet<&str> {
        let without =
            |known: &&Known| known.said_ms.is_none() && known.state != NodeState::Released;
        let ended = self.known.iter().filter(|(_, known)| without(known));
        ended.map(|((node, _), _)| node.as_str()).collect()
    }

    /// When `known` is done with all that is older.
    fn done_ms(&self, known: &Known) -> Option<u64> {
        let ended_ms = match (known.state, known.gone_ms) {
            (NodeState::Released, _) => known.modified_ms,
            // It can have written its lease until then.
            (NodeState::Live, Some(gone)) => gone.saturating_add(self.lasts_ms),
            (NodeState::Fenced, _) => known.modified_ms.saturating_add(self.lasts_ms),
            (NodeState::Live, None) => {
                let ended = known.modified_ms.saturating_add(self.lasts_ms);
                match known.said_ms {
                    Some(said) => said,
                    None if ended <= self.now_ms => ended,
                    // It is written again and again: no time is known.
                    None => return None,
                }
            }
        };
        // Whatever became of it since, it had said so.
        let ended_ms = known.said_ms.map_or(ended_ms, |said| said.min(ended_ms));
        Some(ended_ms.saturating_add(self.late_ms))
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

    /// Of files a node says what it serves the app by, not what it once read: one that refuses
    /// the app, or has a line that it did not check since it started, is not done.
    #[test]
    fn a_step_of_files_is_followed_by_what_a_node_serves_by() {
        let says = |files: Option<&str>| SealedState {
            keys: vec![2],
            seen: Some(super::super::Seen {
                number: 2,
                oldest: 0,
                used: "sealed".into(),
                files: files.map(str::to_owned),
            }),
            ..SealedState::default()
        };
        let [none, links, sealed] = [None, Some("links"), Some("sealed:2")].map(says);
        let refuses = SealedState {
            refused: Some("no-key".into()),
            ..sealed.clone()
        };
        let kept = SealedState {
            keys: Vec::new(),
            ..sealed.clone()
        };
        for (said, for_links, for_files) in [
            (&none, false, false),
            (&links, true, false),
            (&sealed, true, true),
            (&refuses, false, false),
            (&kept, false, false),
        ] {
            assert_eq!(Follows::Links.is_said(Some(said)), for_links, "{said:?}");
            assert_eq!(Follows::Files.is_said(Some(said)), for_files, "{said:?}");
        }
        assert!(!Follows::Links.is_said(None));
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
        for (state, said, lasts) in [
            (NodeState::Live, Some(&right), 0),
            (NodeState::Released, None, 0),
            // An operator's fence comes while the process may still hold its lease.
            (NodeState::Fenced, Some(&older), LASTS),
            (NodeState::Fenced, Some(&right), 0),
        ] {
            let done = 1_000 + lasts + LATE_MS;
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
    /// the process before. With a minute between two looks, that one can have written
    /// its lease, and history, up to the look that did not show it any more: the time
    /// counts from there.
    #[test]
    fn a_process_that_went_between_two_looks_is_waited_for_from_the_second() {
        let right = seals(Some(2));
        const MINUTE: u64 = 60_000;
        for replaced in [false, true] {
            let mut quiet = quiet();
            quiet.look(0, [lease("n", NodeState::Live, 0, None)]);
            let next = |now| {
                let mut lease = lease("n", NodeState::Live, now, Some(&right));
                lease.instance = "two";
                replaced.then_some(lease)
            };
            let done = MINUTE + LASTS + LATE_MS;
            assert_eq!(quiet.look(MINUTE, next(MINUTE))[0].until_ms, Some(done));
            for now in [2 * MINUTE, done - 1] {
                let left = quiet.look(now, next(now));
                assert_eq!(left[0].until_ms, Some(done), "{now}");
            }
            assert_eq!(quiet.look(done, next(done)), []);
            assert_eq!(quiet.silent(), ["n"].into());
        }
        // One that had said so, or was released, before it went: nothing is added.
        for (state, said) in [(NodeState::Live, Some(&right)), (NodeState::Released, None)] {
            let mut quiet = quiet();
            quiet.look(0, [lease("n", state, 0, said)]);
            assert_eq!(quiet.look(LATE_MS, []), []);
            assert_eq!(quiet.silent(), [].into());
        }
    }

    /// Time does not go back, of the bucket or of a lease: an answer that is older than
    /// one before takes nothing away of what that one said.
    #[test]
    fn an_older_answer_changes_nothing() {
        let (older, right) = (seals(None), seals(Some(2)));
        let mut quiet = quiet();
        let live = |at, said| lease("n", NodeState::Live, at, Some(said));
        quiet.look(10_000, [live(10_000, &older)]);
        // Of before the node said less again: not taken for its word now.
        assert_eq!(quiet.look(9_000, [live(5_000, &right)])[0].until_ms, None);
        // The time that a listing began at stays what it was.
        let released = [lease("m", NodeState::Released, 0, None)];
        let mut quiet = Quiet::new(2, &LeaseConfig::default_safe());
        assert_eq!(quiet.look(LATE_MS, released), []);
        assert_eq!(quiet.look(0, released), []);
    }

    /// "Now" is from before the listing. Taken from after it, a node that writes its
    /// lease all the time looks as if it had fallen silent.
    #[test]
    fn a_node_that_writes_all_the_time_is_never_done_by_time_alone() {
        let older = seals(Some(1));
        let mut quiet = quiet();
        for now in (0..10 * LATE_MS).step_by(LASTS as usize - 1) {
            let left = quiet.look(now, [lease("n", NodeState::Live, now, Some(&older))]);
            assert_eq!(left[0].until_ms, None);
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
        assert_eq!(quiet.silent(), ["fenced", "silent"].into());
        assert!(
            !Quiet::new(2, &LeaseConfig::default_safe())
                .look(0, leases)
                .is_empty()
        );
    }
}
