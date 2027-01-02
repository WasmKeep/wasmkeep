//! What an owner keeps of a hold that ended with a backlog: a second source
//! for its own tail when the witness gives no answer that counts: none in time,
//! an error, or one from another store ([`crate::takeover::Silence`],
//! [ADR 0046]). A refusal by the store that the tail names is an answer.
//!
//! An owner gives an actor up when its uploads stop: the bucket did not
//! answer in time. The hold's release names the witness as a tail, since the
//! bucket may lack writes that were acknowledged there, and whoever takes the
//! actor next asks that witness, this process too. If the witness is dead,
//! the actor waits, though the process that gave it up had every one of these
//! segments in its queue. It keeps them here instead ([`Kept`]), and
//! [`crate::takeover::resolve`] takes them in that witness's place.
//!
//! That can be no segment at all: the last one acknowledged landed while a later
//! one, not acknowledged, was queued, or after the hold ended. The record names
//! the witness all the same ([`crate::backlog::Queue::leaves_tail`]), and only
//! this process knows that the witness has nothing anybody was promised.
//!
//! Why that is safe:
//!
//! - **Rule 6 comes first.** A later generation in the bucket covers the
//!   tail, and nothing kept is looked at. So the strict writes of a taker
//!   that resolved the tail and died with it in its record are never
//!   restored below. As for every takeover of a strict owner that died, this
//!   rests on a listing that shows them; a witness that answers catches a
//!   listing behind what it was told landed, a queue cannot.
//! - **The record still carries this very tail,** read once more before the
//!   first upload: nobody accepted the loss since.
//! - **Nothing needs a seal.** It keeps a lapsed owner from acknowledging
//!   more. This owner is this process: its hold ended before the queue was
//!   taken from it, under the lock that every acknowledgement takes.
//! - **Only acknowledged writes come back.** The queue is cut after the last
//!   segment acknowledged on the witness. What follows was answered with an
//!   error, and must not appear long after.
//! - **Nor from the witness, once the actor ran without them.** If the witness
//!   was asked to hold one of those ([`Kept::more`]), the hold that takes the
//!   queue in its place writes its record anew, without the tail, before its
//!   actor runs. So what its reads show is what every later hold finds.
//!
//! [ADR 0046]: ../../../docs/adr/0046-a-write-acknowledged-once-another-node-holds-it.md

use crate::recorded_head::Tail;
use crate::takeover::Sealed;
use crate::witness::{Append, Position};

/// The acknowledged segments of one tenure that the bucket was not known to
/// hold when its hold ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Kept {
    tail: Tail,
    life: String,
    landed: Option<u64>,
    entries: Vec<Append>,
    more: bool,
}

impl Kept {
    /// What the tenure that `tail` names had acknowledged on its witness and
    /// not landed, in order (`entries`), with the last segment of its own that
    /// the bucket was known to hold (`landed`). `life`: which life of the app
    /// it was; generations begin again in the next one.
    #[must_use]
    pub fn new(tail: Tail, life: String, landed: Option<u64>, entries: Vec<Append>) -> Self {
        Self {
            tail,
            life,
            landed,
            entries,
            more: false,
        }
    }

    /// The same, of a hold whose witness may hold `more`: a write after these
    /// that was never acknowledged ([`crate::backlog::Queue::leaves_more`]).
    #[must_use]
    pub fn with_more(mut self, more: bool) -> Self {
        self.more = more;
        self
    }

    /// Whether the witness may hold a write of the tenure that is not here,
    /// and that nobody was promised. A hold that takes this in the witness's
    /// place restores without that write, and the record goes on pointing at
    /// the witness: it lets go of the tail before its actor runs
    /// ([`crate::takeover::Resolved::Uploaded`]), or a later hold would bring
    /// back what this one's reads did not show.
    pub fn more(&self) -> bool {
        self.more
    }

    /// The tail its hold's release wrote.
    pub fn tail(&self) -> &Tail {
        &self.tail
    }

    /// Whether this is what `tail` points at, in the app's life `life`.
    pub fn is_of(&self, tail: &Tail, life: &str) -> bool {
        self.tail == *tail && self.life == life
    }

    /// The same once the bucket has every segment of it: nothing of them is kept,
    /// and it still says that nobody has to ask the witness.
    #[must_use]
    pub fn all_landed(&self) -> Self {
        Self {
            tail: self.tail,
            life: self.life.clone(),
            landed: self.entries.last().map(|a| a.segment.txid).or(self.landed),
            entries: Vec::new(),
            more: self.more,
        }
    }

    /// Its size in memory, but for a few words.
    pub fn bytes(&self) -> usize {
        self.entries.iter().map(|a| a.bytes.len()).sum()
    }

    /// The segments kept.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether nothing acknowledged was missing from the bucket.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// What a store would answer a seal at `head`, from what is kept: the
    /// segments above it, all of them for a head of an earlier generation
    /// while nothing of this tenure landed, and "behind" for a head before
    /// what the bucket was known to hold.
    pub fn above(&self, head: Position) -> Sealed {
        let above = if head.generation == self.tail.generation {
            head.txid
        } else {
            0
        };
        if self.landed.is_some_and(|landed| above < landed) {
            return Sealed::Behind;
        }
        Sealed::Tail(
            self.entries
                .iter()
                .filter(|a| a.segment.txid > above)
                .cloned()
                .collect(),
        )
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::recorded_head::{NodeName, StoreId};

    fn at(generation: u64, txid: u64) -> Position {
        Position { generation, txid }
    }

    fn kept(landed: Option<u64>, txids: std::ops::RangeInclusive<u64>) -> Kept {
        let tail = Tail {
            node: NodeName::new("w").unwrap(),
            store: StoreId([7; 16]),
            generation: 4,
        };
        let entries = txids
            .map(|n| Append {
                actor: "c/a".into(),
                generation: 4,
                segment: at(4, n),
                parent: at(4, n - 1),
                bytes: vec![1; 10],
            })
            .collect();
        Kept::new(tail, "first".into(), landed, entries)
    }

    /// It answers as the witness's store does.
    #[test]
    fn it_answers_as_a_store() {
        let some = kept(Some(5), 6..=8);
        let txids = |answer| match answer {
            Sealed::Tail(t) => t.iter().map(|a| a.segment.txid).collect::<Vec<_>>(),
            Sealed::Behind => panic!("behind"),
        };
        assert_eq!(txids(some.above(at(4, 5))), [6, 7, 8]);
        // An upload that landed unanswered.
        assert_eq!(txids(some.above(at(4, 7))), [8]);
        assert!(txids(some.above(at(4, 9))).is_empty());
        // Listings behind what landed.
        assert_eq!(some.above(at(4, 4)), Sealed::Behind);
        assert_eq!(some.above(at(3, 9)), Sealed::Behind);
        // Nothing of the tenure landed: its base is of an earlier one.
        assert_eq!(txids(kept(None, 6..=8).above(at(3, 5))), [6, 7, 8]);
        assert_eq!((some.bytes(), some.len()), (30, 3));
        // Once all of it landed: nothing above, and no listing that lacks it.
        let none = some.with_more(true).all_landed();
        assert!(none.is_empty() && none.more());
        assert!(txids(none.above(at(4, 8))).is_empty());
        assert_eq!(none.above(at(4, 7)), Sealed::Behind);
        assert_eq!(none.above(at(3, 9)), Sealed::Behind);
        let nothing_owed =
            Kept::new(*none.tail(), "first".into(), Some(5), Vec::new()).all_landed();
        assert!(txids(nothing_owed.above(at(4, 5))).is_empty());
        assert_eq!(nothing_owed.above(at(4, 4)), Sealed::Behind);
    }

    /// Of another tenure, store or life of the app, it is not taken.
    #[test]
    fn it_is_of_one_tail_in_one_life() {
        let some = kept(None, 1..=1);
        let tail = *some.tail();
        assert!(some.is_of(&tail, "first"));
        assert!(!some.is_of(&tail, "second"));
        let generation = 5;
        assert!(!some.is_of(&Tail { generation, ..tail }, "first"));
        let store = StoreId([8; 16]);
        assert!(!some.is_of(&Tail { store, ..tail }, "first"));
    }
}
