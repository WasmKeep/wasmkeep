//! The hold cell as the home of a hold's acknowledged head ([ADR 0035],
//! section 2): acknowledgement and ending take the same short synchronous
//! lock, so an ending hold freezes every acknowledgement that won the race
//! and refuses every later one. No await belongs under it.
//!
//! The server keeps each live hold in an `Arc<Mutex<Option<Hold>>>`; the
//! simulations drive these same functions. A hold's head starts
//! unverified ([`HoldHead::acknowledged`] is `None`) and becomes known
//! once its restore is verified ([`verify`]); from then on each durable
//! upload advances it ([`acknowledge`] with a position), while an upload
//! that does not move the database position (a periodic snapshot, the
//! snapshot after a reset) only checks validity ([`acknowledge`] with
//! none). Ending ([`end`]) takes the hold, head included, out of the
//! cell: what a release, a park or a pending release then carries.
//!
//! The hold also carries what [ADR 0046]'s second amendment asks of it
//! ([`Peers`]): the witness of its tenure, the tail it acquired, whether
//! it resolved that tail ([`resolved`]) and whether its backlog on the
//! witness is empty ([`drained`]). Its release writes the record those
//! say ([`crate::node_lease::Owners::release`]).
//!
//! [ADR 0035]: ../../../docs/adr/0035-a-recorded-head-on-hand-over.md
//! [ADR 0046]: ../../../docs/adr/0046-a-write-acknowledged-once-another-node-holds-it.md

use std::sync::Mutex;

use crate::node_lease::Hold;
use crate::recorded_head::{Position, Tail, Witness};

/// The witnesses a hold answers for (ADR 0046, second amendment). Every
/// flag defaults to the side that keeps a pointer: a hold that says
/// nothing releases its tail, and turns its witness into a tail.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Peers {
    /// The witness of this tenure, as its record names it. None while
    /// nothing picks one, and always none beside a tail (rule 4).
    pub witness: Option<Witness>,
    /// The tail its record carries (rule 1): resolved before the hold
    /// restores (rule 2).
    pub tail: Option<Tail>,
    /// The tail was resolved: sealed, its writes uploaded and the store
    /// told they landed. Its release then drops the tail (rule 3).
    pub tail_resolved: bool,
    /// The backlog on the witness was empty when the hold ended: its
    /// release then drops the witness (rule 5). Set when the hold is
    /// acquired naming a witness (nothing is on it yet) and whenever the
    /// backlog empties; an acknowledgement on the witness
    /// ([`acknowledge_on_witness`]) clears it, one by the bucket does not.
    pub drained: bool,
}

/// A hold that would keep both a tail and a witness, which no record can
/// carry (ADR 0046, rule 4): its release is not written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BothKept;

impl Peers {
    /// The tail a release of this hold at `generation` keeps (rules 3
    /// and 5): an unresolved tail unchanged, else a witness with a
    /// backlog as a tail at the hold's own generation, else none.
    ///
    /// # Errors
    /// [`BothKept`] if both would be kept, which no hold can be in (rule
    /// 4): such a release is not written.
    pub fn released_tail(&self, generation: u64) -> Result<Option<Tail>, BothKept> {
        let tail = self.tail.filter(|_| !self.tail_resolved);
        let witness = self.witness.filter(|_| !self.drained).map(|w| Tail {
            node: w.node,
            store: w.store,
            generation,
        });
        match (tail, witness) {
            (Some(_), Some(_)) => Err(BothKept),
            (t, w) => Ok(t.or(w)),
        }
    }
}

/// What a hold knows of its database position.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HoldHead {
    /// The verified, acknowledged position: `None` until the restore was
    /// verified, then the last position an acknowledged upload reached.
    pub acknowledged: Option<Position>,
    /// The requirement this hold inherited at acquisition (ADR 0035,
    /// section 2: from this process's local evidence, and later the
    /// record's): what its restore must reach, and what it freezes again,
    /// unchanged, if it ends unverified.
    pub inherited: Option<crate::local_heads::Requirement>,
    /// Acquired in the recorded-head format (`wasmkeep-owner 2`): its
    /// release writes its frozen head, and its restore must reach what it
    /// inherited (ADR 0035, sections 1 and 3).
    pub recorded: bool,
    /// An idle origin carried from the record it acquired (Unix ms; ADR
    /// 0035, section 3), kept until a verified activation clears it.
    pub idle_since_ms: Option<u64>,
    /// Its witness and tail (ADR 0046).
    pub peers: Peers,
}

/// An upload completed when its hold could no longer acknowledge it: the
/// hold ended, its lease epoch moved or its validity ran out, or (for an
/// upload that advances the head) the restore was never verified.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Late;

/// The acknowledgement critical section: under the cell's lock, the hold
/// must still be there and `valid` (its epoch and deadline, checked
/// without awaiting) must hold; then `advance`, if given, becomes the
/// acknowledged head. An advancing upload of an unverified hold is late.
pub fn acknowledge(
    cell: &Mutex<Option<Hold>>,
    valid: impl FnOnce() -> bool,
    advance: Option<Position>,
) -> Result<(), Late> {
    let mut guard = cell
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(hold) = guard.as_mut() else {
        return Err(Late);
    };
    if !valid() {
        return Err(Late);
    }
    if let Some(position) = advance {
        if hold.head.acknowledged.is_none() {
            return Err(Late);
        }
        hold.head.acknowledged = Some(position);
    }
    Ok(())
}

/// [`acknowledge`] for a write the witness holds and the bucket may not
/// (ADR 0046, rule 5): the hold is no longer drained, so its release keeps
/// the witness as a tail until its backlog is seen empty again.
pub fn acknowledge_on_witness(
    cell: &Mutex<Option<Hold>>,
    valid: impl FnOnce() -> bool,
    advance: Option<Position>,
) -> Result<(), Late> {
    let mut guard = cell
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(hold) = guard.as_mut() else {
        return Err(Late);
    };
    if !valid() {
        return Err(Late);
    }
    if let Some(position) = advance {
        if hold.head.acknowledged.is_none() {
            return Err(Late);
        }
        hold.head.acknowledged = Some(position);
    }
    hold.head.peers.drained = false;
    Ok(())
}

/// After a successful restore: the verified head, set under the same lock
/// and validity check, before activation is allowed.
pub fn verify(
    cell: &Mutex<Option<Hold>>,
    valid: impl FnOnce() -> bool,
    position: Position,
) -> Result<(), Late> {
    let mut guard = cell
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(hold) = guard.as_mut() else {
        return Err(Late);
    };
    if !valid() {
        return Err(Late);
    }
    hold.head.acknowledged = Some(position);
    // A verified activation starts a new idle period at its release.
    hold.head.idle_since_ms = None;
    Ok(())
}

/// After the hold resolved its tail (ADR 0046, rule 2: sealed, uploaded,
/// landed): marked under the same lock and validity check, so that its
/// release drops the tail. Nothing to mark without a tail.
pub fn resolved(cell: &Mutex<Option<Hold>>, valid: impl FnOnce() -> bool) -> Result<(), Late> {
    let mut guard = cell
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(hold) = guard.as_mut() else {
        return Err(Late);
    };
    if !valid() {
        return Err(Late);
    }
    if hold.head.peers.tail.is_some() {
        hold.head.peers.tail_resolved = true;
    }
    Ok(())
}

/// The hold's backlog on its witness is empty (ADR 0046, rule 5), under
/// the same lock: until the next acknowledgement on the witness, its
/// release drops the witness. Nothing to mark without a witness.
pub fn drained(cell: &Mutex<Option<Hold>>) -> Result<(), Late> {
    let mut guard = cell
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(hold) = guard.as_mut() else {
        return Err(Late);
    };
    if hold.head.peers.witness.is_some() {
        hold.head.peers.drained = true;
    }
    Ok(())
}

/// Ends the hold: takes it out of the cell, its head frozen. Every
/// acknowledgement that took the lock first is in it; every later one is
/// [`Late`].
pub fn end(cell: &Mutex<Option<Hold>>) -> Option<Hold> {
    cell.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lease::Version;

    fn cell() -> Mutex<Option<Hold>> {
        Mutex::new(Some(Hold {
            key: "owners/x".into(),
            generation: 3,
            version: Version("v".into()),
            previous: None,
            head: HoldHead::default(),
        }))
    }

    fn at(txid: u64) -> Position {
        Position::Known {
            generation: 3,
            txid,
            checksum: txid * 7,
        }
    }

    /// ADR 0046, rule 5: "drained" lasts only until the next write is
    /// acknowledged on the witness; one acknowledged by the bucket keeps it.
    #[test]
    fn an_acknowledgement_on_the_witness_after_a_drain_undoes_it() {
        use crate::recorded_head::{NodeName, StoreId, Witness};
        let c = cell();
        c.lock().unwrap().as_mut().unwrap().head.peers.witness = Some(Witness {
            node: NodeName::new("w").unwrap(),
            store: StoreId([1; 16]),
        });
        verify(&c, || true, Position::Empty).unwrap();
        drained(&c).unwrap();
        acknowledge(&c, || true, None).unwrap();
        assert!(c.lock().unwrap().as_ref().unwrap().head.peers.drained);
        acknowledge(&c, || true, Some(at(1))).unwrap();
        assert!(c.lock().unwrap().as_ref().unwrap().head.peers.drained);
        acknowledge_on_witness(&c, || true, Some(at(2))).unwrap();
        assert!(!c.lock().unwrap().as_ref().unwrap().head.peers.drained);
        drained(&c).unwrap();
        acknowledge_on_witness(&c, || true, None).unwrap();
        assert!(!c.lock().unwrap().as_ref().unwrap().head.peers.drained);
        assert_eq!(acknowledge_on_witness(&c, || false, None), Err(Late));
        drained(&c).unwrap();
        let ended = end(&c).unwrap();
        assert!(ended.head.peers.drained);
        assert_eq!(ended.head.peers.released_tail(3), Ok(None));
        // Without a witness there is nothing to drain.
        let c = cell();
        drained(&c).unwrap();
        assert!(!end(&c).unwrap().head.peers.drained);
    }

    #[test]
    fn an_unverified_hold_acknowledges_no_position() {
        let c = cell();
        assert_eq!(acknowledge(&c, || true, Some(at(1))), Err(Late));
        // A check-only acknowledgement is not a position.
        assert_eq!(acknowledge(&c, || true, None), Ok(()));
        assert_eq!(end(&c).unwrap().head.acknowledged, None);
    }

    #[test]
    fn acknowledgements_advance_the_head_until_the_hold_ends() {
        let c = cell();
        verify(&c, || true, Position::Empty).unwrap();
        acknowledge(&c, || true, Some(at(1))).unwrap();
        acknowledge(&c, || true, Some(at(2))).unwrap();
        // A periodic snapshot's check never moves the head.
        acknowledge(&c, || true, None).unwrap();
        // An invalid lease refuses, and changes nothing.
        assert_eq!(acknowledge(&c, || false, Some(at(3))), Err(Late));
        let ended = end(&c).unwrap();
        assert_eq!(ended.head.acknowledged, Some(at(2)));
        // After the end, everything is late: nothing revives the hold.
        assert_eq!(acknowledge(&c, || true, Some(at(3))), Err(Late));
        assert_eq!(acknowledge(&c, || true, None), Err(Late));
        assert_eq!(verify(&c, || true, at(3)), Err(Late));
        assert!(end(&c).is_none());
    }

    /// Whichever takes the lock first wins: an acknowledgement before the
    /// end is in the frozen head; one after it is late. Raced on threads.
    #[test]
    fn the_frozen_head_includes_every_acknowledgement_that_succeeded() {
        for _ in 0..200 {
            let c = std::sync::Arc::new(cell());
            verify(&c, || true, Position::Empty).unwrap();
            let acker = {
                let c = std::sync::Arc::clone(&c);
                std::thread::spawn(move || {
                    let mut last = None;
                    for txid in 1..=50 {
                        if acknowledge(&c, || true, Some(at(txid))).is_ok() {
                            last = Some(at(txid));
                        } else {
                            break;
                        }
                    }
                    last
                })
            };
            let ended = end(&c).unwrap();
            let last_ok = acker.join().unwrap();
            assert_eq!(
                ended.head.acknowledged,
                last_ok.or(Some(Position::Empty)),
                "the frozen head is the last successful acknowledgement"
            );
        }
    }
}
