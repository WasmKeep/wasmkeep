//! What an operator says of an app whose last restore of the whole app was by a `wasmkeep`
//! that left no word of it ([`crate::restored_to`], from 0.20): one object per app,
//! `state/<tenant>/<app>/was-restored`, written by `wasmkeep state was-restored` ([ADR
//! 0051], section 7).
//!
//! A restore leaves no ownership record, and neither does the removal of an actor. So what
//! is there of an actor without one, at or below the app's generation floor, may be either.
//! Where nothing says which, the pass that seals old history again leaves it alone. This
//! object says that all such histories, as they were when it was written, are actors' own:
//! they end at or below [`WasRestored::generation`], and nothing of them is younger than
//! [`WasRestored::at_ms`]. So what an actor that is removed later leaves is none of them:
//! its removal deletes all that is there, and only what lands after that is left.
//!
//! It is not `restored-to`, and does not stand in for it: nobody counts a restore by it.
//! The floor that it is taken from was raised by removals too, past actors that nobody ever
//! put back, and each of those would begin a new life (ADR 0058).
//!
//! It goes with the app's state. An older version does not look at it.
//!
//! [ADR 0051]: ../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md

use crate::state_root::StateRoot;

/// The object's first line.
pub const HEADER: &str = "wasmkeep-was-restored 1";

/// The object's name under the app's state root.
pub const NAME: &str = "was-restored";

/// The object's key under the bucket prefix.
#[must_use]
pub fn key(root: &StateRoot) -> String {
    format!("{}{NAME}", root.bucket())
}

/// What the operator said.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WasRestored {
    /// The app's generation floor then.
    pub generation: u64,
    /// When, by the bucket's clock (ms).
    pub at_ms: u64,
}

impl WasRestored {
    /// The object's body, exactly.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        format!("{HEADER}\n{}\n{}\n", self.generation, self.at_ms).into_bytes()
    }

    /// Whether a history without an ownership record that ends in `generation`, the
    /// youngest object of which is from `newest_ms`, is one that it speaks of.
    #[must_use]
    pub const fn speaks_of(&self, generation: u64, newest_ms: u64) -> bool {
        generation <= self.generation && newest_ms <= self.at_ms
    }
}

/// What `body` says: only what [`WasRestored::encode`] writes.
#[must_use]
pub fn decode(body: &[u8]) -> Option<WasRestored> {
    let text = std::str::from_utf8(body).ok()?;
    let rest = text.strip_prefix(HEADER)?.strip_prefix('\n')?;
    let (generation, at) = rest.strip_suffix('\n')?.split_once('\n')?;
    let said = WasRestored {
        generation: generation.parse().ok()?,
        at_ms: at.parse().ok()?,
    };
    (said.encode() == body).then_some(said)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code

    use super::*;

    const SAID: WasRestored = WasRestored {
        generation: 7,
        at_ms: 1_770_000_000_000,
    };

    #[test]
    fn what_an_operator_said_of_a_restore_is_exact_or_refused() {
        let body = b"wasmkeep-was-restored 1\n7\n1770000000000\n";
        assert_eq!(SAID.encode(), body);
        assert_eq!(decode(body), Some(SAID));
        for bad in [
            "",
            "wasmkeep-was-restored 1\n",
            "wasmkeep-was-restored 1\n7\n",
            "wasmkeep-was-restored 2\n7\n5\n",
            "wasmkeep-was-restored 1\n07\n5\n",
            "wasmkeep-was-restored 1\n7\n+5\n",
            "wasmkeep-was-restored 1\n7\n5",
            "wasmkeep-was-restored 1\n7\n5\n\n",
            "wasmkeep-was-restored 1\n7\n5\nmore\n",
        ] {
            assert_eq!(decode(bad.as_bytes()), None, "{bad:?}");
        }
    }

    /// Neither what a later hold left, nor what landed later, though it is of an old one.
    #[test]
    fn it_speaks_of_what_was_there_and_of_nothing_later() {
        assert!(SAID.speaks_of(7, SAID.at_ms) && SAID.speaks_of(1, 0));
        assert!(!SAID.speaks_of(8, 0) && !SAID.speaks_of(1, SAID.at_ms + 1));
    }
}
