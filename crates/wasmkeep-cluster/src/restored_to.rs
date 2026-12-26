//! What the last restore of a whole app brought back (ADR 0058, amendment of
//! 2026-12-26): one object per app, `state/<tenant>/<app>/restored-to`,
//! written by `wasmkeep backup restore` before it opens the app.
//!
//! An `actor restore` counts itself in the database it leaves
//! ([`crate::incarnation`]). `backup restore` copies histories as they are, so
//! nothing in them says that they were put back. This object does: every
//! history that was copied ends at or below [`RestoredTo::generation`], and
//! every holder after the restore starts above it (the generation floor,
//! [`crate::generation_floor`]). So an actor whose history ends there was put
//! back and has written nothing since. Its next holder counts the restore with
//! its first write, which ends that for good.
//!
//! An older version neither writes nor reads it. It goes with the app's
//! state: with an `app delete`, and with the next restore, which clears it.

use crate::lease::{Bucket, BucketError};
use crate::state_root::StateRoot;

/// The object's first line.
pub const HEADER: &str = "wasmkeep-restored-to 1";

/// The object's name under the app's state root.
pub const NAME: &str = "restored-to";

/// The object's key under the bucket prefix.
pub fn key(root: &StateRoot) -> String {
    format!("{}{NAME}", root.bucket())
}

/// A restore of a whole app.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoredTo {
    /// No history that it copied carries a higher one.
    pub generation: u64,
    /// When, by the bucket's clock (ms).
    pub at_ms: u64,
    /// The operation's id, as in the app's `restored`.
    pub id: String,
}

impl RestoredTo {
    /// The object's body, exactly.
    pub fn encode(&self) -> Vec<u8> {
        format!("{HEADER}\n{}\n{}\n", self.generation, self.mark()).into_bytes()
    }

    /// The restore as an actor's database names it
    /// ([`crate::incarnation::RESTORE_MARK`]).
    pub fn mark(&self) -> String {
        format!("{} {}", self.at_ms, self.id)
    }

    /// Whether a history that ends in `head_generation` is as this restore
    /// left it.
    pub fn left(&self, head_generation: u64) -> bool {
        head_generation <= self.generation
    }
}

/// Why the object could not be read or written.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Failed {
    /// Its body is not one that this version reads.
    #[error("`{key}` is unreadable ({len} bytes)")]
    Unreadable {
        /// The key.
        key: String,
        /// Its length.
        len: usize,
    },
    /// The bucket did not answer, or others won every race.
    #[error("the bucket: {0}")]
    Bucket(String),
}

/// The restore that `body` names: only what [`RestoredTo::encode`] writes.
pub fn decode(body: &[u8]) -> Option<RestoredTo> {
    let text = std::str::from_utf8(body).ok()?;
    let rest = text.strip_prefix(HEADER)?.strip_prefix('\n')?;
    let (generation, rest) = rest.split_once('\n')?;
    let (at, id) = rest.strip_suffix('\n')?.split_once(' ')?;
    let found = RestoredTo {
        generation: generation.parse().ok()?,
        at_ms: at.parse().ok()?,
        id: id.to_owned(),
    };
    let named = !id.is_empty() && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-');
    (named && found.encode() == body).then_some(found)
}

/// Reads the object at `key`; `None`: no whole-app restore that wrote one.
///
/// # Errors
/// Unreadable, or the bucket did not answer.
pub async fn read<B: Bucket>(bucket: &B, key: &str) -> Result<Option<RestoredTo>, Failed> {
    let found = bucket.get(key).await;
    let Some((body, _)) = found.map_err(|e| Failed::Bucket(e.to_string()))? else {
        return Ok(None);
    };
    let unreadable = Failed::Unreadable {
        key: key.to_owned(),
        len: body.len(),
    };
    decode(&body).map(Some).ok_or(unreadable)
}

/// Writes the object at `key`, over whatever is there: the restore holds the
/// app's lock, and has just replaced its state.
///
/// # Errors
/// The bucket did not answer, or others won every race.
pub async fn write<B: Bucket>(bucket: &B, key: &str, to: &RestoredTo) -> Result<(), Failed> {
    for _ in 0..8 {
        let found = bucket.get(key).await;
        let found = found.map_err(|e| Failed::Bucket(e.to_string()))?;
        let written = match &found {
            Some((_, version)) => bucket.replace(key, to.encode(), version).await,
            None => bucket.create(key, to.encode()).await,
        };
        match written {
            Ok(_) => return Ok(()),
            Err(BucketError::Conflict) => {}
            Err(e) => return Err(Failed::Bucket(e.to_string())),
        }
    }
    Err(Failed::Bucket(
        "other writers changed it on every try".to_owned(),
    ))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test code

    use super::*;

    fn restore() -> RestoredTo {
        RestoredTo {
            generation: 7,
            at_ms: 1_770_000_000_000,
            id: "00ff00ff00ff00ff".into(),
        }
    }

    #[test]
    fn what_a_restore_brought_back_is_absent_exact_or_refused() {
        let body = b"wasmkeep-restored-to 1\n7\n1770000000000 00ff00ff00ff00ff\n";
        assert_eq!(restore().encode(), body);
        assert_eq!(decode(body), Some(restore()));
        for bad in [
            "",
            "wasmkeep-restored-to 1\n",
            "wasmkeep-restored-to 2\n7\n5 a\n",
            "wasmkeep-restored-to 1\n07\n5 a\n",
            "wasmkeep-restored-to 1\n+7\n5 a\n",
            "wasmkeep-restored-to 1\n7\n5 a",
            "wasmkeep-restored-to 1\n7\n5 a\n\n",
            "wasmkeep-restored-to 1\n7\n5 \n",
            "wasmkeep-restored-to 1\n7\n5 a b\n",
            "wasmkeep-restored-to 1\n7\n05 a\n",
        ] {
            assert_eq!(decode(bad.as_bytes()), None, "{bad:?}");
        }
    }

    /// A holder after the restore starts above it, so its first write ends that.
    #[test]
    fn a_history_is_as_the_restore_left_it_until_a_later_holder_writes() {
        assert!(restore().left(1) && restore().left(7) && !restore().left(8));
    }
}
