//! What became of an actor restore request: one object beside it, `<id>.state`, and
//! every change of it conditional on what its writer had read (ADR 0033, amendment of
//! 2026-12-24).
//!
//! A node claims the request before it sends the replacement, and says afterwards how
//! it ended. So a word that was sent before a claim and lands after it is refused by
//! the bucket, and a node that finds the claim of another knows that a replacement
//! may be on its way: it writes a segment of its own generation first, over which a
//! late one never becomes the actor's state.

use crate::lease::{Bucket, BucketError, Version};

/// The capability word of a node that keeps this object, and trusts no other.
pub const WORD: &str = "restore-state";
/// What the object's key has after the request's.
pub const SUFFIX: &str = ".state";
/// The first line of the object. Its reader is strict.
pub const HEADER: &str = "wasmkeep-restore-state 1";

/// What the object says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum State {
    /// The holder of the actor at this generation carries the request out.
    Claimed {
        /// Its generation.
        generation: u64,
        /// The node.
        node: String,
    },
    /// The request has ended: one of [`crate::control::RESTORE_OUTCOMES`], and why, or
    /// where the actor is.
    Ended {
        /// How.
        outcome: String,
        /// Any text.
        said: String,
    },
}

impl State {
    /// The object.
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Self::Claimed { generation, node } => {
                format!("{HEADER}\nclaimed\n{generation} {node}\n")
            }
            Self::Ended { outcome, said } => format!("{HEADER}\n{outcome}\n{said}"),
        }
        .into_bytes()
    }
    /// What `body` says; `None` if it is no such object.
    pub fn decode(body: &[u8]) -> Option<Self> {
        let text = std::str::from_utf8(body).ok()?;
        let (header, rest) = text.split_once('\n')?;
        let (word, rest) = rest.split_once('\n')?;
        if header != HEADER {
            return None;
        }
        if word == "claimed" {
            let (generation, node) = rest.strip_suffix('\n')?.split_once(' ')?;
            return Some(Self::Claimed {
                generation: generation.parse().ok()?,
                node: node.to_owned(),
            });
        }
        let known = crate::control::RESTORE_OUTCOMES.contains(&word);
        known.then(|| Self::Ended {
            outcome: word.to_owned(),
            said: rest.to_owned(),
        })
    }
}

/// The key of the object of the request at `request`.
pub fn key(request: &str) -> String {
    format!("{request}{SUFFIX}")
}

/// What the bucket has for the request at `request`, and the version of it.
///
/// # Errors
/// The bucket's; an object that is none of these is one too.
pub async fn read<B: Bucket>(
    bucket: &B,
    request: &str,
) -> Result<Option<(State, Version)>, BucketError> {
    let Some((body, version)) = bucket.get(&key(request)).await? else {
        return Ok(None);
    };
    let state = State::decode(&body)
        .ok_or_else(|| BucketError::Unavailable("the restore's state does not read".into()))?;
    Ok(Some((state, version)))
}

/// Writes `state` in the place of what was read: nothing, or that version. A write
/// without an answer, or refused, is read back: it may be this one that landed.
///
/// # Errors
/// [`BucketError::Conflict`]: another is there. Any other error: not known.
pub async fn write<B: Bucket>(
    bucket: &B,
    request: &str,
    read: Option<&Version>,
    state: &State,
) -> Result<Version, BucketError> {
    let (key, body) = (key(request), state.encode());
    let written = match read {
        None => bucket.create(&key, body.clone()).await,
        Some(version) => bucket.replace(&key, body.clone(), version).await,
    };
    match written {
        Ok(version) => Ok(version),
        Err(e) => match bucket.get(&key).await {
            Ok(Some((there, version))) if there == body => Ok(version),
            _ => Err(e),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ended(outcome: &str, said: &str) -> State {
        State::Ended {
            outcome: outcome.into(),
            said: said.into(),
        }
    }

    #[test]
    fn a_state_reads_back_and_nothing_else_does() {
        let claimed = State::Claimed {
            generation: 7,
            node: "a b".into(),
        };
        for state in [
            claimed.clone(),
            ended("done", "3:4"),
            ended("refused", "two\nlines\n"),
            ended("absent", ""),
        ] {
            assert_eq!(State::decode(&state.encode()), Some(state));
        }
        assert_eq!(
            claimed.encode(),
            b"wasmkeep-restore-state 1\nclaimed\n7 a b\n"
        );
        for other in [
            "",
            "done",
            "wasmkeep-restore-state 2\ndone\n3:4",
            "wasmkeep-restore-state 1\nfinished\n3:4",
            "wasmkeep-restore-state 1\nclaimed\nx a\n",
        ] {
            assert_eq!(State::decode(other.as_bytes()), None, "{other:?}");
        }
    }

    /// Whatever was read first, only one of two writers is there; and one that lands
    /// after a claim it had not seen is refused.
    #[tokio::test]
    async fn a_word_from_before_a_claim_is_refused_after_it() {
        let store = std::sync::Arc::new(object_store::memory::InMemory::new());
        let bucket = crate::object_store::ObjectStoreBucket::new(store, "");
        let claim = |generation| State::Claimed {
            generation,
            node: "n".into(),
        };
        let first = write(&bucket, "r", None, &claim(2)).await.unwrap();
        let late = write(&bucket, "r", None, &ended("refused", "why")).await;
        assert_eq!(late, Err(BucketError::Conflict));
        // The same writer, whose answer was lost.
        assert_eq!(
            write(&bucket, "r", None, &claim(2)).await,
            Ok(first.clone())
        );
        let second = write(&bucket, "r", Some(&first), &claim(3)).await.unwrap();
        let late = write(&bucket, "r", Some(&first), &ended("done", "2:9")).await;
        assert_eq!(late, Err(BucketError::Conflict));
        assert_eq!(read(&bucket, "r").await, Ok(Some((claim(3), second))));
    }
}
