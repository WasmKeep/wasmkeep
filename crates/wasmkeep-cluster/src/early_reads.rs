//! Objects of an actor's history read before the actor is taken over, while
//! its owner is suspected dead (ADR 0007, amendment of 2026-12-24).
//!
//! They decide nothing. After the acquisition the history is listed and the
//! restore planned as without them, and an object read early stands in for a
//! read only if that listing shows it exactly as the earlier one did
//! ([`EarlyObjects::take`]).

use std::collections::HashMap;

/// What a listing says of an object. Compared with another listing's only: a
/// bucket may answer a read of the same bytes with another `ETag`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Shown {
    /// Its size in bytes.
    pub size: u64,
    /// When it was last modified (Unix ms).
    pub modified_ms: i64,
    /// Its `ETag`; `None` if the store names none, and then nothing tells
    /// that it is the same object.
    pub etag: Option<String>,
}

/// The objects read early of one actor, by key relative to its history.
#[derive(Debug)]
pub struct EarlyObjects<T> {
    objects: HashMap<String, (Shown, T)>,
}

impl<T> Default for EarlyObjects<T> {
    fn default() -> Self {
        Self {
            objects: HashMap::new(),
        }
    }
}

impl<T> EarlyObjects<T> {
    /// None yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// `body` was read of the object at `key` that a listing showed as `shown`.
    pub fn insert(&mut self, key: String, shown: Shown, body: T) {
        self.objects.insert(key, (shown, body));
    }

    /// The object at `key`, if the listing made after the acquisition shows it
    /// (`now`) as the earlier one did. Given once.
    pub fn take(&mut self, key: &str, now: &Shown) -> Option<T> {
        let (shown, body) = self.objects.remove(key)?;
        (shown.etag.is_some() && shown == *now).then_some(body)
    }

    /// Forgets the object at `key`.
    pub fn leave(&mut self, key: &str) {
        self.objects.remove(key);
    }

    /// How many are left.
    pub fn len(&self) -> usize {
        self.objects.len()
    }

    /// Whether none is.
    pub fn is_empty(&self) -> bool {
        self.objects.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_object_stands_in_only_if_both_listings_show_the_same() {
        let shown = Shown {
            size: 7,
            modified_ms: 1_000,
            etag: Some("a".into()),
        };
        let others = [
            Shown {
                size: 8,
                ..shown.clone()
            },
            Shown {
                modified_ms: 2_000,
                ..shown.clone()
            },
            Shown {
                etag: Some("b".into()),
                ..shown.clone()
            },
            Shown {
                etag: None,
                ..shown.clone()
            },
        ];
        let mut early = EarlyObjects::new();
        for other in &others {
            early.insert("k".into(), shown.clone(), 1);
            assert_eq!(early.take("k", other), None, "{other:?}");
        }
        let nameless = &others[3];
        early.insert("k".into(), nameless.clone(), 1);
        assert_eq!(early.take("k", nameless), None, "nothing names it");
        early.insert("k".into(), shown.clone(), 1);
        assert_eq!(early.take("other", &shown), None);
        assert_eq!(early.take("k", &shown), Some(1));
        assert_eq!(early.take("k", &shown), None, "once");
        early.insert("k".into(), shown.clone(), 1);
        early.leave("k");
        assert_eq!(early.take("k", &shown), None, "left");
        assert!(early.is_empty());
    }
}
