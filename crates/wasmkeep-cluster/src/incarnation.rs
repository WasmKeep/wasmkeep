//! An actor's incarnation (ADR 0049, amendment of 2026-12-22): what its
//! database holds of it. The value a call carries, `<scope>.<n>`, is made
//! by the server, which knows the app's epoch.
//!
//! - `life`: which life of the address this is, drawn by the first write of
//!   a new life (the record of the first successful `on-init`, or an
//!   operator restore over a database that has none). [`LEGACY`] when
//!   absent: a life begun before 0.18, or by a node before it.
//! - `restores`: how many operator restores this life went through.
//! - `restore_counted`: the last of them. A database whose last restore is
//!   another one was restored by a node that does not count ([`uncounted`]):
//!   it begins a new life at its next event.

/// The capability word of a node that sends the incarnations, and counts
/// the operator restores it carries out.
pub const WORD: &str = "incarnations";

/// The host metadata key of the life id.
pub const LIFE_KEY: &str = "life";

/// The host metadata key of the count of operator restores.
pub const RESTORES_KEY: &str = "restores";

/// The host metadata key of the operator restore [`RESTORES_KEY`] counted
/// last: the value `operator_restore` had then, written with it.
pub const COUNTED_KEY: &str = "restore_counted";

/// The host metadata key of the last operator restore of an actor: when it was
/// asked for (ms, the bucket's clock) and its id, `<ms> <id>`. It can be carried
/// out as late as a request lives
/// ([`crate::control::RESTORE_TTL_MS`]) after that. An older request never
/// replaces it. Also written before 0.18, which did not count
/// ([`RESTORES_KEY`]).
pub const RESTORE_MARK: &str = "operator_restore";

/// The same of the last operator delete, in the empty database it leaves.
pub const DELETE_MARK: &str = "operator_delete";

/// Whether a database whose metadata holds these two values was restored
/// by a node before 0.18, which wrote its marker (`operator_restore`) and
/// counted nothing: its life and count are the staged snapshot's, and say
/// nothing of the restore.
pub fn uncounted<'a>(operator_restore: Option<&'a str>, counted: Option<&str>) -> Option<&'a str> {
    operator_restore.filter(|marker| !marker.is_empty() && Some(*marker) != counted)
}

/// The life of a database that names none. Never stored, never raised.
pub const LEGACY: &str = "0";

/// Whether `s` is a life id: 32 lowercase hex digits.
pub fn is_life(s: &str) -> bool {
    s.len() == 32 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// The life a database's host metadata names, if it names one.
///
/// # Errors
/// A value that is not a life id: never read as [`LEGACY`].
pub fn life_of(meta: Option<&str>) -> Result<Option<&str>, String> {
    match meta {
        None => Ok(None),
        Some(v) if is_life(v) => Ok(Some(v)),
        Some(v) => Err(format!("the actor's life id {v:?} is not one")),
    }
}

/// The restores a database's host metadata counts: 0 when it has none.
///
/// # Errors
/// A value that is not a decimal number as written here.
pub fn restores_of(meta: Option<&str>) -> Result<u64, String> {
    let Some(v) = meta else {
        return Ok(0);
    };
    v.parse::<u64>()
        .ok()
        .filter(|n| n.to_string() == v)
        .ok_or_else(|| format!("the actor's restore count {v:?} is not one"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_that_is_not_one_is_never_read_as_absent() {
        let life = "0123456789abcdef0123456789abcdef";
        assert_eq!(life_of(None), Ok(None));
        assert_eq!(life_of(Some(life)), Ok(Some(life)));
        for bad in ["", LEGACY, "0123456789abcdef", &life.to_uppercase()] {
            assert!(life_of(Some(bad)).is_err(), "{bad:?}");
        }
        assert_eq!(uncounted(None, None), None);
        assert_eq!(uncounted(Some(""), None), None);
        assert_eq!(uncounted(Some("5 b"), Some("5 b")), None);
        assert_eq!(uncounted(Some("5 b"), None), Some("5 b"));
        assert_eq!(uncounted(Some("5 b"), Some("4 a")), Some("5 b"));
        assert_eq!(restores_of(None), Ok(0));
        assert_eq!(restores_of(Some("12")), Ok(12));
        for bad in ["", "-1", "+1", "01", "x", "18446744073709551616"] {
            assert!(restores_of(Some(bad)).is_err(), "{bad:?}");
        }
    }
}
