//! An actor's incarnation (ADR 0049, amendment of 2026-12-22): what its
//! database holds of it. The value a call carries, `<scope>.<n>`, is made
//! by the server, which knows the app's epoch.
//!
//! - `life`: which life of the address this is, drawn by the first write of
//!   a new life (the record of the first successful `on-init`, or an
//!   operator restore over a database that has none). [`LEGACY`] when
//!   absent: a life begun before 0.18, or by a node before it.
//! - `restores`: how many operator restores this life went through.

/// The capability word of a node that sends the incarnations, and counts
/// the operator restores it carries out.
pub const WORD: &str = "incarnations";

/// The host metadata key of the life id.
pub const LIFE_KEY: &str = "life";

/// The host metadata key of the count of operator restores.
pub const RESTORES_KEY: &str = "restores";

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
        assert_eq!(restores_of(None), Ok(0));
        assert_eq!(restores_of(Some("12")), Ok(12));
        for bad in ["", "-1", "+1", "01", "x", "18446744073709551616"] {
            assert!(restores_of(Some(bad)).is_err(), "{bad:?}");
        }
    }
}
