//! A restored actor runs once nothing sent in its past can still start
//! (ADR 0058, section 1.2): what its database says of it. The wait itself,
//! by the clock of the node that loaded the actor, is the server's.
//!
//! The segment that replaces the database holds [`KEY`] = `wait <restore>`,
//! the restore being its own marker (`operator_restore`). The node that has
//! waited writes `over <restore>`. A value that names another restore came
//! with the staged snapshot: a node that writes no mark carried out the
//! last one, and [`must_wait`] goes by whether anything counted it.

/// The capability word of a node that starts no event for a call sent too
/// long ago, and that has a restored actor wait before it runs.
pub const WORD: &str = "restore-wait";

/// The host metadata key of the mark.
pub const KEY: &str = "restore_wait";

/// The mark of a restore whose actor has not waited yet.
pub fn waiting(restore: &str) -> String {
    format!("wait {restore}")
}

/// The mark of a restore whose actor has waited.
pub fn over(restore: &str) -> String {
    format!("over {restore}")
}

/// What a database's host metadata says of its last restore.
#[derive(Debug, Clone, Copy)]
pub struct Said<'a> {
    /// `operator_restore`: that restore's marker, `<request's time> <id>`.
    pub restore: &'a str,
    /// Nothing counted it: a node before 0.18 carried it out
    /// ([`uncounted`](crate::incarnation::uncounted)).
    pub uncounted: bool,
    /// [`KEY`].
    pub mark: Option<&'a str>,
}

/// Whether the actor must wait before it runs, by its database. Not after a
/// restore that was counted and left no mark: a node of 0.18 carried it out,
/// long ago as often as not, and ran the actor at once. Nor does a life after
/// a delete, which carries the restore's marker over and no mark.
pub fn must_wait(said: Said<'_>) -> bool {
    let named = said.mark.and_then(|m| m.split_once(' '));
    match named {
        // Anything but `over` waits: a wait too many is only slow.
        Some((state, restore)) if restore == said.restore => state != "over",
        _ => said.uncounted,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RESTORE: &str = "1000 b";

    fn must(uncounted: bool, mark: Option<&str>) -> bool {
        must_wait(Said {
            restore: RESTORE,
            uncounted,
            mark,
        })
    }

    #[test]
    fn a_marked_restore_waits_until_the_mark_says_it_is_over() {
        for uncounted in [false, true] {
            assert!(must(uncounted, Some(&waiting(RESTORE))));
            assert!(!must(uncounted, Some(&over(RESTORE))));
        }
    }

    /// The mark of another restore is the staged snapshot's.
    #[test]
    fn a_restore_without_its_own_mark_waits_only_if_nothing_counted_it() {
        for other in [None, Some("over 900 a"), Some("wait 900 a"), Some("")] {
            assert!(must(true, other), "{other:?}: before 0.18");
            assert!(!must(false, other), "{other:?}: 0.18, or a life after");
        }
    }
}
