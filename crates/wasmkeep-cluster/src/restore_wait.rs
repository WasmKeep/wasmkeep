//! A restored actor runs once nothing sent in its past can still start
//! (ADR 0058, section 1.2): what its database says of it. The wait itself,
//! by the clock of the node that loaded the actor, is the server's.
//!
//! The segment that replaces the database holds [`KEY`] = `wait <restore>`,
//! the restore being its own marker (`operator_restore`). The node that has
//! waited writes `over <restore>`. A value that names another restore came
//! with the staged snapshot: a node that writes no mark carried out the
//! last one, and [`must_wait`] goes by what else the database holds.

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

/// How long after its request was written a restore that a node before 0.19
/// carried out may still have calls from before it on their way (ms). Such
/// a restore is counted and leaves no mark, so only its request's time tells
/// it from one of last year: it was carried out within
/// [`RESTORE_TTL_MS`](crate::control::RESTORE_TTL_MS) of it, and the ten
/// minutes more are far above the wait and any clock difference tolerated.
pub const UNMARKED_FOR_MS: u64 = crate::control::RESTORE_TTL_MS + 10 * 60 * 1000;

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
    /// `replaced`: what replaced the whole database last.
    pub replaced: Option<&'a str>,
}

/// Whether the actor must wait before it runs, by its database. A delete
/// carries the marker of a restore over to the next life, which waits for
/// nothing: `replaced` then names the delete.
pub fn must_wait(said: Said<'_>, now_ms: u64) -> bool {
    let named = said.mark.and_then(|m| m.split_once(' '));
    if let Some((state, restore)) = named
        && restore == said.restore
    {
        // Anything but `over` waits: a wait too many is only slow.
        return state != "over";
    }
    if said.uncounted {
        return true;
    }
    let replaced_it = said
        .replaced
        .and_then(|r| r.strip_prefix("restore "))
        .and_then(|r| r.split_once(' '))
        .is_some_and(|(_, restore)| restore == said.restore);
    let asked = said
        .restore
        .split_once(' ')
        .and_then(|(at, _)| at.parse::<u64>().ok());
    replaced_it && asked.is_some_and(|at| now_ms <= at.saturating_add(UNMARKED_FOR_MS))
}

#[cfg(test)]
mod tests {
    use super::*;

    const RESTORE: &str = "1000 b";

    fn said<'a>(uncounted: bool, mark: Option<&'a str>, replaced: Option<&'a str>) -> Said<'a> {
        Said {
            restore: RESTORE,
            uncounted,
            mark,
            replaced,
        }
    }

    #[test]
    fn a_marked_restore_waits_until_the_mark_says_it_is_over() {
        let (wait, over) = (waiting(RESTORE), over(RESTORE));
        let replaced = Some("restore 9 1000 b");
        for now in [0, 1000, u64::MAX] {
            for uncounted in [false, true] {
                // No clock is asked, nor who counted it.
                assert!(must_wait(said(uncounted, Some(&wait), replaced), now));
                assert!(!must_wait(said(uncounted, Some(&over), replaced), now));
            }
        }
    }

    /// The mark of another restore is the staged snapshot's.
    #[test]
    fn a_restore_without_its_own_mark_is_an_older_nodes() {
        let replaced = Some("restore 9 1000 b");
        for other in [None, Some("over 900 a"), Some("wait 900 a"), Some("")] {
            // Not counted either: before 0.18. However long ago.
            assert!(must_wait(said(true, other, replaced), u64::MAX));
            // Counted: 0.18, during an upgrade, or long before it.
            let last = 1000 + UNMARKED_FOR_MS;
            assert!(must_wait(said(false, other, replaced), 0));
            assert!(must_wait(said(false, other, replaced), last));
            assert!(!must_wait(said(false, other, replaced), last + 1));
        }
    }

    #[test]
    fn a_life_after_a_delete_waits_for_nothing() {
        for replaced in [None, Some("delete 12 1500 3"), Some("restore 9 900 a")] {
            assert!(!must_wait(said(false, None, replaced), 1000));
        }
    }
}
