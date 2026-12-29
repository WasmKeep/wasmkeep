//! Which redirected commands can still run in submission order.

/// Only a redirect proves that a command did not run. Any later final
/// answer on this slot rules out replay, including a script's error.
/// Pipelines have at most 100 commands. Scan only for actual redirects.
pub(super) fn ordered(
    again: &mut Vec<usize>,
    slots: &[Option<u16>],
    finished: impl Fn(usize) -> bool,
) {
    again.retain(|&i| {
        slots[i].is_none() || !(i + 1..slots.len()).any(|j| slots[j] == slots[i] && finished(j))
    });
    again.sort_unstable();
}
