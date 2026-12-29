//! How far a node's clock is from those of the other nodes, to tell an operator. Nothing in
//! the lease, the takeover or the readiness of a node goes by it.
//!
//! No node can read the clock of another. But each sees the dates of the bucket's answers,
//! and says in its heartbeat how far its own clock is from them ([`Measured`]). In the
//! difference of two such words the bucket's clock drops out: nodes that agree with each
//! other are right, however wrong the bucket is, and one that differs from most is off
//! ([`off_by`]).

use std::collections::{BTreeMap, VecDeque};

use crate::lease::Now;

/// The answers of the bucket that an offset is measured by. The middle one counts, so a
/// server of the bucket with a wrong clock changes nothing while fewer than half come from it.
const ANSWERS: usize = 15;
/// An answer that took longer (ms) is not measured by: anywhere in that time it was dated. A
/// write is dated once it was sent, which cannot be told apart here, so this bounds it too.
const TOOK_AT_MOST_MS: u64 = 1_000;

/// How old a heartbeat may be to count in a comparison (ms).
pub const LATELY_MS: u64 = 30_000;

/// How far (ms) two offsets may be apart, beyond the skew the lease allows, before an
/// operator is told: see [`told_from_ms`].
const NOT_TOLD_MS: u64 = 500;

/// From how far off on (ms) a clock is said to be off, where the lease allows `max_skew_ms`:
/// 1,500 by default. The alert `WasmKeepClockOff` has the same number.
///
/// An offset is measured to about half a second, as the bucket dates its answers in whole
/// seconds and a node asks it at much the same part of each second. So the difference of two
/// can be a second wrong, and more where answers are slow. At the skew itself, two right
/// clocks were said to be off. Here, two that are half a second apart are not, which a time
/// service may leave them at.
///
/// It stays below twice the skew, the smallest distance between two nodes that a rule of the
/// lease counts with. A clock is told of at the latest when it is a second further off than
/// this, 2.5 s, or two seconds further where each answer takes close to
/// [`TOOK_AT_MOST_MS`]. Two nodes are safe up to safety plus grace apart, 7 s.
pub fn told_from_ms(max_skew_ms: u64) -> u64 {
    max_skew_ms.saturating_add(NOT_TOLD_MS)
}

fn less(a: u64, b: u64) -> i64 {
    let ms = i128::from(a) - i128::from(b);
    i64::try_from(ms).unwrap_or(if ms < 0 { i64::MIN / 4 } else { i64::MAX / 4 })
}

/// The last answers of the bucket, each held against this node's steady clock. A wall clock
/// that is set so shows at once, by the answers there were before.
#[derive(Debug, Clone, Default)]
pub struct Measured {
    /// The bucket's clock less the steady one.
    ahead_ms: VecDeque<i64>,
}

impl Measured {
    /// The bucket answered a request sent at `sent_ms` by `got_ms` (the steady clock), and
    /// dated the answer `date_ms`, a date `exact_ms` long (1,000 in HTTP).
    pub fn answered(&mut self, sent_ms: u64, got_ms: u64, date_ms: u64, exact_ms: u64) {
        if got_ms.saturating_sub(sent_ms) > TOOK_AT_MOST_MS {
            return;
        }
        while self.ahead_ms.len() >= ANSWERS {
            self.ahead_ms.pop_front();
        }
        // The middle of what it leaves possible: somewhere between the send and the answer,
        // somewhere within the date.
        let least = less(date_ms, got_ms);
        let most = less(date_ms.saturating_add(exact_ms), sent_ms);
        self.ahead_ms.push_back(least.midpoint(most));
    }

    /// How far this node's wall clock is ahead of the bucket's (behind: negative), to about
    /// half a second; `None` before enough answers.
    pub fn offset_ms(&self, now: Now) -> Option<i64> {
        if self.ahead_ms.len() < ANSWERS {
            return None;
        }
        let mut ahead: Vec<i64> = self.ahead_ms.iter().copied().collect();
        ahead.sort_unstable();
        Some(less(now.wall_ms, now.steady_ms).saturating_sub(ahead[ANSWERS / 2]))
    }
}

/// How far a node whose offset is `mine` is off, among `others`: the offsets that other
/// processes say. `None` if none of them says one: then nobody can tell whose clock is wrong,
/// the node's or the bucket's.
///
/// Off from the middle of all, this one among them. With an even number there are two in the
/// middle, and the one nearer to the bucket counts. If both are about as far from it, to
/// `tie_ms`, nobody can tell which is right, and both sides are off from each other.
pub fn off_by(mine: i64, others: &[i64], tie_ms: u64) -> Option<i64> {
    if others.is_empty() {
        return None;
    }
    let mut all = others.to_vec();
    all.push(mine);
    all.sort_unstable();
    let (low, high) = (all[(all.len() - 1) / 2], all[all.len() / 2]);
    let (of_low, of_high) = (low.unsigned_abs(), high.unsigned_abs());
    let by_low = if of_low.abs_diff(of_high) < tie_ms {
        mine.abs_diff(low) > mine.abs_diff(high)
    } else {
        of_low < of_high
    };
    let middle = if by_low { low } else { high };
    Some(mine.saturating_sub(middle))
}

/// A heartbeat of another node, for [`others`].
#[derive(Debug, Clone, Copy)]
pub struct Word<'a> {
    /// The process: several nodes of one have one clock, and count once.
    pub process: &'a str,
    /// How far its clock is ahead of the bucket's, as it says; `None` if it does not.
    pub offset_ms: Option<i64>,
    /// The date of the heartbeat, by that clock.
    pub written_at_ms: u64,
}

/// The offsets that processes other than `mine` say, one for each, in heartbeats written in
/// the last [`LATELY_MS`]. `mine` is this process, its wall clock `now`, and its own offset.
///
/// How old a heartbeat is cannot be told by the two clocks, which are what is in doubt. But
/// each date less its own node's offset is a time of the bucket.
pub fn others<'a>(mine: (&str, u64, i64), words: impl IntoIterator<Item = Word<'a>>) -> Vec<i64> {
    let (process, now_ms, offset_ms) = mine;
    let now = less(now_ms, 0).saturating_sub(offset_ms);
    let lately = i64::try_from(LATELY_MS).unwrap_or(i64::MAX);
    let mut newest: BTreeMap<&str, (i64, i64)> = BTreeMap::new();
    for word in words {
        let Some(offset) = word.offset_ms else {
            continue;
        };
        let written = less(word.written_at_ms, 0).saturating_sub(offset);
        // Both offsets are measured to about half a second.
        let age = now.saturating_sub(written);
        if word.process == process || !(-2_000..=lately).contains(&age) {
            continue;
        }
        let entry = newest.entry(word.process).or_insert((written, offset));
        if written > entry.0 {
            *entry = (written, offset);
        }
    }
    newest.into_values().map(|(_, offset)| offset).collect()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    const EPOCH: u64 = 1_000_000_000;

    /// The date of an answer given at the steady time `t`, in whole seconds.
    fn date(t: u64) -> u64 {
        (EPOCH + t) / 1_000 * 1_000
    }

    fn now(steady_ms: u64, off: i64) -> Now {
        Now {
            wall_ms: (EPOCH + steady_ms).saturating_add_signed(off),
            steady_ms,
        }
    }

    fn near(measured: Option<i64>, ms: i64) -> bool {
        measured.is_some_and(|m| m.abs_diff(ms) <= 600)
    }

    #[test]
    fn a_clock_is_measured_by_the_dates_of_the_buckets_answers() {
        let mut m = Measured::default();
        for n in 0..ANSWERS as u64 {
            let t = 7_000 + n * 730;
            assert_eq!(m.offset_ms(now(t, 0)), None, "after {n} answers");
            m.answered(t, t + 80, date(t + 40), 1_000);
        }
        for off in [-9_000, 0, 9_000] {
            assert!(near(m.offset_ms(now(20_000, off)), off), "{off}");
        }
    }

    /// One server of three has a clock 12 s off, and gives now and then the last few answers
    /// in a row; an answer that took long says little, and is left out.
    #[test]
    fn a_wrong_server_and_a_slow_answer_change_nothing() {
        let mut m = Measured::default();
        for n in 0..60_u64 {
            let t = 10_000 + n * 500;
            let wrong = n % 3 == 0 || (40..42).contains(&n);
            m.answered(t, t + 40, date(t + if wrong { 12_000 } else { 0 }), 1_000);
            m.answered(t, t + 9_000, date(t + 9_000), 1_000);
            if let Some(ms) = m.offset_ms(now(t, 0)) {
                assert!(ms.abs() <= 600, "{ms} after {n}");
            }
        }
    }

    /// What two nodes find that ask the bucket every two seconds, each at its own part of a
    /// second, as an idle cluster does: right clocks, or half a second apart, are never told
    /// of, and one 2.5 s off always is.
    #[test]
    fn a_clock_is_told_of_when_it_is_off_and_not_when_the_measure_is() {
        let skew = crate::lease::LeaseConfig::default_safe().max_skew_ms();
        let from = told_from_ms(skew);
        assert!(from < 2 * skew, "{from}");
        let measured = |part: u64, off: i64| {
            let mut m = Measured::default();
            for n in 0..ANSWERS as u64 {
                let t = 10_000 + n * 2_000 + part;
                m.answered(t, t + 30, date(t + 15), 1_000);
            }
            m.offset_ms(now(50_000, off)).unwrap()
        };
        let mut most = 0;
        for a in (0..1_000).step_by(37) {
            for b in (0..1_000).step_by(37) {
                let found = |off| {
                    off_by(measured(a, off), &[measured(b, 0), measured(b, 0)], skew)
                        .unwrap()
                        .unsigned_abs()
                };
                most = most.max(found(0));
                assert!(found(500) <= from && found(-500) <= from, "{a} {b}");
                assert!(found(2_500) > from && found(-2_500) > from, "{a} {b}");
            }
        }
        assert!(most > 900, "the measure is better than it says: {most}");
    }

    #[test]
    fn nodes_are_judged_by_each_other_and_not_by_the_bucket() {
        let off = |mine, others: &[i64]| off_by(mine, others, 1_000);
        assert_eq!(off(9_000, &[]), None, "alone: who is wrong?");
        // All agree, and the bucket is ten seconds off.
        assert_eq!(off(10_000, &[10_200, 9_900]), Some(0));
        // One of three.
        assert_eq!(off(-9_000, &[100, 0]), Some(-9_000));
        assert_eq!(off(100, &[-9_000, 0]), Some(100));
        // Two nodes: the one that agrees with the bucket is right.
        assert_eq!(off(-9_000, &[200]), Some(-9_200));
        assert_eq!(off(200, &[-9_000]), Some(0));
        // Two on either side of it: nobody can tell.
        assert_eq!(
            (off(-2_000, &[2_100]), off(2_100, &[-2_000])),
            (Some(-4_100), Some(4_100))
        );
        // Two of four alike: again the bucket tells, and not the middle between them.
        assert_eq!(off(0, &[100, 9_000, 9_100]), Some(-100));
        assert_eq!(off(9_000, &[0, 100, 9_100]), Some(8_900));
    }

    #[test]
    fn a_word_counts_once_for_a_process_and_only_while_it_is_new() {
        let word = |process, offset_ms, written_at_ms| Word {
            process,
            offset_ms,
            written_at_ms,
        };
        // This node's clock is 5 s ahead of the bucket's, which says 1,000 s.
        let mine = ("me", 1_005_000, 5_000);
        let words = [
            word("me", Some(5_000), 1_004_000),
            // Two apps of one process: the later word.
            word("p", Some(20), 998_020),
            word("p", Some(30), 999_030),
            // An older version says none.
            word("q", None, 1_000_000),
            // Its clock is ten minutes behind, and it wrote a second ago.
            word("r", Some(-600_000), 399_000),
            // It wrote 31 s ago, whatever its date: it died, or lost the bucket.
            word("s", Some(60_000), 1_029_000),
            // Dated ahead by more than the two are measured to.
            word("t", Some(0), 1_005_000),
        ];
        assert_eq!(others(mine, words), [30, -600_000]);
    }
}
