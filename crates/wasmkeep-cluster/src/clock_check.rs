//! Whether a node's clock fits those of the other nodes (ADR 0020, amendment of
//! 2026-12-28, clocks that are compared).
//!
//! A holder stops acting at the end of its lease less the safety, by its own clocks. Another
//! node takes over at the end plus the grace, by its own, from the date that the holder
//! wrote. So what counts is how far the clocks of **two nodes** lie apart. Safety plus grace
//! covers that, and half of it is what one node may be off: [`limit_ms`].
//!
//! No node can read the clock of another. But each sees the dates of the bucket's answers,
//! and says in its heartbeat how far its own clock is from them ([`Measured`]). In the
//! difference of two such words the bucket's clock drops out. So nodes that agree with each
//! other are right, however wrong the bucket is, and one that differs from most is off
//! ([`off_by`]).
//!
//! Pure functions of times, driven by the server and by the simulation.

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed};

use crate::holds::Validity;
use crate::lease::{LeaseConfig, Now};

/// The answers of the bucket that an offset is measured by: of the last three, the middle
/// one. So one server of the bucket with a wrong clock, or one slow answer, changes little,
/// and two answers are enough to show that a machine stood still.
const ANSWERS: usize = 3;

/// How far one node's clock may be from the others' before it may be one of two owners.
pub fn limit_ms(config: &LeaseConfig) -> u64 {
    config.grace_ms().saturating_add(config.safety_ms()) / 2
}

/// From when on it is worth a warning: beyond the skew a cluster is set up for.
pub fn warn_ms(config: &LeaseConfig) -> u64 {
    config.max_skew_ms().min(limit_ms(config))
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
    /// a second; `None` before enough answers.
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
/// middle, and the one nearer to the bucket counts: of two nodes, or of two halves that
/// differ, those that agree with the bucket are right. If the two are about as far from it,
/// to `tie_ms`, nobody can tell: each would find itself nearer now and then, and so both
/// sides right. Then the one further from this node counts, and both sides are off.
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

/// How much sooner than its lease says a node must stop acting, given how far it is off.
///
/// While its lease writes land nobody fences it, whatever their date: each is a change. Once
/// they do not, the others count from a date that is too early by as much as its clock is
/// behind. What is beyond the limit is taken off its own time, so the two never meet. A clock
/// ahead makes the others wait longer, and takes nothing off.
pub fn sooner_ms(off_by: Option<i64>, config: &LeaseConfig) -> u64 {
    let behind = off_by.map_or(0, |ms| ms.min(0).unsigned_abs());
    behind.saturating_sub(limit_ms(config))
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
/// the last `lately_ms`. `mine` is this process, its wall clock `now`, and its own offset.
///
/// How old a heartbeat is cannot be told by the two clocks, which are what is in doubt. But
/// each date less its own node's offset is a time of the bucket.
pub fn others<'a>(
    mine: (&str, u64, i64),
    words: impl IntoIterator<Item = Word<'a>>,
    lately_ms: u64,
) -> Vec<i64> {
    let (process, now_ms, offset_ms) = mine;
    let now = less(now_ms, 0).saturating_sub(offset_ms);
    let lately = i64::try_from(lately_ms).unwrap_or(i64::MAX);
    let mut newest: BTreeMap<&str, (i64, i64)> = BTreeMap::new();
    for word in words {
        let Some(offset) = word.offset_ms else {
            continue;
        };
        let written = less(word.written_at_ms, 0).saturating_sub(offset);
        // Both offsets are measured to about a second.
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

/// How long the last comparison counts once no other node says anything new (ms). A node
/// that lost the bucket hears nobody, and just then it matters. After that it is alone, and
/// a node that is alone is not judged: it may be the one that has to take over. The word of a
/// node that fell silent counts as long, so past the moment its actors are free.
pub const KEPT_FOR_MS: u64 = 30_000;
/// Nothing is known of the others' clocks.
const UNKNOWN: i64 = i64::MIN;

/// What a node knows of its clock among the others', and what it does by that.
#[derive(Debug)]
pub struct Compared {
    config: LeaseConfig,
    /// What the wall clock less the steady one is in the middle of all nodes, or
    /// [`UNKNOWN`]. Held against this node's own at each question, so that a clock which is
    /// set shows at once.
    right: AtomicI64,
    /// When another node last said its own, by the steady clock.
    heard_ms: AtomicU64,
}

fn apart(now: Now) -> i64 {
    less(now.wall_ms, now.steady_ms)
}

impl Compared {
    /// Nothing known yet: the node is not judged.
    pub fn new(config: LeaseConfig) -> Self {
        Self {
            config,
            right: AtomicI64::new(UNKNOWN),
            heard_ms: AtomicU64::new(0),
        }
    }

    /// The offsets `others` say ([`others`]), beside this node's own, `now`.
    pub fn compare(&self, mine: Option<i64>, others: &[i64], now: Now) {
        if let Some(off) = mine.and_then(|mine| off_by(mine, others, limit_ms(&self.config) / 2)) {
            self.right.store(apart(now).saturating_sub(off), Relaxed);
            self.heard_ms.store(now.steady_ms, Relaxed);
        } else if now.steady_ms.saturating_sub(self.heard_ms.load(Relaxed)) > KEPT_FOR_MS {
            self.right.store(UNKNOWN, Relaxed);
        }
    }

    /// How far this node's clock is ahead of the middle of all nodes' (behind: negative),
    /// once another one said its own.
    pub fn off_ms(&self, now: Now) -> Option<i64> {
        let right = self.right.load(Relaxed);
        (right != UNKNOWN).then(|| apart(now).saturating_sub(right))
    }

    /// Whether that is more than one node of two may be off. It then acquires nothing and
    /// fences nobody.
    pub fn beyond(&self, now: Now) -> bool {
        let limit = limit_ms(&self.config);
        self.off_ms(now).is_some_and(|ms| ms.unsigned_abs() > limit)
    }

    /// `validity`, over sooner by [`sooner_ms`].
    pub fn shorten(&self, mut validity: Validity, now: Now) -> Validity {
        let sooner = sooner_ms(self.off_ms(now), &self.config);
        if sooner > 0
            && let Some(until) = &mut validity.until
        {
            until.wall_ms = until.wall_ms.saturating_sub(sooner);
            until.steady_ms = until.steady_ms.saturating_sub(sooner);
        }
        validity
    }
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
    fn an_offset_is_measured_by_three_answers() {
        let mut m = Measured::default();
        for t in [10_000, 12_345, 14_900] {
            assert_eq!(m.offset_ms(now(t, 0)), None, "too few");
            m.answered(t, t + 80, date(t + 40), 1_000);
        }
        for off in [0, 900, -4_000, 3_600_000] {
            assert!(near(m.offset_ms(now(15_000, off)), off), "{off}");
        }
        // The clock is set: no new answer is needed to see it.
        assert!(near(m.offset_ms(now(16_000, -5_000)), -5_000));
        // One server with a wrong clock, and one answer that took ten seconds.
        m.answered(17_000, 17_050, date(17_000) + 3_600_000, 1_000);
        assert!(near(m.offset_ms(now(18_000, 0)), 0));
        m.answered(18_000, 28_000, date(27_900), 1_000);
        assert!(m.offset_ms(now(28_000, 0)).unwrap().abs() < 5_600);
    }

    /// Its host stopped the machine for 5 s, and neither clock went on.
    #[test]
    fn a_machine_that_stood_still_is_behind_after_two_answers() {
        let mut m = Measured::default();
        for t in [1_000, 2_000, 3_000] {
            m.answered(t, t + 50, date(t), 1_000);
        }
        for t in [4_000, 4_100] {
            assert!(near(m.offset_ms(now(t, 0)), 0));
            m.answered(t, t + 50, date(t + 5_000), 1_000);
        }
        assert!(near(m.offset_ms(now(4_200, 0)), -5_000));
    }

    #[test]
    fn nodes_are_judged_by_each_other_and_not_by_the_bucket() {
        assert_eq!(off_by(9_000, &[], 1_750), None, "alone: who is wrong?");
        // All agree, and the bucket is ten seconds off.
        assert_eq!(off_by(10_000, &[10_200, 9_900], 1_750), Some(0));
        // One of three.
        assert_eq!(off_by(-9_000, &[100, 0], 1_750), Some(-9_000));
        assert_eq!(off_by(100, &[-9_000, 0], 1_750), Some(100));
        // Two nodes: the one that agrees with the bucket is right.
        assert_eq!(off_by(-9_000, &[200], 1_750), Some(-9_200));
        assert_eq!(off_by(200, &[-9_000], 1_750), Some(0));
        // Two of four alike: again the bucket tells, and not the middle between them,
        // from which all four would be off.
        for (mine, others, off) in [
            (0, [100, 9_000, 9_100], -100),
            (100, [0, 9_000, 9_100], 0),
            (9_000, [0, 100, 9_100], 8_900),
            (9_100, [0, 100, 9_000], 9_000),
        ] {
            assert_eq!(
                off_by(mine, &others, 1_750),
                Some(off),
                "{mine} of {others:?}"
            );
        }
    }

    /// Two clocks on either side of the bucket's, about as far from it: by which is nearer,
    /// each could find itself right, as both are measured to a second alone.
    #[test]
    fn two_that_are_as_far_from_the_bucket_are_both_off() {
        for error in [-1_000, 0, 1_000] {
            let (behind, ahead) = (-6_000, 6_000 + error);
            let far = |mine, other: i64| off_by(mine, &[other], 1_750).unwrap().abs() > 3_500;
            assert!(far(behind, ahead) && far(ahead, behind), "{error}");
        }
    }

    /// A node that lost the bucket counts until its actors are free: the middle of those
    /// that are left may be another, by which it was off.
    #[test]
    fn a_node_that_fell_silent_counts_until_its_actors_are_free() {
        let now = 1_000_000;
        let word = Word {
            process: "p",
            offset_ms: Some(-3_000),
            written_at_ms: now - 3_000 - 16_000,
        };
        assert_eq!(others(("me", now, 0), [word], KEPT_FOR_MS), [-3_000]);
        let c = LeaseConfig::default_safe();
        assert!(KEPT_FOR_MS >= c.ttl_ms() + c.grace_ms() + limit_ms(&c));
    }

    /// At the defaults a node may be 3.5 s off; from 1 s on it is worth a word.
    #[test]
    fn what_is_beyond_the_limit_is_taken_off_a_node_that_is_behind() {
        let c = LeaseConfig::default_safe();
        assert_eq!((limit_ms(&c), warn_ms(&c)), (3_500, 1_000));
        for (off, sooner) in [(None, 0), (Some(-3_500), 0), (Some(-5_000), 1_500)] {
            assert_eq!(sooner_ms(off, &c), sooner, "{off:?}");
        }
        assert_eq!(
            sooner_ms(Some(60_000), &c),
            0,
            "ahead: the others wait longer"
        );
        // The end of a holder that is behind, by true time, and the first moment of a taker
        // that is ahead by as much as one may be.
        for behind in 0..20_000 {
            let acts = 8_000_u64.saturating_sub(sooner_ms(Some(-behind), &c));
            let free = 15_000 - i64::try_from(limit_ms(&c)).unwrap() - behind;
            assert!(
                acts == 0 || i64::try_from(acts).unwrap() <= free,
                "{behind}"
            );
        }
    }

    #[test]
    fn a_word_counts_once_for_a_process_and_only_while_it_is_new() {
        let word = |process, offset_ms, written_at_ms| Word {
            process,
            offset_ms,
            written_at_ms,
        };
        // This node's clock is 5 s ahead of the bucket's, which says 100 s.
        let mine = ("me", 105_000, 5_000);
        let words = [
            word("me", Some(5_000), 104_000),
            // Two apps of one process: the later word.
            word("p", Some(20), 98_020),
            word("p", Some(30), 99_030),
            // An older version says none.
            word("q", None, 100_000),
            // Its clock is an hour behind, and it wrote a second ago.
            word("r", Some(-3_600_000), 0),
            // It wrote 20 s ago, whatever its date: it died, or lost the bucket.
            word("s", Some(60_000), 140_000),
        ];
        assert_eq!(others(mine, words, 10_000), [30]);
        let behind = Word {
            written_at_ms: 1_000_000_000 - 3_600_000 - 1_000,
            ..word("r", Some(-3_600_000), 0)
        };
        let now = ("me", 1_000_000_000, 0);
        assert_eq!(others(now, [behind], 10_000), [-3_600_000]);
        // One dated ahead of the bucket's time by more than the two are measured to.
        let ahead = word("t", Some(0), 1_000_000_000 + 5_000);
        assert!(others(now, [ahead], 10_000).is_empty());
    }
}
