//! Pool limits for a whole cluster ([ADR 0055]): the claims a node's lease
//! carries, each node's part of a total, and the check that confirms a
//! raise.
//!
//! A binding with a total (`pool-total`) bounds the connections all the
//! nodes of its app hold for it. Each node publishes on its lease, among
//! the capability words, `pool:<binding>=<claim>`: the most it may hold.
//! The rule the bound rests on is the node's, not this module's: the claim
//! its lease shows is never below what it holds; to hold fewer it closes,
//! then writes the lower claim; to hold more it writes the higher claim,
//! waits for the write's acknowledgement, then lists `nodes/` and reads
//! every lease, and opens only if [`check`] says the claims that count fit
//! in the total.
//!
//! What is here is pure: the words, the split, which leases count and the
//! sum. The server applies them to its pools; the simulation
//! (`sim/tests/madsim_pool_total.rs`) applies them to a model of nodes that
//! raise, lower, join and stop, and checks the bound.
//!
//! [ADR 0055]: ../../../docs/adr/0055-pool-limits-for-a-whole-cluster.md

use std::collections::BTreeMap;

use crate::lease::LeaseConfig;
use crate::node_lease::{NodeLeaseObject, NodeState};

/// The capability word of a node that keeps claims ([ADR 0055], section
/// 10): the gate of the `connection total` format.
///
/// [ADR 0055]: ../../../docs/adr/0055-pool-limits-for-a-whole-cluster.md
pub const WORD: &str = "pool-total";

/// The prefix of a claim word on lease line 11: `pool:<binding>=<claim>`.
pub const CLAIM_PREFIX: &str = "pool:";

/// The largest total a binding may state.
pub const MAX_TOTAL: u32 = 4096;

/// The most bindings with a total a version may have, so a lease carries
/// at most this many claim words.
pub const MAX_BINDINGS: usize = 8;

/// Heartbeat periods a node's part must stay above its claim before it
/// asks for the raise, from a claim above 0 ([ADR 0055], section 4): long
/// enough that a node restarting comes back and finds its part untaken.
/// Fixed, not a setting (the record's fourth build question).
///
/// [ADR 0055]: ../../../docs/adr/0055-pool-limits-for-a-whole-cluster.md
pub const RAISE_WAIT_PERIODS: u32 = 10;

/// The claim word for `binding`.
pub fn claim_word(binding: &str, claim: u32) -> String {
    format!("{CLAIM_PREFIX}{binding}={claim}")
}

/// The claims a lease's line 11 carries, by binding. A word that is not a
/// well-formed claim (a binding name the manifest would refuse, a claim
/// that is not a count, or above [`MAX_TOTAL`]) is skipped, as unknown
/// words are; a binding named twice counts at its larger claim, which
/// only ever overcounts.
pub fn claims<'a>(words: impl IntoIterator<Item = &'a str>) -> BTreeMap<String, u32> {
    let mut out: BTreeMap<String, u32> = BTreeMap::new();
    for word in words {
        let Some((binding, claim)) = word
            .strip_prefix(CLAIM_PREFIX)
            .and_then(|rest| rest.rsplit_once('='))
        else {
            continue;
        };
        if !binding_name(binding) || claim.is_empty() || !claim.bytes().all(|b| b.is_ascii_digit())
        {
            continue;
        }
        let Ok(claim) = claim.parse::<u32>() else {
            continue;
        };
        if claim > MAX_TOTAL {
            continue;
        }
        let entry = out.entry(binding.to_owned()).or_default();
        *entry = (*entry).max(claim);
    }
    out
}

/// A binding name as a claim word may carry it: what a connection's name
/// may be (`[a-z][a-z0-9_]{0,31}`).
fn binding_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 32
        && name.as_bytes()[0].is_ascii_lowercase()
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// The least a node with a share needs ([ADR 0055], section 3): 1 for a
/// binding one class uses, 2 for one several classes share (each class
/// holds at most the bound less one).
///
/// [ADR 0055]: ../../../docs/adr/0055-pool-limits-for-a-whole-cluster.md
pub fn least(shared: bool) -> u32 {
    if shared { 2 } else { 1 }
}

/// Each node's part of `total` ([ADR 0055], section 3), for the nodes
/// that count (`nodes`, any order; a node named twice counts once): by
/// node id, ⌊total/n⌋ each and one more for the first `total mod n`; when
/// that is below `least`, `least` for the first ⌊total/least⌋ and 0 for
/// the others. The parts add up to at most `total`, and nodes that read
/// the same leases compute the same parts.
///
/// [ADR 0055]: ../../../docs/adr/0055-pool-limits-for-a-whole-cluster.md
pub fn parts<'a>(
    nodes: impl IntoIterator<Item = &'a str>,
    total: u32,
    least: u32,
) -> BTreeMap<String, u32> {
    let sorted: std::collections::BTreeSet<&str> = nodes.into_iter().collect();
    let n = u32::try_from(sorted.len()).unwrap_or(u32::MAX);
    let least = least.max(1);
    let mut out = BTreeMap::new();
    if n == 0 {
        return out;
    }
    let (each, extra) = (total / n, total % n);
    for (rank, node) in (0u32..).zip(sorted) {
        let part = if each >= least {
            each + u32::from(rank < extra)
        } else if rank < total / least {
            least
        } else {
            0
        };
        out.insert(node.to_owned(), part);
    }
    out
}

/// `node`'s part among `nodes` ([`parts`]); 0 if it is not among them.
pub fn part_of<'a>(
    nodes: impl IntoIterator<Item = &'a str>,
    node: &str,
    total: u32,
    least: u32,
) -> u32 {
    parts(nodes, total, least).get(node).copied().unwrap_or(0)
}

/// Whether a lease's claim still counts ([ADR 0055], section 2): a live
/// lease, silent or not; a `fenced` one until its node's actors are free
/// (its last `live` write plus ttl and grace, as [`crate::node_lease::frees`]
/// judges an ended lease); never a `released` one, written after its node
/// closed its pools.
///
/// [ADR 0055]: ../../../docs/adr/0055-pool-limits-for-a-whole-cluster.md
pub fn counts(lease: &NodeLeaseObject, now_ms: u64, config: &LeaseConfig) -> bool {
    match lease.state {
        NodeState::Live => true,
        NodeState::Released => false,
        NodeState::Fenced => {
            now_ms
                <= lease
                    .written_at_ms
                    .saturating_add(config.ttl_ms())
                    .saturating_add(config.grace_ms())
        }
    }
}

/// One lease as a raise's listing read it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listed<'a> {
    /// Its node.
    pub node: &'a str,
    /// Whether its claim counts ([`counts`]).
    pub counts: bool,
    /// Its claim for the binding; `None` when it shows none (a node that
    /// has not loaded a version with this total): unknown.
    pub claim: Option<u32>,
}

/// What a raise's check found ([ADR 0055], section 4).
///
/// [ADR 0055]: ../../../docs/adr/0055-pool-limits-for-a-whole-cluster.md
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    /// The claims that count fit in the total: the node may open up to its
    /// raised claim.
    Confirmed {
        /// Their sum.
        sum: u64,
    },
    /// They do not fit: the node keeps its old bound.
    Refused {
        /// Their sum.
        sum: u64,
    },
    /// A lease that counts shows no claim: no raise passes.
    Unknown {
        /// That lease's node.
        node: String,
    },
}

/// The check of a raise ([ADR 0055], section 4, step 3), over every lease
/// the listing that followed the raised claim's acknowledged write named
/// (the raising node's own among them, showing the raised claim): the sum
/// of the claims that count, within `total`, and none of them unknown.
///
/// [ADR 0055]: ../../../docs/adr/0055-pool-limits-for-a-whole-cluster.md
pub fn check<'a>(listed: impl IntoIterator<Item = Listed<'a>>, total: u32) -> Verdict {
    let mut sum = 0u64;
    for lease in listed {
        if !lease.counts {
            continue;
        }
        let Some(claim) = lease.claim else {
            return Verdict::Unknown {
                node: lease.node.to_owned(),
            };
        };
        sum += u64::from(claim);
    }
    if sum <= u64::from(total) {
        Verdict::Confirmed { sum }
    } else {
        Verdict::Refused { sum }
    }
}

/// Heartbeat periods a node waits before asking again after a refused
/// raise ([ADR 0055], section 4): one, plus one per rank of the node among
/// the live nodes (from 0), so two nodes that refused each other do not
/// ask together again.
///
/// [ADR 0055]: ../../../docs/adr/0055-pool-limits-for-a-whole-cluster.md
pub fn retry_periods(rank: usize) -> u32 {
    1 + u32::try_from(rank).unwrap_or(u32::MAX - 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sum(parts: &BTreeMap<String, u32>) -> u32 {
        parts.values().sum()
    }

    #[test]
    fn the_equal_split_adds_up_to_the_total_by_node_id() {
        let p = parts(["c", "a", "b"], 40, 1);
        assert_eq!(p["a"], 14);
        assert_eq!(p["b"], 13);
        assert_eq!(p["c"], 13);
        assert_eq!(sum(&p), 40);
        // The order the nodes come in changes nothing; a repeat counts once.
        assert_eq!(parts(["b", "a", "c", "a"], 40, 1), p);
        for n in 1..=12u32 {
            let ids: Vec<String> = (0..n).map(|i| format!("n{i:02}")).collect();
            for total in 0..=50 {
                for least in [1, 2] {
                    let p = parts(ids.iter().map(String::as_str), total, least);
                    assert!(sum(&p) <= total, "{n} nodes, total {total}");
                    assert!(
                        p.values().all(|&v| v == 0 || v >= least),
                        "no part too small to use"
                    );
                    if total >= least * n {
                        assert_eq!(sum(&p), total);
                    }
                }
            }
        }
    }

    #[test]
    fn a_total_below_what_the_nodes_need_leaves_the_last_with_none() {
        // A total of 2 on three nodes, one class: 1, 1, 0.
        let p = parts(["a", "b", "c"], 2, 1);
        assert_eq!((p["a"], p["b"], p["c"]), (1, 1, 0));
        // A shared binding needs 2: a total of 5 on three nodes is 2, 2, 0.
        let p = parts(["a", "b", "c"], 5, 2);
        assert_eq!((p["a"], p["b"], p["c"]), (2, 2, 0));
        assert_eq!(part_of(["a", "b", "c"], "c", 5, 2), 0);
        assert_eq!(part_of(["a", "b"], "z", 5, 2), 0);
        // No minimum of one per node.
        assert_eq!(sum(&parts(["a", "b", "c", "d"], 3, 1)), 3);
    }

    #[test]
    fn claim_words_read_back_and_junk_is_skipped() {
        let w = claim_word("main", 12);
        assert_eq!(w, "pool:main=12");
        let line = "take front pool:main=12 pool:cache_2=0 connect process=p1";
        let c = claims(line.split_whitespace());
        assert_eq!(c.len(), 2);
        assert_eq!(c["main"], 12);
        assert_eq!(c["cache_2"], 0);
        for junk in [
            "pool:main=",
            "pool:=3",
            "pool:main=-1",
            "pool:main=+1",
            "pool:main=4097",
            "pool:Main=1",
            "pool:1main=1",
            "pool:main=1x",
            "pool:main",
            "pools:main=1",
            "pool:main=99999999999999999999",
            "pool:ma-in=1",
        ] {
            assert!(claims([junk]).is_empty(), "{junk}");
        }
        // Named twice: the larger, which only overcounts.
        assert_eq!(claims(["pool:a=3", "pool:a=5", "pool:a=4"])["a"], 5);
    }

    #[test]
    fn which_leases_count() {
        let config = LeaseConfig::default_safe();
        let at = |state| NodeLeaseObject {
            state,
            instance: Some("i".into()),
            written_at_ms: 1_000,
        };
        let end = 1_000 + config.ttl_ms() + config.grace_ms();
        // A live lease counts however old: a silent node's claim counts
        // until a peer has fenced it.
        assert!(counts(&at(NodeState::Live), u64::MAX, &config));
        assert!(!counts(&at(NodeState::Released), 1_000, &config));
        assert!(counts(&at(NodeState::Fenced), end, &config));
        assert!(!counts(&at(NodeState::Fenced), end + 1, &config));
        // Exactly when its records are free, and not before.
        assert_eq!(
            counts(&at(NodeState::Fenced), end, &config),
            !crate::node_lease::frees("i", Some(&at(NodeState::Fenced)), end, &config)
        );
    }

    #[test]
    fn a_raise_is_confirmed_only_when_the_claims_that_count_fit() {
        let l = |node, counts, claim| Listed {
            node,
            counts,
            claim,
        };
        assert_eq!(
            check([l("a", true, Some(4)), l("b", true, Some(4))], 8),
            Verdict::Confirmed { sum: 8 }
        );
        assert_eq!(
            check([l("a", true, Some(5)), l("b", true, Some(4))], 8),
            Verdict::Refused { sum: 9 }
        );
        // A lease that no longer counts adds nothing, even with no claim.
        assert_eq!(
            check([l("a", true, Some(8)), l("b", false, None)], 8),
            Verdict::Confirmed { sum: 8 }
        );
        assert_eq!(
            check([l("a", true, Some(1)), l("b", true, None)], 8),
            Verdict::Unknown { node: "b".into() }
        );
        assert_eq!(retry_periods(0), 1);
        assert_eq!(retry_periods(3), 4);
    }
}
