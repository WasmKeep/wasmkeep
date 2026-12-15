//! This node's claims for the bindings with a pool total (ADR 0055): each
//! heartbeat period, the part the equal split gives it over the nodes of
//! its view; a claim lowered at once, and raised only after the raised
//! claim's lease write was acknowledged and a listing of `nodes/` showed
//! that the claims that count fit in the total
//! ([`wasmkeep_cluster::pool_total`]).
//!
//! The rule the bound rests on: the claim this node's lease shows is never
//! below what it holds for the binding. The pools' bound
//! ([`AppConnectors::set_bound`]) is lowered before the lease shows the
//! lower claim, and raised only once the higher one is on the lease and
//! confirmed; the claim published is the larger of the bound and what the
//! pools hold, every generation and `closing` slot included.

use std::collections::BTreeMap;

use wasmkeep_cluster::membership::serves;
use wasmkeep_cluster::node_lease::{NodeLeaseObject, NodeState};
use wasmkeep_cluster::pool_total::{self, Listed, Verdict};

use super::*;
use crate::connect::AppConnectors;
use crate::connect::pool::Total;

/// How soon the claims are looked at again while this node's lease is not
/// valid: a node that starts, or comes back from a lapse, asks from 0 as
/// soon as its lease is.
const NOT_VALID_RETRY: Duration = Duration::from_millis(200);

/// One binding's raise bookkeeping on this node.
#[derive(Debug, Default)]
struct Track {
    /// Periods the part has stayed above the bound.
    above: u32,
    /// Periods to wait before asking again after a refusal.
    backoff: u32,
}

/// A raise asked this period.
struct Raise {
    total: Total,
    asked: u32,
    old: u32,
}

/// Runs the claims of `connectors`' bindings with a total, a heartbeat
/// period apart, until the cluster or the connectors are gone.
pub(crate) async fn claims_loop(
    cluster: std::sync::Weak<Cluster>,
    connectors: std::sync::Weak<AppConnectors>,
) {
    let mut tracks: BTreeMap<String, Track> = BTreeMap::new();
    // The first step at once: a node that starts asks from a claim of 0
    // without waiting a period (ADR 0055, section 4).
    loop {
        let every = {
            let (Some(c), Some(connectors)) = (cluster.upgrade(), connectors.upgrade()) else {
                return;
            };
            if c.stopping() {
                return;
            }
            c.claims_step(&connectors, &mut tracks).await;
            // Until the lease is valid (the first write, or after a lapse)
            // there is no claim to ask: looked at again soon.
            if c.node_lease_valid() {
                c.heartbeat_period()
            } else {
                c.heartbeat_period().min(NOT_VALID_RETRY)
            }
        };
        tokio::time::sleep(every).await;
    }
}

impl Cluster {
    /// The nodes the parts are split over (ADR 0055, section 3), sorted:
    /// this node and the live peers of its app, in state `serving`,
    /// `draining` or `stuck`, and `drained` too when `front`.
    fn claim_nodes(&self, front: bool) -> Vec<String> {
        let counts = |d: Option<DrainState>| match d {
            None | Some(DrainState::Serving | DrainState::Draining | DrainState::Stuck) => true,
            Some(DrainState::Drained) => front,
        };
        let mut nodes: Vec<String> = self
            .peers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter(|(id, p)| **id != self.node_id && p.app == self.serves && counts(p.drain))
            .map(|(id, _)| id.clone())
            .collect();
        if counts(Some(self.membership.drain_state())) {
            nodes.push(self.node_id.clone());
        }
        nodes.sort();
        nodes
    }

    /// One period of the claims: parts, lowerings, and the raises due,
    /// asked together in one lease write and checked against one listing.
    async fn claims_step(&self, connectors: &AppConnectors, tracks: &mut BTreeMap<String, Track>) {
        let totals = connectors.totals();
        tracks.retain(|b, _| totals.iter().any(|t| &t.binding == b));
        if totals.is_empty() {
            self.membership.set_pool_claims(BTreeMap::new());
            return;
        }
        let app = connectors.labels();
        let valid = self.node_lease_valid();
        let mut claims = BTreeMap::new();
        let mut raises = Vec::new();
        for total in totals {
            let binding = total.binding.clone();
            let nodes = self.claim_nodes(total.front);
            let part = pool_total::part_of(
                nodes.iter().map(String::as_str),
                &self.node_id,
                total.total,
                pool_total::least(total.shared),
            )
            .min(total.ceiling);
            crate::metrics::connect_pool_total(&app, &binding, total.total);
            crate::metrics::connect_pool_claim(&app, &binding, "part", part);
            let track = tracks.entry(binding.clone()).or_default();
            // A lease that is not valid holds nothing: the next valid one
            // starts from a claim of 0 (section 4).
            let bound = if valid {
                connectors.bound(&binding).unwrap_or(0)
            } else {
                0
            };
            // Lowered at once; written once no more is held.
            if part < bound || !valid {
                connectors.set_bound(&binding, part.min(bound));
            }
            let bound = part.min(bound);
            if part > bound {
                track.above += 1;
            } else {
                track.above = 0;
            }
            track.backoff = track.backoff.saturating_sub(1);
            let held = connectors.held(&binding);
            claims.insert(binding.clone(), bound.max(held));
            crate::metrics::connect_pool_claim(&app, &binding, "confirmed", bound);
            crate::metrics::connect_pool_claim(&app, &binding, "asked", bound.max(held));
            let due = valid
                && part > bound
                && track.backoff == 0
                && (bound == 0 || track.above >= pool_total::RAISE_WAIT_PERIODS);
            if due {
                raises.push(Raise {
                    total,
                    asked: part,
                    old: bound,
                });
            }
        }
        if raises.is_empty() {
            self.membership.set_pool_claims(claims);
            return;
        }
        // 1. The raised claims written, and that write acknowledged.
        let mut asked = claims.clone();
        for r in &raises {
            let claim = asked.entry(r.total.binding.clone()).or_default();
            *claim = (*claim).max(r.asked);
            crate::metrics::connect_pool_claim(&app, &r.total.binding, "asked", *claim);
        }
        let number = self.membership.set_pool_claims(asked);
        let acknowledged = self.claims_on_lease(number).await;
        // 2. Every lease under `nodes/`, listed after it.
        // Bounded: a listing that hangs never holds the lowerings back.
        let listed = if acknowledged {
            tokio::time::timeout(self.lease_attempt, self.membership.heartbeats())
                .await
                .ok()
                .and_then(Result::ok)
        } else {
            None
        };
        // This process's own lease, as the listing shows it: a write the
        // lease task acknowledged may be an earlier one of this process it
        // adopted, carrying an older claim. A raise is checked only when
        // the listing shows it.
        let mine = listed.as_ref().and_then(|nodes| {
            nodes.iter().find(|n| {
                n.id == self.node_id
                    && n.lease == Some(NodeState::Live)
                    && n.instance.as_deref() == self.membership.instance()
            })
        });
        let now = now_ms();
        let rank = |nodes: &[String]| nodes.iter().position(|n| *n == self.node_id).unwrap_or(0);
        for r in raises {
            let binding = r.total.binding.clone();
            // Its wait of ten periods is not started again by a refusal:
            // the next ask comes after one period plus one per rank
            // (section 4), whatever the bound it is raised from.
            let track = tracks.entry(binding.clone()).or_default();
            // 3. The claims that count, this node's raised one among them.
            let shown = mine.is_some_and(|n| {
                n.pool_claims
                    .get(&binding)
                    .is_some_and(|claim| *claim >= r.asked)
            });
            let verdict = listed.as_ref().filter(|_| shown).map(|nodes| {
                pool_total::check(
                    nodes
                        .iter()
                        .filter(|n| serves(n, &self.serves))
                        .map(|n| Listed {
                            node: &n.id,
                            counts: pool_total::counts(
                                &NodeLeaseObject {
                                    state: n.lease.unwrap_or(NodeState::Live),
                                    instance: n.instance.clone(),
                                    written_at_ms: n.written_at_ms,
                                },
                                now,
                                &self.lease_config,
                            ),
                            claim: n.pool_claims.get(&binding).copied(),
                        }),
                    r.total.total,
                )
            });
            let outcome = match &verdict {
                Some(Verdict::Confirmed { sum }) if self.node_lease_valid() => {
                    crate::metrics::connect_pool_claims_sum(&app, &binding, *sum);
                    connectors.set_bound(&binding, r.asked);
                    claims.insert(binding.clone(), r.asked.max(connectors.held(&binding)));
                    crate::metrics::connect_pool_claim(&app, &binding, "confirmed", r.asked);
                    tracing::info!(binding = %binding, claim = r.asked, "pool total: raise confirmed");
                    Some("confirmed")
                }
                Some(Verdict::Refused { sum }) => {
                    crate::metrics::connect_pool_claims_sum(&app, &binding, *sum);
                    Some("refused")
                }
                Some(Verdict::Unknown { node }) => {
                    tracing::info!(binding = %binding, node = %node, "pool total: a live node shows no claim yet; no raise passes");
                    Some("unknown")
                }
                // No acknowledgement or no listing: not asked, as far as the
                // count goes; the lease may show the higher claim meanwhile,
                // which only overcounts.
                _ => None,
            };
            if outcome != Some("confirmed") {
                // The old bound kept; the next write shows it again.
                claims.insert(binding.clone(), r.old.max(connectors.held(&binding)));
                let nodes = self.claim_nodes(r.total.front);
                track.backoff = pool_total::retry_periods(rank(&nodes));
            }
            if let Some(outcome) = outcome {
                crate::metrics::connect_pool_raise(&app, &binding, outcome);
            }
        }
        self.membership.set_pool_claims(claims);
    }

    /// Asks the lease task for a write now, and waits until a write
    /// carrying the claims numbered `number` or later was acknowledged
    /// (one lease attempt at most, then twice more).
    async fn claims_on_lease(&self, number: u64) -> bool {
        let mut acked = self.claims_acked.subscribe();
        self.claims_write.notify_one();
        let limit = self.lease_attempt.saturating_mul(3);
        matches!(
            tokio::time::timeout(limit, acked.wait_for(|n| *n >= number)).await,
            Ok(Ok(_))
        )
    }
}
