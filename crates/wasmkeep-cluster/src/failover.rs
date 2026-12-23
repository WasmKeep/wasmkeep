//! Whether a request for an actor another node holds is worth keeping
//! until that node's actors are free, and when to try again meanwhile.
//!
//! A node answers a request for an actor whose holder it cannot reach with
//! a 503 at once. When the holder is dead, the actor is free a lease
//! period plus grace after its last write ([`crate::node_lease::frees`]),
//! and a caller that had been kept until then would simply be served.
//! [`OwnerWatch`] says, from what this node already knows, whether that is
//! the case: the node leases in the heartbeat listing it makes anyway,
//! connections to a peer that failed here, and this node's own fences.
//! [`Waiter`] says when a kept request asks again.
//!
//! Nothing here grants anything. A verdict only chooses between answering
//! now and asking later; every takeover is still decided by
//! [`crate::node_lease::Owners::acquire`] on its own fresh reads, so a
//! wrong verdict costs a refused acquisition or a late answer, never a
//! second owner. Times are this node's clock, in ms, the same clock and
//! skew allowance as [`crate::node_lease::frees`] and
//! [`crate::node_lease::FenceWatch`].

use std::collections::HashMap;

use crate::lease::LeaseConfig;
use crate::membership::NodeInfo;
use crate::node_lease::NodeState;

/// A node's lease object as a listing showed it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Seen<'a> {
    /// The node's id.
    pub id: &'a str,
    /// The lease's state; `None` in a format from before node leases.
    pub state: Option<NodeState>,
    /// The process that wrote it.
    pub instance: Option<&'a str>,
    /// When, on its writer's clock (ms).
    pub written_at_ms: u64,
}

impl<'a> From<&'a NodeInfo> for Seen<'a> {
    fn from(node: &'a NodeInfo) -> Self {
        Self {
            id: &node.id,
            state: node.lease,
            instance: node.instance.as_deref(),
            written_at_ms: node.written_at_ms,
        }
    }
}

/// How a body given to [`OwnerWatch::observe_kept`] was come by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shown {
    /// Read just now.
    Read,
    /// Held as last read, not read just now by this reader (its read
    /// failed, or another reader of the process made the read).
    Kept,
    /// Read just now, but older than a body of that lease already read.
    Older,
}

/// What this node knows about the holder of an actor it cannot serve.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// Nothing says the holder is going away (it renews its lease, or its
    /// object is absent, in an old format or dated ahead of this clock, none
    /// of which ever frees its actors by waiting): answer as without the
    /// wait.
    Forward,
    /// The holder is still live by its heartbeat, but a connection to it
    /// failed here and no write of its lease since proves it alive.
    Suspect,
    /// The holder's lease is `live` but too old to count as live, and the
    /// latest listing showed it unchanged: it stopped renewing. Its actors
    /// are free once a node fences it, not before `free_at_ms`.
    Stale {
        /// Its `written_at` plus ttl and grace.
        free_at_ms: u64,
    },
    /// The holder is `fenced` or `released`: its actors are free once
    /// `free_at_ms` has passed.
    Stopping {
        /// Its `written_at` plus ttl and grace.
        free_at_ms: u64,
        /// `released` (a clean stop), not `fenced`.
        released: bool,
    },
    /// The holder's actors look free now: fenced or released long enough
    /// ago, or just fenced by this node. A hint: the acquisition decides.
    Free,
    /// Another process of the holder's node is live since the request was
    /// kept: what the older process held is free, and what the new one
    /// took since is held by a live node.
    Restarted,
}

#[derive(Debug, Clone)]
struct Node {
    state: Option<NodeState>,
    instance: Option<String>,
    written_at_ms: u64,
    /// Whether the latest listing counted it live: written within the
    /// horizon of that listing, as the membership view decides. Not judged
    /// again as time passes: a node whose listings stall keeps its view,
    /// and takes no peer for dead on its own clock alone.
    in_view: bool,
    /// The latest listing showed a later `written_at` than the one before,
    /// under the same instance: the node writes.
    moved: bool,
    /// When (this clock) a listing first showed another instance than the
    /// one before.
    restarted_at_ms: Option<u64>,
}

/// A connection to a node failed here.
#[derive(Debug, Clone)]
struct Mark {
    instance: String,
    failed_at_ms: u64,
}

/// What this node knows about the other nodes' leases, for [`Verdict`]s.
#[derive(Debug, Clone)]
pub struct OwnerWatch {
    me: String,
    /// A lease's ttl plus grace.
    stale_ms: u64,
    max_skew_ms: u64,
    /// How long after its `written_at` a node still counts as live
    /// ([`crate::membership::is_live`]).
    horizon_ms: u64,
    nodes: HashMap<String, Node>,
    marks: HashMap<String, Mark>,
    /// Processes a listing proved alive after a failed connection, and
    /// until when they are not marked again.
    alive: HashMap<String, (String, u64)>,
    /// Nodes this node's own fence attempt found fenced or not live since
    /// the last listing.
    nudged: Vec<String>,
}

impl OwnerWatch {
    /// For the node `me`, with the lease timing and the heartbeat horizon
    /// of its membership view.
    pub fn new(me: impl Into<String>, config: &LeaseConfig, horizon_ms: u64) -> Self {
        Self {
            me: me.into(),
            stale_ms: config.ttl_ms().saturating_add(config.grace_ms()),
            max_skew_ms: config.max_skew_ms(),
            horizon_ms,
            nodes: HashMap::new(),
            marks: HashMap::new(),
            alive: HashMap::new(),
            nudged: Vec::new(),
        }
    }

    /// One listing of the node leases, at `now_ms`: every object it
    /// showed. A node it does not show is forgotten.
    pub fn observe<'a>(&mut self, listed: impl IntoIterator<Item = Seen<'a>>, now_ms: u64) {
        self.observe_kept(listed, |_| Shown::Read, now_ms);
    }

    /// [`Self::observe`], for bodies some of which were not read just now
    /// ([`Shown`], as `shown` says of each node). A body kept as last read
    /// that is the one the watch holds, or a body older than one the
    /// process already read ([`crate::node_lease::older_than`]), served
    /// late by a replica or a cache, says nothing new about its node: its
    /// entry stays as the last read showed it. It is neither seen again
    /// unchanged (which would make a node that still writes look stale)
    /// nor taken as a change (an older instance would look like a restart,
    /// an older `live` body would undo a fence), and this node's own fence
    /// of it still holds. A kept body that is not the one the watch holds
    /// was read since by another reader of the process, and is taken as
    /// read. A node never seen before is taken as shown; one left out is
    /// forgotten, as before.
    pub fn observe_kept<'a>(
        &mut self,
        listed: impl IntoIterator<Item = Seen<'a>>,
        shown: impl Fn(&str) -> Shown,
        now_ms: u64,
    ) {
        let mut nodes = HashMap::new();
        let mut still_nudged = Vec::new();
        for seen in listed {
            if seen.id == self.me {
                continue;
            }
            let before = self.nodes.get(seen.id);
            let shown = shown(seen.id);
            let keep = match shown {
                Shown::Read => false,
                Shown::Older => true,
                Shown::Kept => before.is_some_and(|b| {
                    b.state == seen.state
                        && b.instance.as_deref() == seen.instance
                        && b.written_at_ms == seen.written_at_ms
                }),
            };
            if keep && let Some(before) = before {
                nodes.insert(seen.id.to_owned(), before.clone());
                if self.nudged.iter().any(|n| n == seen.id) {
                    still_nudged.push(seen.id.to_owned());
                }
                continue;
            }
            let same_process = before.is_some_and(|b| b.instance.as_deref() == seen.instance);
            let restarted_at_ms = match before {
                Some(b) if same_process => b.restarted_at_ms,
                Some(_) => Some(now_ms),
                None => None,
            };
            // A `live` body this watch never saw, which nothing read just
            // now: no proof that its node stopped writing, so in view (the
            // node's own reads judge it). A stopped one takes its date.
            let unproven =
                before.is_none() && shown != Shown::Read && seen.state == Some(NodeState::Live);
            nodes.insert(
                seen.id.to_owned(),
                Node {
                    state: seen.state,
                    instance: seen.instance.map(str::to_owned),
                    written_at_ms: seen.written_at_ms,
                    in_view: unproven
                        || now_ms.saturating_sub(seen.written_at_ms) <= self.horizon_ms,
                    moved: same_process
                        && before.is_some_and(|b| seen.written_at_ms > b.written_at_ms),
                    restarted_at_ms,
                },
            );
        }
        self.nodes = nodes;
        // A listing replaces what a fence attempt said, except for the
        // nodes it did not read just now.
        self.nudged = still_nudged;
        let (nodes, alive) = (&self.nodes, &mut self.alive);
        let (skew, horizon) = (self.max_skew_ms, self.horizon_ms);
        self.marks.retain(|id, mark| {
            let Some(node) = nodes.get(id) else {
                return false;
            };
            if node.state != Some(NodeState::Live)
                || node.instance.as_deref() != Some(mark.instance.as_str())
            {
                return false;
            }
            // Written after the failure, whatever the two clocks' skew
            // (each within the allowance of true time, so up to twice it
            // apart): the process is alive, only not reachable from here.
            // A write that landed before the failure and was first listed
            // after it does not pass.
            if node.written_at_ms > mark.failed_at_ms.saturating_add(skew.saturating_mul(2)) {
                alive.insert(
                    id.clone(),
                    (mark.instance.clone(), now_ms.saturating_add(horizon)),
                );
                return false;
            }
            true
        });
        self.alive.retain(|_, (_, until)| now_ms < *until);
    }

    /// A connection to `node` could not be opened at `now_ms`. Kept as a
    /// mark against the process last listed for it, until a listing shows
    /// a lease write later than this failure; nothing for a process such a
    /// listing proved alive within the last horizon, so a node that is
    /// alive but out of reach from here is not suspected over and over.
    pub fn connect_failed(&mut self, node: &str, now_ms: u64) {
        let Some(n) = self.nodes.get(node) else {
            return;
        };
        let (Some(NodeState::Live), Some(instance)) = (n.state, &n.instance) else {
            return;
        };
        if self
            .alive
            .get(node)
            .is_some_and(|(i, until)| i == instance && now_ms < *until)
        {
            return;
        }
        // The first failure counts: later ones must not push back the
        // write that would prove the process alive.
        if self
            .marks
            .get(node)
            .is_some_and(|m| &m.instance == instance)
        {
            return;
        }
        self.marks.insert(
            node.to_owned(),
            Mark {
                instance: instance.clone(),
                failed_at_ms: now_ms,
            },
        );
    }

    /// This node's fence attempt found `node` fenced, or not live: its
    /// actors may be free before the next listing says so.
    pub fn nudge(&mut self, node: &str) {
        if !self.nudged.iter().any(|n| n == node) {
            self.nudged.push(node.to_owned());
        }
    }

    /// What is known about `node` at `now_ms`. `held_since_ms`: since when
    /// the asking request has been kept (`None` for one just arrived); a
    /// restart of the node since then frees what its older process held.
    pub fn verdict(&self, node: &str, now_ms: u64, held_since_ms: Option<u64>) -> Verdict {
        if node == self.me {
            return Verdict::Forward;
        }
        // This node's own fence attempt: a hint while the node looks live
        // (or is not known); a stopped node is judged by its date.
        if self.nudged.iter().any(|n| n == node)
            && self
                .nodes
                .get(node)
                .is_none_or(|n| n.state == Some(NodeState::Live))
        {
            return Verdict::Free;
        }
        let Some(n) = self.nodes.get(node) else {
            return Verdict::Forward;
        };
        let Some(state) = n.state else {
            return Verdict::Forward;
        };
        // Dated ahead of this clock: it never goes stale here, and waiting
        // for that date serves nobody.
        if n.written_at_ms > now_ms.saturating_add(self.max_skew_ms) {
            return Verdict::Forward;
        }
        let free_at_ms = n.written_at_ms.saturating_add(self.stale_ms);
        match state {
            NodeState::Fenced | NodeState::Released if now_ms > free_at_ms => Verdict::Free,
            NodeState::Fenced | NodeState::Released => Verdict::Stopping {
                free_at_ms,
                released: state == NodeState::Released,
            },
            NodeState::Live => {
                if let (Some(since), Some(restarted)) = (held_since_ms, n.restarted_at_ms)
                    && restarted >= since
                {
                    return Verdict::Restarted;
                }
                if n.in_view {
                    let marked = self
                        .marks
                        .get(node)
                        .is_some_and(|m| Some(m.instance.as_str()) == n.instance.as_deref());
                    if marked {
                        Verdict::Suspect
                    } else {
                        Verdict::Forward
                    }
                } else if n.moved {
                    // Late or skewed here, but writing.
                    Verdict::Forward
                } else {
                    Verdict::Stale { free_at_ms }
                }
            }
        }
    }
}

/// What a kept request does next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// Ask for the actor again now.
    Try,
    /// The holder is alive: answer as without the wait.
    Leave,
    /// The deadline passed.
    Expire,
    /// Nothing until `until_ms`, or until the evidence changes (a listing,
    /// a fence), whichever comes first.
    Wait {
        /// When to look again at the latest.
        until_ms: u64,
    },
}

/// One kept request: when it asks again, and when it gives up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Waiter {
    held_since_ms: u64,
    deadline_ms: u64,
    last_try_ms: u64,
    /// Since when the verdict has been [`Verdict::Free`] or
    /// [`Verdict::Restarted`] without a break.
    free_since_ms: Option<u64>,
    /// A try was made since the holder's node restarted.
    tried_restarted: bool,
    retry_ms: u64,
    jitter_ms: u64,
}

impl Waiter {
    /// Keeps a request that was just refused because another node holds
    /// its actor, if waiting can serve it: the holder is suspected, stale
    /// or stopping, and `deadline_ms` reaches the moment its actors can be
    /// free. `retry_ms`: the least time between two tries. `jitter_ms`: how
    /// long after the actor looks free the first try waits, so that the
    /// requests kept for one node's actors do not all ask at one instant.
    pub fn admit(
        verdict: Verdict,
        now_ms: u64,
        deadline_ms: u64,
        retry_ms: u64,
        jitter_ms: u64,
    ) -> Option<Self> {
        let reachable = match verdict {
            Verdict::Suspect => now_ms < deadline_ms,
            Verdict::Stale { free_at_ms } | Verdict::Stopping { free_at_ms, .. } => {
                free_at_ms < deadline_ms
            }
            Verdict::Forward | Verdict::Free | Verdict::Restarted => false,
        };
        reachable.then_some(Self {
            held_since_ms: now_ms,
            deadline_ms,
            last_try_ms: now_ms,
            free_since_ms: None,
            tried_restarted: false,
            retry_ms,
            jitter_ms,
        })
    }

    /// Since when the request has been kept.
    pub fn held_since_ms(&self) -> u64 {
        self.held_since_ms
    }

    /// When the wait ends, whatever its tries do.
    pub fn deadline_ms(&self) -> u64 {
        self.deadline_ms
    }

    /// A try ended at `now_ms` with the same holder still named.
    pub fn refused(&mut self, now_ms: u64) {
        self.last_try_ms = now_ms;
    }

    /// What to do at `now_ms`, given the holder's verdict now.
    ///
    /// A suspected holder, or one that stopped cleanly, is asked about
    /// every `retry_ms`: its record may be released any moment. A stale
    /// one is not asked about at all: nothing can free its actors before a
    /// fence, which a listing or this node's own attempt reports. A fenced
    /// one is asked about once its date has passed. After a restart of the
    /// holder's node the actor is asked for once: still refused, the new
    /// process holds it, and it is alive.
    pub fn step(&mut self, verdict: Verdict, now_ms: u64) -> Step {
        if now_ms >= self.deadline_ms {
            return Step::Expire;
        }
        if !matches!(verdict, Verdict::Free | Verdict::Restarted) {
            self.free_since_ms = None;
        }
        let due_ms = match verdict {
            Verdict::Forward => return Step::Leave,
            Verdict::Stale { .. } => {
                return Step::Wait {
                    until_ms: self.deadline_ms,
                };
            }
            Verdict::Stopping {
                free_at_ms,
                released: false,
            } => {
                return Step::Wait {
                    until_ms: free_at_ms.saturating_add(1).min(self.deadline_ms),
                };
            }
            Verdict::Suspect | Verdict::Stopping { released: true, .. } => {
                self.last_try_ms.saturating_add(self.retry_ms)
            }
            Verdict::Restarted if self.tried_restarted => return Step::Leave,
            Verdict::Free | Verdict::Restarted => {
                let since = *self.free_since_ms.get_or_insert(now_ms);
                self.last_try_ms
                    .saturating_add(self.retry_ms)
                    .max(since.saturating_add(self.jitter_ms))
            }
        };
        if now_ms >= due_ms {
            self.last_try_ms = now_ms;
            self.tried_restarted = verdict == Verdict::Restarted;
            Step::Try
        } else {
            Step::Wait {
                until_ms: due_ms.min(self.deadline_ms),
            }
        }
    }
}

#[cfg(test)]
mod tests;
