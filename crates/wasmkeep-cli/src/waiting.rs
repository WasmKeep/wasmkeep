//! What an operator is told of an actor whose last acknowledged writes may be on
//! a node that is gone (ADR 0046): the same words in `actor where`, in `cluster
//! verify` and in `actor accept-loss`. From the actor's ownership record, and
//! the lease of the node it names, which these commands read already.

use serde_json::{Value, json};
use wasmkeep_cluster::membership::NodeInfo;
use wasmkeep_cluster::node_lease::{NodeLeaseObject, NodeState, OwnerRecord};
use wasmkeep_cluster::takeover::Awaited;

/// What a node's lease said when it was read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Heard {
    /// The node is live.
    Live {
        /// Whether the version it says it runs brings such writes into the
        /// bucket by itself (0.19.1); `false` if it does not say.
        by_itself: bool,
    },
    /// It is live, with another store than the one the actor waits for: it came
    /// back without its data directory, or with an older copy of it.
    Replaced {
        /// The store the actor waits for is set aside there as an older copy.
        older: bool,
    },
    /// It is not. When it last wrote its lease (Unix ms), if the lease says:
    /// one that a fence wrote has the fence's date.
    Gone {
        /// That date.
        written_at_ms: u64,
        /// Whether another node, or an operator, fenced it.
        fenced: bool,
    },
    /// It has no lease in the bucket.
    Absent,
    /// The lease was not read: refused, or not a lease.
    Unknown,
}

impl Heard {
    /// What `body`, the object at the node's key, says at `now_ms` of the store
    /// that `awaited` names; a lease a heartbeat
    /// horizon old is not live.
    pub fn of(body: Option<&[u8]>, awaited: &Awaited, now_ms: u64) -> Self {
        let Some(body) = body else {
            return Self::Absent;
        };
        let Some(lease) = NodeLeaseObject::decode(body) else {
            return Self::Unknown;
        };
        if is_live(&lease, now_ms) {
            let node = NodeInfo::decode(body);
            let store = node.as_ref().and_then(|node| node.witness_store);
            return match store {
                Some(store) if store.0 != awaited.store.0 => Self::Replaced {
                    older: node.is_some_and(|node| {
                        let older = &node.witness_says.older;
                        older.iter().any(|id| id.0 == awaited.store.0)
                    }),
                },
                _ => Self::Live {
                    by_itself: node.is_some_and(|node| brings_home(&node.version)),
                },
            };
        }
        Self::Gone {
            written_at_ms: lease.written_at_ms,
            fenced: lease.state == NodeState::Fenced,
        }
    }
}

/// Whether a node of `version` brings the writes that only its witness store
/// has into the bucket without a call for the actor: from 0.19.1.
fn brings_home(version: &str) -> bool {
    let mut parts = version
        .split(['.', '-', '+'])
        .map_while(|part| part.parse::<u64>().ok());
    let mut next = || parts.next().unwrap_or(0);
    (next(), next(), next()) >= (0, 19, 1)
}

/// What an operator is told of a node that set witness stores aside as older
/// copies of its disk; `None` if it has none.
pub fn older_stores(node: &NodeInfo) -> Option<String> {
    let folders: Vec<String> = node
        .witness_says
        .older
        .iter()
        .map(|id| {
            format!(
                "witness-older-{}",
                wasmkeep_cluster::witness::beat::hex(*id)
            )
        })
        .collect();
    (!folders.is_empty()).then(|| {
        format!(
            "{} was started from an older copy of its disk. Its witness store was set aside in its \
             data directory ({}) and answers nothing: actors whose last writes only the right disk \
             has answer 503. `wasmkeep cluster verify` names them. Put the right data directory \
             back, or accept the loss; then remove the folder",
            node.id,
            folders.join(", ")
        )
    })
}

/// Whether a node whose lease says `lease` is live at `now_ms`.
pub fn is_live(lease: &NodeLeaseObject, now_ms: u64) -> bool {
    let horizon_ms = wasmkeep_server::heartbeat_horizon_ms(
        wasmkeep_server::DEFAULT_HEARTBEAT,
        &wasmkeep_server::LeaseConfig::default_safe(),
    );
    lease.state == NodeState::Live && now_ms.saturating_sub(lease.written_at_ms) <= horizon_ms
}

/// Whether the process that `record` names is live by `body`, the object at its
/// node's key. `false` for a record that names nobody.
pub fn holder_live(record: &OwnerRecord, body: Option<&[u8]>, now_ms: u64) -> bool {
    let (Some((_, instance)), Some(lease)) =
        (&record.holder, body.and_then(NodeLeaseObject::decode))
    else {
        return false;
    };
    lease.instance.as_deref() == Some(instance) && is_live(&lease, now_ms)
}

/// An actor that waits for a witness.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Waiting {
    /// `TENANT/APP`.
    pub app: String,
    /// `CLASS/NAME`.
    pub actor: String,
    /// The witness, its store and the generation whose writes it may have.
    pub awaited: Awaited,
    /// What is known of the witness's node.
    pub witness: Heard,
}

/// `ms` as a person says it.
pub fn ago(ms: u64) -> String {
    match ms / 1_000 {
        s @ 0..=119 => format!("{s} s ago"),
        s @ 120..=7_199 => format!("{} min ago", s / 60),
        s @ 7_200..=172_799 => format!("{} h ago", s / 3_600),
        s => format!("{} days ago", s / 86_400),
    }
}

/// The id of a witness's store, in hex.
pub fn store_id(awaited: &Awaited) -> String {
    awaited.store.0.iter().map(|b| format!("{b:02x}")).collect()
}

impl Waiting {
    /// Whether nothing but an operator ends the wait: the witness's node is gone,
    /// or came back without the store. `None` if its lease was not read.
    pub fn down(&self) -> Option<bool> {
        match self.witness {
            Heard::Live { .. } => Some(false),
            Heard::Replaced { .. } | Heard::Gone { .. } | Heard::Absent => Some(true),
            Heard::Unknown => None,
        }
    }

    /// Whether the witness, which is live, brings the writes into the bucket
    /// without a request for the actor: not if it runs an older version, nor
    /// for a name so long that the keys hold a digest of it.
    pub fn comes_home(&self) -> bool {
        let named = || {
            let name = self.actor.split_once('/').map_or("", |(_, name)| name);
            wasmkeep_storage::decode_segment(&wasmkeep_storage::encode_segment(name)).is_some()
        };
        self.witness == Heard::Live { by_itself: true } && named()
    }

    /// Why, for whom, since when, and what ends it.
    pub fn text(&self, now_ms: u64, bucket: &str) -> String {
        let node = self.awaited.node.as_str();
        let heard = match &self.witness {
            Heard::Live { .. } => {
                let ends = if self.comes_home() {
                    format!(
                        "and brings them into the bucket by itself: about a minute after the \
                         actor's own node was given up, some minutes if there are many. If the \
                         actor is still named after 15 minutes, look at \
                         wasmkeep_witness_owed_oldest_seconds and at the log of {node}. A request \
                         for the actor does it at once"
                    )
                } else {
                    "but does not bring them into the bucket by itself (it runs a version before \
                     0.19.1, or the actor's name is too long): send the actor one request"
                        .to_owned()
                };
                return format!(
                    "{} waits for its witness {node}: the last writes acknowledged before its own \
                     node stopped may be on {node}'s disk only. {node} is live, {ends}. Keep its \
                     data directory until the actor is no longer named here",
                    self.actor
                );
            }
            Heard::Replaced { older: true } => format!(
                "{node} is live, but was started from an older copy of its disk, which does not \
                 have them: that store is set aside on it"
            ),
            Heard::Replaced { older: false } => format!(
                "{node} is live, with another witness store: it started without its old data \
                 directory"
            ),
            Heard::Gone {
                written_at_ms,
                fenced,
            } => format!(
                "{node} is gone: its lease was {} {}",
                if *fenced { "fenced" } else { "last written" },
                ago(now_ms.saturating_sub(*written_at_ms))
            ),
            Heard::Absent => format!("{node} has no lease in the bucket"),
            Heard::Unknown => format!("the lease of {node} was not read"),
        };
        format!(
            "{} waits for its witness {node}: the last writes acknowledged before its own node \
             stopped may be on {node} only, and the actor answers 503 until {node} says. {heard}. \
             Start {node} with that data directory; or, if it is lost, give those writes up: \
             wasmkeep actor accept-loss --app {} {} --bucket {bucket}",
            self.actor, self.app, self.actor
        )
    }

    /// For scripts.
    pub fn to_json(&self) -> Value {
        let (live, written) = match &self.witness {
            Heard::Live { .. } | Heard::Replaced { .. } => (Some(true), None),
            Heard::Gone { written_at_ms, .. } => (Some(false), Some(*written_at_ms)),
            Heard::Absent => (Some(false), None),
            Heard::Unknown => (None, None),
        };
        json!({
            "app": self.app,
            "actor": self.actor,
            "witness": self.awaited.node.as_str(),
            "store": store_id(&self.awaited),
            "generation": self.awaited.generation,
            "witness_live": live,
            "comes_home": self.comes_home(),
            "witness_store_replaced": matches!(self.witness, Heard::Replaced { .. }),
            "witness_store_older_copy": self.witness == Heard::Replaced { older: true },
            "witness_lease_written_ms": written,
        })
    }
}
