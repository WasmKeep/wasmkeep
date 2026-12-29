//! The pass that stamps sleeping actors ([ADR 0068], sections 4 and 5): an actor whose record
//! does not say that its history ends where it does is provisional until somebody wakes it.
//! No backup is certain of it meanwhile, for months if nobody calls. So the app's collecting
//! node takes each such actor once, restores its history as a wake does, and has the release
//! say that this is the history. It runs no guest code and sends nothing of its own.
//!
//! **Which.** A round every half hour looks at the app's ownership records, the oldest first,
//! at each version of one once. Most say it by themselves: the hold that released wrote its
//! own generation as the stamp. For the others it lists the history, and asks what a reader
//! asks ([`crate::replica::history::standing`]).
//!
//! **One at a time**, off the compaction's slots, at most [`TAKEN`] a round, and nobody is
//! evicted for it. An event that comes meanwhile goes on with what was restored.
//!
//! **A record that names a node.** One that lives is left alone. One that is gone is taken
//! over as an event would, by the same proof that its lease is over: that is the usual case,
//! a hold that only read and died.
//!
//! **Left alone, and counted**: a record that points at a witness, by a tail or by naming one
//! (`witness`). The next wake fetches those writes. A history that no restore can open is
//! `stuck`, and is tried again a day later. An actor with a long name, which its key gives
//! only as a hash, is not found: its next wake stamps it.
//!
//! What it knows is in memory. After a restart it looks at every record once more.
//!
//! [ADR 0068]: ../../../../docs/adr/0068-which-history-is-an-actors.md

use std::collections::HashMap;

use futures_util::StreamExt as _;
use object_store::ObjectMeta;
use object_store::path::Path;
use wasmkeep_cluster::object_store::written_key;
use wasmkeep_cluster::recorded_head::Position;
use wasmkeep_cluster::replication::{Listing, plan_restore};
use wasmkeep_cluster::state_root::Family;

use super::compaction::address_of;
use super::idle_sweep::{LIST_ATTEMPTS, MARGIN_MS, PERIOD_MS, SKIP_MAX, Stopped, stream_listing};
use super::resealing::Take;
use super::*;
use crate::cluster::RECORD_CHANGED;
use crate::replica::history::standing::{self, Gate, Standing};

/// Records looked at in a round, and actors taken in one: as the sweep of idle histories.
const LOOKED_AT: usize = 1_000;
const TAKEN: usize = 500;
/// Records read at once.
const READS: usize = 4;
/// How long the round waits for one actor's job.
const JOB_WAIT: Duration = Duration::from_secs(120);
/// How many in a row may fail: then the bucket does, and the next round goes on.
const FAILED: usize = 3;
/// When what is stuck is tried again. And a record that names the head by an older stamp is
/// looked at once more: what a hold after that stamp sent may have landed.
const NEXT_DAY_MS: u64 = 24 * 60 * 60 * 1_000;

/// What is known of a version of an actor's record.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Known {
    /// It says what the history is, for good, or there is none.
    Certain,
    /// It says so as of this time (this node's clock).
    Named(u64),
    /// This process of this node has the actor.
    Held(String, String),
    /// It points at a witness.
    Witness,
    /// No restore opens the history, as of this time.
    Stuck(u64),
}

/// The pass of one app on one node.
#[derive(Debug, Default)]
pub(crate) struct Proving {
    /// By the record's key: its ETag, and what that version is known for.
    known: HashMap<String, (String, Known)>,
}

/// A record that a round may look at.
struct Candidate {
    order: (std::time::SystemTime, String),
    address: ActorAddress,
    etag: String,
    /// When another version of the record was found stuck, if within the day.
    stuck: Option<u64>,
}

/// What one look at a record says.
enum Look {
    Known(Known),
    /// Provisional: taken like this.
    Provisional(Take),
    /// Not this time.
    Later,
}

/// What came of one actor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Proved {
    /// Its release says it, or the event that came meanwhile goes on with it.
    Stamped,
    /// Its record changed, or somebody else has it, or it is in use here.
    Elsewhere,
    /// This node takes nobody more now.
    Later(&'static str),
    /// No restore opens it.
    Stuck(String),
    /// Not this time.
    Failed(String),
}

impl Proved {
    /// `outcome` of `wasmkeep_proved_actors_total`.
    const fn label(&self) -> &'static str {
        match self {
            Self::Stamped => "stamped",
            Self::Elsewhere => "elsewhere",
            Self::Later(_) => "later",
            Self::Stuck(_) => "stuck",
            Self::Failed(_) => "failed",
        }
    }
}

impl ActorState {
    /// Takes the actor, restores its history, and has the release say that this is it.
    async fn prove(&mut self, take: Take, arms: bool) -> Proved {
        let Some(cluster) = self.cluster.clone() else {
            return Proved::Failed("not in a cluster".into());
        };
        // Woken since: that hold says it.
        if self.held.is_some() || self.live.is_some() {
            return Proved::Elsewhere;
        }
        self.owner_hint = None;
        let (listed, origin) = match &take {
            Take::Held => return Proved::Elsewhere,
            Take::Listed {
                version,
                idle_since_ms,
            } => (
                Some((version.as_str(), *idle_since_ms)),
                Some(*idle_since_ms),
            ),
            Take::Woken { idle_since_ms } => (None, *idle_since_ms),
        };
        match self.ensure_owner_with(listed, false).await {
            Ok(()) => {}
            Err(OwnershipError::Refused(why)) if why == RECORD_CHANGED => return Proved::Elsewhere,
            Err(OwnershipError::NotOwner { .. }) => return Proved::Elsewhere,
            Err(OwnershipError::Elsewhere { .. }) => return Proved::Later("a drain or a move"),
            Err(OwnershipError::Broken(why)) => return Proved::Stuck(why),
            Err(OwnershipError::Unavailable(why) | OwnershipError::Refused(why)) => {
                return Proved::Failed(why);
            }
        }
        // This node holds the actor now: no other node's timer has its alarm.
        if arms && let Ok((_, _, Some(at))) = self.delete_marks().await {
            self.alarms.set_if_earlier(self.address.clone(), at);
        }
        let Some(held) = self.held.as_ref() else {
            return Proved::Failed("the actor was let go meanwhile".into());
        };
        let proven = held.lease().view().prove();
        // Last: none of this is a use of the actor.
        if let Some(origin) = origin {
            held.lease().keep_idle_since(origin);
            cluster.note_judged(&self.address);
        }
        if proven {
            Proved::Stamped
        } else {
            Proved::Failed("the hold ended meanwhile, or found no history".into())
        }
    }
}

impl Proving {
    /// One round. `now`: this node's clock; `arms`: this node delivers alarms.
    pub(super) async fn round(
        &mut self,
        inner: &Arc<ServiceInner>,
        cluster: &Arc<Cluster>,
        now: u64,
        arms: bool,
    ) {
        let gate = match cluster.history_by_record().await {
            Ok(true) => Gate::of(&cluster.store, cluster.state_root()).await,
            _ => return,
        };
        if !matches!(gate, Gate::Open { .. }) {
            return;
        }
        let Some(mut candidates) = self.candidates(inner, cluster, now).await else {
            return;
        };
        candidates.sort_by(|a, b| a.order.cmp(&b.order));
        let mut waiting = candidates.len();
        candidates.truncate(LOOKED_AT);
        let mut provisional = Vec::new();
        {
            let gate = &gate;
            let mut looks = futures_util::stream::iter(candidates)
                .map(|c| async move {
                    let look = look(cluster, gate, &c.address, now).await;
                    (c, look)
                })
                .buffered(READS);
            while let Some((c, look)) = looks.next().await {
                match look {
                    Look::Known(known) => {
                        waiting -= 1;
                        self.remember(cluster, &c, known);
                    }
                    // As it was, or not better: its record alone is another.
                    Look::Provisional(_) if let Some(at) = c.stuck => {
                        waiting -= 1;
                        self.remember(cluster, &c, Known::Stuck(at));
                    }
                    Look::Provisional(take) => provisional.push((c, take)),
                    Look::Later => {}
                }
            }
        }
        self.show(cluster, waiting);
        let mut failed = 0;
        for (c, take) in provisional.into_iter().take(TAKEN) {
            if failed == FAILED
                || !goes_on(inner, cluster)
                || cluster.history_by_record().await != Ok(true)
            {
                break;
            }
            let done = one(inner, cluster, &c.address, take, arms).await;
            crate::metrics::proved(cluster.sealing().labels(), done.label());
            tracing::debug!(app = %crate::logging::app(&c.address), actor = %crate::logging::actor(&c.address), ?done, "a sleeping actor's history");
            failed = match &done {
                Proved::Failed(_) => failed + 1,
                _ => 0,
            };
            match done {
                // Its record is another now: the next round looks at it once more.
                Proved::Stamped | Proved::Elsewhere => waiting -= 1,
                Proved::Later(_) => {}
                Proved::Failed(why) => {
                    tracing::warn!(app = %crate::logging::app(&c.address), actor = %crate::logging::actor(&c.address), why = %crate::logging::text(&why), "a sleeping actor's history could not be proven now; the next round tries again");
                }
                Proved::Stuck(why) => {
                    tracing::warn!(app = %crate::logging::app(&c.address), actor = %crate::logging::actor(&c.address), why = %crate::logging::text(&why), "a sleeping actor's history cannot be opened; it is tried again in a day, or when somebody calls the actor");
                    waiting -= 1;
                    self.remember(cluster, &c, Known::Stuck(now));
                }
            }
            self.show(cluster, waiting);
        }
        self.show(cluster, waiting);
    }

    /// The records that nothing is known of, or not enough. `None`: they were not listed.
    async fn candidates(
        &mut self,
        inner: &ServiceInner,
        cluster: &Cluster,
        now: u64,
    ) -> Option<Vec<Candidate>> {
        let owners = cluster.state_root().bucket_key(Family::Owners, "");
        let prefix = Path::from(cluster.state_root().prefix());
        let prefix = match prefix.as_ref() {
            "" => String::new(),
            some => format!("{some}/"),
        };
        for _ in 0..LIST_ATTEMPTS {
            let (mut found, mut still) = (Vec::new(), HashMap::new());
            let listed = stream_listing(cluster, &owners, |meta: ObjectMeta| {
                let Some(key) = written_key(&prefix, &meta.location) else {
                    return;
                };
                let etag = meta.e_tag.clone().unwrap_or_default();
                let before = self.known.get(&key);
                let within = |at: &u64| now < at.saturating_add(NEXT_DAY_MS);
                if let Some((of, known)) = before.filter(|(of, _)| *of == etag) {
                    let settled = match known {
                        Known::Certain | Known::Witness => true,
                        Known::Held(node, instance) => cluster.may_live(node, instance),
                        Known::Named(at) | Known::Stuck(at) => within(at),
                    };
                    if settled {
                        still.insert(key, (of.clone(), known.clone()));
                        return;
                    }
                }
                let modified = u64::try_from(meta.last_modified.timestamp_millis());
                if modified.unwrap_or(u64::MAX).saturating_add(MARGIN_MS) >= now {
                    return;
                }
                let stuck = match before {
                    Some((_, Known::Stuck(at))) if within(at) => Some(*at),
                    _ => None,
                };
                if let Some(address) = address_of(inner, cluster, &key) {
                    found.push(Candidate {
                        order: (meta.last_modified.into(), key),
                        address,
                        etag,
                        stuck,
                    });
                }
            })
            .await;
            match listed {
                Ok(()) => {
                    self.known = still;
                    return Some(found);
                }
                Err(Stopped::Stalled) => {}
                Err(Stopped::Failed) => return None,
            }
        }
        None
    }

    fn remember(&mut self, cluster: &Cluster, c: &Candidate, known: Known) {
        // Without an ETag a later version could not be told.
        if !c.etag.is_empty() && self.known.len() < SKIP_MAX {
            let key = cluster.owner_key(&c.address).into();
            self.known.insert(key, (c.etag.clone(), known));
        }
    }

    /// The gauge, as of now.
    fn show(&self, cluster: &Cluster, waiting: usize) {
        let count = |is: fn(&Known) -> bool| self.known.values().filter(|(_, k)| is(k)).count();
        let labels = cluster.sealing().labels();
        for (state, n) in [
            ("waiting", waiting),
            ("witness", count(|k| matches!(k, Known::Witness))),
            ("stuck", count(|k| matches!(k, Known::Stuck(_)))),
        ] {
            crate::metrics::unproven_actors(labels, state, n as u64);
        }
    }
}

/// Whether this node may take one more: its lease is in no doubt, and nothing else goes first.
fn goes_on(inner: &ServiceInner, cluster: &Cluster) -> bool {
    let behind = &inner.deploy_behind;
    cluster.lease_valid_now()
        && cluster.sweeps_idle()
        && cluster.app_refusal().is_none()
        && !cluster.draining()
        && !behind.load(std::sync::atomic::Ordering::Acquire)
        && !inner.mailboxes.is_closed()
}

async fn look(cluster: &Cluster, gate: &Gate, address: &ActorAddress, now: u64) -> Look {
    let limit = cluster.lease_attempt;
    let read = tokio::time::timeout(limit, cluster.owner_record_listed(address)).await;
    let (listed, record) = match read {
        Ok(Ok(Some((listed, Some(record))))) => (listed, record),
        // Removed, or being removed: it ends with the record.
        Ok(Ok(_)) => return Look::Known(Known::Certain),
        Ok(Err(_)) | Err(_) => return Look::Later,
    };
    if record.carries() {
        return Look::Known(Known::Witness);
    }
    if let Some((node, instance)) = &record.holder {
        if cluster.may_live(node, instance) {
            return Look::Known(Known::Held(node.clone(), instance.clone()));
        }
    } else if record.recorded.as_ref().is_some_and(|recorded| {
        recorded.set_at == record.generation && recorded.head != Position::Unknown
    }) {
        // The last hold took the history as it says, and nobody had the actor since.
        return Look::Known(Known::Certain);
    }
    let owner = cluster.location(&cluster.owner_key(address));
    let prefix = format!("{}/", cluster.history_key(address));
    let list = || async {
        let listed = crate::replica::list_listed(&cluster.store, &prefix, Some(limit)).await?;
        Ok::<_, crate::replica::ReplicaError>(listed.into_iter().collect())
    };
    let Ok(looked) = standing::look(&cluster.store, &owner, gate, list).await else {
        return Look::Later;
    };
    let listing = Listing::from_keys(looked.objects.keys().map(String::as_str));
    if listing.segments.is_empty() && listing.snapshots.is_empty() {
        return Look::Known(Known::Certain);
    }
    // One that no plan is made of is for the restore to say.
    let certified = plan_restore(&listing)
        .is_ok_and(|plan| looked.standing(plan.head()) == Standing::Certified);
    if certified {
        let old = listed.modified_ms.saturating_add(NEXT_DAY_MS) < now;
        return Look::Known(if old {
            Known::Certain
        } else {
            Known::Named(now)
        });
    }
    let idle_since_ms = listed.idle_origin_ms();
    Look::Provisional(if record.holder.is_some() {
        Take::Woken {
            idle_since_ms: Some(idle_since_ms),
        }
    } else {
        Take::Listed {
            version: listed.version,
            idle_since_ms,
        }
    })
}

/// One actor's job, in its mailbox, and then it is let go.
async fn one(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    address: &ActorAddress,
    take: Take,
    arms: bool,
) -> Proved {
    if removal::in_use_here(inner, cluster, address) {
        return Proved::Elsewhere;
    }
    // Nobody is evicted for it.
    let share = inner.mailboxes.resident_share();
    let room = |used: usize, most: usize| used + removal::ROOM_KEPT <= most;
    if !(room(share.residents, share.cap) && room(share.process, share.limit)) {
        return Proved::Later("no room on this node");
    }
    // An actor of a class that is not deployed gets a state for this alone, and no alarm of
    // it rings here.
    let deployed = read(&inner.classes).contains_key(address.class());
    let _codeless = (!deployed).then(|| inner.codeless.admit(address));
    let arms = arms && deployed;
    let job =
        inner
            .mailboxes
            .submit_wait(address, ADMISSION_WAIT, move |state: &mut ActorState| {
                Box::pin(state.prove(take, arms))
            });
    let done = match tokio::time::timeout(JOB_WAIT, job).await {
        Ok(Ok(done)) => done,
        Ok(Err(e)) => Proved::Failed(e.to_string()),
        Err(_) => Proved::Later("it takes longer than a round waits"),
    };
    // An event that waits goes on with the hold, and one that came before has its own. A
    // take that was refused leaves nothing either: the next round would find it in use.
    let woken = done == Proved::Elsewhere && cluster.holds_here(address);
    if !woken && inner.mailboxes.waiting(address) == 0 {
        inner.mailboxes.hibernate(address);
    }
    done
}

/// Runs a round every half hour, on the app's collecting node, until the service stops.
pub(super) async fn proving_loop(
    service: std::sync::Weak<ServiceInner>,
    cluster: std::sync::Weak<Cluster>,
    arms: bool,
) {
    let random = std::collections::hash_map::RandomState::new();
    let mut turn = 0_u64;
    loop {
        use std::hash::BuildHasher as _;
        turn += 1;
        let spread = random.hash_one(turn) % (PERIOD_MS / 5 + 1);
        tokio::time::sleep(Duration::from_millis(PERIOD_MS * 9 / 10 + spread)).await;
        let (Some(inner), Some(cluster)) = (service.upgrade(), cluster.upgrade()) else {
            return;
        };
        if inner.mailboxes.is_closed() {
            return;
        }
        if goes_on(&inner, &cluster) {
            let mut proving = cluster.proving.lock().await;
            proving.round(&inner, &cluster, now_ms(), arms).await;
        } else if !cluster.sweeps_idle() {
            // Another node's now: it counts them.
            let mut proving = cluster.proving.lock().await;
            *proving = Proving::default();
            proving.show(&cluster, 0);
        }
    }
}
