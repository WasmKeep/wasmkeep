//! Writes that a dead owner owes come home
//! ([ADR 0046](../../../../docs/adr/0046-a-write-acknowledged-once-another-node-holds-it.md),
//! amendment of 2026-12-25).
//!
//! A write of a `peer-held` class can be on its witness alone when the owner
//! goes: killed, or stopped while the bucket was slow. The next takeover of
//! the actor uploads it, but only an event started one, so the writes of an
//! actor nobody called stayed on one disk.
//!
//! The node with the store starts that takeover itself: for each tenure
//! that holds bytes, about which nobody called for a while
//! ([`ClusterConfig::witness_owed_after`]), and whose actor's ownership
//! record points at this store for it while no live node holds the actor. It
//! takes the actor as an operator's move here would, then lets it go. It
//! decides nothing: the acquisition is the ordinary conditional one, so of two
//! takers one wins, and the read order of the takeover is as ever. A record
//! that points at no store (the writes landed, or their loss was accepted)
//! starts nothing.
//!
//! [`ClusterConfig::witness_owed_after`]: crate::cluster::ClusterConfig::witness_owed_after

use std::collections::HashMap;
use std::sync::Weak;

use futures_util::StreamExt as _;
use tokio::time::Instant;
use wasmkeep_cluster::takeover::owed_to;

use super::moving::Taken;
use super::*;
use crate::cluster::TakeAnswer;
use crate::cluster::witness::{Quiet, Witness};

/// The tenures a node looks at, or takes the actor of, at once: some ten
/// requests to the bucket and one restore each, so a thousand actors take
/// some minutes and leave the bucket and the restores to the requests.
const AT_ONCE: usize = 4;
/// The longest wait before a tenure is looked at again whose actor a live
/// node holds: that owner may go too.
const AGAIN_HELD: Duration = Duration::from_secs(60);
/// The longest wait after a look that could not bring the writes home (the
/// bucket slow, the owner's lease not ended yet).
const AGAIN: Duration = Duration::from_secs(300);

/// How long writes may stay owed, their owner gone and each try failing, before
/// the log says so as a warning: past the first five tries.
const LATE: Duration = Duration::from_secs(600);

/// What a look at a tenure found.
#[derive(Debug, PartialEq, Eq)]
enum Found {
    /// The takeover ran: the bucket has what the store held.
    Home,
    /// No takeover needs these bytes (they landed, their loss was accepted,
    /// the actor is gone), or none can be started for them here.
    NotOwed,
    /// A live node holds the actor, or a request to delete or restore it is
    /// under way.
    Held,
    /// Not now, and why.
    Later(String),
    /// The actor's name is not known: the store holds it by a digest, and no
    /// record's key told the name yet, or only its keys' short form.
    Unnamed,
}

/// When to look at a tenure again, by its place in the store.
#[derive(Default)]
struct Looks(HashMap<(String, u64, u64), Look>);

struct Look {
    /// The last call about the tenure when it was looked at: a later one
    /// starts anew.
    since: Instant,
    /// `None`: never again.
    at: Option<Instant>,
    wait: Duration,
    /// Since when each try to bring its writes home failed.
    failing: Option<Instant>,
}

impl Looks {
    /// Whether `tenure` is due now.
    fn due(&self, tenure: &Quiet) -> bool {
        self.0.get(&tenure.key()).is_none_or(|l| {
            (l.since != tenure.since && l.failing.is_none())
                || l.at.is_some_and(|at| at <= Instant::now())
        })
    }

    /// Notes what a look at `tenure` found: each one after the first waits
    /// twice as long, from `first` on.
    fn note(&mut self, tenure: &Quiet, found: &Found, first: Duration) {
        let most = match found {
            Found::Home | Found::NotOwed => None,
            Found::Held => Some(AGAIN_HELD),
            Found::Later(_) | Found::Unnamed => Some(AGAIN),
        };
        let known = self.0.get(&tenure.key());
        // A try asks the store, which is a call: it fails on since the first.
        let failing = matches!(found, Found::Later(_))
            .then(|| known.and_then(|l| l.failing).unwrap_or_else(Instant::now));
        let before = known
            .filter(|l| l.since == tenure.since || failing.is_some())
            .map(|l| l.wait);
        let wait = before.map_or(first, |w| w.saturating_mul(2));
        let wait = wait.min(most.unwrap_or(wait));
        self.0.insert(
            tenure.key(),
            Look {
                since: tenure.since,
                at: most.map(|_| Instant::now() + wait),
                wait,
                failing,
            },
        );
    }

    /// How long the tenure is owed whose tries have failed for longest.
    fn oldest(&self) -> Option<Duration> {
        self.0
            .values()
            .filter_map(|l| l.failing)
            .min()
            .map(|at| at.elapsed())
    }
}

/// Looks for such tenures, twice in the time a tenure must be quiet, while
/// the app's runtime lives.
pub(super) async fn owed_loop(service: Weak<ServiceInner>, cluster: Arc<Cluster>) {
    let after = cluster.witness_owed_after;
    let every = (after / 2).max(Duration::from_millis(100));
    let mut looks = Looks::default();
    let shown = Shown(cluster.serves().to_owned());
    loop {
        tokio::time::sleep(every).await;
        let Some(inner) = service.upgrade() else {
            return;
        };
        if inner.mailboxes.is_closed() {
            return;
        }
        if let Some(witness) = inner.witness.clone() {
            pass(&inner, &cluster, &witness, &mut looks, after).await;
            crate::metrics::witness_owed_for(&shown.0, looks.oldest());
        }
    }
}

/// The app whose oldest owed writes this loop shows, forgotten with it.
struct Shown(String);

impl Drop for Shown {
    fn drop(&mut self) {
        crate::metrics::witness_owed_for(&self.0, None);
    }
}

/// One look at every tenure due, [`AT_ONCE`] at a time, the one quiet for
/// longest first.
async fn pass(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    witness: &Witness,
    looks: &mut Looks,
    after: Duration,
) {
    let held = witness.holding(cluster, after).await;
    let known: std::collections::HashSet<_> = held.iter().map(Quiet::key).collect();
    looks.0.retain(|key, _| known.contains(key));
    let due: Vec<Quiet> = held
        .into_iter()
        .filter(|t| t.since.elapsed() >= after && looks.due(t))
        .collect();
    let mut looked = futures_util::stream::iter(due)
        .map(|tenure| async move {
            let found = look(inner, cluster, witness, &tenure).await;
            (tenure, found)
        })
        .buffer_unordered(AT_ONCE);
    while let Some((tenure, found)) = looked.next().await {
        let first = !looks.0.contains_key(&tenure.key());
        looks.note(&tenure, &found, after);
        let app = crate::logging::named(&inner.app_name);
        let actor = crate::logging::text(&tenure.actor);
        let generation = tenure.generation;
        match found {
            Found::Home => {
                crate::metrics::witness_owed("home");
                tracing::info!(%app, %actor, generation, "writes that only this node's witness store held are in the bucket: their owner was gone and nobody had called the actor, so its takeover was started here");
            }
            Found::Later(why) => {
                crate::metrics::witness_owed("failed");
                let late = looks.0.get(&tenure.key()).and_then(|l| l.failing);
                if let Some(late) = late.map(|at| at.elapsed()).filter(|late| *late >= LATE) {
                    tracing::warn!(%app, %actor, generation, owed_s = late.as_secs(), why = %crate::logging::text(&why), "acknowledged writes are on this node's witness store alone, and could still not be brought into the bucket: keep this node's data directory, and look at why");
                    continue;
                }
                tracing::info!(%app, %actor, generation, why = %crate::logging::text(&why), "this node's witness store holds writes of an actor whose owner is gone, and the actor could not be taken over now to bring them into the bucket: tried again later");
            }
            // Said once: the listing may not have reached it yet.
            Found::Unnamed if first => {
                tracing::info!(%app, %actor, generation, "this node's witness store holds bytes of an actor by a digest of its name, and the name is not found yet: if its owner is gone, they wait for a call to the actor until it is");
            }
            Found::Unnamed | Found::Held | Found::NotOwed => {}
        }
    }
}

/// Looks at one tenure, and starts the takeover its actor's record asks for.
async fn look(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    witness: &Witness,
    tenure: &Quiet,
) -> Found {
    if cluster.stopping() || inner.mailboxes.is_closed() {
        return Found::Held;
    }
    let Some(address) = tenure
        .tail
        .as_deref()
        .and_then(|tail| address_of(cluster.serves(), tail))
    else {
        return Found::Unnamed;
    };
    if !read(&inner.classes).contains_key(address.class()) {
        return Found::Held; // not served here yet, or no more
    }
    // Being used here: whoever holds it, or is taking it, asks the store.
    if inner.mailboxes.contains(&address) || cluster.holds_here(&address) {
        return Found::Held;
    }
    let asked = |class: &str, name: &str| class == address.class() && name == address.name();
    if cluster.deletes().iter().any(|d| asked(&d.class, &d.name))
        || cluster.restores().iter().any(|r| asked(&r.class, &r.name))
    {
        return Found::Held;
    }
    let record = match cluster.owner_record_listed(&address).await {
        Ok(Some((_, Some(record)))) => record,
        Ok(None) => return Found::NotOwed,
        // A removal's mark, or a record of a later version.
        Ok(Some((_, None))) => return Found::NotOwed,
        Err(e) => return Found::Later(e),
    };
    if !owed_to(&record, &cluster.node_id, witness.id(), tenure.generation) {
        // Held at that generation by an owner that named no witness yet, or
        // another store since, it is not over: that owner may go too.
        return if record.generation <= tenure.generation && record.holder.is_some() {
            Found::Held
        } else {
            Found::NotOwed
        };
    }
    match cluster.other_owner(&address).await {
        Ok(None) => {}
        Ok(Some(_)) => return Found::Held,
        Err(e) => return Found::Later(format!("{e:?}")),
    }
    take(inner, cluster, &address).await
}

/// Takes `address` over, here, or on a peer while this node drains: it asks
/// this node's store as any taker does.
async fn take(inner: &Arc<ServiceInner>, cluster: &Arc<Cluster>, address: &ActorAddress) -> Found {
    if !cluster.takes_actors() {
        let Some(peer) = cluster
            .chosen_peer(address)
            .filter(|peer| cluster.can_take(peer))
        else {
            return Found::Later("this node drains, and no peer can take the actor".into());
        };
        return match cluster.take(&peer, address).await.0 {
            TakeAnswer::Held => Found::Home,
            TakeAnswer::HeldBy(_) => Found::Held,
            TakeAnswer::NoSuchActor => Found::NotOwed,
            TakeAnswer::Unavailable(why) | TakeAnswer::Failed(why) => Found::Later(why),
        };
    }
    let service = ActorService {
        inner: Arc::clone(inner),
    };
    let taken = service.take_here(address).await;
    // Taken for its writes alone: not kept from its next home, nor from the
    // node's room, unless an event came for it meanwhile (one that comes now
    // still runs first).
    if inner.mailboxes.waiting(address) == 0 {
        inner.mailboxes.hibernate(address);
    }
    match taken {
        Taken::Held => Found::Home,
        Taken::HeldBy(_) => Found::Held,
        Taken::NoSuchActor => Found::NotOwed,
        Taken::Refused(why) => Found::Later(why),
    }
}

/// The actor of `app` (`tenant/app`) whose keys end in `tail`; `None` for a
/// name that its keys shorten.
fn address_of(app: &str, tail: &str) -> Option<ActorAddress> {
    let (tenant, _) = app.split_once('/')?;
    let (class, name) = tail.rsplit_once('/')?;
    ActorAddress::new(tenant, class, &wasmkeep_storage::decode_segment(name)?).ok()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    /// Whatever its name, an actor is found again from the tail of its keys,
    /// but for one whose keys hold a digest.
    #[test]
    fn an_actor_is_found_from_the_tail_of_its_keys() {
        for name in ["u-1", "Order 7", "é", "A.b_c"] {
            let tail = format!("cart/{}", wasmkeep_storage::encode_segment(name));
            let found = address_of("acme/shop", &tail).unwrap();
            assert_eq!(
                (found.tenant(), found.class(), found.name()),
                ("acme", "cart", name)
            );
        }
        let long = format!(
            "cart/{}",
            wasmkeep_storage::encode_segment(&"A".repeat(100))
        );
        assert_eq!(address_of("acme/shop", &long), None);
    }

    /// A tenure is looked at again after twice the wait, up to a bound; one
    /// that owes nothing never, until somebody calls about it.
    #[tokio::test(start_paused = true)]
    async fn a_look_that_brought_nothing_home_comes_again_ever_later() {
        let first = Duration::from_secs(15);
        let tenure = |since| Quiet {
            actor: "c/x".into(),
            generation: 3,
            serial: 1,
            since,
            tail: Some("c/x".into()),
        };
        let since = Instant::now();
        let (mut looks, x) = (Looks::default(), tenure(since));
        assert!(looks.due(&x));
        let mut waits = Vec::new();
        for _ in 0..7 {
            looks.note(&x, &Found::Later("slow".into()), first);
            assert!(!looks.due(&x));
            let asked = Instant::now();
            while !looks.due(&x) {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            waits.push(asked.elapsed().as_secs());
        }
        assert_eq!(waits, [15, 30, 60, 120, 240, 300, 300]);
        assert!(looks.oldest().is_some_and(|age| age.as_secs() >= 1_065));
        looks.note(&x, &Found::Held, first);
        assert_eq!(looks.oldest(), None);
        tokio::time::sleep(AGAIN_HELD).await;
        assert!(looks.due(&x), "its owner may go too");
        looks.note(&x, &Found::NotOwed, first);
        tokio::time::sleep(AGAIN * 10).await;
        assert!(!looks.due(&x));
        assert!(looks.due(&tenure(Instant::now())), "called about since");
        // Its own try is a call too: that does not start it anew.
        looks.note(&x, &Found::Later("slow".into()), first);
        assert!(!looks.due(&tenure(Instant::now())));
    }
}
