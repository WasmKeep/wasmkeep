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
//! The owner does the same for what it kept itself, if it lives and its witness
//! does not ([`own_pass`]).
//!
//! [`ClusterConfig::witness_owed_after`]: crate::cluster::ClusterConfig::witness_owed_after

use std::collections::HashMap;
use std::sync::Weak;

use futures_util::StreamExt as _;
use tokio::time::Instant;
use wasmkeep_cluster::node_lease::OwnerRecord;
use wasmkeep_cluster::takeover::{self, owed_to};

use super::moving::Taken;
use super::*;
use crate::cluster::TakeAnswer;
use crate::cluster::owner_tails::Entry;
use crate::cluster::witness::{Quiet, Witness};

/// The tenures a process looks at, or takes the actor of, at once, of all its
/// apps: some ten requests to the bucket and one restore each, so a thousand
/// actors take some minutes and leave the bucket and the restores to the
/// requests.
const AT_ONCE: usize = 4;
static LOOKING: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(AT_ONCE);
/// How many times as long as for a look a tenure must be quiet before the
/// ownership records of its class are listed for the name behind a digest: five
/// minutes. A live owner on a slow bucket is quiet for less, mostly, and the
/// listing is of the whole class.
const NAMES_AFTER: u32 = 20;
/// The longest wait before a tenure is looked at again whose actor a live
/// node holds: that owner may go too.
const AGAIN_HELD: Duration = Duration::from_secs(60);
/// The longest wait after a look that could not bring the writes home (the
/// bucket slow, the owner's lease not ended yet).
const AGAIN: Duration = Duration::from_secs(300);

/// How long writes may stay owed, their owner gone and each try failing, before
/// the log says so as a warning: past the first five tries.
const LATE: Duration = Duration::from_secs(600);

/// How often one pass tries to take an actor that this node gave up itself, and
/// how long the pass waits in between, for all of them at once. A node that is
/// asked for the actor, and has no copy, takes it for a moment, fails at the dead
/// witness and lets it go, after 1, 2, 4, 8, 16 and then every 30 s: a try that met
/// it there finds the actor free soon after.
const TRIES: usize = 3;
const BETWEEN: Duration = Duration::from_secs(1);
/// A record written longer ago than this is not of a node that only failed at the
/// dead witness (it asks for 5 s at most): somebody has the actor.
const MOMENT: Duration = Duration::from_secs(10);

/// Why a take found no such actor, though its record points at this store. A
/// tenure's first write goes to the witness only after the actor's first
/// snapshot is in the bucket (`ActorState::start_replication`), so there is
/// always something there: said, and looked at again, rather than believed.
const NOTHING: &str = "the bucket shows nothing of an actor whose record points at this store";

/// What a look at a tenure found.
#[derive(Debug, PartialEq, Eq)]
enum Found {
    /// The takeover ran: the bucket has what the store held.
    Home,
    /// The record shows that no takeover will ask for these bytes: they landed,
    /// their loss was accepted, or the actor is gone. Final, so only where it is
    /// proved.
    NotOwed,
    /// A live node holds the actor, or a request to delete or restore it is
    /// under way.
    Held,
    /// A live node took the actor within the last [`MOMENT`]: to serve it, or to
    /// find that it cannot.
    Met,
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
            Found::Held | Found::Met => Some(AGAIN_HELD),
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

    /// Has `tenure` looked at again after `wait` at most, if it is to be at all.
    fn no_later(&mut self, tenure: &Quiet, wait: Duration) {
        if let Some(look) = self.0.get_mut(&tenure.key())
            && let Some(at) = &mut look.at
        {
            look.wait = look.wait.min(wait);
            *at = (*at).min(Instant::now() + wait);
        }
    }

    /// Has `tenure`, which was looked at, looked at again after `wait`.
    fn once_more(&mut self, tenure: &Quiet, wait: Duration) {
        if let Some(look) = self.0.get_mut(&tenure.key()) {
            look.at = Some(Instant::now() + wait);
        }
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
pub(super) async fn owed_loop(service: Weak<ServiceInner>, cluster: Weak<Cluster>) {
    let Some((after, app)) = cluster
        .upgrade()
        .map(|c| (c.witness_owed_after, c.serves().to_owned()))
    else {
        return;
    };
    let every = (after / 2).max(Duration::from_millis(100));
    let mut looks = Looks::default();
    let mut own = Looks::default();
    let shown = Shown(app);
    loop {
        tokio::time::sleep(every).await;
        let (Some(inner), Some(cluster)) = (service.upgrade(), cluster.upgrade()) else {
            return;
        };
        if inner.mailboxes.is_closed() {
            return;
        }
        // Side by side: neither waits for the other's pauses.
        let others = async {
            if let Some(witness) = inner.witness.clone() {
                pass(&inner, &cluster, &witness, &mut looks, after).await;
                crate::metrics::witness_owed_for(&shown.0, looks.oldest());
            }
        };
        tokio::join!(own_pass(&inner, &cluster, &mut own, after), others);
    }
}

/// The app whose oldest owed writes this loop shows, forgotten with it.
struct Shown(String);

impl Drop for Shown {
    fn drop(&mut self) {
        crate::metrics::witness_owed_for(&self.0, None);
    }
}

/// One look at every tenure due, [`AT_ONCE`] at a time in the process, the one
/// quiet for longest first.
async fn pass(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    witness: &Witness,
    looks: &mut Looks,
    after: Duration,
) {
    let held = witness
        .holding(cluster, after.saturating_mul(NAMES_AFTER))
        .await;
    let known: std::collections::HashSet<_> = held.iter().map(Quiet::key).collect();
    looks.0.retain(|key, _| known.contains(key));
    let due: Vec<Quiet> = held
        .into_iter()
        .filter(|t| t.since.elapsed() >= after && looks.due(t))
        .collect();
    let mut looked = futures_util::stream::iter(due)
        .map(|tenure| async move {
            // Never closed.
            let _turn = LOOKING.acquire().await;
            let address = tenure
                .tail
                .as_deref()
                .and_then(|tail| address_of(cluster.serves(), tail));
            let found = match address {
                None => Found::Unnamed,
                // Being used here: whoever holds it, or is taking it, asks the
                // store.
                Some(address) if inner.mailboxes.contains(&address) => Found::Held,
                Some(address) => {
                    let (store, generation) = (witness.id(), tenure.generation);
                    let owed = |r: &OwnerRecord| owed_to(r, &cluster.node_id, store, generation);
                    look(inner, cluster, &address, generation, owed).await
                }
            };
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
            Found::Unnamed | Found::Held | Found::Met | Found::NotOwed => {}
        }
    }
}

/// The same for what this node kept of the actors it gave up itself
/// (`cluster::owner_tails`): if nobody has them since and their witness is
/// dead, only this node ends their wait, and a request may go to another. A
/// witness that answers is asked first, as in every takeover.
async fn own_pass(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    looks: &mut Looks,
    after: Duration,
) {
    let kept = cluster.owner_tails.all();
    let as_tenure = |e: &Arc<Entry>| Quiet {
        actor: e.address.to_string(),
        generation: e.kept.tail().generation,
        serial: 0,
        since: e.since,
        tail: None,
    };
    let known: std::collections::HashSet<_> = kept.iter().map(|e| as_tenure(e).key()).collect();
    looks.0.retain(|key, _| known.contains(key));
    let mut due: Vec<_> = kept
        .into_iter()
        .map(|e| (as_tenure(&e), e))
        .filter(|(t, _)| t.since.elapsed() >= after && looks.due(t))
        .collect();
    for round in 1..=TRIES {
        let mut again = Vec::new();
        let mut looked = futures_util::stream::iter(due)
            .map(|(tenure, entry)| async move {
                // Never closed. Held for one look, never for a pause.
                let _turn = LOOKING.acquire().await;
                let began = Instant::now();
                let found = look_at_own(inner, cluster, &entry).await;
                (tenure, entry, found, began.elapsed())
            })
            .buffer_unordered(AT_ONCE);
        while let Some((tenure, entry, found, took)) = looked.next().await {
            // One that took long waited for the bucket: no quick second.
            let lost = matches!(found, Found::Met | Found::Later(_)) && took < BETWEEN;
            if lost && round < TRIES {
                again.push((tenure, entry));
            } else {
                own_found(inner, cluster, looks, &tenure, &entry, found, after);
            }
        }
        if again.is_empty() {
            break;
        }
        due = again;
        tokio::time::sleep(BETWEEN).await;
    }
}

/// One look at what this node kept in `entry`.
async fn look_at_own(inner: &Arc<ServiceInner>, cluster: &Arc<Cluster>, entry: &Entry) -> Found {
    // A node that drains takes none, and a peer has no copy: it would only
    // wait for the witness.
    if !cluster.takes_actors() {
        return Found::Held;
    }
    let tail = entry.kept.tail();
    let (node, store) = (tail.node.as_str(), takeover::store_of(tail));
    let owed = |record: &OwnerRecord| owed_to(record, node, store, tail.generation);
    // Not left to its mailbox, as a tenure of another owner is: the actor was
    // given up here, so it mostly has one, that waits.
    look(inner, cluster, &entry.address, tail.generation, owed).await
}

/// What the last look of a pass at `entry` found.
fn own_found(
    inner: &ServiceInner,
    cluster: &Cluster,
    looks: &mut Looks,
    tenure: &Quiet,
    entry: &Arc<Entry>,
    found: Found,
    after: Duration,
) {
    looks.note(tenure, &found, after);
    // If its witness may hold a refused write too, the copy is kept until the record
    // lets go of that witness (`Replica::restore_activation`): looked at once more, to
    // forget it then. One that is forgotten already is not looked at again.
    if matches!(found, Found::Home) {
        looks.once_more(tenure, after);
    }
    // At an even pace while somebody may be asking: a try can lose to a node that
    // has no copy more than once.
    if entry.since.elapsed() < LATE {
        looks.no_later(tenure, after);
    }
    let app = crate::logging::named(&inner.app_name);
    let actor = crate::logging::actor(&entry.address);
    let generation = tenure.generation;
    match found {
        Found::Home if entry.kept.is_empty() => {
            tracing::info!(%app, %actor, generation, "an actor that this node had given up with nothing owed was taken again without its witness");
        }
        Found::Home => {
            tracing::info!(%app, %actor, generation, "an actor that this node had given up with writes its witness alone was known to have was taken again: they are in the bucket");
        }
        Found::NotOwed => cluster.owner_tails.forget_this(entry),
        Found::Later(why) => {
            tracing::info!(%app, %actor, generation, why = %crate::logging::text(&why), "an actor that this node gave up with writes its witness alone was known to have could not be taken again now: tried again later");
        }
        Found::Held | Found::Met | Found::Unnamed => {}
    }
}

/// Looks at one tenure, and starts the takeover its actor's record asks for:
/// `owed`, whether it still asks for this tenure.
async fn look(
    inner: &Arc<ServiceInner>,
    cluster: &Arc<Cluster>,
    address: &ActorAddress,
    generation: u64,
    owed: impl Fn(&OwnerRecord) -> bool,
) -> Found {
    if cluster.stopping() || inner.mailboxes.is_closed() {
        return Found::Held;
    }
    if !read(&inner.classes).contains_key(address.class()) {
        return Found::Held; // not served here yet, or no more
    }
    if cluster.holds_here(address) {
        return Found::Held;
    }
    let asked = |class: &str, name: &str| class == address.class() && name == address.name();
    if cluster.deletes().iter().any(|d| asked(&d.class, &d.name))
        || cluster.restores().iter().any(|r| asked(&r.class, &r.name))
    {
        return Found::Held;
    }
    let (written_ms, record) = match cluster.owner_record_listed(address).await {
        Ok(Some((listed, Some(record)))) => (listed.modified_ms, record),
        Ok(None) => return Found::NotOwed,
        // A removal's mark, which goes, or a record of a later version.
        Ok(Some((_, None))) => {
            return Found::Later("the actor's ownership record cannot be read".into());
        }
        Err(e) => return Found::Later(e),
    };
    if !owed(&record) {
        return not_asked(&record, generation);
    }
    match cluster.other_owner(address).await {
        Ok(None) => {}
        // By two clocks, which may differ a little: it decides a pause only.
        Ok(Some(_)) => {
            let age = Duration::from_millis(crate::alarm::now_ms().saturating_sub(written_ms));
            return if age < MOMENT {
                Found::Met
            } else {
                Found::Held
            };
        }
        Err(e) => return Found::Later(format!("{e:?}")),
    }
    take(inner, cluster, address).await
}

/// What `record`, which points at none of the tenure at `generation` of this
/// store, says of it.
fn not_asked(record: &OwnerRecord, generation: u64) -> Found {
    match record.generation.cmp(&generation) {
        // Moved on, and points at none of it.
        std::cmp::Ordering::Greater => Found::NotOwed,
        // Its own release, everything landed. Held still, by an owner that
        // names another store or none: that owner may go too.
        std::cmp::Ordering::Equal if record.holder.is_none() => Found::NotOwed,
        std::cmp::Ordering::Equal => Found::Held,
        // Older than the tenure: an old answer.
        std::cmp::Ordering::Less => {
            Found::Later("the actor's ownership record is older than what is held".into())
        }
    }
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
            TakeAnswer::HeldBy(_) => Found::Met,
            TakeAnswer::NoSuchActor => Found::Later(NOTHING.into()),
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
        Taken::HeldBy(_) => Found::Met,
        Taken::NoSuchActor => Found::Later(NOTHING.into()),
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

    /// A tenure is let go for good only where the record proves that nobody will
    /// ask for it: not on a record older than the tenure.
    #[test]
    fn only_a_record_that_moved_on_lets_a_tenure_go() {
        let record = |generation, held: bool| OwnerRecord {
            holder: held.then(|| ("n1".to_owned(), "i1".to_owned())),
            generation,
            recorded: None,
        };
        for held in [false, true] {
            assert_eq!(not_asked(&record(6, held), 5), Found::NotOwed);
            let old = not_asked(&record(4, held), 5);
            assert!(matches!(old, Found::Later(_)), "{old:?}");
        }
        assert_eq!(not_asked(&record(5, false), 5), Found::NotOwed);
        assert_eq!(not_asked(&record(5, true), 5), Found::Held);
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
        // Kept at the first pace, as an owner's own copies are.
        looks.no_later(&x, first);
        looks.note(&x, &Found::Later("slow".into()), first);
        looks.no_later(&x, first);
        tokio::time::sleep(first).await;
        assert!(looks.due(&x));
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
