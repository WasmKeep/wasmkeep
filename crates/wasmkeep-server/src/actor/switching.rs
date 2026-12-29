//! The switch of a running app to ownership records that carry a head ([ADR 0068], section
//! 7). The setting is published while the nodes serve; each of them reads it again once it is
//! told that something changed ([`Cluster::follow_format`]), and writes such records from then
//! on. What it took before says nothing of its history, so this module lets go of it: the
//! actor's sockets are closed as before a move, and it is released once its events have run.
//! Whoever asks for it next takes it with the head.
//!
//! Until nothing of that is left the node does not say `history-by-record`, and no node of
//! the app goes by the records alone. Only for that is it waited: a node that had not read the
//! setting would refuse, once, an actor whose record has a head.
//!
//! [ADR 0068]: ../../../../docs/adr/0068-which-history-is-an-actors.md

use super::*;
use crate::websocket::Keep;

/// Actors let go at once, as a drain's.
const PARALLEL: usize = 16;
/// As a drain's hand-over waits for the closes of an actor's sockets.
const CLOSES: Duration = Duration::from_secs(5);
/// How long one actor's release is waited for before the next pass looks again.
const RELEASE: Duration = Duration::from_secs(120);

/// Whether a pass is under way.
#[derive(Debug, Default, Clone)]
pub(super) struct Switching(Arc<std::sync::atomic::AtomicBool>);

struct UnderWay(Switching);

impl Drop for UnderWay {
    fn drop(&mut self) {
        (self.0.0).store(false, std::sync::atomic::Ordering::Release);
    }
}

/// Lets go of what this node took before it read that the app's records carry a head. Asks
/// the bucket nothing, and does nothing where there is none.
pub(super) fn pass(inner: &Arc<ServiceInner>, cluster: &Arc<Cluster>, switching: &Switching) {
    use std::sync::atomic::Ordering::AcqRel;
    if !cluster.has_switched() || !cluster.holds_without_head() {
        return;
    }
    if switching.0.swap(true, AcqRel) {
        return;
    }
    let under_way = UnderWay(switching.clone());
    let (inner, cluster) = (Arc::clone(inner), Arc::clone(cluster));
    tokio::spawn(async move {
        let _under_way = under_way;
        // Rooms that sleep with their sockets open keep them: a parked record alone is let
        // go, and the next event takes the actor again.
        for (address, _) in cluster.parked() {
            if cluster.is_without_head(&address) {
                let _ = cluster.release_parked(&address, "switch").await;
            }
        }
        let held: Vec<ActorAddress> = inner.mailboxes.addresses();
        let held = held.into_iter().filter(|a| cluster.is_without_head(a));
        let held: Vec<ActorAddress> = held.collect();
        if held.is_empty() {
            return;
        }
        tracing::info!(app = %crate::logging::named(cluster.serves()), actors = held.len(), "the app's ownership records carry a head from now on: letting go of the actors that this node took before");
        futures_util::StreamExt::for_each_concurrent(
            futures_util::stream::iter(held),
            PARALLEL,
            |address| let_go(&inner, &cluster, address),
        )
        .await;
    });
}

async fn let_go(inner: &Arc<ServiceInner>, cluster: &Arc<Cluster>, address: ActorAddress) {
    let goes_on = || cluster.is_without_head(&address) && !inner.mailboxes.is_closed();
    let moving::Pinned::Held(pin) = moving::pin_held(inner, &address).await else {
        return;
    };
    if !goes_on() {
        return;
    }
    // As before a move: a client that connects again at once gets `503` with a wait.
    let _closing = inner.rebalance.mark_closing(&address);
    let keep: Keep = pin;
    let (_, ended) = moving::close_sockets_and_wait(inner, &address, &keep, CLOSES, goes_on).await;
    if ended == moving::Closes::CalledOff {
        return;
    }
    // Every event that waits runs first, and those after it take the actor again.
    drop(keep);
    inner.mailboxes.hibernate(&address);
    let gone = async {
        while goes_on() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let _ = tokio::time::timeout(RELEASE, gone).await;
}
