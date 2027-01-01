//! A hold whose record carries a tail resolves it before it restores
//! ([ADR 0046], rule 2): the steps are `wasmkeep_cluster::takeover::resolve`,
//! driven here over the bucket and the witness's store.
//!
//! - The head sealed is the head of the chain a restore of the bucket would
//!   select now, without what the actor's record leaves out (ADR 0068). A
//!   chain that already holds a later generation covers the tail (rule 6),
//!   and the store is not asked. A head of an earlier
//!   generation than the tail's (an earlier owner's late segment landed on
//!   the position the tenure was restored from) gets the whole tenure back,
//!   uploaded once its base is on the listed chain.
//! - The tail's segments are uploaded under the keys their owner would have
//!   used, create-only, while the hold is valid: an old owner's late upload
//!   of the same segment is the same bytes under the same key, read back as
//!   ours. In an app whose state is encrypted, one that is not under the data
//!   key in use is sealed again (`UploadTarget::put_tail`, ADR 0051): the same
//!   file in other bytes, and known by the file.
//! - The restore that follows lists again, after the uploads, and must list
//!   at least the last segment uploaded (or the covering head): a listing
//!   behind them is listed again, never restored. The hold is marked
//!   resolved only once that restore is verified.
//! - A store that does not answer, or answers with an error or as another
//!   store (`takeover::Silence`): what this very node kept of the tenure is uploaded instead, if it was the owner
//!   (`cluster::owner_tails`).
//!   If that store was asked to hold a write after these that was never acknowledged,
//!   the hold writes its record anew, without the tail, before its actor runs (its
//!   anchor, `Replica::unanchored`): no later hold then brings that write back.
//! - Without that, or from a store that keeps refusing: nothing is restored,
//!   the hold keeps its tail (its release keeps it in the record), and the
//!   actor's acquisitions wait the cooldown of the recorded-head visibility
//!   wait. A metric and a log line name the actor and the store.
//!
//! [ADR 0046]: ../../../../docs/adr/0046-a-write-acknowledged-once-another-node-holds-it.md

use wasmkeep_cluster::recorded_head::Tail;
use wasmkeep_cluster::takeover::{self, Resolved, Sealed, Silence, TailCalls, Unresolved};
use wasmkeep_cluster::witness::{self as wire, Append};

use super::*;

/// The bucket and the store, as a resolution sees them.
struct Calls<'a> {
    cluster: &'a Cluster,
    address: &'a ActorAddress,
    store: Arc<dyn ObjectStore>,
    prefix: String,
    target: UploadTarget,
    actor: String,
    /// The head the record carries, where it says which history is the actor's
    /// (ADR 0068): the head sealed, and the one to reach, are of that history.
    recorded: Option<Requirement>,
    /// What is uploaded is what this node kept, not what the store sealed.
    kept: bool,
}

impl TailCalls for Calls<'_> {
    async fn listing(&mut self) -> Result<Listing, String> {
        let listed = restore::list_to_restore(&self.store, &self.prefix)
            .await
            .map_err(|e| e.to_string())?;
        let mut listing = Listing::from_keys(listed.iter().map(|(k, _)| k.as_str()));
        ancestry::leave_out(&mut listing, self.recorded.as_ref());
        Ok(listing)
    }

    async fn seal(&mut self, tail: &Tail, head: wire::Position) -> Result<Sealed, Silence> {
        self.kept = false;
        self.cluster.witness_seal(tail, &self.actor, head).await
    }

    async fn upload(&mut self, append: &Append) -> Result<(), String> {
        let segment = Segment {
            id: SegmentId {
                generation: append.segment.generation,
                txid: append.segment.txid,
            },
            parent_generation: append.parent.generation,
        };
        let sent = self
            .target
            .put_tail(segment_key(&segment), append.bytes.clone());
        sent.await.map_err(|e| e.to_string())
    }

    async fn landed(&mut self, tail: &Tail, at: wire::Position) -> Result<(), Silence> {
        self.cluster
            .witness_landed(
                tail.node.as_str(),
                takeover::store_of(tail),
                &self.actor,
                tail.generation,
                at,
                crate::cluster::WITNESS_SEAL_WAIT,
            )
            .await
    }

    fn kept(&mut self, tail: &Tail, head: wire::Position) -> Option<(Sealed, bool)> {
        let tails = &self.cluster.owner_tails;
        let entry = tails.of(self.address, tail, self.cluster.life())?;
        self.kept = true;
        Some((entry.kept.above(head), entry.kept.more()))
    }

    async fn carried(&mut self, tail: &Tail) -> Result<bool, String> {
        let read = self.cluster.owner_record_listed(self.address);
        let read = tokio::time::timeout(crate::cluster::WITNESS_SEAL_WAIT, read).await;
        let found = read.map_err(|_| "reading the ownership record: no answer".to_owned())??;
        let record = found.and_then(|(_, record)| record);
        Ok(record.is_some_and(|r| r.tail() == Some(tail)))
    }

    fn started(&mut self, tail: &Tail, head: wire::Position, entries: usize) {
        crate::metrics::witness_tail_started();
        if self.kept && entries == 0 {
            tracing::info!(app = %crate::logging::named(self.cluster.serves()), actor = %crate::logging::actor(self.address), witness = %tail.node.as_str(), store = %store_hex(tail), generation = tail.generation, head_generation = head.generation, head_txid = head.txid, "the actor's witness gives no answer that counts, and this node knows that the bucket has every acknowledged write: restoring without it");
        } else if self.kept {
            tracing::info!(app = %crate::logging::named(self.cluster.serves()), actor = %crate::logging::actor(self.address), witness = %tail.node.as_str(), store = %store_hex(tail), generation = tail.generation, head_generation = head.generation, head_txid = head.txid, segments = entries, "the actor's witness gives no answer that counts: uploading what this node kept of its tail before the restore");
        } else {
            tracing::info!(app = %crate::logging::named(self.cluster.serves()), actor = %crate::logging::actor(self.address), witness = %tail.node.as_str(), store = %store_hex(tail), generation = tail.generation, head_generation = head.generation, head_txid = head.txid, segments = entries, "sealed the actor's tail on its witness: uploading what it held before the restore");
        }
    }
}

/// The store id as logs print it.
fn store_hex(tail: &Tail) -> String {
    super::restore::store_hex(&tail.store)
}

impl Replica {
    /// Resolves the tail the hold carries, if any and not resolved yet
    /// (see the module documentation): the position the restore must then
    /// list, if any, and whether the hold's record must let go of the tail
    /// before its actor runs (`Resolved::Uploaded`, `more`).
    pub(super) async fn resolve_tail(
        cluster: &Cluster,
        address: &ActorAddress,
        lease: &LeaseView,
        recorded: Option<Requirement>,
    ) -> Result<(Option<wire::Position>, bool), ReplicaError> {
        let Some(peers) = lease.peers() else {
            return Err(ReplicaError::Late);
        };
        let Some(tail) = peers.tail.filter(|_| !peers.tail_resolved) else {
            // The record this hold was acquired over asks for no tail.
            cluster.owner_tails.forget(address);
            return Ok((None, false));
        };
        let app = crate::logging::named(cluster.serves());
        let actor_log = crate::logging::actor(address);
        let store = store_hex(&tail);
        let Some(actor) = crate::cluster::witness_actor(address) else {
            return Err(ReplicaError::Witness(
                "the actor has no name a witness takes".into(),
            ));
        };
        let prefix = format!("{}/", cluster.history_key(address));
        let mut calls = Calls {
            cluster,
            address,
            store: Arc::clone(&cluster.store),
            prefix: prefix.clone(),
            target: UploadTarget::new(cluster, address, prefix, lease.clone()),
            actor,
            recorded,
            kept: false,
        };
        let started = std::time::Instant::now();
        // Only checked here, not marked: the hold is marked resolved once
        // its restore is verified (`Replica::restore`), so a hold that
        // resolved but could not restore (a listing behind the uploads)
        // releases keeping its tail, and the next taker resolves again
        // (the store then answers that the bucket's head is behind what it
        // landed until the listing shows it) instead of restoring a chain
        // that lacks the tail.
        let resolved = takeover::resolve(&tail, &calls.actor.clone(), &mut calls, || {
            lease.acknowledge(None)
        })
        .await;
        match resolved {
            Ok(Resolved::Covered { head }) => {
                crate::metrics::witness_tail("covered", 0);
                tracing::info!(app = %app, actor = %actor_log, witness = %tail.node.as_str(), store = %store, generation = tail.generation, "the actor's tail is covered by a later generation in the bucket: resolved without its witness");
                Ok((Some(head), false))
            }
            Ok(Resolved::Uploaded {
                count: 0,
                top,
                kept: true,
                more,
                ..
            }) => {
                crate::metrics::witness_tail("kept", 0);
                tracing::info!(app = %app, actor = %actor_log, witness = %tail.node.as_str(), store = %store, generation = tail.generation, elapsed = ?started.elapsed(), "resolved the actor's tail without its witness, which gives no answer that counts: this node owned the actor then, and the bucket had every acknowledged write");
                Ok((Some(top), more))
            }
            Ok(Resolved::Uploaded {
                count,
                top,
                kept: true,
                more,
                ..
            }) => {
                crate::metrics::witness_tail("kept", count);
                tracing::warn!(app = %app, actor = %actor_log, witness = %tail.node.as_str(), store = %store, generation = tail.generation, segments = count, elapsed = ?started.elapsed(), "resolved the actor's tail without its witness, which gives no answer that counts: this node owned the actor then, and uploaded what it had kept");
                Ok((Some(top), more))
            }
            Ok(Resolved::Uploaded {
                count, top, landed, ..
            }) => {
                crate::metrics::witness_tail("uploaded", count);
                tracing::info!(app = %app, actor = %actor_log, witness = %tail.node.as_str(), store = %store, generation = tail.generation, segments = count, landed, elapsed = ?started.elapsed(), "resolved the actor's tail: sealed its witness and uploaded what it held");
                Ok((Some(top), false))
            }
            Err(Unresolved::Late) => Err(ReplicaError::Late),
            Err(why) => {
                let reason = match &why {
                    Unresolved::Silent(Silence::NoAnswer(_)) => "no_answer",
                    Unresolved::Silent(Silence::OtherStore) => "other_store",
                    Unresolved::Silent(Silence::Failed(_)) | Unresolved::Behind => "refused",
                    Unresolved::Bucket(_) => "bucket",
                    // Late is returned above, as a lapse.
                    Unresolved::NotAChain(_) | Unresolved::Moved | Unresolved::Late => {
                        "not_a_chain"
                    }
                };
                crate::metrics::witness_takeover_wait(reason);
                tracing::warn!(app = %app, actor = %actor_log, witness = %tail.node.as_str(), store = %store, generation = tail.generation, reason = %why, "the actor waits for its witness: its last acknowledged writes may be held there only (`wasmkeep actor accept-loss` gives them up)");
                Err(ReplicaError::Witness(why.to_string()))
            }
        }
    }
}
