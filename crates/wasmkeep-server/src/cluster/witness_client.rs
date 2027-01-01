//! The sending side of the witness calls (ADR 0046): an owner's `append`
//! and `landed`, and a takeover's `seal` and `landed`, sent to the
//! witness's node on its cluster port as a signed call (`wasmkeep-call
//! v4`, the body covered by its SHA-256, no header added to the signed
//! set), or applied to this node's own store when it is the one named.
//!
//! Every answer must come from the store the caller named: another store
//! id, an error answer, a refusal or no answer at all is no answer, never
//! "nothing held" (the second amendment, the store id).

use std::sync::{Arc, Weak};
use std::time::Duration;

use futures_util::future::BoxFuture;
use http_body_util::BodyExt;
use wasmkeep_cluster::recorded_head::Witness as Named;
use wasmkeep_cluster::takeover::{Silence, answered_by};
use wasmkeep_cluster::witness::{Answer, Position, StoreId, codec::Message};

use super::witness::PATH;
use super::*;

/// How long a takeover waits for a seal's or a landing's answer: the
/// store syncs before it answers, and a takeover is not on a write's path.
pub(crate) const SEAL_WAIT: Duration = Duration::from_secs(5);

/// The largest answer read: a seal returns at most what a store holds of
/// one tenure, with its framing.
const ANSWER_LIMIT: usize = wasmkeep_cluster::witness::codec::ANSWER_BYTES;

/// The actor's name on a witness (ADR 0046): relative to the signed app,
/// which the witness puts in front itself. Its class and its name as its
/// keys encode it; a name whose encoding a witness does not take (one with
/// `%` or a shortened one) is named by a digest of the name instead, after
/// an `H`, which no plain encoding starts with (it writes no uppercase
/// letter outside `%XX`). `None`: not even that is a valid name (an
/// unusual class name), and the tenure names no witness.
pub(crate) fn witness_actor(address: &ActorAddress) -> Option<String> {
    let encoded = wasmkeep_storage::encode_segment(address.name());
    let plain = format!("{}/{encoded}", address.class());
    if wasmkeep_cluster::witness::actor_valid(&plain) {
        return Some(plain);
    }
    let hashed = format!("{}/H{}", address.class(), name_digest(address.name()));
    wasmkeep_cluster::witness::actor_valid(&hashed).then_some(hashed)
}

/// The digest [`witness_actor`] names an actor by, after its `H`.
fn name_digest(name: &str) -> String {
    use sha2::Digest as _;
    let digest = sha2::Sha256::digest(name.as_bytes());
    digest.iter().take(16).map(|b| format!("{b:02x}")).collect()
}

/// What a record's key says of the name a witness holds its actor by.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum KeyName {
    /// As the key encodes it.
    Plain,
    /// By this digest ([`name_digest`]).
    Digest(String),
    /// Not a key this version writes.
    Unread,
}

/// The name a witness holds the actor by whose keys end in `segment` (its
/// name, as `encode_segment` writes it): a `%XX` one decodes to the name,
/// and a shortened one ends in the name's own digest.
pub(crate) fn key_name(segment: &str) -> KeyName {
    if let Some((_, digest)) = segment.rsplit_once('~') {
        let hex = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
        return if digest.len() == 32 && digest.bytes().all(hex) {
            KeyName::Digest(digest.to_owned())
        } else {
            KeyName::Unread
        };
    }
    if !segment.contains('%') {
        return KeyName::Plain;
    }
    match wasmkeep_storage::decode_segment(segment) {
        Some(name) => KeyName::Digest(name_digest(&name)),
        None => KeyName::Unread,
    }
}

/// The tail of the actor's history key (relative to the app, as
/// `Cluster::history_key` writes it after the family) for the actor named
/// `witness` on a store: the same text, for a name [`witness_actor`] kept
/// as its keys encode it. `None` for one named by a digest: a sweep finds
/// its keys in a listing ([`key_name`]).
pub(crate) fn history_tail(witness: &str) -> Option<&str> {
    let (_, name) = witness.rsplit_once('/')?;
    (!name.starts_with('H')).then_some(witness)
}

impl Cluster {
    /// This node's own witness store, once it is open: a takeover by the
    /// node its record names seals here, without a call.
    pub(crate) fn set_local_witness(&self, witness: &Arc<super::witness::Witness>) {
        let _ = self.local_witness.set(Arc::downgrade(witness));
    }

    /// This node's own witness store for its app, while its runtime has it.
    pub(super) fn local_witness(&self) -> Option<Arc<super::witness::Witness>> {
        self.local_witness.get().and_then(Weak::upgrade)
    }

    /// One witness call to `node`, answered within `wait`: the answer, or
    /// why there is none.
    ///
    /// Timed into `wasmkeep_witness_call_seconds` when answered, and a
    /// `witness` span inside a sampled trace: its call, the store's node
    /// and the answer's kind, never the segment's bytes.
    pub(crate) async fn witness_call(
        &self,
        node: &str,
        message: Message,
        wait: Duration,
    ) -> Result<Message, String> {
        #[cfg(test)]
        self.witness_sent
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push((node.to_owned(), message.clone()));
        let call = super::witness::call_of(&message);
        let mut span = crate::traces::witness(
            call.map_or("other", |c| crate::metrics::WITNESS_CALLS[c as usize]),
            node,
        );
        let started = std::time::Instant::now();
        let answer = self.witness_call_untimed(node, message, wait).await;
        if let (Ok(_), Some(call)) = (&answer, call) {
            crate::metrics::witness_round_trip(call, started.elapsed());
        }
        if span.recording() {
            span.attribute(
                "outcome",
                match &answer {
                    Ok(Message::Held { .. }) => "held",
                    Ok(Message::NoRoom { .. }) => "no_room",
                    Ok(Message::LandedOk { .. } | Message::Tail { .. }) => "ok",
                    Ok(_) => "failed",
                    Err(_) => "no_answer",
                },
            );
        }
        answer
    }

    async fn witness_call_untimed(
        &self,
        node: &str,
        message: Message,
        wait: Duration,
    ) -> Result<Message, String> {
        let body = message.encode().map_err(|e| format!("encoding: {e:?}"))?;
        if node == self.node_id {
            let witness = self
                .local_witness()
                .ok_or("this node's witness store is not open")?;
            return tokio::time::timeout(
                wait,
                tokio::task::spawn_blocking(move || {
                    let message = Message::decode(&body).map_err(|e| format!("{e:?}"))?;
                    witness.local(message)
                }),
            )
            .await
            .map_err(|_| "no answer in time".to_owned())?
            .map_err(|e| e.to_string())?;
        }
        tokio::time::timeout(wait, self.witness_send(node, body))
            .await
            .map_err(|_| format!("node {node} did not answer in time"))?
    }

    async fn witness_send(&self, node: &str, body: Vec<u8>) -> Result<Message, String> {
        let base = self
            .address_of(node)
            .ok_or_else(|| format!("node {node} is not reachable"))?;
        // The witness answers on its cluster port only.
        if !base.starts_with("https://") {
            return Err(format!("node {node} publishes no cluster listener"));
        }
        self.check_tls_target(&base)
            .map_err(|e| format!("node {node}: {e}"))?;
        let body = bytes::Bytes::from(body);
        let body_hash = body_sha256(&body);
        let mut req = Request::builder()
            .method(hyper::Method::POST)
            .uri(format!("{}{PATH}", base.trim_end_matches('/')))
            .body(http_body_util::Full::new(body))
            .map_err(|e| e.to_string())?;
        let secret = self.secret().await?.to_owned();
        let method = req.method().clone();
        let headers = req.headers_mut();
        headers.insert(APP, self.app_header()?);
        self.sign_call(headers, &secret, node, &method, PATH, &body_hash)?;
        let call = self.clients().call.clone();
        let response = crate::cluster_tls::send(&call, req)
            .await
            .map_err(|e| format!("node {node}: {e}"))?;
        let response = self
            .trusted_response(&base, node, response)
            .ok_or_else(|| format!("node {node} is no longer trusted"))?;
        if response.status() != StatusCode::OK {
            return Err(format!("node {node} answered {}", response.status()));
        }
        let bytes = http_body_util::Limited::new(response.into_body(), ANSWER_LIMIT)
            .collect()
            .await
            .map_err(|e| format!("node {node}: reading the answer: {e}"))?
            .to_bytes();
        Message::decode(&bytes)
            .map_err(|e| format!("node {node}: an answer that does not decode: {e:?}"))
    }

    /// Asks `tail`'s store to seal `actor`'s tenure at its generation, at
    /// the bucket's `head`.
    pub(crate) async fn witness_seal(
        &self,
        tail: &wasmkeep_cluster::recorded_head::Tail,
        actor: &str,
        head: Position,
    ) -> Result<wasmkeep_cluster::takeover::Sealed, Silence> {
        let store = wasmkeep_cluster::takeover::store_of(tail);
        let answer = self
            .witness_call(
                tail.node.as_str(),
                Message::Seal {
                    store,
                    actor: actor.to_owned(),
                    generation: tail.generation,
                    head,
                },
                SEAL_WAIT,
            )
            .await
            .map_err(Silence::NoAnswer)?;
        // A refusal by that store reads as "behind": the caller lists
        // again, and a store that keeps refusing is waited for as silent.
        wasmkeep_cluster::takeover::sealed(answer, store)
    }

    /// Tells `node`'s store `store` that the bucket holds `actor`'s tenure
    /// `generation` up to `at`.
    pub(crate) async fn witness_landed(
        &self,
        node: &str,
        store: StoreId,
        actor: &str,
        generation: u64,
        at: Position,
        wait: Duration,
    ) -> Result<(), Silence> {
        let answer = self
            .witness_call(
                node,
                Message::Landed {
                    store,
                    actor: actor.to_owned(),
                    generation,
                    head: at,
                },
                wait,
            )
            .await
            .map_err(Silence::NoAnswer)?;
        match answer {
            Message::LandedOk { store: s } if s == store => Ok(()),
            other if answered_by(&other) != Some(store) => Err(Silence::OtherStore),
            other => Err(Silence::Failed(format!("{other:?}"))),
        }
    }

    /// The owner's calls to its witness, sent from this node.
    pub(crate) fn witness_calls(self: &Arc<Self>) -> Arc<dyn crate::replica::WitnessCalls> {
        Arc::new(NodeWitness(Arc::downgrade(self)))
    }
}

/// [`crate::replica::WitnessCalls`] over this node's cluster.
#[derive(Debug)]
struct NodeWitness(Weak<Cluster>);

impl Cluster {
    /// What this node's view says of the store `witness` names (ADR 0046,
    /// the holder's second write): there under that id, there under
    /// another (an empty or replaced data directory), leaving (its node is
    /// asked to drain, or withholds `witness`), or away (its node is not in
    /// the view, or says `draining` unasked: it stops, and may be
    /// restarting). A node that is only suspected, or slow, is still there.
    pub(crate) fn witness_standing(&self, witness: Named) -> crate::replica::Standing {
        use crate::replica::Standing;
        let node = witness.node.as_str();
        let asked_to_drain = self
            .control
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .draining
            .contains(node);
        let peers = self.peers.read().unwrap_or_else(|p| p.into_inner());
        let Some(peer) = peers.get(node) else {
            return Standing::Away;
        };
        match peer.witness_store {
            Some(store) if store.0 != witness.store.0 => Standing::OtherStore,
            Some(_) if peer.can_witness && !asked_to_drain => match peer.drain {
                Some(super::DrainState::Serving) => Standing::Here,
                // `draining` while not asked to: its process stops (issue
                // #484; or it cannot open the secrets), and its heartbeat
                // says so until its ports close, then stays in this view a
                // moment. A node that restarts is back under the same
                // store: away, as once it is out of the view, not leaving.
                Some(super::DrainState::Draining) => Standing::Away,
                _ => Standing::Leaving,
            },
            _ => Standing::Leaving,
        }
    }
}

impl Cluster {
    /// The runtime, as [`owner_tails`](super::owner_tails) tells one life of
    /// the app from another.
    pub(crate) fn life(&self) -> &str {
        self.membership.instance().unwrap_or_default()
    }
}

impl crate::replica::WitnessCalls for NodeWitness {
    fn patience(&self) -> wasmkeep_cluster::witness::Patience {
        let cluster = self.0.upgrade();
        cluster.map_or_else(Default::default, |c| c.witness_patience)
    }

    fn keep(&self, frozen: crate::replica::Frozen) {
        let Some(cluster) = self.0.upgrade() else {
            return;
        };
        let address = frozen.address.clone();
        let life = cluster.life().to_owned();
        let bytes = frozen.bytes();
        let nothing_owed = frozen.is_empty();
        let kept = cluster
            .owner_tails
            .keep(&address, bytes, || frozen.kept(life));
        if kept && nothing_owed {
            tracing::info!(app = %crate::logging::named(cluster.serves()), actor = %crate::logging::actor(&address), "a hold ended with every acknowledged write in the bucket, and its record names its witness all the same: this node remembers that, so its own next takeover does not wait for that witness");
        } else if kept {
            tracing::info!(app = %crate::logging::named(cluster.serves()), actor = %crate::logging::actor(&address), bytes, "a hold ended with acknowledged writes that only its witness was known to have: this node keeps them too, for its own next takeover");
        } else {
            tracing::warn!(app = %crate::logging::named(cluster.serves()), actor = %crate::logging::actor(&address), "the actor was given up with acknowledged writes on its witness, and this node has no room to keep them too: if that witness is lost, the actor waits for it");
        }
    }

    fn tends(&self) -> bool {
        self.0.upgrade().is_some_and(|cluster| cluster.tends())
    }

    fn may_resume(&self) -> BoxFuture<'static, bool> {
        let cluster = self.0.clone();
        Box::pin(async move {
            match cluster.upgrade() {
                Some(cluster) => cluster.may_resume().await,
                None => false,
            }
        })
    }

    fn standing(&self, witness: Named) -> crate::replica::Standing {
        match self.0.upgrade() {
            Some(cluster) => cluster.witness_standing(witness),
            None => crate::replica::Standing::Here,
        }
    }

    fn open(
        &self,
        witness: Named,
        actor: String,
        generation: u64,
        at: Position,
    ) -> BoxFuture<'static, Result<(), crate::replica::Unopened>> {
        use crate::replica::Unopened;
        let cluster = self.0.clone();
        Box::pin(async move {
            let cluster = cluster.upgrade().ok_or(Unopened::Silent)?;
            cluster
                .witness_landed(
                    witness.node.as_str(),
                    StoreId(witness.store.0),
                    &actor,
                    generation,
                    at,
                    cluster.witness_patience.answer,
                )
                .await
                .map_err(|why| match why {
                    Silence::OtherStore => Unopened::OtherStore,
                    Silence::NoAnswer(_) | Silence::Failed(_) => Unopened::Silent,
                })
        })
    }

    fn rewrite(
        &self,
        request: crate::replica::Rewrite,
    ) -> BoxFuture<'static, crate::replica::Outcome> {
        let cluster = self.0.clone();
        Box::pin(async move {
            match cluster.upgrade() {
                Some(cluster) => cluster.rewrite_hold(request).await,
                None => crate::replica::Outcome::Not,
            }
        })
    }

    fn takes_late_landings(&self, witness: Named) -> bool {
        let Some(cluster) = self.0.upgrade() else {
            return false;
        };
        let peers = cluster.peers.read().unwrap_or_else(|p| p.into_inner());
        peers
            .get(witness.node.as_str())
            .is_some_and(|p| p.can_witness)
    }

    fn opens_earlier(&self, witness: Named) -> bool {
        self.0
            .upgrade()
            .is_some_and(|cluster| cluster.opens_earlier(witness.node.as_str()))
    }

    fn append(
        &self,
        witness: Named,
        append: crate::cluster::sealing::WitnessAppend,
    ) -> BoxFuture<'static, Result<Answer, String>> {
        let append = append.into_wire();
        let cluster = self.0.clone();
        Box::pin(async move {
            let cluster = cluster.upgrade().ok_or("the node stopped")?;
            let store = StoreId(witness.store.0);
            let answer = cluster
                .witness_call(
                    witness.node.as_str(),
                    Message::Append { store, append },
                    cluster.witness_patience.answer,
                )
                .await?;
            match answer {
                Message::Held { store: s } if s == store => Ok(Answer::Held),
                Message::NoRoom { store: s } if s == store => Ok(Answer::NoRoom),
                other if answered_by(&other) != Some(store) => {
                    Err("another store answered under the witness's node".into())
                }
                other => Err(format!("the witness answered {other:?}")),
            }
        })
    }

    fn landed(
        &self,
        witness: Named,
        actor: String,
        generation: u64,
        at: Position,
    ) -> BoxFuture<'static, Result<(), String>> {
        let cluster = self.0.clone();
        Box::pin(async move {
            let cluster = cluster.upgrade().ok_or("the node stopped")?;
            cluster
                .witness_landed(
                    witness.node.as_str(),
                    StoreId(witness.store.0),
                    &actor,
                    generation,
                    at,
                    cluster.witness_patience.answer,
                )
                .await
                .map_err(|e| e.to_string())
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn a_witness_name_is_relative_to_the_app_and_always_valid() {
        let a = |class: &str, name: &str| ActorAddress::new("t", class, name).unwrap();
        assert_eq!(
            witness_actor(&a("counter", "alice")).as_deref(),
            Some("counter/alice")
        );
        // Encoded as its keys are, `.` kept after the first byte.
        assert_eq!(
            witness_actor(&a("counter", "a.b-c_d")).as_deref(),
            Some("counter/a.b-c_d")
        );
        // A name its keys percent-encode: a digest, stable, after `H`.
        let upper = witness_actor(&a("counter", "Alice")).unwrap();
        assert!(upper.starts_with("counter/H"), "{upper}");
        assert_eq!(upper.len(), "counter/H".len() + 32);
        assert_eq!(witness_actor(&a("counter", "Alice")).unwrap(), upper);
        assert_ne!(witness_actor(&a("counter", "Bob")).unwrap(), upper);
        for name in ["a/b", "é", ".hidden", &"x".repeat(400), "a b", "A%41"] {
            // Only names an address takes.
            let Ok(address) = ActorAddress::new("t", "counter", name) else {
                continue;
            };
            let n = witness_actor(&address).unwrap();
            assert!(wasmkeep_cluster::witness::actor_valid(&n), "{name}: {n}");
        }
    }

    /// A sweep reads a tenure's history under the key a plain name maps
    /// to, which is the history key's own tail; never for a digest.
    #[test]
    fn a_plain_witness_name_is_its_history_key_and_a_digest_is_none() {
        for name in [
            "alice",
            "a.b-c_d",
            "h",
            "hello",
            "0",
            "Alice",
            "a/b",
            "é",
            ".hidden",
            "a b",
            "H",
            "Hx",
            &"x".repeat(400),
        ] {
            let Ok(address) = ActorAddress::new("t", "counter", name) else {
                continue;
            };
            let witness = witness_actor(&address).unwrap();
            // What `Cluster::history_key` puts after the family.
            let tail = format!(
                "{}/{}",
                address.class(),
                wasmkeep_storage::encode_segment(address.name())
            );
            match history_tail(&witness) {
                Some(t) => assert_eq!(t, tail, "{name}"),
                None => assert!(witness.starts_with("counter/H"), "{name}: {witness}"),
            }
            assert_eq!(
                history_tail(&witness).is_some(),
                witness == tail,
                "{name}: a plain name is always mapped back"
            );
        }
    }
}
