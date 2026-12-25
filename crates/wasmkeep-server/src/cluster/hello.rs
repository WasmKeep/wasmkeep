//! A node that just started says hello to the peers it found, so they list
//! `nodes/` at once and see it within a period, although they list only
//! every [`wasmkeep_cluster::membership::FULL_LISTING_EVERY`] periods
//! (ADR 0011 and 0020, amendments of 2026-11-14).
//!
//! The hello is a signed node call to [`HELLO_PATH`], with an empty body.
//! It asks for nothing but a listing, which the heartbeat loop makes at
//! once if it made no listing yet that period (one early listing a
//! period at most, the rest at the next period): a node lists at most twice
//! a period, as before over TLS. Unsigned,
//! badly signed or replayed, it is refused and changes nothing. With TLS, the
//! handshake of a node whose pin a peer has not listed yet already makes
//! that peer list (an unknown pin); the hello covers plain HTTP, and a
//! peer that saw the pin knock before its own listing.

use super::*;
use signing::body_sha256;

/// The first pause before a hello that a peer did not take is sent again to it
/// ([`Cluster::hello_until_known`]); each next one is twice as long, up to
/// [`HELLO_AGAIN_MAX`].
const HELLO_AGAIN: Duration = Duration::from_millis(100);
const HELLO_AGAIN_MAX: Duration = Duration::from_secs(1);

/// Which peers trust the certificate this process made, as far as it knows (ADR
/// 0011, amendment of 2026-12-24). Everything here is of one publication of it:
/// the moment ([`Cluster::published_ms`]) its first heartbeat landed, or its
/// first after an outage.
#[derive(Debug)]
pub(super) struct Known {
    /// The publication after which a whole listing of `nodes/` was begun and
    /// applied to the view (0: none).
    listed: std::sync::atomic::AtomicU64,
    /// The one that every live peer was found to trust, once (0: none): never
    /// asked again.
    by_all: std::sync::atomic::AtomicU64,
    /// The peers that took a hello over TLS: which process of it, and the
    /// publication it was sent after.
    by: std::sync::Mutex<HashMap<String, (Option<String>, u64)>>,
    /// The peers a forward asked and that did not take it, in the same terms: no
    /// other forward waits for them ([`Cluster::before_a_forward`]).
    not: std::sync::Mutex<HashMap<String, (Option<String>, u64)>>,
    /// One such question at a time to each peer.
    asking: std::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// The peers to ask with nobody waiting ([`ask_loop`]).
    ask: tokio::sync::mpsc::UnboundedSender<String>,
}

impl Known {
    /// None yet, and the questions [`ask_loop`] puts.
    pub(super) fn new() -> (Self, tokio::sync::mpsc::UnboundedReceiver<String>) {
        let (ask, questions) = tokio::sync::mpsc::unbounded_channel();
        let known = Self {
            listed: std::sync::atomic::AtomicU64::default(),
            by_all: std::sync::atomic::AtomicU64::default(),
            by: std::sync::Mutex::default(),
            not: std::sync::Mutex::default(),
            asking: std::sync::Mutex::default(),
            ask,
        };
        (known, questions)
    }

    #[cfg(test)]
    pub(super) fn listed_for_tests(&self) -> u64 {
        self.listed.load(std::sync::atomic::Ordering::Acquire)
    }

    /// How many nodes anything is kept of, at most.
    #[cfg(test)]
    pub(super) fn remembered(&self) -> usize {
        let by = self.by.lock().unwrap_or_else(|p| p.into_inner()).len();
        let not = self.not.lock().unwrap_or_else(|p| p.into_inner()).len();
        let asking = self.asking.lock().unwrap_or_else(|p| p.into_inner());
        by.max(not).max(asking.len())
    }

    /// Forgets every node that is not among `nodes`.
    fn keep(&self, nodes: &[String]) {
        let there = |id: &String| nodes.contains(id);
        let mut by = self.by.lock().unwrap_or_else(|p| p.into_inner());
        by.retain(|id, _| there(id));
        drop(by);
        let mut not = self.not.lock().unwrap_or_else(|p| p.into_inner());
        not.retain(|id, _| there(id));
        drop(not);
        let mut asking = self.asking.lock().unwrap_or_else(|p| p.into_inner());
        asking.retain(|id, _| there(id));
    }
}

/// Asks the peers named in `questions` whether they trust this node's certificate
/// ([`Cluster::before_a_forward`]), each at once and on a task of its own.
pub(super) async fn ask_loop(
    cluster: std::sync::Weak<Cluster>,
    mut questions: tokio::sync::mpsc::UnboundedReceiver<String>,
) {
    let mut asked: HashMap<String, tokio::task::JoinHandle<()>> = HashMap::new();
    while let Some(peer) = questions.recv().await {
        asked.retain(|_, task| !task.is_finished());
        if asked.contains_key(&peer) {
            continue;
        }
        let (cluster, to) = (cluster.clone(), peer.clone());
        let task = tokio::spawn(async move {
            let Some(c) = cluster.upgrade() else {
                return;
            };
            if let Some(base) = c.address_of(&to) {
                c.before_a_forward(&to, &base).await;
            }
        });
        asked.insert(peer, task);
    }
}

/// Why a hello got no answer.
#[derive(Debug)]
pub(super) struct Failed {
    why: String,
    /// The peer was reached, and refused this node's certificate.
    refused: bool,
}

impl From<String> for Failed {
    fn from(why: String) -> Self {
        Self {
            why,
            refused: false,
        }
    }
}

impl std::fmt::Display for Failed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.why)
    }
}

/// How long a node that had this app counts as one that may come back at any
/// moment ([`Cluster::peers_know`]).
const LATELY_MS: u64 = 24 * 60 * 60 * 1_000;

/// Where a hello is sent, on the cluster port with TLS, else the plain
/// address.
pub(crate) const HELLO_PATH: &str = "/_wasmkeep/hello";

/// How long one hello may take: it is sent once, at start, on a task of
/// its own.
const HELLO_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a peer that does not answer a hello may hold up a forward
/// ([`Cluster::before_a_forward`]): only a refusal is worth waiting for.
pub(super) const HELLO_ANSWER: Duration = Duration::from_secs(1);

/// How long a received hello's body may take when its head declares no
/// length: it must be empty, so its sender has nothing left to send.
const HELLO_BODY_TIMEOUT: Duration = Duration::from_secs(1);

impl Cluster {
    /// The publication of this node's identity that a listing begun now is
    /// after, for [`Self::listed_after`].
    pub(super) fn publication(&self) -> u64 {
        self.published_ms.load(std::sync::atomic::Ordering::Acquire)
    }

    /// A listing of `nodes/` begun after `publication` was applied to the view.
    pub(super) fn listed_after(&self, publication: u64) {
        self.known
            .listed
            .store(publication, std::sync::atomic::Ordering::Release);
        let nodes = self.known_nodes.lock().unwrap_or_else(|p| p.into_inner());
        self.known.keep(&nodes);
    }

    /// The peers whose requests this node may get: the live ones of its app in
    /// its view, each with its process, and whether it has a cluster listener.
    fn peers_to_know(&self) -> Vec<(String, Option<String>, bool)> {
        let now = now_ms();
        self.peers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter(|(id, peer)| **id != self.node_id && peer.app == self.serves)
            .filter(|(_, peer)| peer.believed_until_ms > now)
            .map(|(id, peer)| (id.clone(), peer.instance.clone(), peer.tls.is_some()))
            .collect()
    }

    /// That process of `peer` trusts the certificate published at `publication`.
    pub(super) fn trusted_by(&self, peer: &str, instance: Option<String>, publication: u64) {
        let mut by = self.known.by.lock().unwrap_or_else(|p| p.into_inner());
        by.insert(peer.to_owned(), (instance, publication));
    }

    /// `peer` refused a connection: whatever it took before, it does not trust this
    /// node's certificate now.
    pub(super) fn distrusted_by(&self, peer: &str) {
        let mut by = self.known.by.lock().unwrap_or_else(|p| p.into_inner());
        by.remove(peer);
    }

    fn known_by(&self, peer: &str, instance: Option<&str>, publication: u64) -> bool {
        let by = self.known.by.lock().unwrap_or_else(|p| p.into_inner());
        by.get(peer)
            .is_some_and(|(process, after)| process.as_deref() == instance && *after == publication)
    }

    /// Whether every live peer trusts the certificate this process published
    /// (ADR 0011, amendment of 2026-12-24): each took a hello over TLS since, and
    /// they are all there are, by a listing begun since. A peer that starts later
    /// lists after its own first heartbeat, and finds this node there.
    ///
    /// With no live peer, but others that had this app within a day, not before a
    /// heartbeat period: a whole cluster may be starting, and a node whose first
    /// listing still runs refuses this one's calls. Once so, always so, until an
    /// outage has the identity count as published anew.
    pub(crate) fn peers_know(&self) -> bool {
        use std::sync::atomic::Ordering;
        let publication = self.publication();
        if publication == 0 {
            return false;
        }
        if self.known.by_all.load(Ordering::Acquire) == publication {
            return true;
        }
        if self.known.listed.load(Ordering::Acquire) != publication {
            return false;
        }
        let peers = self.peers_to_know();
        let since = now_ms().saturating_sub(publication);
        if peers.is_empty()
            && self.had_others_lately()
            && u128::from(since) < self.heartbeat_every.as_millis()
        {
            return false;
        }
        if !peers
            .iter()
            .all(|(id, instance, tls)| *tls && self.known_by(id, instance.as_deref(), publication))
        {
            return false;
        }
        self.known.by_all.store(publication, Ordering::Release);
        tracing::info!(
            node = %self.node_id,
            peers = peers.len(),
            after_ms = since,
            "every live peer trusts this node's new certificate"
        );
        true
    }

    /// Whether a peer's call would be refused now for being signed before this process, or
    /// this runtime of it, started ([`signing::Seen::floor`]): for the clock skew allowed
    /// after that. A peer whose clock is behind this one's is refused for that much longer.
    ///
    /// Never, if nobody is there to call: no other node of the app is live, by a listing
    /// made since this one's lease landed, and none was within a day that may be starting
    /// too ([`Self::peers_know`]).
    pub(super) fn refuses_new_calls(&self) -> bool {
        if self.seen.takes_new(now_ms) && self.seen_control.takes_new(now_ms) {
            return false;
        }
        let publication = self.publication();
        publication == 0
            || self.known.listed.load(std::sync::atomic::Ordering::Acquire) != publication
            || !self.peers_to_know().is_empty()
            || self.had_others_lately()
    }

    /// Whether another node of this app that is not live now wrote its lease within
    /// a day: stopped, fenced or gone quiet.
    fn had_others_lately(&self) -> bool {
        let since = now_ms().saturating_sub(LATELY_MS);
        let away = self.away_nodes.lock().unwrap_or_else(|p| p.into_inner());
        away.iter().any(|(_, written_at)| *written_at >= since)
    }

    /// Whether a forward asked `peer` already, and it did not take the hello.
    fn did_not_know(&self, peer: &str, instance: Option<&str>, publication: u64) -> bool {
        let not = self.known.not.lock().unwrap_or_else(|p| p.into_inner());
        not.get(peer)
            .is_some_and(|(process, after)| process.as_deref() == instance && *after == publication)
    }

    /// Whether nothing is to be asked of `peer` at `base` before a request goes there:
    /// it trusts this node's certificate, was asked and did not say so, or is reached
    /// without one. Asks it otherwise, with nobody waiting: for a placement, which
    /// takes another node meanwhile.
    pub(super) fn asked_or_ask(&self, peer: &str, base: &str) -> bool {
        let publication = self.publication();
        // Before this node's own first heartbeat nobody can know it.
        if publication == 0 || !base.starts_with("https://") {
            return true;
        }
        let instance = self.peer_instance(peer);
        let asked = self.known_by(peer, instance.as_deref(), publication)
            || self.did_not_know(peer, instance.as_deref(), publication);
        if !asked {
            let _ = self.known.ask.send(peer.to_owned());
        }
        asked
    }

    /// Before a client's request goes to `peer` at `base`: over TLS, has a peer that
    /// never showed that it trusts this node's certificate say so first, as one that
    /// is just starting does not yet. The request streams, so it could not be sent
    /// again after a refused handshake. Once per process of the peer and publication
    /// of this node's identity, for a period and a half at most, and only while the
    /// peer refuses the connection: one that does not answer within [`HELLO_ANSWER`],
    /// or fails otherwise, is the forward's own to meet.
    pub(super) async fn before_a_forward(&self, peer: &str, base: &str) {
        let (instance, publication) = (self.peer_instance(peer), self.publication());
        let instance_ref = instance.as_deref();
        let known = || self.known_by(peer, instance_ref, publication);
        let asked = || known() || self.did_not_know(peer, instance_ref, publication);
        // Before this node's own first heartbeat nobody can know it.
        if publication == 0 || !base.starts_with("https://") || asked() {
            return;
        }
        let one = {
            let mut asking = self.known.asking.lock().unwrap_or_else(|p| p.into_inner());
            Arc::clone(asking.entry(peer.to_owned()).or_default())
        };
        let until = tokio::time::Instant::now() + Duration::from_millis(self.identity_wait_ms());
        // Another request asks already: its answer is this one's too.
        let Ok(_one) = tokio::time::timeout_at(until, one.lock()).await else {
            return;
        };
        let mut pause = HELLO_AGAIN;
        while !asked() {
            let said = tokio::time::timeout(HELLO_ANSWER, self.hello(peer)).await;
            if known() {
                return;
            }
            let refused = matches!(said, Ok(Err(e)) if e.refused);
            if !refused || tokio::time::Instant::now() + pause >= until {
                break;
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(HELLO_AGAIN_MAX);
        }
        if !asked() {
            tracing::debug!(%peer, "forwarding to a peer that did not take a hello");
            let mut not = self.known.not.lock().unwrap_or_else(|p| p.into_inner());
            not.insert(peer.to_owned(), (instance, publication));
        }
    }

    /// Says hello to each live peer until it takes it, so that this node can be
    /// ready before the wait is over ([`Self::peers_know`]): the first is usually
    /// refused at the handshake, which makes the peer read this node's heartbeat.
    /// It is sent again after whatever outcome but that one. A peer without a cluster
    /// listener, whose answer proves nothing, gets one, so that it reads this node at
    /// once. Ends once every peer knows, or with the wait; `failed` is then set if
    /// some did not take one, for the rounds that follow.
    pub(super) async fn hello_until_known(
        cluster: std::sync::Weak<Self>,
        failed: Arc<std::sync::atomic::AtomicBool>,
    ) {
        type Next = (Option<String>, tokio::time::Instant, Duration);
        let mut next: HashMap<String, Next> = HashMap::new();
        let mut sent: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();
        let mut waiting: HashMap<String, tokio::task::AbortHandle> = HashMap::new();
        loop {
            let Some(c) = cluster.upgrade() else {
                return;
            };
            let publication = c.publication();
            if c.peers_know() {
                return;
            }
            if now_ms().saturating_sub(publication) >= c.identity_wait_ms() {
                failed.store(true, std::sync::atomic::Ordering::Release);
                return;
            }
            let now = tokio::time::Instant::now();
            for (peer, instance, tls) in c.peers_to_know() {
                let to_this_process = next.get(&peer).is_some_and(|(p, ..)| *p == instance);
                if (!tls && to_this_process)
                    || c.known_by(&peer, instance.as_deref(), publication)
                    || waiting.get(&peer).is_some_and(|sent| !sent.is_finished())
                {
                    continue;
                }
                // Another process at that id: from the start.
                let (_, at, pause) = next
                    .get(&peer)
                    .filter(|(process, ..)| *process == instance)
                    .cloned()
                    .unwrap_or((None, now, HELLO_AGAIN));
                if now < at {
                    continue;
                }
                next.insert(
                    peer.clone(),
                    (instance, now + pause, (pause * 2).min(HELLO_AGAIN_MAX)),
                );
                let (from, to) = (Arc::clone(&c), peer.clone());
                let hello = sent.spawn(async move {
                    let said = tokio::time::timeout(HELLO_TIMEOUT, from.hello(&to)).await;
                    tracing::debug!(peer = %to, ?said, "said hello, to be known");
                });
                waiting.insert(peer, hello);
            }
            drop(c);
            // Its own pace, and at once when a hello is answered.
            tokio::select! {
                Some(_) = sent.join_next() => {}
                () = tokio::time::sleep(HELLO_AGAIN / 4) => {}
            }
        }
    }

    /// Says hello to every live peer of the last refresh, each on a task
    /// of its own; failures are logged at debug level (the peer lists by
    /// its own schedule anyway).
    /// `failed` is set if a peer did not take it (no answer, or an answer
    /// other than 200): the heartbeat loop sends another round. The 404
    /// of a node of 0.4.1 and before is no longer taken as an answer (ADR
    /// 0043, section 6): every node this version runs beside answers a
    /// hello.
    ///
    /// Peers of this app only (ADR 0038): a process serving several apps
    /// routes a hop to the runtime of the app it names, this one, which
    /// checks the signature against its own node id. A hello to a node of
    /// another app, signed for that node, would be refused there as
    /// misaddressed; that app's own runtime says hello to it.
    pub(super) fn say_hello(self: &Arc<Self>, failed: Arc<std::sync::atomic::AtomicBool>) {
        let peers: Vec<String> = self
            .peers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter(|(id, peer)| **id != self.node_id && peer.app == self.serves)
            .map(|(id, _)| id.clone())
            .collect();
        for peer in peers {
            let cluster = Arc::downgrade(self);
            let failed = Arc::clone(&failed);
            tokio::spawn(async move {
                let Some(c) = cluster.upgrade() else {
                    return;
                };
                let taken = match tokio::time::timeout(HELLO_TIMEOUT, c.hello(&peer)).await {
                    Ok(Ok(StatusCode::OK)) => {
                        tracing::debug!(%peer, "said hello");
                        true
                    }
                    Ok(Ok(status)) => {
                        tracing::debug!(%peer, %status, "hello refused");
                        false
                    }
                    // Over TLS, a peer that has not listed this node's pin
                    // refuses the handshake, and lists because of it.
                    Ok(Err(e)) => {
                        tracing::debug!(%peer, error = %e, "hello failed");
                        false
                    }
                    Err(_) => {
                        tracing::debug!(%peer, "hello timed out");
                        false
                    }
                };
                if !taken {
                    failed.store(true, std::sync::atomic::Ordering::Release);
                }
            });
        }
    }

    /// One hello to `peer`: the status it answered. Taken over TLS, it is noted
    /// that this very process of the peer trusts the certificate this node
    /// published ([`Self::peers_know`]): the peer took the connection by the pin
    /// that this node id's heartbeat has, as it last read it, and no other
    /// process ever had that key.
    pub(super) async fn hello(&self, peer: &str) -> Result<StatusCode, Failed> {
        // Before the address: an answer is then never noted for a later process
        // than the one it came from.
        let publication = self.publication();
        let instance = self.peer_instance(peer);
        let base = self
            .address_of(peer)
            .ok_or_else(|| format!("node {peer} is not reachable"))?;
        let mut req = Request::builder()
            .method(hyper::Method::POST)
            .uri(format!("{}{HELLO_PATH}", base.trim_end_matches('/')))
            .header(hyper::header::HOST, "node.wasmkeep.internal")
            .header(hyper::header::CONNECTION, "close")
            .body(http_body_util::Full::new(bytes::Bytes::new()))
            .map_err(|e| e.to_string())?;
        let secret = self.secret().await?.to_owned();
        let headers = req.headers_mut();
        headers.insert(APP, self.app_header()?);
        self.sign_call(
            headers,
            &secret,
            peer,
            &hyper::Method::POST,
            HELLO_PATH,
            &body_sha256(&[]),
        )?;
        self.check_tls_target(&base)
            .map_err(|e| format!("node {peer}: {e}"))?;
        // A connection of its own, closed after the answer: a hello's must
        // not wait in a pool for the calls, which then would start on a
        // connection opened before a lapse of trust rather than on a new
        // handshake.
        let client: hyper_util::client::legacy::Client<_, http_body_util::Full<bytes::Bytes>> =
            peer_client_builder(PEER_POOL_IDLE)
                .pool_max_idle_per_host(0)
                .build(self.transport.connector.clone());
        let response = client.request(req).await.map_err(|e| Failed {
            refused: super::forwarding::never_read_by_peer(&base, &e),
            why: format!("node {peer}: {e}"),
        })?;
        if response.status() == StatusCode::OK && base.starts_with("https://") {
            self.trusted_by(peer, instance, publication);
        }
        Ok(response.status())
    }

    /// A hello received: a listing at once (at most one early listing a
    /// period) if it is a node's signed call addressed to this node, with
    /// an empty body, never seen before. Answers 200, or 403 for anything
    /// else.
    ///
    /// Everything that decides it is in the head: the port, the signature
    /// (which covers the body's hash, an empty body's for a hello) and a
    /// declared length. So a request its head refuses is refused before any
    /// of its body is read; a body is read only when its length is not
    /// declared (chunked), for at most [`HELLO_BODY_TIMEOUT`], and must be
    /// empty. The signature is spent only after that.
    pub(crate) async fn hello_request<B>(
        &self,
        req: Request<B>,
        on_cluster_port: bool,
    ) -> StatusCode
    where
        B: hyper::body::Body<Data = bytes::Bytes>,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let (parts, body) = req.into_parts();
        // A declared length other than zero: not a hello.
        if !body.is_end_stream() && body.size_hint().lower() > 0 {
            return StatusCode::FORBIDDEN;
        }
        let signed = match self.hello_signed(&parts.method, &parts.headers, on_cluster_port) {
            Ok(signed) => signed,
            Err(status) => return status,
        };
        if !body.is_end_stream() {
            let read = http_body_util::Limited::new(body, 0).collect();
            if !matches!(
                tokio::time::timeout(HELLO_BODY_TIMEOUT, read).await,
                Ok(Ok(_))
            ) {
                return StatusCode::FORBIDDEN;
            }
        }
        self.hello_accept(&signed)
    }

    /// [`Self::hello_request`] with its body already read.
    #[cfg(test)]
    pub(crate) fn hello_received(
        &self,
        method: &hyper::Method,
        headers: &hyper::HeaderMap,
        body: &[u8],
        on_cluster_port: bool,
    ) -> StatusCode {
        let signed = match self.hello_signed(method, headers, on_cluster_port) {
            Ok(signed) => signed,
            Err(status) => return status,
        };
        if !body.is_empty() {
            return StatusCode::FORBIDDEN;
        }
        self.hello_accept(&signed)
    }

    /// The head of a hello: a node's call signed for this node and this
    /// port, a POST, over an empty body. Spends nothing.
    fn hello_signed(
        &self,
        method: &hyper::Method,
        headers: &hyper::HeaderMap,
        on_cluster_port: bool,
    ) -> Result<Signed, StatusCode> {
        let Some(signed) = self.is_internal(method, HELLO_PATH, headers, on_cluster_port) else {
            return Err(StatusCode::FORBIDDEN);
        };
        if *method != hyper::Method::POST || signed.body != body_sha256(&[]) {
            return Err(StatusCode::FORBIDDEN);
        }
        Ok(signed)
    }

    /// A hello whose head and body passed: its signature spent, then the
    /// listing it asks for.
    fn hello_accept(&self, signed: &Signed) -> StatusCode {
        if let Err(why) = self.first_use(signed, false) {
            return why.status();
        }
        crate::metrics::inc(&crate::metrics::METRICS.hellos_received);
        // Its heartbeat by key at once (a slow LIST must not delay a
        // join), and a listing as before.
        if let Some(sender) = &signed.sender {
            self.read_soon(sender);
            // It just started: asked in turn, before a request has to wait for it.
            if let Some(base) = self.address_of(sender) {
                self.asked_or_ask(sender, &base);
            }
        }
        self.want_listing();
        StatusCode::OK
    }
}
