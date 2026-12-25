# 0011. Mutual TLS between nodes, with certificates pinned in heartbeats

- Status: accepted; all steps done, step 11 (refuse by default) on
  2026-11-06, before the first release (see "Plan"). Decided in order to close
  the known security gaps between nodes; the open questions below were answered with the
  recommended option and can be revisited (question 4 is still open,
  see below).
- Amended 2026-11-14 (0.4.2): peers list `nodes/` every ten periods and
  read the nodes they know every period ([ADR 0020](0020-one-lease-per-node.md),
  amendment of the same day); a node that starts says hello, a signed
  node call that makes each peer list at once, so its pin still reaches
  them within a period. See "Amendment of 2026-11-14" at the end.
- Amended 2026-11-20: a pin is trusted until its heartbeat's
  `written_at` plus the horizon, as before, but a heartbeat dated ahead of
  this node's clock counts from when this node first read it, and a read
  of the heartbeats that fails or comes late no longer shortens the trust
  in peers that keep writing ([ADR 0020](0020-one-lease-per-node.md),
  amendment of the same day). See "Amendment of 2026-11-20" at the end.
- Date: 2026-11-05
- Milestone: [M3](../../ROADMAP.md#m3-first-public-release)

## Context

Nodes talk to each other over plain HTTP on the same port clients use:
forwarded requests, relayed WebSockets, and `actors.call` between actors on
different nodes. Calls carry an HMAC-SHA256 signature over their headers
and body (`x-wasmkeep-internal: v4 ...` since the call nonce; v3 when this
was written, with the cluster secret from the
bucket), so nobody can pass for a node or change a call without the
secret. But anyone on the network between nodes can read every request and
response, and change responses. The security model asks operators to keep
node traffic on a private network; that is the last open gap between nodes
(docs/security.md, "Known gaps").

The original design planned mTLS with certificates issued at
`wasmkeep cluster init`: a cluster CA. Three designs were drawn up independently and judged against
the code (a CA in the bucket, operator-provided PKI, and certificates pinned
in heartbeats).

## Decision

**Each node is its own trust anchor, published through the bucket.**

- At start, a node generates an ECDSA P-256 key and a self-signed
  certificate in memory (CN = node id). The key never touches disk or the
  bucket; a restart is a key rotation.
- Its heartbeat (`nodes/<id>`, already the only place a node speaks for
  itself) gains two optional lines: the `https://` address of its cluster
  listener, and the SHA-256 fingerprints of its certificate (one, or two
  during a change). Older nodes ignore lines after the app, so a mixed
  cluster keeps working.
- A peer is trusted if and only if its certificate's fingerprint is in a
  live heartbeat under its own key. The bucket stays the root of trust, as
  it is for the cluster secret: whoever can write the bucket controls the
  cluster. Unlike a CA key in the bucket, nothing at rest lets a reader of
  the bucket (or of a backup of it) mint a node identity.
- Revocation is the heartbeat expiring (or being deleted): a removed node's
  pin stops being trusted within the heartbeat horizon, and every request
  re-checks the peer's pin, so a kept-alive connection is refused too.

**A separate cluster listener.** `--cluster-listen ADDR` (with
`--cluster-advertise https://HOST:PORT`) serves TLS 1.3 only, ALPN
`http/1.1`, with a mandatory pinned client certificate; it serves actor
paths and the health and readiness checks, nothing else. The public
`--listen` port is unchanged. Metrics stay on `--metrics-listen`.

**TLS session resumption is off on both sides.** A resumed session carries
the client certificate from the original handshake without running the
verifier again, which would let a removed node, or one whose pin changed,
back in. Connections are pooled and kept alive, so full handshakes are
rare.

**Transport identity is not caller identity.** The HMAC signature (v3, now v4 with a nonce) stays
the only way a request counts as a node's call (who is calling, the chain).
TLS adds confidentiality and integrity in both directions and
authenticates the hop. Requests forwarded for outside clients stay
external, with the access check repeated on the owner. A request that
arrived on the cluster port is never forwarded again.

**Rollout without a flag day.**

- Phase A: nodes restarted with `--cluster-listen` publish their TLS
  address and use mTLS to peers that do the same; plain HTTP is still used
  to (and accepted from) peers without it.
- Phase B: `--cluster-plaintext refuse`: signatures arriving on the public
  port are ignored (such calls are treated as coming from outside), and
  peers without TLS are not used.
- Phase C (a later release): `refuse` becomes the default when
  `--cluster-listen` is set. (Done 2026-11-06 in step 11, before any
  release rather than in a later one; a node with `--node-id` and no
  `--cluster-listen` refuses to start unless given
  `--cluster-plaintext accept`.)
- No plaintext fallback after a TLS failure: a peer that publishes a TLS
  address is reached over TLS or not at all (503, the caller retries).

**rustls with the `ring` provider, named explicitly.** Both ring and
aws-lc-rs are compiled into the dependency tree, so every config is built
with `builder_with_provider`; `clippy.toml` bans every rustls entry point
that would fall back to the process default (which panics with two
providers compiled in).

## Consequences

- No `cluster init`, no CA ceremony, no certificate files: two flags.
- A new node's pin reaches its peers with the next heartbeat listing (a
  few seconds). Until then peers refuse its handshakes; it reports not
  ready (`/_wasmkeep/ready`) until its identity has been published for a
  heartbeat period, and a refused unknown pin makes the verifying node list
  heartbeats again sooner.
- New dependencies: `rcgen` (in-memory key and certificate generation) and
  `tower-service` (the connector trait hyper-util's client requires; already
  in the lock through hyper-util).
- `sim/` needs no change: it models leases and replication, not HTTP, and
  heartbeats stay advisory (they drive placement, never ownership).
  Cross-node behaviour is tested in `crates/wasmkeep-server/tests/cluster/`
  and a new `tests/cluster_tls.rs`.
- A guest allowed onto the node subnet with `--allow-outbound` can still
  reach the public port of other nodes, never the cluster port (it has no
  pinned certificate).

## Open questions, answered for now

1. Replace the original design's certificates issued at `wasmkeep cluster init`? Yes:
   pins need no CA and no init step.
2. Is "can read the bucket but not write it" a role worth protecting? Yes,
   which favours pins over a CA key at rest.
3. Operator-supplied PKI (`--cluster-cert`, `--cluster-key`,
   `--cluster-ca`)? Deferred; it would be a second trust root.
4. Should refuse mode stop publishing the plain address? Still open.
   Phase C (step 11) left the heartbeat unchanged, so the plain address
   is still published, and peers cannot see a node's mode (step 8).

## Plan

Each step lands on its own, with tests that fail before it; steps that
change who is trusted get an adversarial review.

1. This ADR.
2. Heartbeat lines for the cluster address and pins (wasmkeep-cluster), no
   behaviour change.
3. A connector for the three node clients, plain only, no behaviour change.
4. Identity and pin verifiers, unit-tested, not wired.
5. The cluster listener: one serve function owning both accept loops and
   one shutdown; handshake timeout and connection cap. (Done: not wired
   yet; `http::serve_with_cluster`, `ClusterPort`.)
6. Wiring in accept mode, with the whole cross-node suite running over TLS.
   (Done: `ClusterConfig::cluster_tls` and `serve_with_cluster_listener`,
   library only until step 7. Differences from the text above: a peer's
   pins are looked up by the `host:port` of the cluster address it
   published, at connect time; when two live heartbeats name the same
   address, the newer one is trusted there (a node restarted under another
   id), and neither on a tie. Every pin is trusted until its heartbeat's
   write time plus the liveness horizon (ttl and allowed skew), checked
   against the clock, so trust lapses on time even if the bucket can no
   longer be listed. The cluster port checks the client's pin on every
   request, and cuts an upgraded WebSocket once that pin stops being live
   (checked every 500 ms); a relaying node cuts its side the same way when
   the owner's pin stops being trusted at its address. A node's pooled
   connections are dropped (the clients rebuilt) whenever an address it
   knew changes pins or disappears, and nothing is sent to an address
   whose heartbeat expired, so a pooled connection is only reused to the
   same live identity. A certificate matching no pin (on either side)
   lists the heartbeats again sooner, at most once per heartbeat period; a
   refused or timed-out connection does not. So does a connection whose
   address's heartbeat, as last listed, expired: it waits up to 3 s for a
   listing that shows a newer one before it is refused (a node whose own
   listing is late under load would otherwise refuse a live peer; an
   expired claim is never used). Readiness waits a period and
   a half after the identity was published, counted again after a
   heartbeat outage. `serve_with` refuses a node configured for TLS, so a
   published cluster address is always served. The cross-node suite runs
   a second time, from `tests/cluster_over_tls.rs`, with every node
   publishing a plain address nobody listens on.)
7. CLI flags. (Done: `wasmkeep serve --cluster-listen ADDR
   --cluster-advertise https://HOST:PORT`, both or neither, only with
   `--node-id` and actors; both ports served with one shutdown. The
   cluster port's connection cap is counted in the open-files budget
   before the public port and the resident actors: 1,024, or an eighth of
   the usable descriptors when the limit is low (`fds::reserve_cluster_port`,
   `ServeLimits::cluster_connections`). Without a listener a node still
   warns about a public `--advertise`; with one it does not. Tested with
   two real processes whose plain addresses lead nowhere,
   `crates/wasmkeep-cli/tests/cluster_tls.rs`, run in CI's S3 job.)
8. Refuse mode. (Done: `wasmkeep serve --cluster-plaintext accept|refuse`,
   `ClusterConfig::cluster_plaintext` (`ClusterPlaintext::Accept` by
   default); `refuse` needs a cluster listener (the CLI and
   `ActorService::new` refuse it without one). In refuse mode a
   signature is honoured only on a request that arrived on the cluster
   port; on the public port a valid one is spent (so that copy can never
   be replayed onto the cluster port) and the request is an outside
   client's: access rules apply, the caller and chain headers are
   dropped, and an `internal` class answers 403. The forwarded header grants nothing on either port and never
   did: it only stops the request being forwarded again (a 503 if this
   node does not own the actor), so a plain node forwarding to a refusing
   node is served as a client would be. A peer without a cluster address
   is never used: requests and WebSocket relays to its actors get a 503
   and `actors.call` fails, and its id is logged at most once a minute;
   a plain base URL is refused at the last check before sending and by
   the connector itself. A relayed WebSocket upgrade carries the client's
   headers minus hop-by-hop ones and every header only a node or the host
   sets. Refused signatures are logged once a minute per reason. A TLS
   peer is still never reached in plaintext. The node logs at start that
   it refuses plain HTTP; the heartbeat is unchanged, so peers cannot see
   the mode (whether to stop publishing the plain address is open
   question 4). Refusing nodes still serve outside clients on the public
   port, including requests a plain node forwards there.)
9. Revocation tests. (Done: `crates/wasmkeep-server/tests/revocation.rs`,
   two real nodes over the shared bucket, everything between them over
   TLS. Each test warms up every kind of connection both ways, makes `a`
   stop trusting `b`, and times each refusal from the event: `b`'s
   heartbeat deleted, `b` unable to write its heartbeat, `b`'s heartbeat
   naming a new key while the old process keeps its connections, or `a`
   unable to list the heartbeats. In each, `a` stops sending to `b` (its
   pooled connection unused), `b`'s next request on its kept-alive
   connection to `a`'s cluster port gets a 503 and its new handshakes are
   refused, a WebSocket relayed either way is cut on `a`'s side, an
   `actors.call` in flight either way does not deliver its answer, and
   the next one fails. Disabling any one mechanism fails at least one
   test. Measured with a 100 ms heartbeat (horizon 400 ms: ttl of three
   periods plus 100 ms of skew): requests and handshakes are refused 30
   to 110 ms after a deletion or a new key (the next listing), 355 to 400
   ms after the last heartbeat write, and 255 to 370 ms after listings
   start failing (the horizon from the last listing); WebSockets are cut
   within the next 500 ms check after that, 355 to 400 ms after the
   event in these runs. Changes: an answer from a peer, or to a peer on
   the cluster port, is not delivered once that peer's pin stopped being
   live: checked when the answer is ready, before every frame of its
   body, and every 500 ms while the body waits (a forwarded request gets
   a 503, `actors.call` fails; on the cluster port a 503 that keeps the
   connection, whose next request is refused). A node no longer drops its
   pools when its own heartbeat lapses or its own pin changes (it never
   connects to its own address), so a node cut off from the bucket keeps
   its connections to its peers, which refuse them on their side. Still
   open: a request admitted before the pin lapsed runs to the end (only
   its answer is withheld), and its body still being uploaded is not cut;
   revocation of WebSockets and waiting bodies is polled (500 ms).)
10. Docs and benchmarks. (Done: `crates/wasmkeep-server/benches/cluster.rs`,
   two pairs of nodes over loopback, one plain and one behind cluster
   listeners whose plain addresses lead nowhere; results in
   `bench/results/2026-11-05-d8e9ab7.csv` (and an earlier run,
   `2026-11-05-b07a9d7.csv`) and
   [benchmarks](../benchmarks.md#between-nodes-plain-http-against-mutual-tls).
   On a pooled connection, TLS adds 9 to 12 µs to a forwarded request
   (106.3 to 115.1 µs in the later run; 63.2 µs sent to the owner
   directly) and 15 to 21 µs to an `actors.call` between nodes (133.7 to
   155.1 µs), one request at a time. A full handshake is not measured: connections are pooled, and
   rebuilt only when a pin changes or lapses (forwarding
   drops hop-by-hop headers, so a client's `Connection: close` no longer
   closes the connection between nodes). Operator docs were written with each step (`docs/cluster.md`,
   `docs/security.md`, `docs/deploy/three-nodes.md`, `docs/monitoring.md`);
   `docs/cluster.md` now links the cost and the measured revocation
   times.)
11. `refuse` by default. (Done 2026-11-06, before any release, so no
   running cluster changes behaviour on an upgrade: `wasmkeep serve`
   defaults to `--cluster-plaintext refuse`, and a node started with
   `--node-id` and without `--cluster-listen` refuses to start, naming
   both ways out (a cluster listener, or `--cluster-plaintext accept`).
   A one-node cluster gets a loopback listener
   ([single node](../deploy/single-node.md)). The library's
   `ClusterConfig` keeps `Accept` as its default, for embedders and the
   tests; the CLI is what operators run.)

## Amendment of 2026-11-14: a hello for new pins

Peers now list `nodes/` every ten heartbeat periods and read the objects
of the nodes they know in between
([ADR 0020](0020-one-lease-per-node.md), amendment of the same day). A
new node's pin would then reach them up to 30 s after its start, while
its readiness waits a period and a half for them to have listed it.

### The hello

- After its first refresh of the view (its own listing, after its first
  lease write), a node sends each peer it found a **hello**: `POST
  /_wasmkeep/hello`, empty body, signed as a node call (the cluster
  secret, addressed to that peer, a nonce, the body's hash), on the
  cluster port with TLS, else at the plain address.
- A node that receives one checks it as any node call: the signature and
  its addressee, the timestamp window, the body's hash, the record of
  used signatures (a replay is refused), and in refuse mode only on the
  cluster port. Anything else gets 403 and changes nothing. A valid hello
  asks for a listing of `nodes/` (`wasmkeep_node_hellos_total`).
- A listing asked for, by a hello, by an unknown pin knocking, or by an
  ownership record naming a node this node has never seen, is made at
  once: at most one such early listing a period, none in a period whose
  own refresh was a listing, and one asked for after that at the next
  period. A node so lists at most twice a period, the bound before the
  amendment over TLS (a scheduled or asked-for listing and an early one).
  Strangers cannot send a valid hello; over TLS they can still knock with
  a pin, as before.
- A peer that did not take a hello (no answer, a refused handshake, an
  answer other than 200 or the 404 of 0.4.1) gets it again the next
  period, for three rounds at most. Over TLS the first round is usually
  refused at the handshake (the peer has not listed the new pin yet),
  which makes the peer list; the next round then lands.
- If two nodes start at once, each lists after its own first lease
  write, so the later of the two listings sees the other, whose hello
  then makes the earlier one list.

### What still holds

- **Pins of known nodes** are refreshed every period from the same
  bodies, so revocation is as before: a peer fenced, released, deleted or
  with a new key at its address is distrusted within a period; one that
  stops writing, at its heartbeat's expiry (10 s), also when this node
  cannot read the bucket.
- **Readiness** waits a period and a half after the identity was
  published, as before: the hello lands within milliseconds of the new
  node's first refresh, and a peer lists then or at its next period. On a
  slow bucket (the new node's first listing, or its secret, late) a node
  can be ready a little before every peer listed it; its first calls to
  such a peer are refused at the handshake and sent again (the existing
  retry), a transient, as it was before when a peer's own listing was
  late.
- **An unknown pin** knocking still makes the node list sooner, as
  before; with the scheduled listing every ten periods it also covers a
  node whose hello was lost. Since [ADR 0020](0020-one-lease-per-node.md)'s
  amendment of 2026-11-24 (availability), the node also reads by key the
  node its certificate names, a few names a period: the name is a hint
  of what to read, never trusted itself.

### What got slower, worst cases at the defaults

A node whose hellos do not reach a peer (lost three times, or a node of
0.4.1, which sends none): over TLS, its first handshake with that peer
is refused and makes the peer list within a period, and the call is sent
again once the peer's listing shows it (the existing retry after a
refused handshake). Over plain HTTP, the peer does not know it until its
next scheduled listing (30 s) or until it meets an ownership record
naming it, which makes it list at once: requests reaching that peer for
the new node's actors get a 503 to retry for about a period, not more.
Neither touches ownership.

### Rolling upgrades

0.4.1 answers a hello 404 (`/_wasmkeep/` is reserved and never reaches a
component) and lists every period anyway. A node of 0.4.1 that starts
beside nodes of 0.4.2 sends no hello: see above.

### Tests

`tests/cluster/listings.rs`, plain and over TLS (the cluster suite also
runs from `tests/cluster_over_tls.rs`, every node behind a cluster
listener):
`a_node_that_joins_is_listed_by_its_peers_within_a_period` (fails without
the hello, over TLS too), and
`a_node_without_hellos_is_found_by_the_scheduled_listing` (the 404 of
0.4.1 changes nothing). `tests/cluster_tls.rs`: the test's stranger
heartbeats, which say no hello, are now waited for a scheduled listing
(`settle_joined`, ten periods and a second) before their pins are
expected trusted; what is checked about pins is unchanged.
`cluster::tests::only_a_nodes_signed_hello_asks_for_a_listing`: unsigned,
addressed to another node, for another path, with a body, with another
method, replayed, and on the public port in refuse mode, a hello is
refused and asks for nothing.

## Amendment of 2026-11-20: trust on a slow bucket

[ADR 0020](0020-one-lease-per-node.md), amendment of the same day, changes
how a node reads the heartbeats its trust table comes from: at once, each
within a read attempt, a peer whose read fails kept as last read, and a
peer whose trust would end before the next round read early. What this
record decided about trust holds:

- **Revocation** is still the heartbeat expiring or changing. A peer
  whose read fails keeps the pins its last heartbeat published only until
  that heartbeat's horizon; no read result extends it but a newer
  heartbeat. A heartbeat dated ahead of this node's clock is trusted one
  horizon from when this node first read it, not from its date, so a peer
  with a fast clock is not trusted for that much longer after it stops: a
  peer that stops writing is distrusted at most 10 s after this node first
  read its last heartbeat, and at most 11 s after that write while the
  clocks keep within the allowed skew.
- **Pools.** A peer kept as last read has the same pins at the same
  address, so a failed read no longer risks dropping every pooled
  connection; an address that changes pins or loses its node still drops
  them, as before.
- **A connection to a lapsed address** still waits up to 3 s for a read
  that renews it (step 6).

Tests: `tests/cluster/slow_bucket.rs`, which runs over TLS from
`tests/cluster_over_tls.rs` too, and
`cluster::tests::a_heartbeat_dated_ahead_is_trusted_one_horizon_from_its_first_read`.

## Amendment of 2026-12-24: ready once the peers have taken the hello

Over TLS a node says it is ready a period and a half (4.5 s) after its first
heartbeat landed: its peers should have read its new pin by then. They usually
have it within a tenth of a second, and a restarted node waits all the same.

**A node is now ready as soon as every live peer has taken its hello. The period
and a half stays as the limit.** Nothing is new on the wire.

### What a hello that is taken proves

It is a call on a connection of its own, over TLS on both sides, answered 200.
The peer answers only after three checks that exist already:

- at the handshake, the certificate's pin is one that a live heartbeat publishes,
  as the peer last read it (`PinnedClientVerifier`);
- on the request, that heartbeat is the one of the very node id that signed the
  hello, also in a process with several node ids (`sender_presented`, ADR 0038);
- the signature is a node's, for this peer, and was never used before.

A process makes its key when it starts and writes it nowhere. So the pin can only
come from an object that **this process** wrote at `nodes/<id>`, and that the peer
read after that write. (A runtime restarted in place, within its process, keeps the
key: the pin the peer trusts may then come from the runtime before it, and is the
right one all the same.) An earlier process with the same id had another key, and
nobody else can finish the handshake: there is no answer to replay. The new node
checks the peer's pin on the same connection, so the answer is that peer's.

The same read gives the peer both directions at once: whom it accepts, and which
pin it expects at the node's address (`refresh_trust`), right before it publishes
its view of the nodes for routing (`apply_view`).

### Who has to have taken it

Every node that the new node's own view shows live, with its app, at the moment it
judges itself: only nodes of the same app send it requests. The view must come from
a listing of `nodes/` that this runtime made itself, begun **after** its own first
heartbeat landed, and that succeeded. A view from reads by key does not count,
whoever made them: with a first listing that failed it shows no peer at all.

- **A peer it does not know yet**, one that starts at the same moment, wrote its first
  heartbeat after that listing, so after this node's own had landed. Its first listing
  finds this node, and it can call it. The other way round there is a gap: its port is
  open while that listing runs, or for longer if it fails, and it refuses this node's
  calls until then. The question below covers it for forwarded requests. The floor
  adds to it only where no peer is live; beside a live one, with another still
  starting, there is only the question.
- **A peer that is paused, cut off or slow**, but still live by its lease: it does
  not take the hello, and the limit holds. If its lease runs out first it leaves the
  view, and is waited for no more.
- **A peer with no cluster listener**: its answer over plain HTTP proves nothing
  about a pin, and does not count. The limit holds. It gets one hello all the same, so
  that it reads this node at once.
- **No other live node**, by such a listing: ready at once if no other node wrote a
  lease for this app within a day. If one did, stopped or not, the whole cluster may be
  starting, and one heartbeat period (3 s) is kept as a floor. A cluster of one node
  pays nothing, if its node id is always the same (a new id at each start leaves the lease of
  the one before it, and pays the floor); the very first start of a new cluster has no such lease and is left to
  the question below.
- **A node of 0.18.3** makes the same three checks and answers in the same way. It
  counts as any other. Its own readiness waits as it did.

A hello that was not taken, whatever came of it, is sent again after 0.1 s, then twice
as long each time, up to a second, until the limit. The first refusal is what makes the peer read: by key
if the certificate names the node, else by a listing. Once ready by this rule, a
node does not go back when another peer appears. After an outage long enough for its
peers to have dropped its pin, no hello is sent again: beside a live peer the period
and a half counts anew, as before.

### Before the first forward to a peer

A client's request that met a refused handshake was answered 503: its body streams, so
it cannot be sent twice. Now, before the first request to a process of a peer that never
took a hello from this one, the node says hello and waits for it to be taken. It waits
only while the peer refuses it (the handshake, or a new TLS connection closed before the
hello was written), a period and a half at most. A peer that gives no answer within a
second, or fails in another way, is not waited for: the request goes and meets it
itself, a second later than it did, once. One question per process of a peer and
publication of this node's identity, shared by the requests that wait. The hello that
made the node ready already counts, a peer that refuses a later connection is asked
again, and a node that receives a hello asks its sender at once, so that a request
seldom has to.

- **A placement does not wait** (ADR 0041): a node that was not asked yet is asked, and
  another one taken.
- **`actors.call` and a WebSocket upgrade** do not ask. Refused, they are sent once more,
  as before: after this node's next heartbeat landed, and two periods more. The peer
  reads that heartbeat in one of those periods, unless its bucket fails it; then the
  second try fails too, and the caller is told.

### What a stranger gains

Nothing: no request, answer or read is added. A certificate that no heartbeat
publishes is refused at the handshake, as before; it costs the peer at most one
early listing a period and a few reads by key, each name once a period, however many
names are tried. A hello repeated by an honest node stays within the same bounds. The
answer has no body, and only a node whose pin is already trusted ever gets it.

### What else rested on those 4.5 s

Readiness is asked by whoever sends traffic: a load balancer, a rolling restart.

- **Peers that refuse the node's calls, or call it with the old pin**: what the wait
  was for, and what the answer proves is over.
- **A drain that hands its actors over** (ADR 0014), which a rolling restart begins
  once this node is ready: the draining node chooses among the nodes in its view.
  This one is there, as the answer shows.
- **The witness** (ADR 0046) and **the alarm sweep** (ADR 0009) ask the view and the
  leases, never readiness.
- **A cluster without TLS has no such wait at all.** Whatever else depended on it
  would already fail there, and the cross-node suite runs both ways. (One thing did, and the
  start check's 15 s hid it there: the next item.)
- **The floor for signatures** (added on 2026-12-25). A node refuses every call signed
  before its runtime began plus the clock skew allowed (1 s): only the process before it could
  tell whether such a call was used. The 4.5 s covered that second, and a start that waits for
  nothing over a fast bucket does not, with TLS or without. The refusal stays as it is, and
  **the node is not ready before that second is over** (and two milliseconds, since dates are
  whole milliseconds), for each runtime of a process, also one started again in place. A node
  that is alone waits too: its view cannot rule out a peer that joins, or one whose lease is
  gone and whose process still calls. So the reason ends once and never comes back.

  The wait is in the readiness and not before the lease, because clients come to a node that says it
  is ready, and its actors are called from then on. What peers send by themselves earlier does no
  harm: a placed event that is refused runs at its sender, a take is sent again for 2 s, an alarm
  stays where it was, a witness call counts as no answer, and a forwarded client request is not
  signed in this way. **What is left:** an `actors.call`, or a WebSocket handed over by a front, to
  an actor that this node took before it was ready, or from a peer whose clock is behind this
  one's by more than has passed since: the caller gets a 503, though the call did not run and
  could be signed again. The same holds in every version before this one.

Everything else readiness asks stays: the start check, the cluster secret, a valid
lease, the app's own checks, the disk.

### Beside it: the start check's second read

The start check (ADR 0020, section 1) reads the node's lease object, waits for what
an earlier process may still have, and reads again. It slept half a period (1.5 s)
before that second read, also when there was nothing left to wait for. It now sleeps
no longer than what is left. The wait itself is the same, there are two reads as
before, and the first lease write is still conditional on the version read last:
whoever wrote in between makes it fail.
