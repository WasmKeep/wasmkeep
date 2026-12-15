# 0055. Pool limits for a whole cluster

- Status: accepted (2026-12-15), built in `0.16` with the answers of
  "Amendment of 2026-12-15" to its build questions.
- Milestone: `0.15.0` for this record; the build is planned for `0.16.0`
  (the [roadmap](../../ROADMAP.md), "Next"), gated on the app's upgrade
  floor at `0.16` ([section 10](#10-the-gate-and-mixed-versions)).
- Follows: [ADR 0032](0032-external-databases-and-brokers.md) (bindings,
  pools, the amendment of 2026-12-12 for several hosts),
  [ADR 0020](0020-one-lease-per-node.md) (the node lease, the fence),
  [ADR 0014](0014-draining-a-node-and-moving-an-actor.md) (drain states),
  [ADR 0037](0037-socket-session-admission.md) (the descriptor budget),
  [ADR 0038](0038-several-apps-per-process.md) (several apps in one
  process) and [ADR 0043](0043-rolling-upgrades.md) (floors, words and
  the format table).
- Amends, when built:
  - ADR 0032, section 3: a `pool-total` key on a connection, and its
    word on the manifest line.
  - ADR 0032, section 7, "What the database sees": with a total, the
    connections the nodes hold are bounded by the total
    ([section 7](#7-the-bound-stated)), not by nodes × `pool`, and a
    rotation no longer doubles them.
  - ADR 0032, section 11: the series of
    [section 11](#11-metrics-and-cluster-status).
  - The connector guides (`docs/connect-*.md`), "Pool sizing": the
    advice to size the database's limit above 2 × nodes × `pool` applies
    to a binding without a total only.

## Context

A binding's `pool` is a bound **per node** (ADR 0032, section 7): one
pool per node, app and binding, at most `pool` connections, idle, in use
or closing. So the connections a cluster holds for a binding are at most
nodes × `pool`, and twice that while a URL rotates.

That number moves with the cluster. An operator who adds a fourth node
to carry more actors also adds a quarter more connections at the
database, and must lower `pool` in the project file, by a deploy, to
keep the product where it was. A database's connections are its scarcest
resource (a PostgreSQL backend is a process), and its limit is one
number for the whole cluster: the role's `CONNECTION LIMIT`, a pooler's
`max_client_conn`, a server's `maxclients`. Scaling WasmKeep out should
not change what the database sees.

What the nodes have to agree with:

- **Membership is read, not agreed.** Each node writes its lease, the
  heartbeat `nodes/<id>`, every heartbeat period (3 s by default) and
  reads the heartbeats of the nodes it knows every period; it lists
  `nodes/` every ten periods (30 s), which is how it finds a node it did
  not know, unless that node said hello first. Two nodes can hold
  different views for that long. No node is a coordinator.
- **A node knows when it must stop.** Its lease is valid for 8 s after
  its last write (the 10 s ttl less a 2 s margin). A peer writes a silent
  node `fenced` 15 to about 21 s after its last write, and a node that
  stops cleanly writes itself `released`. The lease timings tolerate 1 s
  of clock skew. Actor ownership already rests on this, and nothing else
  in a cluster orders two nodes.
- **The bucket's writes are conditional and its reads see the last
  write**, which WasmKeep already requires.
- **A pool has rules that use its size**: each class of a shared binding
  holds at most `pool − 1`; a binding lends at most `pool − 1`
  connections to transactions across calls (one, for a pool of 1); at
  most 4 × `pool` calls wait. A Redis cluster's connections to all its
  primaries share the one bound. The connections that ask Redis
  sentinels for the primary are outside it.

A rule that splits a total by each node's own view of the membership is
exact only while the views agree, and they do not while a node joins.
This record makes the bound independent of the views.

## Decision

A binding may state a **total** for the whole cluster. Each node
publishes, on its lease, the number of connections it may hold for that
binding: its **claim**. A node lowers its claim freely and raises it
only after reading that the claims of all nodes still fit in the total.
The equal split over the nodes says what each node asks for; the claims
are what keeps the bound.

### 1. The key: `pool-total`

```toml
[connections.main]
kind = "postgres"
classes = ["orders", "_front"]
pool-total = 40                 # connections for the whole cluster
# pool = 16                     # optional with a total: the most one node holds
```

- `pool-total` is the most connections the nodes of the app hold for the
  binding, all together: 1 to 4096, at least 2 when several classes
  share the binding. Without it nothing changes: `pool` is the bound per
  node, as today.
- With a total, **`pool` is a ceiling per node**, no longer the size of
  each node's pool. When the file does not write it, the ceiling is the
  node's `--max-connections-per-binding` (32 by default), which still
  applies in every case and still sizes the descriptor budget (ADR
  0037). `pool` above the total is refused.
- **A node's bound** is its confirmed claim
  ([section 4](#4-lowering-and-raising-a-claim)), and a claim is never
  above the node's part ([section 3](#3-a-nodes-part-the-equal-split)),
  `pool` or the node's limit. Wherever ADR 0032 and the guides size a
  rule by `pool` (the `pool − 1` of a class, the `pool − 1` lent to
  transactions, the 4 × `pool` waiters), a binding with a total uses the
  node's bound.
- **In the manifest**, the connection line gains a word after the
  classes, `pool-total=<n>`, beside the words of `0.15`. Its `<pool>`
  field carries the ceiling: the file's `pool`, or the total when the
  file writes none (each node clips it to its own limit, as today).
- **A node that is not in a cluster** has the whole total: its bound is
  the least of the total, `pool` and its limit.

### 2. Claims: what a node publishes

For each binding with a total in the version it runs, a node writes on
its lease the word `pool:<binding>=<claim>` (heartbeat line 11, among
the capability words; a reader that does not know a word skips it). At
most 8 bindings, so at most a few hundred bytes. Nothing else is written
anywhere: no new object, no request beyond the lease write a node
already makes every period.

One rule ties the word to the pool, and the bound rests on it:

> **The claim a node's lease shows is never below the connections that
> node holds for the binding** (idle, in use, closing, and both pools
> during a rotation). To hold fewer, it first closes, then writes the
> lower claim. To hold more, it first writes the higher claim, then
> opens.

Which claims count: the claim on the lease of every node of the app,
**until that node's actors are free** (ADR 0020): a `released` lease no
longer counts; a silent node's claim counts until a peer has fenced it;
and the claim of a node fenced by hand (`wasmkeep cluster fence`) counts
for the 15 s its actors stay held, since its process may run until its
next lease write is refused. A lease that still counts and shows no
claim for the binding (its node has not loaded the version yet, live or
silent) is **unknown**, and no node raises while one is.

### 3. A node's part: the equal split

A node's **part** is what it asks for. It is computed from the leases
alone, never from what a node suspects or has backed off, so that nodes
reading the same leases compute the same parts:

- **The nodes that count** are the live nodes of the app in state
  `serving`, `draining` or `stuck` (ADR 0014): each still runs actors. A
  `drained` node counts only for a binding that lists `_front`.
- Sorted by node id, with *n* nodes and a total *T*, the node of rank
  *r* (from 0) has ⌊*T*/*n*⌋, and one more when *r* < *T* mod *n*. The
  parts add up to *T*.
- **No part is too small to use.** A binding one class uses needs 1
  connection; one several classes share needs 2 (a class holds at most
  the bound less one). Call it *m*. When ⌊*T*/*n*⌋ < *m*, the first
  ⌊*T*/*m*⌋ nodes by id have *m* and the others have **0**
  ([section 8](#8-a-node-with-no-share)). There is no minimum of 1 per
  node: it would let *n* nodes hold *n* connections under a total below
  *n*.
- **Not weighted by actors.** Placement at wake-up and rebalancing
  already even out what the nodes run; a front runs on every node; and a
  weight that follows the load would change every part every period,
  each change a lowering on one node and a wait on another. Borrowing an
  idle part is left for later
  ([Not decided here](#not-decided-here)).

A part capped by `pool` or by a node's limit is not handed to another
node: the total is then not reached, which the status shows.

### 4. Lowering and raising a claim

**Lowering is free and takes effect at once.** When its part falls (a
node joined, a deploy lowered the total), a node stops opening
connections past the new bound, closes its idle ones at once and each
one in use as its call ends (a connection lent to a transaction when the
transaction ends, within `transaction-timeout-ms`). It writes the lower
claim once it holds no more than that.

**Raising is checked.** A node whose part is above its claim:

1. writes its lease with the higher claim, and waits for the write to be
   acknowledged;
2. then lists `nodes/` and reads every lease the listing names, not only
   the nodes it knew;
3. adds up the claims that count
   ([section 2](#2-claims-what-a-node-publishes)), its own included. If
   the sum is within the total, and no lease that counts is unknown,
   the raise is **confirmed** and the node may open up to the new claim.
   If not, it keeps its old bound, writes its lease with the old claim
   at the next period, and asks again later.

A node asks only when it has reason to believe the raise will pass:

- **from a claim of 0** (a node that just started, or whose lease
  lapsed), at once;
- **otherwise, once its part has stayed above its claim for ten
  heartbeat periods** (30 s). A node that restarts comes back within
  that time and finds its part untaken, so a rolling restart moves no
  claim on the nodes that stay.
- **A raise refused** is asked again after one period plus one period
  per rank of the node among the live nodes, so two nodes that refused
  each other do not ask together again.

One listing and its reads per raise; raises follow membership changes
and deploys, not traffic.

**A lease that lapses ends the claim.** A node whose own lease is no
longer valid already drops every actor. It also cancels the connector
calls in flight, as a stopped event does, closes every pool of a binding
with a total, and holds a bound of 0. A checkout verifies the lease
first. When the lease is valid again the node starts from a claim of 0
(its first writes still show the slots that are `closing`), like a node
that just started.

### 5. Why the sum holds

Take the nodes that hold a valid lease. Each holds at most its confirmed
claim, and its lease shows at least that
([section 2](#2-claims-what-a-node-publishes)). Among the raises
confirmed so far, take the one whose listing started last, by node *i*.
For any other node *k*:

- if *k*'s lease showed its present claim when *i* read it, *i* counted
  it;
- if *k* raised after *i* read it, *k* wrote, then listed, after *i*'s
  write was acknowledged, so *k*'s sum included *i*'s raised claim, and
  *k*'s listing started later than *i*'s: against the choice of *i*;
- if *k*'s lease did not exist when *i* listed, *k* started later, from
  a claim of 0, and its own raise is the previous case;
- if *k* lowered since, *i* counted more than *k* holds.

So the last confirmed raise saw a sum, within the total, of claims each
at or above what its node holds now. Lowerings only reduce it. When no
raise has been confirmed since the total last changed, the same holds
from the first moment the claims fit in it: every raise after that
moment is checked against it. The
argument uses three things and no more: the rule of section 2 on every
node; a read that follows the acknowledged write and covers every lease
under `nodes/`; and a bucket whose reads see the last write. It does not
use the parts, so views that differ cost availability
([section 6](#6-while-the-membership-changes)), never the bound.

A node that leaves the count has stopped by then: a `released` lease is
written after the node closed its pools, and a fenced node leaves the
count when its actors are free, at least 15 s after a last write whose
lease the node itself held valid for 8 s only.

### 6. While the membership changes

At the default periods (3 s heartbeat, 10 s ttl):

| Change | What the nodes do | For how long a node has less than its part |
|---|---|---|
| A node joins | It claims its part and is refused while the others still hold theirs. Each of them sees it at its next read (a hello) or listing, lowers, and writes. The joiner's next ask passes | From its start: two to three periods (6 to 9 s) with a hello, up to a listing (30 s) more without; plus the longest call or transaction then running on a connection a peer must close. Until then the joiner answers as in [section 8](#8-a-node-with-no-share) |
| A node stops cleanly | It closes its pools, then writes `released`. The others ask after ten periods | Nobody has less. The total is under-used by that node's claim for about 36 s |
| A node restarts within 30 s | It claims its part from 0; the others never raised | One period and a listing after its start |
| A node is drained | It keeps its part while `draining` or `stuck`. Once `drained` it lowers to 0 (unless the binding lists `_front`), and the others ask after ten periods | Nobody has less |
| A node is killed, or its machine is lost | Its claim counts until a peer fences it (15 to 21 s after its last write); the others then ask after ten periods, and a node at 0 at once | Nobody has less. Under-used for 45 to 57 s |
| A node cannot reach the bucket | Its lease lapses 8 s after its last write: it closes its pools and answers `unavailable`. It is fenced like a dead one, or renews first and claims again from 0 | That node, until it renews and its ask passes |
| A process is frozen, then resumes | See [section 7](#7-the-bound-stated) | |
| A deploy raises the total | Each node that loaded it asks after ten periods; the checks use the new total | Nobody has less |
| A deploy lowers the total, or adds one to a binding | Each node lists `nodes/` when it loads the version, takes the least of what it held and its new part, and lowers as above. No raise passes until every live node shows a claim | Nobody waits. The old bound holds until the last node has loaded the version (a deploy check period, 3 s), its calls in flight have ended, and the claims fit in the new total: at once when the nodes computed the same parts, and after a listing (30 s) at most when a node that joined or changed state during the deploy made them differ. No raise passes meanwhile |
| Two nodes' views differ | The parts they compute differ; the one that computes too much is refused, the one that computes too little under-uses | Until the views agree: a listing at most |

### 7. The bound, stated

For a binding with a total *T*, once every node of the app runs a
version with that total and the claims have fit in it once:

> **The connections that nodes holding a valid lease keep open for the
> binding (idle, in use and closing, every pool and every endpoint
> together) never exceed *T*.**
>
> **Beyond it, the database may still count the connections of
> processes that stopped without closing them: at most the last claim of
> each such process, until it resumes or the server drops them.**

The first part has no transient: not while a node joins, leaves, is
drained or goes silent, and not during a URL rotation
([section 9](#9-what-counts)).

The second part is what no rule between nodes can remove. A process
that is frozen (a stopped process, a paused machine), or whose machine
lost power or its network, cannot close its sockets, or its close never
reaches the server. Its peers fence it and, about 45 s after its last
lease write at the earliest, take its part. From then the database
holds, above *T*, the connections that process had open: at most its
last claim, so at most `pool`, the node's limit (32) or its part,
whichever is least. With a total of 40 on four nodes, that is 10 per
such process. They are idle, except statements already running, which
the server-side timeouts of ADR 0032 end. They go when the process
resumes (it finds its lease invalid before any checkout, and closes
them) or when the server's keepalive or idle timeout drops them; the
guide says to set one (`tcp_keepalives_idle` and `tcp_user_timeout` for
PostgreSQL).

Two more limits on what is promised:

- **A deploy that lowers the total, or adds one**, is in force once
  every node has loaded it and the claims fit in the new total
  ([section 6](#6-while-the-membership-changes): seconds, a listing at
  most). Until then the bound is the one before: the larger total, or
  nodes × `pool`. Each node only lowers during that time, and no raise
  passes.
- **It bounds connections the nodes hold, not work at the server.** A
  statement the host gave up on can run after its connection closed; its
  slot stays counted as `closing` (ADR 0032, section 7), which is
  accounting. ADR 0032's sentence stands: a hard ceiling is admission
  control at the database or in front of it. With a total, that ceiling
  is sized at **the total plus the ceiling of each node that may be
  stopped at once** (one, for most clusters), and no longer above
  2 × nodes × `pool`.

The argument assumes what the node lease assumes: clocks within 1 s of
each other, and a process that judges its lease by a clock that kept
running. A machine suspended and resumed with a stale clock may believe
its lease valid until its next lease write is refused (one period); for
that time it may use connections its peers already count as given back.

### 8. A node with no share

A node whose bound for a binding is 0 (its part is 0, or its claim is
not confirmed yet) opens nothing: no connection, no name resolved, no
probe. Every call on the binding fails at once, without waiting, with
`unavailable("no pool share")`. Nothing was sent, so it is safe to try
again, as `pool busy` is, and the SDKs' guidance for `unavailable`
applies unchanged. A `begin` answers the same.

- **A node that just joined** answers so for the seconds of
  [section 6](#6-while-the-membership-changes). It is ready for
  everything else: readiness does not wait for a claim
  ([Build questions](#build-questions)).
- **A total below what the nodes need** (*T* < *m* × *n*) leaves the
  last nodes by id with no share for good. An actor placed on such a
  node cannot use the binding until it moves or the total is raised:
  placement does not read claims. `wasmkeep deploy` refuses a total
  below *m* × the live nodes of the app, which covers the day of the
  deploy only: a node added later is not refused, it gets no share. The
  status and a metric say so
  ([section 11](#11-metrics-and-cluster-status)), and the guide says to
  keep the total at or above *m* × the nodes the cluster may grow to.
- The call is not forwarded to a node that has a share
  ([Alternatives](#alternatives)).

### 9. What counts

| Connection | Against the node's bound, so within the total |
|---|---|
| Idle, in use, `closing` | Yes, as in a pool today |
| Lent to a transaction across calls | Yes, as in use. A node lends at most its bound less one (one, for a bound of 1), so across the cluster at most *T* less the number of nodes that have a share. A lowering does not take a lent connection back: it is closed when its transaction ends |
| The cancel of a PostgreSQL statement, the `KILL QUERY` of a MySQL one | They use the slot of the connection they end, which stays `closing` until they are answered: counted once, as today |
| The old and the new pool during a URL rotation | **Both under the one bound.** The new pool opens a connection only as the old one closes one, so calls may wait, or answer `pool busy`, for the length of the calls still running on the old URL. Without a total a rotation still overlaps, as today |
| Through a pooler in transaction mode (`pooler = "transaction"`) | The total counts the node's connections **to the pooler**, to compare with its `max_client_conn`. Server sessions are the pooler's: at most its own pool size, and at most *T* at once from this binding, one per statement running and one per open transaction |
| A Redis or Valkey cluster (`mode = "cluster"`) | One bound for the connections to all primaries together, as today, and one total. A single primary sees at most *T* from the binding, and about *T* divided by the primaries when keys are spread. The question a connection asks about the shards rides that connection |
| Redis Sentinel (`mode = "sentinel"`) | The connections to the primary count. The questions to the sentinels do not: they go to other servers, one at a time per node and binding, so a sentinel sees at most one connection per node |
| NATS | Yes, as any kind |

**No bound per primary is added.** A second split, of each node's bound
over the primaries, would follow the slots' traffic and a map that
changes; an operator compares *T* with each primary's `maxclients`,
which is the worst case.

The waiters stay per node: at most 4 × the node's bound per binding,
each for 1 s at most.

### 10. The gate and mixed versions

New on the wire, so gated by ADR 0043's rule:

- the word `pool-total=<n>` on a connection line, which a node before
  `0.16` reads as not a connection line: it would refuse the manifest;
- the words `pool:<binding>=<claim>` on a lease, which every reader
  skips when it does not know them.

**Row in `upgrade::FORMATS`:** `connection total`, since `0.16`, gated
on the app's upgrade floor at `0.16`, on every live node of the app
running `0.16` or later, and on a capability word, **`pool-total`**,
announced by every node that keeps claims. `wasmkeep deploy` and a
restore that brings such a version check it, as they check the
connection keys of `0.15`.

**Before the finalize a `0.16` node writes exactly what `0.15` does.**
No version carries a total, so no node writes a claim, and every pool is
sized per node. A node of `0.15` therefore never shares a binding with
nodes that count claims: none is written while it can be live, and after
the finalize it cannot start. There is no cluster in which some nodes
split a total and others hold `pool` each.

**Nodes of other apps** in the same bucket read these leases and skip
the words; claims are counted among the nodes of one app only, since a
binding, its pool and its URL belong to one app (ADR 0032, section 7).
A process that serves several apps writes one lease per app, each with
that app's claims.

**A version without the total**, deployed over one that had it, is a
version of today: each node returns to `pool`, stops writing the claim,
and the bound is nodes × `pool` again from the first node that loads it.

The mixed-version script gets two lines: before the finalize, a deploy
with `pool-total` is refused and names what blocks; after it, the same
deploy is taken and every node shows a claim.

### 11. Metrics and cluster status

With `tenant`, `app` and `binding`, beside the series of ADR 0032,
section 11:

- `wasmkeep_connect_pool_total`: the total of the version the node runs
  (absent without one).
- `wasmkeep_connect_pool_claim{state}`: `confirmed` (the node's bound),
  `asked` (a raise written and not yet confirmed) and `part` (what the
  split gives it).
- `wasmkeep_connect_pool_claims_sum`: the sum of the claims that count,
  as of the node's last read of the leases. Above the total, it shows a
  raise in progress on some node, or a lowering deploy in progress.
- `wasmkeep_connect_pool_raises_total{outcome}`: `confirmed`, `refused`
  (the sum did not fit), `unknown` (a live node shows no claim).
- `wasmkeep_connect_no_share_total`: calls answered
  `unavailable("no pool share")`. They also count in
  `wasmkeep_connect_calls_total{outcome="unavailable"}`.

`wasmkeep_connect_pool_connections` is unchanged, and its sum over the
nodes is what to compare with the total.

`wasmkeep cluster status` shows, per binding with a total: the total,
each node's claim, their sum, and a warning when a node that counts has
no part (`main: total 4 below 2 × 3 nodes`) or when the sum has been
below the total for longer than a raise takes (a ceiling caps a part).

## Consequences

- Adding a node no longer adds connections at the database. It lowers
  each node's bound instead, so the per-node rules bite sooner: a class
  holds at most the bound less one, and `pool busy` comes earlier on a
  node whose load is above the average.
- The database's own limit can be sized at the total plus a node's
  ceiling, and stays the hard ceiling for what this record does not
  bound (section 7).
- A node that joins cannot use a binding with a total for some seconds,
  and its callers see `unavailable`. A rolling restart costs each node
  about a period, since its part is kept for it.
- A share freed by a node that left is taken about half a minute later,
  and almost a minute after a death. Capacity returns slowly on purpose:
  it is the price of never passing the total.
- An app whose total is too small for its nodes has nodes on which the
  binding never works, and actors placed there fail their calls. That is
  visible, and is the operator's to fix; nothing moves the actors.
- A URL rotation under a total can refuse calls for a moment, where it
  doubled the connections before.
- No object is added to the bucket and no request per period; a lease
  grows by a few words; a raise costs one listing.
- Bindings without `pool-total` are untouched, in the file, in the
  manifest and at run time.

## Alternatives

- **Each node takes the total divided by the nodes it sees, no claims.**
  The least to build, and exact while views agree. While a node joins
  they do not: *n* nodes each holding ⌊*T*/*n*⌋ and a newcomer holding
  ⌊*T*/(*n*+1)⌋ pass the total by up to *T*/(*n*+1) until the last of
  them has listed `nodes/` and its calls have ended, up to 30 s and a
  call. A newcomer made to wait a fixed time instead (longer than a
  listing) waits 36 s at every start and still rests on a bound on how
  late a view can be, which nothing enforces. The claims cost one word
  on a lease and give a bound that does not depend on views.
- **A lease per slot in the bucket**: *T* objects per binding, each
  taken by a conditional write and renewed. Exact, and a node takes only
  what it uses. It costs a write per connection per renewal period for
  ever (40 connections renewed every 3 s is 13 PUTs a second, against
  none here), a takeover rule for the slots of a dead node that is the
  node lease again, and a bucket request on the path of opening a
  connection.
- **One object per binding holding every node's count**, written
  conditionally. One contended object in place of leases every node
  already writes, and a second place where a dead node's entry must be
  aged out.
- **Server-side limits only**: PostgreSQL's `CONNECTION LIMIT` on the
  role, a pooler's `max_client_conn`, `maxclients`. They are the hard
  ceiling and stay recommended. Alone, they turn the excess into failed
  connects on whichever node asks last: `unavailable` after a dial and a
  backoff of up to 10 s on that binding, with no fairness between nodes,
  and for Redis a limit shared with every other client of the server. A
  node that knows its bound refuses before it dials.
- **Do nothing**: keep `pool` per node and the guide's advice to divide
  by hand. Every change of the node count then needs a deploy to keep
  the product, in the right order (lower before adding, raise after
  removing), and a mistake is found at the database.
- **A minimum of one connection per node.** It passes the total as soon
  as there are more nodes than connections, which is the case the total
  exists for.
- **Parts weighted by the actors a node holds, or by its recent calls.**
  See section 3: the weights change every period.
- **Forwarding a call from a node with no share to one that has.** A
  second hop inside a host call, with the statement and its parameters
  crossing between nodes, and a failure model of its own
  (`unknown-outcome` when the hop is cut). Placement that avoids a node
  with no share would be the better fix and is not decided here.
- **A coordinator node that hands out shares.** WasmKeep has no
  coordinator, and electing one for this would be a second lease.

## Failure cases

| Case | What happens |
|---|---|
| Two nodes raise at the same time | Each wrote before it listed, so at least one sees the other's raised claim. If the two do not fit, one or both are refused and ask again at different times |
| A raise's lease write has no answer | Not acknowledged: the node does not list. The lease's own rule decides whether the write landed; the claim it shows is at or above what the node holds either way |
| A node dies between writing a raised claim and using it | Its lease shows the raised claim until it is fenced: the others count more than it held. Under-use, 15 to 21 s |
| A node's lease is deleted by hand while it runs | Its claim leaves the count while its process still holds its connections, until its next lease write is refused and it stops: one period. A node that asks from 0 in that period may be confirmed, so the total can be passed by the deleted node's claim for one period. `cluster fence` does not have this hole and is the command to use |
| A lowering waits on a long call | The lower claim is written when the call ends, at the node's largest call timeout at most; a joiner waits that long |
| A node cannot load the version that adds the total | Its lease shows no claim: no raise passes on any node, each keeps the least of what it held and its part, and the status names the node. The same while such a node is silent, until it is fenced and its actors are free |
| A process frozen for longer than the fence, then resumed | Its connections stayed open at the database above the total (section 7). On resuming, it finds its lease invalid, or fenced, and closes them before anything else |
| The clock of a suspended machine is stale on resume | It may use its old bound until its next lease write is refused: one period (section 7) |
| The bucket is unreachable for every node | Each lease lapses after 8 s: every pool of a binding with a total closes, and calls answer `unavailable`, as the actors' events already stop |
| A binding's ceiling (`pool`, or a node's limit) is below its part | The node claims the ceiling; the rest of its part is used by nobody |
| The total is lowered below what is in use | Each node closes down to its new part as calls end; calls beyond it wait or answer `pool busy` |

## Tests

- **Simulation** (`sim/`): a model of nodes that raise, lower, join,
  stop, lapse and are fenced, over a bucket with the lease's timings and
  skew; the property is section 7's first sentence at every step. Seen
  failing with the listing of a raise replaced by the node's view, with
  the write moved after the read, and with a silent node's claim dropped
  when it leaves the view instead of at its fence.
- **Cluster tests** (`crates/wasmkeep-server/tests/cluster/`), against a
  server that counts its connections: three nodes and a total of 12 hold
  4 each; a fourth node started under load, the count read at the server
  every 100 ms never above 12, and each node at 3 afterwards; a node
  killed, its part taken after its fence and not before; a node
  restarted within 30 s moves no claim; a total of 2 on three nodes
  leaves one with `no pool share` and the status says which; a rotation
  under load never above the total; a lease lapse closes the pools.
- **Transactions**: with a bound of 3, two transactions are lent and a
  third `begin` waits; a lowering to 2 during them closes each at its
  end.
- **Redis cluster**: the connections to all primaries together stay
  within the node's bound.
- **Mixed versions**: the two lines of section 10.

## Soak cell

After the build, on a three-node cluster against a real PostgreSQL and
a real Redis cluster, each binding with a total: calls at a steady rate
for 12 hours while a fourth node is added and removed every 20 minutes,
one node is restarted every 30 minutes and one is killed every 2 hours.
It reports: the highest connection count the servers saw for the role
and per primary (at or below the total); calls answered `no pool share`
and for how long after each join; the time a freed share stayed unused
after each stop and each kill; `pool busy` per node.

## Build questions

1. **Readiness.** Whether a node that just started reports ready before
   its first claim is confirmed (decided here: yes), or waits for it up
   to a bound when its app has a binding with a total, so a load
   balancer sends it nothing for those seconds.
2. **A drained node and the front.** A drained node keeps running and
   forwarding. If its front never runs a guest's connector call, it
   needs no part for a binding that lists `_front`, and the exception of
   section 3 goes.
3. **Where the claim words go.** Line 11 of the lease is read as words,
   and unknown ones are skipped by every reader checked; the build
   confirms it for the oldest version a `0.16` cluster can meet, or
   writes the claims on the load line, whose unknown keys are skipped
   too.
4. **The wait before a raise.** Ten periods cover a restart; a node that
   takes longer to come back finds its part taken and waits as a joiner
   does. Whether the wait should be a node setting.

## Not decided here

- **Borrowing.** A node whose part is idle could lend it to one whose
  part is short, and take it back when it needs it. The claims allow it
  (a claim above the part, lowered when the owner asks); the cost is a
  wait for the owner while the borrower's calls end.
- **Placement that reads claims**, so an actor is not woken on a node
  with no share for a binding its class uses.
- **A bound per primary** of a Redis cluster.
- **A total across apps** that share one database: a binding and its
  pool belong to one app.

## Amendment of 2026-12-15: as built in 0.16

The record is accepted and built in `0.16` as written, with the answers to
its build questions and what the build found.

**The build questions.**

1. **Readiness: ready before the first confirmed claim**, as decided. The
   readiness check (`/_wasmkeep/ready`) reads only the node's own flags:
   shutting down, the bucket, the cluster secret, the disk, the deployed
   version, the app's secrets. It never waits for a connector. A node that
   just joined is ready, and calls on a binding with a total answer
   `unavailable("no pool share")` for the seconds of section 6.
2. **A drained node and the front: the exception of section 3 stays.** A
   drained node keeps serving its front. The front runs for every request
   that reaches the node, and readiness does not read the drain state, so a
   drained node still gets front requests. Its connector calls run as class
   `_front` with no drain check. So a drained node runs connector calls for
   a binding that lists `_front`, and it keeps its part of such a binding.
   For a binding that does not list `_front`, its part is 0.
3. **The claims go on lease line 11.** Every reader of `0.15.0` and
   `0.15.1` (the oldest versions a `0.16` cluster can meet) reads line 11
   as words split on whitespace. It looks for known words and for the
   prefixes `witness-store=`, `process=` and `instance=`, and skips any
   other word. No length or character check makes the lease unreadable:
   `NodeLeaseObject::decode` reads the first three lines only, and the CLI
   uses the same `NodeInfo::decode`. The load line was not needed, and it is
   written only once the load is known. A claim word is
   `pool:<binding>=<claim>`, with the binding name as the manifest allows
   it (`[a-z][a-z0-9_]{0,31}`) and the claim at most 4096. A malformed word
   is skipped. A binding named twice counts at its larger claim.
4. **The wait before a raise stays ten heartbeat periods and is not a
   setting** (`pool_total::RAISE_WAIT_PERIODS`, a constant of its own).

**As built.**

- The pure decisions are in `wasmkeep_cluster::pool_total`: the words, the
  split, which leases count (`counts`: live; fenced until ttl plus grace
  after its last live write, the moment `node_lease::frees` frees its
  records; never released), the check of a raise, and the wait after a
  refusal. The server's claims task (`cluster/pool_claims.rs`) applies
  them every heartbeat period. The simulation drives the same functions.
- A raise is written by asking the lease task for a write now. The task
  numbers the claims each payload carries, and the raise waits for an
  acknowledged write of that number or a later one, for at most three
  lease attempts. Without the acknowledgement it does not list, and the
  lease may show the higher claim until the next write, which only
  overcounts. An acknowledged write may be an earlier write of this
  process, one the lease task adopted after a lost reply, which carries an
  older claim. So the raise counts only when the listing shows this
  process's own lease (its instance, `live`) with the raised claim. The
  raises a period asks are written together, in one write, and checked
  against one listing, read with a timeout of one lease attempt.
- **A binding counts across its pool generations (#595)**, so the rule
  of section 2 covers a rotation: both pools sit under the one bound, with
  or without a total (ADR 0032, amendment of 2026-12-15). Section 9's
  sentence "Without a total a rotation still overlaps" no longer holds:
  since `0.16` a rotation never overlaps past `pool`.
- The node's per-binding limit is the built-in 32. ADR 0032 names a flag,
  `--max-connections-per-binding`, that does not exist (#674), so where
  this record names that flag, read "the node's per-binding limit".
- **A lapsed lease** sets every binding with a total to a bound of 0 and
  closes its idle connections at once. The actors' events are stopped with
  the lease, which ends their calls. A front call in flight is not
  cancelled: it ends within its own timeout, and its connection closes
  then, because it is past the bound. A checkout on a binding with a total
  verifies the lease first, before any lapse is noticed, and so does
  `begin`. A binding with a bound of 0 answers `no pool share` before
  anything else, so a sentinel binding does not ask its sentinels.
- **A clean stop** writes `released` only after the pools of the bindings
  with a total are closed: it closes every pool and waits up to 5 s for
  their connections to go, `closing` slots included. If some are still
  closing (a cancel with no answer), it leaves the lease live, and peers
  count the node's claims until they fence it.
- **A deploy that adds a total** under a running node sets the bound to
  what the node holds at that moment, never more. A node that starts holds
  nothing, so it begins at 0. The claims task then lowers that bound to the
  node's part, and raises it only through the check. The same holds for a
  binding whose total comes back after a version without it, or after the
  binding left the version: never the bound it had before. A bound is set
  only while the deployed version gives the binding a total, checked under
  the lock a deploy swaps the bindings under, so a bound computed before a
  deploy that dropped the total (by the claims task, or a lapse) never
  lands on the binding after it.
- **The claims task runs at once** when the node starts, then every
  heartbeat period, and every 200 ms while the node's lease is not valid
  yet (the first write, or after a lapse): a node that starts asks from a
  claim of 0 as soon as its lease is valid.
- **A refused raise asks again after one period plus one per rank** of the
  node among the live nodes (section 4), whatever claim it raises from: a
  refusal does not start the ten periods again. So section 6's "the
  joiner's next ask passes" two to three periods after its start reads,
  as built: from its start, one period until the others see it (a hello)
  and lower, plus one period and one per rank for its next ask, about
  2 + rank periods; a joiner whose id sorts last among many waits longest.
- **A node whose lease lapsed while its process runs**: a front call in
  flight is not cut, so it may hold its connection up to the node's
  largest call timeout (30 s by default) past the lapse, while peers may
  take the node's part once they fenced it (about 15 s after its last
  write). Section 7's bound counts nodes holding a valid lease and does
  not cover it; the guide sizes the database's limit at the total plus one
  node's ceiling, which does.
- **The metrics** are those of section 11. The claim gauge's `asked` state
  is the claim the lease shows: the confirmed bound, or more while a raise
  is in flight or calls close past a lowering. The gauges stay at their
  last value after a version drops the total.
- **`cluster status`** prints one line per binding with a total: each live
  node's claim (`?` for a node that shows none) and their sum. It also
  warns when the total is below the least each node needs times the live
  nodes that count, and when a live node shows no claim. It does not warn
  when the sum stays below the total, because one listing cannot tell how
  long it has stayed there.

**The simulation** (`sim/tests/madsim_pool_total.rs`) checks the bound over
nodes that raise, lower, join, stop cleanly, are killed without closing,
lose the bucket until their lease lapses, and are fenced by a peer or by
hand. It runs with skew, lost replies and late views. The bound holds on
every seed. It is seen failing six ways: with the raise checked against
the view instead of a listing; with the listing read before the raised
claim is written; with connections opened before the listing confirmed the
raise; with a fenced claim dropped at the fence instead of when its
node's actors are free; with a raise confirmed on its write's
acknowledgement when that acknowledgement was of an earlier write the
lease task adopted, its lease not showing the raise; and with a claim
written below what the node holds while a lowering's calls end. Its nodes
keep their calls in flight at a lapse, as the build does.

The record's third mutation, a silent node's claim dropped when it leaves
the view, does not fail against the property as section 7 states it. The
simulation runs it as a switch and the bound holds at every seed. A view
drops a node whose heartbeat is older than ttl plus the skew, 11 s. That
node's own lease ran out 8 s after its last write, and the property counts
only nodes that hold a valid lease. Counting a silent claim until the
fence protects what section 7's second sentence covers (the connections of
a frozen process), not the first. The mutation that does fail is the fence
by hand: a node fenced by an operator keeps running, and holding, until its
next lease write is refused, so its claim must count until its actors are
free.
