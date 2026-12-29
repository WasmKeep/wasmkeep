# Connections: many actors, one database

An app reaches PostgreSQL, MySQL or MariaDB, Redis or Valkey, NATS and S3
through **connections**: named bindings the app declares, whose URL only
the node reads. One app can have thousands of actors, spread over several
nodes, and they all call the same few outside servers. This page says how
many connections that opens, what a call does when none is free, and how
to size the server. The design is
[ADR 0032](adr/0032-external-databases-and-brokers.md); each kind has its
own page: [PostgreSQL](connect-postgres.md), [MySQL and
MariaDB](connect-mysql.md), [Redis and Valkey](connect-redis.md),
[NATS](connect-nats.md) and [S3](connect-s3.md).

## Bindings

A binding is a name in the [project file](project-file.md):

```toml
[connections.orders_db]
kind = "mysql"
classes = ["orders"]
pool = 5

[connections.ledger_db]
kind = "mysql"
classes = ["orders"]

[connections.main]
kind = "postgres"
classes = ["orders", "_front"]

[connections.cache]
kind = "redis"
classes = ["orders"]

[connections.events]
kind = "nats"
classes = ["orders"]
```

- `kind` is `postgres`, `mysql`, `redis`, `nats` or `s3`. `classes` lists the
  classes that may call the binding (`_front` is the front); a class not
  listed gets `not-allowed`. `pool` is the most connections a node holds
  for it (see [Pools](#pools)), and `pool-total` the most all the nodes
  hold together (see [A limit for the whole cluster](#a-limit-for-the-whole-cluster-pool-total)).
- One class may use any number of bindings, of any kinds. Here the
  `orders` actor class uses two MySQL databases, one PostgreSQL database,
  Redis and NATS. Its code names the binding on each call (`orders_db`,
  `main`, `cache`), never a host.
- An app has at most **8** bindings. A node reserves the file descriptors
  its connections may need when it starts, for the largest pool a binding
  can have: 8 bindings x 32 connections x 2 per app, the 2 being the
  overlap of a URL rotation. A fixed bound keeps that reservation fixed,
  whatever an app declares later.
- **The URL is a secret of each binding**, set with
  `wasmkeep secrets set --connection NAME`. `env.get` never returns it,
  so a rotation changes no code. A signed S3 link reveals the endpoint,
  bucket, object key and access key ID.

## Hosts in a URL

An S3 URL names a single endpoint. Other URLs may list up to **eight hosts**, separated by commas
(`user:password@db1:5432,db2:5432`). They are not a connection count.
They say where a new connection may go:

- PostgreSQL and MySQL or MariaDB: a connection is kept on a host that
  takes writes, so the binding follows a primary that moves. A
  `read-only` binding prefers a standby.
- Redis and Valkey: the seeds of a cluster (`mode = "cluster"`), or the
  Sentinels that name the primary (`mode = "sentinel"`).
- NATS: the servers of one cluster; a new connection goes to the first
  that opens.

However many hosts there are, the pool bound below is per binding, not per
host.

## Where a binding's credentials may go: `allow-connection`

A node reaches the public addresses and the private ranges its operator
opens with `--allow-connection`, for every binding of every app it
serves. A binding may narrow that for itself:

```toml
[connections.cache]
kind = "redis"
classes = ["orders"]
mode = "sentinel"
master = "mymaster"
allow-connection = ["10.0.1.0/24", "10.0.2.7:26379"]
```

- Each entry takes the forms of `--allow-connection`: an address, a
  range, either with a port (`10.0.2.7:26379`, `[fd00::/8]:6379`).
  Names are not accepted. At most 16 entries; a range must be written
  from its first address (`10.0.1.0/24`, not `10.0.1.5/24`).
- An address is reached only when the node's policy admits it **and** an
  entry of the binding holds it. The list never opens what the node
  refuses: a private range, a blocked port or plain TCP the node does not
  allow stays refused.
- It applies to every socket the binding opens: its URL's hosts, the
  Sentinels and the primary they name, the nodes a Redis cluster lists
  or redirects to (`MOVED`, `ASK`), the servers of a multi-host
  PostgreSQL or MySQL URL, and the second connection of a PostgreSQL
  cancel or a MySQL `KILL QUERY`. So list the Sentinels as well as the
  servers.
- An address outside the list is refused before anything is sent to it:
  no connection opens, so it never receives the URL's user or password.
  The call answers `not-allowed`, naming the binding and
  `allow-connection`, never the address; the node logs the refusal as
  `refused` (`wasmkeep_connect_connects_total`).

- It applies to whatever URL the binding has: the app's secret, a node's
  own `--connection` value, and the `[dev] connections` file of
  `wasmkeep dev`. A list written for production refuses a development
  database outside it, such as one on `127.0.0.1`.
- A deploy that changes the list applies it with the version: no new
  connection and no credentials go to an address under the old list,
  idle connections close, and a transaction open across calls is ended
  without a `ROLLBACK`. A call already running on an authenticated
  connection may finish within its timeout; its connection is then
  closed.
- It is not the node file's per-app `allow-connection`, which opens
  ranges to every binding of an app on that node. The project file's key
  can only narrow what the node opens.

Use it when the node's ranges are wider than one binding needs: a
Sentinel that is compromised or misconfigured can then name only a
server of the binding's own list.

## Pools

- **One pool per node, per app, per binding.** Two apps never share a
  pool, a connection or a URL, even with the same binding name.
- **At most `pool` connections** (default 5), and at most the node's limit
  per binding (32 by default). A `pool` above the limit is clipped to it.
- **Opened on first use**, closed after 60 s idle, so a quiet cluster
  holds none.
- **Shared by the app's actors and its front** on that node. One
  connection serves one call at a time. When a binding lists more than one
  class, each class holds at most `pool - 1` of the connections, so one
  class cannot take them all.

- **One bound across a rotation.** A new URL, or a deploy that changes
  `pool`, builds a new pool while the old one finishes its calls; the two
  share the binding's one count, so the new pool opens a connection only
  as the old one closes one. Calls may wait, or answer `pool busy`, for as
  long as the calls on the old URL run.

What the database sees, per binding:

- at most **nodes x `pool`** connections held for calls, a rotation
  included;
- more than that, briefly, in the cases ADR 0032 (section 7) lists: a
  statement the node gave up on can keep running after its connection
  closed, and a node the cluster no longer counts (partitioned, frozen)
  may still hold its connections;
- for a moment, one more per call the node gives up on, for MySQL and
  MariaDB, and for PostgreSQL through PgBouncer: the slot of the
  connection it closes stays `closing` while a second connection ends the
  statement (`KILL QUERY` on a session of its own, logged in as the
  binding's user; PgBouncer's cancel, sent while the first connection is
  kept open), so the server can see both until the kill or the cancel is
  answered. Each counts once against `pool`, but twice at the server.

So set the server's own limit above nodes x `pool` with a margin: a few
connections per node for those kills and cancels (one per call that can
time out at once), plus what your own
tools need. The pool bounds what a node opens; it is not admission
control at the server.

## When many actors call at once

A call goes through these steps in order. Nothing is sent before it holds
a connection.

1. **The binding's circuit breaker.** While the server has been failing,
   the call answers `unavailable("breaker open")` at once: no connect, no
   byte sent (see below).
2. **The node's calls-in-flight budget.** At most 256 calls run at once
   across every binding of a node, divided equally between the apps of a
   process that serves several. A call that finds none left does not wait:
   it answers `unavailable("node busy")`.
3. **A connection from the binding's pool.** An idle one is used, or a new
   one is opened if the pool has room. When all are busy the call
   **queues** and waits at most **1 s**, or until its own timeout if that
   comes first (a call's default timeout is 5 s for PostgreSQL, MySQL and S3,
   2 s for Redis and NATS). At most `4 x pool` calls wait per binding; one
   more answers at once, without waiting. A call that waits out its time
   answers `unavailable("pool busy")`.
4. **A new connection that cannot be opened** answers `unavailable` with
   the fixed text "the connection could not be opened". After a failed
   connect the binding waits before the next attempt (100 ms, doubling up
   to 10 s), and calls in between answer the same at once. The breaker's
   first call after its pause is not held back by that wait.

S3 opens a fresh connection for each write. It can also answer
`unavailable` for a broken read. A write with a lost reply gives
`unknown-outcome`. See [S3 limits and failures](connect-s3.md#limits-and-failures).

For the other connectors the guest receives the `unavailable` variant of `connect-error`.
Its definition in the connector interface is that no byte of the call can
have reached the server, so it is safe to retry. The SDKs expose it as a
retryable error (Rust `Error::is_safe_to_retry()`, TypeScript
`err.safeToRetry`). The node checks the deadline again after checkout.
If it has passed, the call returns `unavailable` without sending work.
A sent call that times out waiting for its answer generally returns
`timeout` (a lost SQL commit answer gives `unknown-outcome`). In either
case the write may have run. Retry only a keyed write ([the failure
model](connect-postgres.md#the-failure-model)).

**When a server is down.** Each binding has a circuit breaker on each
node. After 5 failures in a row to reach the server, the binding answers
`unavailable("breaker open")` at once for 1 s, without dialling and without
sending. Then one call goes through; if it reaches the server, calls flow
again, and if not, the pause doubles (2 s, 4 s, up to 5 s). So a server
that comes back is used again within 5 s, and a dead one costs a node one
connect per pause instead of one per call. An error the server answers, a
refused login, and a connection that broke after a byte left do not count
as failures.

Because all of these answers are `unavailable`, the call did not reach the
server and **a retry is safe**: it cannot run twice. Retry after a short,
growing delay rather than in a tight loop, since a busy pool answers the
retry from the same pool. An actor that answers its own caller `503` is
also a valid answer. Watch `wasmkeep_connect_pool_wait_seconds`,
`wasmkeep_connect_pool_connections` and `wasmkeep_connect_breaker_state`.

## Sizing

Calls are short, so a small pool serves many of them. One actor runs one
event at a time, so a node needs about as many connections as calls it
runs at once: calls per second times the mean call duration, with
headroom for bursts. At 200 calls per second of 10 ms each, that is about
2 connections, so the default of 5 is ample, and a thousand idle actors
need none.

- Start with the default. Raise `pool` when
  `wasmkeep_connect_pool_wait_seconds` grows or `pool busy` appears;
  lower it when `wasmkeep_connect_pool_connections{state="idle"}` stays
  high.
- Waiting is bounded (1 s, `4 x pool` calls), so a pool that is too small
  sheds load as fast `unavailable` answers instead of queueing without
  end. A front that calls a connector is reachable without credentials:
  give it an [ingress rate limit](adr/0036-per-node-ingress-rate-limits.md).
- **The hard ceiling belongs at the database, or in front of it.** Set the
  role's `CONNECTION LIMIT` (or the server's own limit) above
  nodes x `pool`. For PostgreSQL, a pooler such as PgBouncer in
  transaction mode lets many node connections share fewer server
  sessions: put `pooler = "transaction"` on the binding
  ([Through PgBouncer](connect-postgres.md#through-pgbouncer)).
- **With a total, size the limit at the total plus one node's ceiling**
  (below): adding a node then changes nothing at the database.

## A limit for the whole cluster: `pool-total`

A database's limit is one number for the whole cluster, but `pool` is a
bound per node: adding a node adds `pool` connections at the database. A
binding may instead state a **total**, the most connections all the nodes
of the app hold for it together:

```toml
[connections.main]
kind = "postgres"
classes = ["orders", "_front"]
pool-total = 40   # connections for the whole cluster
# pool = 16       # optional with a total: the most one node holds
```

- `pool-total` is 1 to 4096, at least 2 when several classes share the
  binding. With it, `pool` is a **ceiling per node** (the total itself
  when unset, and never above the node's limit of 32); `pool` above the
  total is refused.
- **Each node publishes a claim** on its lease: the most it may hold. It
  asks for an equal part: by node id, the total divided by the nodes of
  the app that run actors (a `drained` node counts only for a binding that
  lists `_front`, since its front still runs). A node **lowers** its claim
  at once, closing idle connections now and the others as their calls end;
  it **raises** it only after writing the higher claim and reading every
  node's lease to check that the claims fit in the total. So the nodes
  that hold a valid lease never hold more than the total together, not
  while a node joins, leaves, is drained or goes silent, and not during a
  URL rotation.
- **Every rule sized by `pool` uses the node's claim instead**: a class
  holds at most the claim less one, a binding lends at most the claim less
  one to transactions, and at most 4 x the claim calls wait. A node with
  more load than the average sees `pool busy` sooner.
- **A node with no share** (it just started and its claim is not
  confirmed yet, or the total is too small for every node to have one)
  opens nothing: every call on the binding answers
  `unavailable("no pool share")` at once, nothing sent, safe to retry. A
  node that joins answers so for a few seconds (up to about 30 s when the
  other nodes find it only at their next listing). It is ready for
  everything else meanwhile.
- **Keep the total at or above the nodes the cluster may grow to** (x 2
  for a binding several classes share). A total below that leaves the
  last nodes by id with no share for good: `wasmkeep deploy` refuses it
  on the day of the deploy, and `cluster status` warns about it after.
- **Capacity returns slowly on purpose.** A node keeps its part through a
  restart within 30 s. A part freed by a node that stopped is taken about
  half a minute later, and one freed by a node that died about a minute
  later, once it is fenced.
- **What the database sees:** at most the total, plus the connections of
  a process that stopped without closing them (frozen, or its machine
  lost), at most its last claim each, until the server drops them. So set
  the limit at the **total plus one node's ceiling** (more if several may
  stop at once), plus the margin for kills and cancels above, and give
  PostgreSQL a keepalive (`tcp_keepalives_idle`, `tcp_user_timeout`) so a
  dead peer's connections go.
- **A node whose lease lapsed while its process runs** (cut off from the
  bucket, not frozen) holds a bound of 0 at once, and the actors' calls
  end with their events. A call of the front already in flight is not
  cut: it ends within its own timeout (the node's largest call timeout,
  30 s by default), and its connection closes then. Peers may take the
  node's part once they have fenced it, about 15 s after its last lease
  write, so for the rest of that call the database can see one more
  connection per such front call. The limit's margin of one node's
  ceiling covers it.
- **Through PgBouncer** in transaction mode the total counts the node's
  connections to the pooler, to compare with its `max_client_conn`. For a
  **Redis cluster** the total covers the connections to every primary
  together; a single primary sees at most the total.
- `cluster status` shows, per binding with a total, each node's claim and
  their sum. The metrics are `wasmkeep_connect_pool_total`,
  `wasmkeep_connect_pool_claim{state="confirmed|asked|part"}`,
  `wasmkeep_connect_pool_claims_sum`,
  `wasmkeep_connect_pool_raises_total{outcome}` and
  `wasmkeep_connect_no_share_total`. The design is
  [ADR 0055](adr/0055-pool-limits-for-a-whole-cluster.md).

## Compared with edge connection poolers

Services such as [Cloudflare Hyperdrive](https://developers.cloudflare.com/hyperdrive/)
sit between short-lived functions, run in many locations, and a regional
database. By its documentation, Hyperdrive keeps pools of connections in
the region closest to the database, limits the total number it opens to
the origin, sets up the client connection at the edge near the Worker, and
can cache the results of read queries for a configured time, without
invalidating them on writes.

The setting here is different:

- An app runs on long-lived nodes of one cluster, and each node keeps its
  own per-app, per-binding pool, in one region, near the database
  ([one region](deploy/three-nodes.md#one-region)). A connection is
  opened once and reused by many calls, so there is no per-request
  handshake from afar to hide.
- There is no built-in query cache. Hot data lives in the actor's own
  [SQLite database](database.md), next to its code; a cache in front of an
  outside database would trade away consistency.
- The bound is per node, or for the whole cluster with `pool-total`
  (above). Multi-region is on demand, in the [roadmap](../ROADMAP.md).

The two are not exclusive: a pooler in front of PostgreSQL works with
WasmKeep as described above.
