# Connections: many actors, one database

An app reaches PostgreSQL, MySQL or MariaDB, Redis or Valkey, and NATS
through **connections**: named bindings the app declares, whose URL only
the node reads. One app can have thousands of actors, spread over several
nodes, and they all call the same few outside servers. This page says how
many connections that opens, what a call does when none is free, and how
to size the server. The design is
[ADR 0032](adr/0032-external-databases-and-brokers.md); each kind has its
own page: [PostgreSQL](connect-postgres.md), [MySQL and
MariaDB](connect-mysql.md), [Redis and Valkey](connect-redis.md) and
[NATS](connect-nats.md).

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

- `kind` is `postgres`, `mysql`, `redis` or `nats`. `classes` lists the
  classes that may call the binding (`_front` is the front); a class not
  listed gets `not-allowed`. `pool` is the most connections a node holds
  for it (see [Pools](#pools)).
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
  so guest code never holds a host, a user or a password, and a rotation
  changes no code.

## Hosts in a URL

A URL may list up to **eight hosts**, separated by commas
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
  may still hold its connections.

So set the server's own limit above nodes x `pool`, plus what your own
tools need. The pool bounds what a node opens; it is not admission
control at the server.

## When many actors call at once

A call goes through these steps in order. Nothing is sent before it holds
a connection.

1. **The binding's circuit breaker.** While the server has been failing,
   the call answers `unavailable("pool busy")` at once: no connect, no
   byte sent (see below).
2. **The node's calls-in-flight budget.** At most 256 calls run at once
   across every binding of a node, divided equally between the apps of a
   process that serves several. A call that finds none left does not wait:
   it answers `unavailable("node busy")`.
3. **A connection from the binding's pool.** An idle one is used, or a new
   one is opened if the pool has room. When all are busy the call
   **queues** and waits at most **1 s**, or until its own timeout if that
   comes first (a call's default timeout is 5 s for PostgreSQL and MySQL,
   2 s for Redis and NATS). At most `4 x pool` calls wait per binding; one
   more answers at once, without waiting. A call that waits out its time
   answers `unavailable("pool busy")`.
4. **A new connection that cannot be opened** answers `unavailable` with
   the fixed text "the connection could not be opened". After a failed
   connect the binding waits before the next attempt (100 ms, doubling up
   to 10 s), and calls in between answer the same at once.

What the guest receives is the `unavailable` variant of `connect-error`.
Its definition in the connector interface is that no byte of the call can
have reached the server, so it is safe to retry. The SDKs expose it as a
retryable error (Rust `Error::is_safe_to_retry()`, TypeScript
`err.safeToRetry`). A call that passes its deadline after it was sent
answers `timeout` instead: that is a different case, which may have run,
and is retried only if the write is keyed ([the failure
model](connect-postgres.md#the-failure-model)).

**When a server is down.** Each binding has a circuit breaker on each
node. After 5 failures in a row to reach the server, the binding answers
`unavailable("pool busy")` at once for 1 s, without dialling and without
sending. Then one call goes through; if it reaches the server, calls flow
again, and if not, the pause doubles (2 s, 4 s, up to 30 s). So a server
that comes back is used again within 30 s, and a dead one costs a node one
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
- **A limit for the whole cluster is planned for 0.16.** A binding would
  state `pool-total`, the most connections all the nodes hold for it
  together, and the nodes would divide it between them, so the bound would
  no longer be nodes x `pool`. It
  is proposed in [ADR 0055](adr/0055-pool-limits-for-a-whole-cluster.md)
  and is not built: today only `pool` per node applies.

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
- The bound is per node today, and planned for the whole cluster in 0.16
  (above). Multi-region is on demand, in the [roadmap](../ROADMAP.md).

The two are not exclusive: a pooler in front of PostgreSQL works with
WasmKeep as described above.
