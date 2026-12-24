# Upgrading to 0.15.0

This page is for an operator moving a cluster from 0.14.x. The previous
page is [upgrading before 0.15](upgrading-before-0.15.md).

The supported pair is **0.14.x to 0.15.0**, one node at a time:
start with every served app finalized at 0.14, and use a 0.14.1 or later
`wasmkeep` for deploys, collections and restores during the roll.

What 0.15.0 changes for an operator, in one list:

- **MySQL and MariaDB connections** (`kind = "mysql"`,
  [guide](../connect-mysql.md)). A deploy with such a binding, or of a
  component that calls the connector (it imports
  `wasmkeep:connect/mysql`), is refused during the roll, naming the node
  of 0.14 that blocks (a node of 0.14 cannot read the version, nor link
  the component), and before the finalize naming the floor. Run
  `wasmkeep cluster upgrade finalize` once every node runs 0.15 and
  announces `connect-mysql`, then deploy it. Its URL (`mysql://`) can be
  set before: a node of 0.14 refuses it, and fails that binding's calls
  only. Over plain TCP a MySQL 8 user (`caching_sha2_password`) logs in
  only once the server's cache holds it: use TLS, or see the guide.

- **NATS connections** (`kind = "nats"`, [guide](../connect-nats.md)),
  gated as MySQL's: a deploy with such a binding, or of a component that
  imports `wasmkeep:connect/nats`, is refused during the roll, naming
  the node of 0.14 that blocks, and before the finalize naming the
  floor; deploy it once every node runs 0.15, announces `connect-nats`,
  and `wasmkeep cluster upgrade finalize` ran. Its URL (`nats://`,
  `tls://`) can be set before: a node of 0.14 refuses it, and fails that
  binding's calls only. Streams are created by the operator (`nats
  stream add`): the node refuses the JetStream API to guests.

- **PostgreSQL transactions across calls**
  ([guide](../connect-postgres.md#transactions-across-calls)), gated as
  NATS's: a deploy of a component that imports
  `wasmkeep:connect/postgres-transactions` (one that calls `pg::begin` or
  `@wasmkeep/sdk/pg-transactions`), or of a postgres binding with
  `transaction-timeout-ms`, is refused during the roll, naming the node
  of 0.14 that blocks, and before the finalize naming the floor; deploy
  it once every node runs 0.15, announces
  `connect-postgres-transactions`, and `wasmkeep cluster upgrade
  finalize` ran.

- **A connection URL may list several hosts** (`db1:5432,db2`, up to
  eight; [PostgreSQL](../connect-postgres.md#declare-the-binding-set-its-url),
  [Redis](../connect-redis.md#declare-the-binding-set-its-url)). During the
  roll `wasmkeep secrets set` and `reset` refuse such a URL, naming the
  node of 0.14 that blocks, and before the finalize naming the floor: a
  node of 0.14 cannot read it and would fail that binding's calls. Run
  `wasmkeep cluster upgrade finalize` once every node runs 0.15, then
  set it. A node's own `--connection` file is not gated; give it such a
  URL only once that node runs 0.15.
- **A PostgreSQL binding follows a failover, and takes `read-only` and
  `pooler`.** With several hosts in its URL, a binding connects to the
  host that takes writes and follows a promoted standby without a
  restart ([failover](../connect-postgres.md#failover)); a URL of one
  host behaves as in 0.14. The new keys `read-only = true` and
  `pooler = "transaction"` on a `[connections.<binding>]` table are
  written into the version's manifest, which a node of 0.14 cannot read:
  during the roll a deploy with either is refused, naming the node of
  0.14 that blocks, and before the finalize naming the floor. Finalize,
  then deploy them. A binding that reached PgBouncer in 0.14 through
  `ignore_startup_parameters` keeps working unchanged; say
  `pooler = "transaction"` once finalized to stop the `DISCARD ALL` after
  each call ([through PgBouncer](../connect-postgres.md#through-pgbouncer)).
- **A Redis binding reaches a cluster with `mode = "cluster"`**
  ([a Redis or Valkey cluster](../connect-redis.md#a-redis-or-valkey-cluster)):
  commands go to their key's primary, redirects are followed, and an
  atomic block must keep its keys in one slot. The key is written into
  the version's manifest like `read-only` and `pooler`: during the roll a
  deploy with it is refused, naming the node of 0.14 that blocks, and
  before the finalize naming the floor. Every node the cluster names
  must be inside `--allow-connection` (open the cluster's subnet), or the
  calls routed to it answer `not-allowed`. A binding without the mode
  pointed at a cluster node, which in 0.14 handed the guest the `MOVED`
  or `ASK` text naming another node, now gets a fixed text instead.
- **A Redis binding reaches a primary through Sentinel with
  `mode = "sentinel"` and `master = "<name>"`**
  ([Redis or Valkey Sentinel](../connect-redis.md#redis-or-valkey-sentinel)):
  the URL lists the sentinels (with their port, 26379 by default on the
  sentinels' side; a host without a port is 6379), and the primary they
  name must be inside `--allow-connection` (open the subnet of the
  primary and its replicas), or the calls answer `not-allowed`. The
  sentinels take the URL's credentials, or none if they have no password.
  Gated like `mode = "cluster"`: refused during the roll and before the
  finalize.
- **Ended actors' records are removed, and under `existing` access a
  deleted name is unknown again after a day** (ADR 0054). Once the app is
  finalized at 0.15, the collecting node removes the ownership record and
  last history of an actor deleted (or acquired and never written) whose
  record was not written for `ended_record_age`
  (`serve --ended-record-age-secs`, 24 hours by default, two hours at
  least): a request to that name under `existing` access then answers
  404, as on a single node, and under `open` it starts a new, empty actor
  above every generation the old one had. An app that relies on a
  deleted name staying reachable must use `open` or an `existing:NAME`
  list for it before the finalize. Nothing is removed before the
  finalize, and a node of 0.14 cannot start after it. Actors deleted
  before 0.15 have no entry in the new ended index: after the finalize,
  run `wasmkeep cluster records backfill --bucket URL --app TENANT/APP`
  (it prints counts; `--yes` writes the entries, resumable with
  `--after`), and the nodes remove them over the next passes. A deleted
  actor that a second node took after its delete, on nodes of 0.15.0 or
  older, may have an upload above its reset: the backfill counts it
  "with history" and it is never removed. Delete it again (`wasmkeep
  actor delete`) and it is removed once its record is old enough.
- **A local database over an empty history is set aside, not adopted**,
  once the app is finalized at 0.15 and its generation floor is above 0
  (any removal raises it, and so does a whole-app restore): a node that
  held an actor before its delete never serves its old file after the
  actor was removed. The file is kept as `<name>.db.replaced`. **Before
  the finalize**, if a node holds databases from before the app had a
  bucket (a single node that was given `--bucket` later) whose actors
  were never woken since, wake each of them once (any request): its
  first event uploads the file as the actor's first snapshot. One woken
  only after the finalize and a first removal starts empty, its file set
  aside; move that file back by hand with the node stopped
  ([backup and restore](backup-and-restore.md)), then wake the actor.
- **A binding whose server is down answers `pool busy` at once.** Each
  node keeps a circuit breaker per binding: after 5 failures in a row to
  reach the server, calls answer `unavailable("pool busy")` without
  dialling, for 1 s doubling to 30 s, until one call reaches the server
  ([when the server is down](../connect-postgres.md#when-the-server-is-down)).
  Code that retries `unavailable` needs no change. Nothing is gated: it
  runs on each node of 0.15 from its start. Watch the new
  `wasmkeep_connect_breaker_state` and
  `wasmkeep_connect_breaker_trips_total` ([metrics](../reference/metrics.md)).
- **Witness stores sweep bytes no owner will land** (#550). A node of
  0.15 drops what its witness store holds of a tenure that no owner has
  called about for a day, once the bucket returns that tenure's last
  segment ([operations](../cluster-operations.md)). Nothing is gated:
  it runs on each node of 0.15 from its start, during the roll too, and
  reads only the bucket. Bytes a node of 0.14 left after a lost landing
  (its drain logged them) go a day after that node restarts on 0.15, if
  the bucket shows them covered; the age counts from the process's
  start, so a node restarted more often than daily sweeps nothing.
- **`wasmkeep cluster markers clean` is gone** (see
  [Removed in 0.15](#removed-in-015)). Clean the apps that need it with
  the 0.14 CLI before the roll ([Before you start](#before-you-start)).

## Before you start

Use the 0.14 CLI while every node still runs 0.14.x:

```bash
wasmkeep cluster upgrade status --bucket s3://wasmkeep-demo
wasmkeep cluster upgrade finalize --bucket s3://wasmkeep-demo --yes
```

Check every app under the bucket prefix, dormant ones included (apps
with state or a deploy and no registered node). A 0.15 node refuses an
app with registered nodes whose floor is below 0.14, and names the
finalize with 0.14: a cluster moves one minor version at a time.

**The cleanup check remains, and its command is 0.14's.** A node of 0.15
refuses to start on an app with state and no generation floor, or one
whose generation floor does not say `markers none`, as 0.14 does: per-
actor markers may be left there, and no node since 0.11 reads them. It
writes no lease, cleans nothing, and names the command to run with a
`wasmkeep` of 0.14, since 0.15 has none. `cluster upgrade status` (of
0.14 or 0.15) lists such an app as `not cleaned` and exits with 1.
Before the first node moves, run for each one, with the 0.14 CLI:

```bash
wasmkeep cluster markers clean --bucket s3://wasmkeep-demo --app TENANT/APP --yes
```

Then `cluster upgrade status` exits with 0 for markers. An app below the
upgrade floor 0.10 is finalized at 0.10 first, as 0.14's status says.
Do it before the roll: once the app's upgrade floor is 0.15, a 0.14
`wasmkeep` is refused as older than the floor, and the app's nodes of
0.15 cannot start on it. A finalize at 0.15 cannot reach an uncleaned
app (it needs a node of 0.15 to have served it, and none starts there),
so the way through is the cleanup with 0.14 first. The one other way is
a whole-app `backup restore --in-place` of the app with a 0.15
`wasmkeep`: it collects each marker's generation before it clears the
app's state, and leaves the generation floor at `markers none`. Take a
backup before the roll.

A tenant whose actor state is still in the layout before 0.4.0, or a
bucket prefix a 0.8.x `cluster migrate` holds, is refused by every node
and command, as since 0.9.0: the message names 0.8.1 and each minor
version to pass through, up to 0.14.

## Removed in 0.15

**0.14.x is the last carrier of each path below.** The checks against
`v0.14.1` follow [ADR 0043, section 6](../adr/0043-rolling-upgrades.md#6-removing-old-paths):
0.14 writes none of what goes.

- **`wasmkeep cluster markers clean`.** It folded per-actor lease
  markers into an app's generation floor and wrote `markers none`. No
  node since 0.11 reads or writes a marker, and no restore since 0.12
  writes one, so a 0.14 node writes nothing it cleans; what is left is
  data at rest in apps never cleaned. What made the removal safe: 0.14
  and 0.15 nodes both refuse such an app at start and seed nothing in it,
  and 0.14's CLI still cleans it, so in the supported pair the cleanup
  happens before the first 0.15 node (above). The mixed-version check
  runs the case: a dormant app with a restore's marker is refused by a
  node of 0.15, naming 0.14's cleanup, and is served once the 0.14 CLI
  cleaned it, its actor above the marker's generation; the 0.15 CLI has
  no `cluster markers`.
- **The per-actor lease of the protocol before node leases**
  (`wasmkeep-lease 1`): its operations, its decoder and `madsim_lease`,
  the simulation of that retired protocol. No version since 0.11 writes
  one; its last reader was 0.14's cleanup. A `backup restore --in-place`
  of 0.15 that meets one under `leases/` fails before it clears anything,
  naming that cleanup. The node lease keeps the timing rule and safety
  argument that protocol had, checked by its own simulations.
- **The reader of migration tombstones** (`wasmkeep-owner moved`,
  written by a 0.8.x `cluster migrate` over the bare ownership records
  of the layout before 0.4.0). No reader of 0.14 or 0.15 lists those
  bare keys, so nothing met one; an object of that form is now unknown,
  never a record. The start check that refuses an unmigrated tenant or a
  running migration stays (see above), and so does the tenant's commit,
  which lets a migrated tenant start.

The marker **decoder stays** (`wasmkeep-lease 2`): a restore in place
still collects a marker's generation before it clears the app's state,
which in an app never cleaned may be the only carrier of a generation,
and `cluster verify` still counts markers (under `markers none` it calls
them redundant: nodes ignore them, and they may be deleted by hand).
