# Upgrade a cluster to 0.11.0

0.11.0 is the third minor release a cluster can move to one node at a
time, with the checks for it in the binary. The supported pair is **0.10.x
to 0.11.0**. Unlike the two before it, **0.11.0 introduces no bucket
format that waits for a finalize**: nothing it writes is refused to a
0.10 node. Its one hard rule comes **before** the first node moves: every
app must have its per-actor lease markers cleaned, or a 0.11 node refuses
to start for it ([the required step](#before-any-node-moves-clean-the-markers)).

What 0.11.0 changes for an operator, in one list:

- **A node no longer reads per-actor lease markers**, and **refuses to
  start for an app whose markers are not cleaned**. It never cleans at
  start: you run `wasmkeep cluster markers clean` for each app on 0.10
  first ([the required step](#before-any-node-moves-clean-the-markers)).
- **`wasmkeep cluster upgrade status` lists each app's markers**, dormant
  apps included, and exits with 1 while an app a 0.11 node would refuse
  is left.
- **A node sweeps released ownership records** every 30 minutes, one node
  per app, so an idle actor's history is compacted even when the node
  that released it restarted ([the idle sweep](#the-idle-sweep)).
- **`wasmkeep feed` can write to PostgreSQL** (`--to postgres`), beside
  the Parquet target. It is a CLI feature: nodes and the bucket are not
  involved ([the PostgreSQL feed](#the-postgresql-feed)).
- **Aggregation trees are in the Rust SDK, as a preview**: a library for
  apps, with nothing for an operator to do ([room apps](#apps)).
- **Fixes to actor moves and to the node lease's stale-read handling**
  ([what else is new](#what-else-is-new)).

The rules are in [ADR 0043](../adr/0043-rolling-upgrades.md); the commands
are described in [Upgrading WasmKeep](../cluster-upgrades.md). This page
is the rule for this release. It assumes you have read
[the page for 0.10.0](upgrading-to-0.10.md), whose steps it repeats.

## Before you start

- **Every node runs 0.10.x, and the app is finalized at 0.10.** Check
  with `wasmkeep cluster upgrade status`: the state is `one version` and
  the floor is 0.10. A cluster on 0.9.x goes to 0.10 first, by
  [its page](upgrading-to-0.10.md), and finalizes there. A 0.11 node
  refuses to start two minor versions above an app's floor, even alone,
  and an app below 0.10 cannot be cleaned
  ([below](#before-any-node-moves-clean-the-markers)).
- **Versions may differ by one minor.** A node of minor version N starts
  only while every live node of its app runs N-1, N or N+1; 0.11 beside
  0.10 is allowed, 0.11 beside 0.9 is not.
- **Use the 0.11.0 `wasmkeep` for the commands on this page**, starting
  with the check below. It runs beside 0.10 and 0.11 nodes.
  [Commands that write](upgrading-to-0.9.md#cli-versions) are refused
  from a `wasmkeep` outside one minor version of every live node, or
  older than the app's floor.
- **Do not add the new node-file key or flags yet**: `[process]
  idle-sweep` and `--no-idle-sweep`. A 0.10 `serve` refuses them, so they
  would stop you from going back ([Going back](#going-back)).
- **A single node is not a rolling upgrade.** Its restart is downtime:
  clean the markers, stop it, install 0.11.0, start it.

## Before any node moves: clean the markers

Up to 0.10 a node read the per-actor lease marker of an actor when it
first acquired it, so 0.10 could still run over markers an older release
had written. 0.11 drops that read
([ADR 0045, as built in 0.11](../adr/0045-the-generation-floor-of-a-restored-app.md#as-built-in-011-2026-11-30)):
an actor's first ownership record is seeded from its history and the
app's generation floor alone, and a node sends no request under
`leases/`.

So a 0.11 node **refuses to start for an app whose generation floor does
not say `markers none`**, or that holds state and has no generation
floor. It is never ready, writes no live lease, and its log names
`wasmkeep cluster markers clean`. **Nothing cleans at start**: the
cleanup writes and deletes under a fence that a node starting beside
older nodes does not hold.

Run this with the 0.11 `wasmkeep`, against the cluster still on 0.10.x,
before you install anything:

```bash
wasmkeep cluster upgrade status --bucket s3://wasmkeep-demo                       # exit 1 while one is left
wasmkeep cluster markers clean --bucket s3://wasmkeep-demo --app acme/shop         # counts, writes nothing
wasmkeep cluster markers clean --bucket s3://wasmkeep-demo --app acme/shop --yes
wasmkeep cluster upgrade status --bucket s3://wasmkeep-demo                       # exit 0
```

Repeat `markers clean` for each app that `upgrade status` lists as
`not cleaned`, and run `upgrade status` again until it **exits 0**.

`upgrade status` lists the markers of **every app under the prefix**,
dormant apps included (every app with state or a deploy, not only those
with registered nodes). Each is one of:

| Markers | Meaning | What to do |
|---|---|---|
| `cleaned` | The generation floor says `markers none` | Nothing |
| `empty` | The app holds nothing; its first node gives it `markers none` | Nothing |
| `deleted` | The app was deleted | Nothing |
| `not cleaned` | Markers remain | Run the `cluster markers clean` command it prints, or the finalize it names first when the app's floor is below 0.10 |
| `unreadable` | The generation floor cannot be read | Repair it by hand: there is no repair command ([ADR 0045](../adr/0045-the-generation-floor-of-a-restored-app.md)) |

It exits 1 while an app is `not cleaned` or `unreadable`. `--json` gives
the list under `markers`. The cleanup may run with nodes live and be
interrupted and run again; its details are in
[the 0.10 page](upgrading-to-0.10.md#the-generation-floor-and-cluster-markers-clean)
and
[removing the per-actor lease markers](../cluster-operations.md#removing-the-per-actor-lease-markers).

A node refused this way starts once the cleanup has run: start it again.
An app deployed or restored after the check is not a problem: a new app
is given `markers none` at its first acquisition, and a whole-app restore
into a new app from a backup below 0.10 writes the generation floor
instead of markers
([before the upgrade to 0.11](../cluster-operations.md#before-the-upgrade-to-011)).
A restore into an app whose nodes are still below 0.10 writes markers as
before: finalize, then clean.

## With every node stopped

The cluster serves nothing between the last stop and the first start,
so plan a short window. This is the way if your clients cannot take a
reconnect, since each node's restart in the rolling way closes its
sockets.

1. **Clean the markers** ([above](#before-any-node-moves-clean-the-markers)),
   until `wasmkeep cluster upgrade status` exits 0.
2. **Stop every node** cleanly (`systemctl stop wasmkeep`, `SIGTERM`),
   and wait until `wasmkeep cluster status` exits with 1 (no live node).
3. **Install 0.11.0** on every node.
4. **Start every node**, and wait until each is `serving`.

No finalize follows ([below](#finalize)). The general steps are in
[Upgrading WasmKeep](../cluster-upgrades.md#with-every-node-stopped).

## One node at a time

Supported and safe for data. While each node restarts, its clients
reconnect to the others. This page states no latency figure for a rolling
upgrade under load: if the delivery times of a big room matter during the
window, stop every node instead.

**Clean the markers first, for every app**
([above](#before-any-node-moves-clean-the-markers)). Then **upgrade one
node at a time, and wait for each to serve before you drain the next.**
Never drain or stop two nodes at once: the others must be able to take
the actors of the one you stop. For each node in turn:

1. **Drain it**, and wait until `cluster status` shows it `drained`:

   ```bash
   wasmkeep cluster drain node-b --bucket s3://wasmkeep-demo
   wasmkeep cluster status --bucket s3://wasmkeep-demo
   ```

   It hands its actors to the other nodes and keeps forwarding
   ([Draining a node](../cluster-operations.md#draining-a-node)).
2. **Stop it** cleanly. `cluster status` then lists it as `no (released)`.
3. **Install 0.11.0.**
4. **Withdraw the drain request** so the new process takes actors from its
   first heartbeat (`wasmkeep cluster undrain node-b`), or start the node
   and run `undrain` then.
5. **Start it**, and wait for `serving`: `/_wasmkeep/ready` answers 200,
   and `cluster status` lists it live, on 0.11.0. Only then go on to the
   next node.

While nodes of both versions are live, `cluster status` warns that live
nodes run different versions, and `wasmkeep cluster upgrade status` says
`mixed` and exits with 3. Both are expected. Keep the mixed state short:
it is meant to last the length of an upgrade, not days.

Edges are as in 0.10: the rebalance is paused while two minor versions
are live and starts by itself once the last node serves
([0.10's table](upgrading-to-0.10.md#one-node-at-a-time) lists the
`REBALANCE` reasons).

A node that does not start and is never ready, with a log line naming
`wasmkeep cluster markers clean`, is an app that was not cleaned: stop
it, run the cleanup, and start it again. No other node is affected.

## Finalize

**0.11.0 needs no finalize for its formats.** The gate table
(`FORMATS` in `crates/wasmkeep-cluster/src/upgrade.rs`) has no row that
starts at 0.11, and [ADR 0043](../adr/0043-rolling-upgrades.md) records no
format for it: its newest rows are 0.9's, and 0.10's generation floor.
What 0.11 changes is a read it no longer does, and a node's refusal to
start, which the cleanup answers; neither waits on the floor.

What you will see once every node runs 0.11.0:

```bash
wasmkeep cluster upgrade status --bucket s3://wasmkeep-demo
```

The state is `finalize pending` and the command exits with 3, since every
live node runs 0.11 and the app's floor is still 0.10. That is the
generic rule, not a missing step for a format. Two things follow:

- **You may leave it.** The cluster runs as it is, and any node may go
  back to 0.10.x ([Going back](#going-back)).
- **Run the finalize before the upgrade to 0.12.** It is the same
  command as [0.10's](upgrading-to-0.10.md#finalize), with 0.11 where it
  says 0.10:

  ```bash
  wasmkeep cluster upgrade finalize --bucket s3://wasmkeep-demo        # what it would do
  wasmkeep cluster upgrade finalize --bucket s3://wasmkeep-demo --yes
  ```

  It raises the floor, `formats/<tenant>/<app>/floor`, to 0.11, and a
  node refuses to start two minor versions above an app's floor. The
  upgrade page of the next release will say so again.

## Going back

**Back to 0.10.x until the finalize.** Any node may return to 0.10 by
the same steps: drain, stop, install 0.10.x, start. 0.11 writes nothing
that 0.10 cannot read, and the markers you cleaned stay cleaned. First
remove what 0.10 does not know, since it refuses to start on an unknown
node-file key or flag:

- the `[process]` key `idle-sweep` of the
  [node file](../reference/node-file.md);
- the flag `--no-idle-sweep`.

**The way back closes at the finalize.** After it, the floor is 0.11 and
a 0.10 node reads it, writes no lease and stops. Nothing lowers or
deletes the floor. If you never finalize, it stays open; do not let that
run into the next upgrade.

Going back does not restore the markers: 0.10 nodes read none that were
cleaned, which is what the cleanup is for.

## The idle sweep

An idle actor's history is compacted when its node releases it, so an
actor that wrote, then rested, ends with its snapshot and what the
retention window keeps. A node that **restarted** (or crashed, or whose
queue was full) lost that queue, and the actor kept its leftovers until it
next wrote.

On nodes of 0.11 or later, **one node per app sweeps the released
ownership records** every 30 minutes (with jitter, the first after 30
minutes) and queues the first pass they lost
([ADR 0042, amendment of 2026-11-30](../adr/0042-compacting-an-idle-actors-history.md#amendment-recovering-first-passes-from-the-bucket-2026-11-30)).
It wakes no actor and changes no format: no field, no row, no floor.
Records already judged held or compact are cached by key and ETag, so a
later round needs no further GET or actor LIST for them. The
`wasmkeep_idle_sweep_total{outcome}` counter says what each round did
([metrics](../reference/metrics.md)).

- **Starts on 0.11 nodes.** A node of 0.10 never sweeps. In a mixed
  cluster nothing changes for the actors; the sweep begins as 0.11 nodes
  take the app, and the first records are looked at 30 minutes after
  they started. Expect `LIST` and `GET` requests under `owners/` and the
  actors' history prefixes, one node's worth per app.
- **The switch is app-wide.** `serve --no-idle-sweep`, or `[process]
  idle-sweep = false` in the node file, turns the sweep off; so does
  `--no-idle-compaction`, which also turns off the compaction that
  releases do themselves. **Set the switch on every node serving the
  app, or on none**: the other nodes still defer to the elected node when
  it is disabled, so one node with it off, if elected, stops the sweep
  for all. Add it only once every node runs 0.11
  ([Before you start](#before-you-start)).
- **What it does not recover**: an actor woken without writing, a record
  naming a dead holder, a pass that failed after its acquisition once
  the node's memory is gone, a chain a restart interrupted, and a clean
  stop. Those wait for the actor's next write and rest, as before. Actors
  with hashed names, undeployed classes and classes with an idle limit
  are never swept.

## The PostgreSQL feed

`wasmkeep feed --to postgres --dsn-env SHOP_PG` replaces each actor's
rows in a PostgreSQL schema, with its progress recorded in the same
transaction, so a feed interrupted resumes without duplicate rows. It
reads the bucket and contacts no node, so it does not take part in the
upgrade and needs the 0.11 `wasmkeep` only where you run it. Use a
dedicated schema and a direct connection (no transaction-mode pooling);
the target has no built-in TLS, so use a tunnel for a remote database.
The setup, the tables and what stops the feed (schema drift) are in
[the feed guide](../change-feed.md#postgresql-target). The Parquet
target is unchanged.

## Apps

**No app needs a rebuild for 0.11.0.** The node's changes are in the
node and the CLI; the [changelog](../changelog/0.11.md#0110-2026-12-01) lists no SDK change
that an existing app waits on, unlike 0.10's room fix. Room apps built
with the 0.10.x SDK keep working as they are.

The aggregation trees are an opt-in library of the Rust and TypeScript
SDKs (`aggregate::Node` and `aggregate::Client` in Rust,
`aggregate.define` and `aggregate.Client` in TypeScript;
`examples/ts-page-views` uses them), a preview: reads are
eventual, plain adds keep the loss semantics of batched writes, and the
workload on three nodes is not measured yet
([ADR 0047](../adr/0047-aggregation-trees-on-the-directory.md)). An app
that does not use it is not affected.

## What else is new

The [changelog](../changelog/0.11.md#0110-2026-12-01) lists it:

- `wasmkeep actor move` accepts a same-second rewrite to the same target
  once a later listing shows the key again, and verifies its own key is
  still present after writing. It refuses a higher or unreadable app
  floor, or a live node more than one minor version away, before it
  writes anything, `--force` included. A move that a node carried out
  between the write and the second listing exits with code 3: check
  where the actor is held before you run it again.
- A node's replacement of a stale read of a deleted created fence
  (in ADR 0020) narrows a limit that 0.10.0 documented. It is
  process-local, with no format change: nodes of 0.10.1 and before keep
  the limit.
- `cluster fence` and `app delete` give a fence's create up by the wall
  clock too, and the warning of `cluster fence` about a clock behind the
  bucket's says what happened.
- A whole-app restore into a new app from a backup below 0.10 gives the
  target the floor a first deploy would, and writes the generation
  floor instead of markers.

## Known limits

- **The sweep leaves cases open**: a read-only wake, a dead holder, a
  failed or interrupted chain and a clean stop
  ([the idle sweep](#the-idle-sweep)). A durable fix needs a record
  field, with its own design record.
- **No finalize means the floor stays at 0.10** until you run it: the
  status shows `finalize pending` and exits with 3 meanwhile
  ([Finalize](#finalize)).
- **An uncleaned app stops every 0.11 node that serves it.** There is no
  override. The check above is the only guard; run it again after you
  restore a backup into an existing app.
- **A pre-0.4 binary** writing a per-actor lease after `markers none` is
  no longer detected at an acquisition. Such a binary is four minor
  versions outside what an upgrade supports.
- **Actor moves**: request ids are not unique yet, and two moves of one
  actor run at once can still exit with code 3.
- **A stale read of a deleted fence** can still free a node's records in
  the cases ADR 0020's amendment of 2026-11-30 (4) lists as open, outside
  the supported bucket contract.
- **PostgreSQL feed**: no built-in TLS, no pooled connections, and a
  schema change other than added columns stops the feed
  ([feed guide](../change-feed.md#postgresql-target)).
- **Aggregation trees** are a preview and unmeasured at scale.
