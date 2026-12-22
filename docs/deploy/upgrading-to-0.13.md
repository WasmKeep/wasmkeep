# Upgrading to 0.13.0

0.13.0 is the fifth minor release a cluster can move to one node at a
time. The supported pair is **0.12.x to 0.13.0**: start with every served
app finalized at 0.12. The issues known at release are in the
[changelog](../changelog/0.13.md#0130-2026-12-08). For an earlier version, follow each minor
version's upgrading page first ([0.12](upgrading-to-0.12.md)).

What 0.13.0 changes for an operator, in one list:

- **A PostgreSQL connector**: an app declares a binding in
  `[connections]`, and its actors and front call `query`, `exec` and
  `batch` through it, with the URL kept by the node
  ([PostgreSQL through a connection](../connect-postgres.md)). A
  `[connections]` deploy, a `--connection` secret and a component that
  imports `wasmkeep:connect` are refused until the upgrade is
  [finalized at 0.13](#finalize). Every 0.13 node announces the
  capability word `connect`. New flags and node-file keys:
  `--connection NAME=FILE` (`connection` in an app's table) and
  `--allow-connection RANGE[:PORT]` (`allow-connection`).
- **The queued bytes of one client address are a setting**:
  `--max-queued-bytes-per-client` (`max-queued-bytes-per-client` under
  `[limits]`), 0 to turn the ceiling off behind a load balancer
  ([queued bytes](../reference/socket-limits.md#queued-bytes)). The
  default is unchanged.
- **The witness store keeps less** (`writes = "peer-held"`): a tenure
  that holds nothing is removed once a later tenure of the same actor is
  on the store, and a store written by 0.12 is cleaned at the node's
  first start on 0.13. A node that 0.12.0 left unable to open its store
  (a landing stored at a tenure's base) opens it on 0.13.0: upgrade that
  node and start it. Every 0.13 node also announces the capability word
  `witness-landings`; a 0.12 witness is told what 0.12 told it.
- **A clean stop can take about 31 s** (it was about 29 s): give each
  cluster node a stop timeout of 35 s (`TimeoutStopSec=35`,
  `--stop-timeout 35`, `terminationGracePeriodSeconds: 35`), so a stop
  during the roll stays clean.

Nothing is removed in 0.13: the formats 0.12 writes are all read, and no
old path leaves with this release.

## Before you start

Use the 0.12 CLI while every node still runs 0.12.x:

```bash
wasmkeep cluster upgrade status --bucket s3://wasmkeep-demo
wasmkeep cluster upgrade finalize --bucket s3://wasmkeep-demo
wasmkeep cluster upgrade finalize --bucket s3://wasmkeep-demo --yes
```

Check every app the processes serve. A 0.13 node refuses an app with
registered nodes whose floor is below 0.12, and names the finalize with
0.12: a cluster moves one minor version at a time. Take a backup before
the roll.

A dormant app with no registered nodes can still have an older floor.
The cleanup check remains: an app with state and no generation floor, or
one whose generation floor does not say `markers none`, cannot start.
`wasmkeep cluster upgrade status` lists it as `not cleaned` and names
`wasmkeep cluster markers clean`, which remains in 0.13.

If a `peer-held` app was deleted and created again (`deploy --recreate`)
while a node ran 0.12.0, read the note on witness stores in the
[changelog](../changelog/0.13.md#0130-2026-12-08) before the roll: an actor whose takeover
waits for that node may need `wasmkeep actor accept-loss`.

## One node at a time

For each node, wait for it to serve before moving the next:

1. Drain it with `wasmkeep cluster drain node-b --bucket s3://wasmkeep-demo`.
   Wait until `cluster status` says `drained`.
2. Stop it cleanly, then install 0.13.0.
3. Withdraw its drain request with `wasmkeep cluster undrain node-b
   --bucket s3://wasmkeep-demo`.
4. Start it. Wait for `serving` in `cluster status` and HTTP 200 from
   `/_wasmkeep/ready`.

Clients reconnect during each restart. While both minors serve,
`cluster upgrade status` says `mixed` and exits with 3. Keep this state
for the upgrade window. Until every node runs 0.13 and the upgrade is
finalized, a mixed cluster refuses each of these, naming what blocks it
(a 0.12 node, or the floor), and writes nothing:

- a deploy whose project file has a `[connections]` table (a version in
  manifest format 10);
- `wasmkeep secrets set --connection` (a set that would gain its first
  `_connection` secret);
- a deploy in which a class or the front imports `wasmkeep:connect`,
  whether or not the version declares a connection.

There is no `--force` for any of them. Existing classes, including
`peer-held` ones, keep writing formats 0.12 reads.

Alternatively, stop every node cleanly, install 0.13 on every node, and
start them again. This creates a service outage and needs the same
preconditions.

## Finalize

Once every node serves on 0.13 and the app has been checked, use the
0.13 CLI:

```bash
wasmkeep cluster upgrade finalize --bucket s3://wasmkeep-demo
wasmkeep cluster upgrade finalize --bucket s3://wasmkeep-demo --yes
```

The floor becomes 0.13. This permits connections: a `[connections]`
deploy, its `--connection` secrets and components that import
`wasmkeep:connect`, as long as every live node of the app announces
`connect`. An app created after the roll has no floor yet: finalize it
too (`--app TENANT/APP`) once its nodes serve it, before its first
deploy with a connection. Finalizing alone changes nothing an app runs.

## Going back

Before the finalize at 0.13, a node may return to 0.12.x using the same
drain, stop, install and start steps. Remove any 0.13-only node-file
settings or flags first: `connection`, `allow-connection` and
`max-queued-bytes-per-client` (`--connection`, `--allow-connection`,
`--max-queued-bytes-per-client`). Unknown configuration is refused.
Until the finalize, no version with a connection, no `_connection`
secret and no component importing `wasmkeep:connect` can be written, so
a 0.12 node meets nothing it cannot read.

After the finalize, a 0.12 node stops on the floor and never serves.
Once a version with a connection (manifest format 10) is the app's
current deploy, a returning 0.12 node stops on that manifest instead,
which it reads before the floor and cannot decode; it never serves
either way. Use the 0.13 CLI for such an app. Do not lower or delete the
floor.
