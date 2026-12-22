# Upgrading to 0.12.0

0.12.0 is the fourth minor release a cluster can move to one node at a
time. The supported pair is **0.11.x to 0.12.0**: start with every served
app finalized at 0.11. The issues known at release are in the
[changelog](../changelog/0.12.md#0120-2026-12-07). For an earlier version, follow each minor
version's upgrading page first ([0.11](upgrading-to-0.11.md)).

What 0.12.0 changes for an operator, in one list:

- **Writes held by a peer**, opt-in per class (`writes = "peer-held"`):
  a durable write is acknowledged once a second node, the actor's
  witness, holds it. A deploy of such a class is refused until the
  upgrade is [finalized at 0.12](#finalize), and while the app writes
  version 1 ownership records: switching it with `wasmkeep app format
  --enable` stops the app
  ([enabling the recorded-head format](../what-saved-means.md#enabling-the-recorded-head-format)).
  Every 0.12 node with a cluster listener announces the capability word
  `witness`; `serve --no-witness` (`[process] witness = false`)
  withholds it. An actor that waits for a lost witness is released with
  `wasmkeep actor accept-loss` ([cluster operations](../cluster-operations.md#an-actor-that-waits-for-its-witness)).
- **Channels**: a client can reach several actors over one WebSocket
  when the app's front accepts it
  ([concepts](../concepts.md#channels-several-actors-over-one-socket)).
  No format between nodes and nothing to finalize: a client of the
  browser SDK falls back to one socket per actor on a 0.11 node. New
  flags and node-file keys `--max-channels-per-socket` and
  `--max-channel-bytes-per-socket`.
- **Queued WebSocket bytes are bounded** per client address, per app and
  per process (`--max-queued-bytes-per-node`, 1 GiB by default); past a
  bound an actor's `send` reports `backpressure`
  ([queued bytes](../reference/socket-limits.md#queued-bytes)).
- **Sharding in the Rust and TypeScript SDKs, as a preview**: a library
  for apps, with nothing for an operator to do, except that restoring an
  app with a sharded store is
  [not supported yet](backup-and-restore.md#a-sharded-key-value-store-hold-then-check).
- **Two old paths removed** ([below](#removed-in-012)).

## Before you start

Use the 0.11 CLI while every node still runs 0.11.x:

```bash
wasmkeep cluster upgrade status --bucket s3://wasmkeep-demo
wasmkeep cluster upgrade finalize --bucket s3://wasmkeep-demo
wasmkeep cluster upgrade finalize --bucket s3://wasmkeep-demo --yes
```

Check every app the processes serve. A 0.12 node refuses an app with
registered nodes whose floor is below 0.11, and names the finalize with
0.11. Take a backup before the roll.

A dormant app with no registered nodes can still have an older floor.
The cleanup check remains: an app with state and no generation floor, or
one whose generation floor does not say `markers none`, cannot start.
`wasmkeep cluster upgrade status` lists it as `not cleaned` and names
`wasmkeep cluster markers clean`. The command remains in 0.12. If its
floor is below 0.10, follow the earlier minor upgrades and finalize at
0.10 or later before cleaning it.

## One node at a time

For each node, wait for it to serve before moving the next:

1. Drain it with `wasmkeep cluster drain node-b --bucket s3://wasmkeep-demo`.
   Wait until `cluster status` says `drained`.
2. Stop it cleanly, then install 0.12.0.
3. Withdraw its drain request with `wasmkeep cluster undrain node-b
   --bucket s3://wasmkeep-demo`.
4. Start it. Wait for `serving` in `cluster status` and HTTP 200 from
   `/_wasmkeep/ready`.

Clients reconnect during each restart. While both minors serve,
`cluster upgrade status` says `mixed` and exits with 3. Keep this state
for the upgrade window. A deployment using `writes = "peer-held"` is
refused beside 0.11 and before the finalize at 0.12; existing strict and
batched classes continue to use formats 0.11 reads.

Alternatively, stop every node cleanly, install 0.12 on every node, and
start them again. This creates a service outage and needs the same
preconditions. It is also the moment to switch an app still on version 1
ownership records, for a later `peer-held` class: 40 s after the last
node stopped, before any starts, run `wasmkeep app format --enable --app
TENANT/APP --bucket ...` for that app.

## Finalize

Once every node serves on 0.12 and the app has been checked, use the
0.12 CLI:

```bash
wasmkeep cluster upgrade finalize --bucket s3://wasmkeep-demo
wasmkeep cluster upgrade finalize --bucket s3://wasmkeep-demo --yes
```

The floor becomes 0.12. This permits the new gated formats, including
writes held by a peer. A class opts in explicitly, and needs the
`witness` capability on every live node and the recorded-head format
enabled; see
[what saved means](../what-saved-means.md#opt-in-to-writes-held-by-a-peer).
An app that still writes version 1 ownership records, a new one
included, needs `wasmkeep app format --enable` before the deploy, which runs
only with every node of the app stopped: the app is unavailable meanwhile
([enabling the recorded-head format](../what-saved-means.md#enabling-the-recorded-head-format)).
Finalizing alone does not change a class's write policy.

## Going back

Before the finalize at 0.12, a node may return to 0.11.x using the same
drain, stop, install and start steps. Remove any 0.12-only node-file
settings or flags first (`witness`, `max-channels-per-socket`,
`max-channel-bytes-per-socket`, `max-queued-bytes-per-node`, and from
0.13.0 `max-queued-bytes-per-client`): unknown
configuration is refused. Until the finalize, no ownership record a 0.11
node could meet names a witness: a `peer-held` deploy is refused, and
other classes write what 0.11 reads.

After the finalize, a 0.11 node stops on the floor and never serves. Once
a version with a `peer-held` class (manifest format 9) is the app's
current deploy, a returning 0.11 node stops on that manifest instead,
which it reads before the floor and cannot decode; it never serves
either way. The 0.11 CLI cannot read manifest 9 either (its `backup create`
is refused, writing nothing): use the 0.12 CLI
for that app. Do not lower or delete the floor.

## Removed in 0.12

**0.11.x is the last carrier of each path below.** The checks against
`v0.11.0` follow [ADR 0043, section 6](../adr/0043-rolling-upgrades.md#6-removing-old-paths).

- **Whole-app restore's per-actor marker writer below floor 0.10.** A
  target below 0.10 with registered nodes is refused before any write,
  naming `wasmkeep cluster upgrade finalize` and `wasmkeep cluster
  markers clean`. Finalize and clean before retrying. A new or node-less
  target receives an upgrade floor of at least 0.10 and one app-wide
  generation floor, including when restoring a backup made before 0.10.
  No 0.11 node reads per-actor markers: its start check requires cleaned
  state. The 0.11 restore CLI was the remaining writer of this path.
- **Heartbeat readers for `wasmkeep-node 1` and `wasmkeep-node 2`, and
  their separate start guard.** A 0.11 node writes `wasmkeep-node 3`.
  Leftover objects with retired headers are unreadable: the skew check
  watches them and refuses a start if they change during the check.
  An unchanged leftover does not prevent serving. `cluster verify`
  reports that it does not decode. Stop any process writing the key,
  then use `wasmkeep cluster forget <id>` to delete it by key; the
  command checks that no ownership record names the node and rereads
  the object before deleting it. `cluster fence` refuses an unreadable
  object and names `forget` as the remedy.

The marker **decoder stays**. An in-place restore still collects
`wasmkeep-lease 2` generations into its journal before clearing state,
so an actor absent from the backup cannot reuse an old generation.
`cluster verify` still reads those markers. The cleanup command still
folds old leases and markers and rewrites `control/changed`.
Ownership records 1 and 2, manifests 1 through 8, migration tombstones,
and backups made before 0.10 remain readable: they can still be data at
rest or forms written by 0.11.
