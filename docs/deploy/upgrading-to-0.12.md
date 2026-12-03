# Upgrading to 0.12.0

0.12.0 is unreleased. These are the upgrade steps and removal boundaries;
release validation is still in progress. Start from **0.11.x**, with every
served app finalized at 0.11. For an earlier version, follow each minor
version's upgrading page first ([0.11](upgrading-to-0.11.md)).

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
preconditions.

## Finalize

Once every node serves on 0.12 and the app has been checked, use the
0.12 CLI:

```bash
wasmkeep cluster upgrade finalize --bucket s3://wasmkeep-demo
wasmkeep cluster upgrade finalize --bucket s3://wasmkeep-demo --yes
```

The floor becomes 0.12. This permits the new gated formats, including
writes held by a peer. A class opts in explicitly, and needs recorded
heads enabled and the `witness` capability on every live node; see
[what saved means](../what-saved-means.md#opt-in-to-writes-held-by-a-peer).
Finalizing alone does not change a class's write policy.

## Going back

Before the finalize at 0.12, a node may return to 0.11.x using the same
drain, stop, install and start steps. Remove any 0.12-only node-file
settings or flags first: unknown configuration is refused. After the
finalize, a 0.11 node stops on the floor. Do not lower or delete that
floor.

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
