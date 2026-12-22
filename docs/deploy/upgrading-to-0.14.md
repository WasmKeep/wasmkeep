# Upgrading to 0.14.0

0.14.0 is the sixth minor release a cluster can move to one node at a
time. The supported pair is **0.13.x to 0.14.0**: start with every served
app finalized at 0.13. The issues known at release are in the
[changelog](../changelog/0.14.md#0140-2026-12-11). For an earlier version, follow each minor
version's upgrading page first ([0.13](upgrading-to-0.13.md)).

What 0.14.0 changes for an operator, in one list:

- **Redis and Valkey through a connection**: an app declares a binding
  of `kind = "redis"` in `[connections]`, its `redis://` or `rediss://`
  URL a `--connection` secret, and its actors and front call `command`,
  `pipeline` and `atomic` through it
  ([Redis and Valkey through a connection](../connect-redis.md)). The
  allowlist (`--allow-connection`), caps and metrics are the PostgreSQL
  connector's. A version with a `redis` binding, and a component that
  imports `wasmkeep:connect/redis`, are refused until the upgrade is
  [finalized at 0.14](#finalize). Every 0.14 node announces the
  capability word `connect-redis`.
- **WASI 0.3, experimental and off by default**: an actor class built
  for the WASI 0.3 world runs only on a node started with
  `--experimental-wasi-0-3` (`experimental-wasi-0-3 = true` under
  `[process]` in a node file), for code the operator trusts
  ([WASI 0.3](../wasi-0-3.md)). A node that opted in announces the
  capability word `wasi3`. Without the opt-in a node runs as before and
  refuses a 0.3 component, naming the import and the flag.
- **Asking `actor move` again is safe** once the upgrade is finalized:
  each move request then carries an id of its own in its key
  (`<target>.<id>`).
- **An immutable asset name keeps its bytes across later deploys** once
  the upgrade is finalized: the assets index then carries the names
  earlier versions served immutable (`wasmkeep-assets 2`), and a deploy
  that gives one of them other bytes is refused
  ([static assets](../static-assets.md)).
- **Deploy, roll back and restore with a `wasmkeep` at least as new as
  the nodes.** A deploy, a rollback and a whole-app restore now refuse
  any component, given, kept or brought back, that imports a
  `wasmkeep:*` interface the `wasmkeep` doing it does not link
  ([WASI 0.3](../wasi-0-3.md#deploying-with-an-older-wasmkeep)). During
  the roll, use the 0.14 CLI once a version may hold a component built
  against 0.14's interfaces.
- **An actor database records its format**: a database created by 0.14
  holds a `format` key in its host metadata. A 0.13 node ignores it, so
  nothing is gated, and a node that goes back to 0.13 reads these
  databases.
- **`cluster status` says `paused (<id> stopped or silent)`** where it
  said `paused (<id> stopped)`, and its JSON output's reason string
  changes with it. A script that matches the old text needs the new one.
- **Smaller changes**: the second erase after a delete waits as long as
  the bucket client may (`AWS_TIMEOUT`, at least 30 s); a new gauge,
  `wasmkeep_expiry_due`; and version collection also deletes versions
  outside the rollback chain
  ([changelog](../changelog/0.14.md#0140-2026-12-11)).

Nothing is removed in 0.14: the formats 0.13 writes are all read, and no
old path leaves with this release.

## Before you start

Use the 0.13 CLI while every node still runs 0.13.x:

```bash
wasmkeep cluster upgrade status --bucket s3://wasmkeep-demo
wasmkeep cluster upgrade finalize --bucket s3://wasmkeep-demo
wasmkeep cluster upgrade finalize --bucket s3://wasmkeep-demo --yes
```

Check every app the processes serve. A 0.14 node refuses an app with
registered nodes whose floor is below 0.13, and names the finalize with
0.13: a cluster moves one minor version at a time. Take a backup before
the roll.

A dormant app with no registered nodes can still have an older floor.
The cleanup check remains: an app with state and no generation floor, or
one whose generation floor does not say `markers none`, cannot start.
`wasmkeep cluster upgrade status` lists it as `not cleaned` and names
`wasmkeep cluster markers clean`, which remains in 0.14.

With a 0.14.0 `wasmkeep` on either side, do not run `backup restore
--in-place`, or delete an app and deploy it again, beside a deploy or
`assets collect` of the same app (#563 in the
[changelog](../changelog/0.14.md#0140-2026-12-11)). From 0.14.1 on, once every
`wasmkeep` that deploys, collects, restores or recreates the app is
0.14.1 or later, they may run together, for an app with static assets
too (#576), within the limits ADR 0012 states (a collecting process
frozen or suspended right as it sends a delete).

## One node at a time

For each node, wait for it to serve before moving the next:

1. Drain it with `wasmkeep cluster drain node-b --bucket s3://wasmkeep-demo`.
   Wait until `cluster status` says `drained`.
2. Stop it cleanly, then install 0.14.0.
3. Withdraw its drain request with `wasmkeep cluster undrain node-b
   --bucket s3://wasmkeep-demo`.
4. Start it. Wait for `serving` in `cluster status` and HTTP 200 from
   `/_wasmkeep/ready`.

Leave `--experimental-wasi-0-3` off during the roll: turn it on, node by
node, once the roll is done, and only for code you trust.

Clients reconnect during each restart. While both minors serve,
`cluster upgrade status` says `mixed` and exits with 3. Keep this state
for the upgrade window. Until every node runs 0.14 and the upgrade is
finalized, a mixed cluster refuses each of these, naming what blocks it
(a 0.13 node, or the floor), and writes nothing:

- a deploy whose project file has a connection of `kind = "redis"`;
- a deploy in which a class or the front imports
  `wasmkeep:connect/redis`, whether or not the version declares a
  `redis` binding.

There is no `--force` for either. Two new formats wait for the finalize
instead of being refused: until then, an `actor move` request is written
in the key 0.13 reads (after `actor move` exits with code 3, wait a few
seconds and check where the actor is held before asking again, as in
[cluster operations](../cluster-operations.md)), and a deploy writes the assets index 0.13 reads
(`wasmkeep-assets 1`) and checks immutable names against the version it
replaces only, as 0.13.1 does.

A deploy or rollback of a version that holds a WASI 0.3 component is
refused while any live node of the app does not announce `wasi3`, naming
the nodes. This is not lifted by the finalize: a 0.13 node never
announces it, and a 0.14 node only with the opt-in. A `_connection`
secret holding a `redis://` URL is not refused: a node that cannot use
it fails that connection's calls only.

Alternatively, stop every node cleanly, install 0.14 on every node, and
start them again. This creates a service outage and needs the same
preconditions.

## Finalize

Once every node serves on 0.14 and the app has been checked, use the
0.14 CLI:

```bash
wasmkeep cluster upgrade finalize --bucket s3://wasmkeep-demo
wasmkeep cluster upgrade finalize --bucket s3://wasmkeep-demo --yes
```

The floor becomes 0.14. This permits a version with a `redis` binding
and components that import `wasmkeep:connect/redis`, as long as every
live node of the app announces `connect-redis`; move requests then carry
their id; and a deploy writes an assets index that carries the protected
names. An app created after the roll has no floor yet: finalize it too
(`--app TENANT/APP`) once its nodes serve it, before its first deploy
with a `redis` binding. Finalizing alone changes nothing an app runs,
and it does not turn on WASI 0.3: that is each node's opt-in.

## Going back

Before the finalize at 0.14, a node may return to 0.13.x using the same
drain, stop, install and start steps. Remove the 0.14-only setting first:
`experimental-wasi-0-3` under `[process]` in the node file, or the
`--experimental-wasi-0-3` flag. Unknown configuration is refused. If the
app's current version holds a WASI 0.3 component, deploy or roll back to
a version without one first: a 0.13 node cannot run it and is not ready
on it. Until the finalize, no version with a `redis` binding, no
component importing `wasmkeep:connect/redis`, no move key with an id and
no `wasmkeep-assets 2` index can be written, so a 0.13 node meets
nothing it cannot read. Databases created by 0.14 carry a `format` key
that 0.13 ignores.

After the finalize, a 0.13 node stops on the floor and never serves.
Once a version with a `redis` binding is the app's current deploy, a
returning 0.13 node stops on that manifest instead, which it reads before
the floor and cannot decode; it never serves either way. Use the 0.14
CLI for such an app. Do not lower or delete the floor.
