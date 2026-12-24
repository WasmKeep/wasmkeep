# Upgrading to 0.17

This page covers upgrades from 0.16.x and patch upgrades within 0.17.
The previous page is [upgrading to 0.16.0](upgrading-to-0.16.md).

A rolling upgrade from 0.16.1 to 0.17.0 is supported. The mixed-version
check passed. During the roll, an older remover treats a delete followed
by a fence as `written` and clears its ended entry. The actor is kept.
Run `wasmkeep cluster records backfill` again after upgrading the last node.

The mixed-version check passed for these upgrades to a patch, one node at
a time:

| To | From |
| --- | --- |
| 0.17.1 | 0.16.1, 0.17.0 |
| 0.17.2 | 0.17.1 |
| **0.17.3** | 0.16.1, 0.17.2 |

0.17.4 to 0.17.6 change no protocol or storage format since 0.17.3, so the
same sources apply. After an upgrade to 0.17.6, a node removes what the deletes
of the last 25 hours left of their actors' files, and an actor idle past its
limit in a bucket with a prefix may expire soon. 0.17.5 warns at start about a `--connection` file that
other users can open, as a secret mounted by Kubernetes or Docker Swarm is
by default; 0.18 refuses it, so fix its mode now
([secret files in a container](where-to-run.md#secret-files-in-a-container)).
From 0.16.1, go straight to the latest patch. A patch upgrade within 0.17 does not
change the app's upgrade floor. The 0.16-to-0.17 finalization and backfill
steps below still apply when upgrading directly from 0.16.1.

## What 0.17.0 changes for an operator

**Before upgrading the first node**, check how your guests handle SQL
and Redis errors. Upgrade the nodes one at a time. Automatic resharding
and moves by load are both off by default.

When upgrading to **0.17.1 or later**, if you use `serve --node-file`, remove `--otlp-endpoint`, `--trace-sample`
and `--trace-trust-incoming` from the startup command before upgrading.
For each flag you used, keep the existing value under `[process]` in
[the node file](../reference/node-file.md#fields) or copy the flag's value
there if the key is absent. This preserves the settings 0.16 and 0.17.0 used.
With both sources present, 0.17.1 refuses to start.

**After upgrading the last node**, use the 0.17 CLI to check each app's
upgrade floor (the oldest version allowed to serve it). Preview the
change before raising the floor.

```sh
wasmkeep cluster upgrade status --bucket s3://BUCKET/PREFIX
wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX
```

The preview exits with 2. Once you are ready to give up rollback to
0.16, run the following command. Add `--app TENANT/APP` to raise the
floor for just one app. Without it, the command raises the floor for
every app it can, even if another app still has a live 0.16 node.

```sh
wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX --yes
```

This writes each app's change marker and raises its floor to 0.17.
Only then do nodes switch to checking the marker every three seconds.
**The floor cannot be lowered.**

## SQL and Redis errors

**Breaking for guests that read SQL or Redis error text.** A 0.17 node
replaces a PostgreSQL or MySQL server's message with its own. PostgreSQL's
`detail` is always empty. Match on `sqlstate` or MySQL's error number
(`code`). If a guest reads a constraint name or the text of a `RAISE`
or `SIGNAL`, give the errors it must distinguish their own SQLSTATEs
before the roll.

For Redis or Valkey, match on the first word of the error. A 0.17
node keeps it if it is 1 to 16 letters `A-Z` (`WRONGTYPE`, `NOSCRIPT`)
and uses `ERR` otherwise. The rest is the node's own text. If a script
returns `MYAPP_LIMIT`, for instance, the guest now sees `ERR`.

Review who can read the node's logs. At `info`, SQL errors can now
include row values and MySQL user and host names, and Redis errors can
include keys and values. The node cuts each escaped message at 4,096
bytes. SQL and Redis share the limits of 50 lines per second per app
and 1,000 per second per process.

MySQL sessions now run `SELECT CONNECTION_ID()` when they open so
`KILL QUERY` can use the full session id. If a proxy returns its own id
and the low 32 bits differ from the handshake, the node warns once and
uses the handshake id.

## Sharded maps

**Upgrade every shard before resharding.** Rebuild the shard class with
the 0.17 SDK. Both source and target need it to discard a copy that a
restore of the source has undone.

After a restore, [hold the map and run `check`](backup-and-restore.md#a-sharded-key-value-store-hold-then-check).
A `lost` line means no shard serves the range. A `stale` line means the
target serves an older copy. Keep the map on hold in either case.
`repair` refuses to proceed. For a range that a repair set aside,
`Admin::clear_aside` can reopen it or drop its rows if `check` confirms
another shard serves the whole range. Supply the row count from `check`
(ignored up to 0.18.2: run `check` again just before you drop).

The remaining restore-safety cases in
[#835](https://github.com/WasmKeep/wasmkeep/issues/835) and
[#836](https://github.com/WasmKeep/wasmkeep/issues/836) are still open in
every 0.17 release so far. None makes restoring an unheld map safe; keep the
hold, check and repair procedure above.

To let a Rust keeper split and merge shards by size, call
`Admin::auto(policy)`. By default it splits a shard above 64 MiB. It
merges neighbours whose combined size stays below `merge_below` for
`merge_after` readings. If the policy stops, read the `auto` field of
`Admin::summary()`, correct the cause and call `auto` again. Use
`auto_off()` to turn it off.

## Moving actors by load

Enable `wasmkeep serve --rebalance-by-load` or set
`rebalance-by-load = true` under `[process]` one node at a time. Only
nodes with it enabled receive these moves. After five minutes of
sustained imbalance, a busier node can move ordinary actors to lighter
nodes, at most one start every three seconds. Moves home take priority.
Watch `wasmkeep_load_moves_total{outcome}` and
`wasmkeep_load_moves_paused{reason}`. These moves do not yet appear in
`cluster status`.

## Monitoring and troubleshooting

- A process serving several apps reads each node's heartbeat once per
  round. `wasmkeep_listing_seconds` now measures rounds per process.
  `wasmkeep_heartbeat_age_milliseconds` excludes all of the process's
  own nodes. Expect fewer samples on a process serving several apps.
- PostgreSQL transaction calls cut short before an answer now count as
  `unknown_outcome` in `wasmkeep_connect_calls_total`. Track rollback
  time with `wasmkeep_connect_rollback_seconds{binding}`.
- A request carrying `x-wasmkeep-take` or `x-wasmkeep-alarm-handoff`
  without a valid node signature now gets 503 on every port. Check the
  node log for the cause and the clocks on both nodes.
- If a local database belongs to another actor, the node refuses to
  open it and logs both actor addresses.
- If `wasmkeep_witness_acquired_not_set_below_total` increases, look
  for the ownership record's key in the node's warning. The node
  still accepts the record.

## One change marker per app: fewer reads at rest after the finalize

A node used to read six keys of its app every period (3 s): `current`,
the tombstone `deleted`, a restore's fence `restoring`, `recreated`,
`restored` and `secrets/current`. At rest four or five of them are
absent, so most of those reads were answered "not found", about 2 GET/s
per app and node.

From 0.17 every command that writes one of them (`deploy` and its
rollback, `secrets`, `app delete`, `deploy --recreate`, `backup restore`)
then rewrites the app's change marker, `apps/<tenant>/<app>/changed`.
Once the app's upgrade floor is 0.17, a node reads that one key every
period, and the six only when it changed, at its start, and once a
minute: about 0.43 GET/s per app and node instead of 2.

- **Nodes still read all six keys before the finalize.** A 0.16 CLI
  writes no marker, so 0.17 nodes keep the six reads every period until
  `wasmkeep cluster upgrade finalize` has raised the app's floor to 0.17
  (they read the floor once a minute to find out). A delete or a deploy
  made with a 0.16 `wasmkeep` during the roll is seen within a period, as
  before. The finalize writes each app's marker, and after it the first
  period of a node that sees the floor reads the six once more.
- **Use a 0.17 `wasmkeep` once the floor is 0.17.** Most commands of a
  0.16 `wasmkeep` are refused by the floor, but not all of them check it:
  `app delete --force`, `secrets rotate-key`, `deploy --recreate` and
  `backup restore --abort` of 0.16 still write, without the marker, and
  what they write is seen within a minute, not a period. A request of a
  0.16 `wasmkeep` sent before the finalize and landing after it is seen
  within the minute too.
- **If the marker's write fails, the command fails**, after its other
  checks, and says that its object was written: `current` was switched
  (and its objects checked), the tombstone written, the secrets set made
  current. Nodes then see it within a minute. A resumed `app delete`
  writes the marker again; a `deploy` run again checks the version's
  objects but writes no marker when nothing changed. Do not run a
  rollback again: it would go one more version back. A `backup restore`
  (or its `--abort`) whose fence is already removed only warns: it is
  done, and a run again would start another.
- **`app delete` waits for the nodes from the marker's write**, made
  right after the tombstone (also on a run resumed with `--resume`): the
  nodes stop within a period or two of it, as before.
- **The marker is not app data.** Backups do not carry it, and a restore
  writes it after its fence and after it removes the fence. `app delete`
  removes every key of the app but the tombstone and the marker, and
  a 0.17 `deploy --recreate` does not count the marker as data left.
  Without the marker a node could read "absent" both before and after
  a delete and miss the delete until its next full read. Even before
  the finalize, if you ran `app delete` with 0.17, run `deploy --recreate`
  with 0.17 too, as 0.16.1 counts the marker as data left and refuses.
