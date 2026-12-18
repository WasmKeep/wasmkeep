# Upgrading to 0.17.0

This page is for an operator moving a cluster from 0.16.x. The previous
page is [upgrading to 0.16.0](upgrading-to-0.16.md).

Sections are added here as the features land.

## What 0.17.0 changes for an operator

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

- **Nothing changes before the finalize.** A 0.16 CLI writes no marker, so
  0.17 nodes keep the six reads every period until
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
  `deploy --recreate` does not count the marker as data left: removed, it
  would read "absent" both before and after a delete, and a node would
  not see the delete before its minute.
