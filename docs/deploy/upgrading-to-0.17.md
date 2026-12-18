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
  before. After the finalize a 0.16 `wasmkeep` is refused by the app, so
  every writer writes the marker; the first period after a node sees the
  floor it reads the six once more.
- **Use a 0.17 `wasmkeep` once the floor is 0.17**, which the floor
  enforces anyway. `app delete --force` with an older `wasmkeep` is the one
  command that could still write under the floor: its tombstone would be
  seen within a minute, not a period.
- **If the marker's write fails, the command fails**, and says that its
  object was written: `current` was switched, the tombstone written, the
  secrets set made current. Nodes then see it within a minute. Run the
  command again (a deploy of the same components, a resumed `app delete`)
  to write the marker; do not run a rollback again, which would go one
  more version back.
- **`app delete` waits for the nodes from the marker's write**, made
  right after the tombstone (also on a run resumed with `--resume`): the
  nodes stop within a period or two of it, as before.
- **The marker is not app data.** `app delete` removes it with the rest;
  backups do not carry it; a restore writes it after its fence and after
  it removes the fence.
