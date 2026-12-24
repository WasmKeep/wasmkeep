# Upgrading to 0.19

This page covers the upgrade from 0.18 to 0.19.0, which is not released yet. The
previous page is [upgrading to 0.18](upgrading-to-0.18.md).

**Finalize every app at 0.18 first**
([how](../cluster-upgrades.md#versions-the-upgrade-floor-and-finalize)): a 0.19 node
does not start over an app whose floor is lower. Whether nodes may be upgraded one at
a time is written here once the
[mixed-version check](../releasing.md#the-mixed-version-check) has passed.

## An idle limit on a sharded map

From 0.18.3 there is nothing to do. **If a node still runs 0.18.2 or older** and a class of
a sharded map has `expire-after-idle`, take the limit off with a deploy first, off the
shards' class and the directory's: such a node deletes a shard, the keeper or the
directory that nobody used for that long, until the last of them is upgraded
([has it happened, and the way back](backup-and-restore.md#when-an-idle-limit-deleted-parts-of-a-map)).

## A rollback ends on a new version id

`wasmkeep deploy --rollback` used to make `current` name the previous version
again. It now copies that version inside the bucket, under a new id, and makes
the copy current:

```text
rolling back acme/shop to b12d4cbcc397044d:
  front: changed
rolled back acme/shop: 22efbe932f640932 -> b12d4cbcc397044d (deploy 3), as version 5d0c1f7a92e846b3
```

- **Change a script that expects the old id after a rollback.** The version now
  current is the one after `as version`.
- **A rollback takes as long as the copy.** The bucket makes it: no component is
  downloaded or uploaded for it. A deploy that changes only configuration has
  always done the same.
- **The same components no longer give the same id.** Each deploy that changes
  something gets a new one, also in an app deleted and created again. Deploying
  what is already current still changes nothing.
- **A deploy run again after it stopped uploads its components again.** What the
  first one left is removed by a later deploy.

This is so that a delete of an old version, however late the bucket applies it,
never reaches the version your app runs
([ADR 0012](../adr/0012-bucket-garbage-collection.md), amendment of 2026-12-23).

## A way back from a current version that lost its manifest

If the manifest of the version an app runs, or a configuration it names, was gone
from the bucket, every deploy and rollback was refused, and `app delete` was the only way out. `wasmkeep deploy
--replace-lost-version` now replaces that version and keeps the app's actors and
files ([how](../cluster-deploying.md#when-the-current-version-is-lost)).

## Restores read whether the app is encrypted

`wasmkeep backup restore` and `actor restore` now read
`formats/<tenant>/<app>/state-keys/` in the bucket they write to. If your credentials
are limited by prefix and may not, an app that was never encrypted is restored as
before, with a warning that names the right to give. Nothing else changes for such an
app: its backups are written as by 0.18.

`wasmkeep cluster verify` needs GET on `state/<tenant>/<app>/actors/` without `--deep`
too, and ends with exit code 2 where that is denied.

## What `backup list` and `backup verify` print

Each complete run in the list ends with `, written by VERSION`, and `verify` begins with
a line `RUN: written by VERSION`. Change a script that matches the end of a line of
`list`, or takes the first line of `verify`.

## If you mean to encrypt an app's state

The upgrade encrypts nothing and stops nothing. Before you run `wasmkeep state seal`
for an app, see that every node of it may GET and LIST
`formats/<tenant>/<app>/state-keys/`: credentials that are limited by prefix may not
reach there.

- A node says so: a warning in its log at start, and `wasmkeep_state_keys_denied` at 1
  for the app. It serves the app as before, until `state seal` has begun on it.
- `wasmkeep cluster diagnose --bucket URL --app TENANT/APP`, on each node, names the
  right that is missing.

[All that must be true first](encrypted-state.md): rights, keys, jobs, and a copy of
the key.

## `actor restore`

**Restore no single actor until every node runs 0.19,** stopped nodes included, and
not with a 0.18 command either.

- **The 0.19 command refuses,** names the nodes that are too old, and writes nothing.
- **A 0.18 command, for an actor that a 0.18 node holds, is carried out,** and the
  actor runs at once. A call it sent before the restore can still arrive.
- **A request of a 0.18 command that waits is not taken back when the command ends.**
  Its `--wait` is only how long it looks. For an actor that a 0.19 node holds, the
  request stays in the bucket for up to 50 minutes, and is carried out as soon as the
  last node is upgraded. So ask for none in the 50 minutes before you finish.

**Once every node runs 0.19, a restored actor waits about 31 seconds** before it runs
again. Until then it answers `503`, with the seconds left in `Retry-After`, and the
command says so. [Why, and what an operator sees](../actor-data-access.md#while-a-restored-actor-waits).
Change a script that asks the actor right after a restore: it must try again for
longer than that.

**One shard of a sharded map is not put back to before a split or a merge that moved
its rows,** nor where the command cannot tell. It offers the first good moment.
`--accept-old-rows` restores all the same; `--accept-lost-writes` does not cover it
([more](backup-and-restore.md#a-sharded-key-value-store-hold-then-check)).

A node that goes back to 0.18 runs such an actor at once, even in the middle of its
wait.

## Names that start with `WASMKEEP_HOST_`

These names are the host's now: an actor reads what the host says of it there, first
its own [incarnation](../concepts.md#incarnations).

- **Look for one in the `--env` and `--front-env` files of your nodes before you
  upgrade.** A node of 0.19 does not start with one.
- `deploy --config`, `--requires`, `[dev] env` and `secrets set` refuse one too.
- A value that a running app already has under such a name is no longer read: rename it.

## While both versions run

Nodes and commands of 0.18 read these versions as any other. While commands of
both versions deploy, do not give 0.18 `--version-retention-secs 0`: a rollback by
0.19 beside its collection is protected by that time in one rare case. A rollback or a
deploy made with a 0.18 `wasmkeep` still works as in 0.18, without this
protection. Once the app is finalized at 0.19, they are refused.
