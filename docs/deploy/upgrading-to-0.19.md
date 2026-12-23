# Upgrading to 0.19

This page covers the upgrade from 0.18 to 0.19.0, which is not released yet. The
previous page is [upgrading to 0.18](upgrading-to-0.18.md).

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

## While both versions run

Nodes and commands of 0.18 read these versions as any other. While commands of
both versions deploy, do not give 0.18 `--version-retention-secs 0`: a rollback by
0.19 beside its collection is protected by that time in one rare case. A rollback or a
deploy made with a 0.18 `wasmkeep` still works as in 0.18, without this
protection. Once the app is finalized at 0.19, they are refused.
