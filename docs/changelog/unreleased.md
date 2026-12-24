# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

- **`wasmkeep actor restore` needs every node of the app on 0.19,** stopped nodes
  included, and the restored actor answers `503` for about 31 s before it runs
  again: no call it sent before can still arrive then. Restore no single actor
  during the upgrade, with a 0.18 command either
  ([what to change](../deploy/upgrading-to-0.19.md#actor-restore),
  [#992](https://github.com/WasmKeep/wasmkeep/pull/992)).
- **Names that start with `WASMKEEP_HOST_` are the host's.** `deploy --config`,
  `--requires`, `--env`, `--front-env`, `[dev] env` and `secrets set` refuse one: a
  node with one in such a file does not start. A value that a running app has under
  one is no longer read
  ([what to look for](../deploy/upgrading-to-0.19.md#names-that-start-with-wasmkeep_host_),
  [#992](https://github.com/WasmKeep/wasmkeep/pull/992)).

### Added

- **An actor can tell that it was restored:** `env.get("WASMKEEP_HOST_INCARNATION")`
  answers its [incarnation](../concepts.md#incarnations) in every event, from every
  SDK that reads the environment. It changes with each restore
  ([#940](https://github.com/WasmKeep/wasmkeep/issues/940),
  [#992](https://github.com/WasmKeep/wasmkeep/pull/992)).
- **`wasmkeep deploy --replace-lost-version` replaces a current version whose
  manifest, or a configuration, is gone from the bucket,** and keeps the app's
  actors and files. Before, every deploy and rollback was refused
  ([how](../cluster-deploying.md#when-the-current-version-is-lost),
  [#977](https://github.com/WasmKeep/wasmkeep/pull/977)).
- **`cluster verify`, `backup create` and `backup verify` read an app whose
  state is encrypted in the bucket**, with `--secrets-key`. No release encrypts
  it yet
  ([backups](../deploy/backup-and-restore.md#an-app-that-is-encrypted-in-the-bucket),
  [#957](https://github.com/WasmKeep/wasmkeep/pull/957)).
- **`backup restore` and `actor restore` take such an app too,** with
  `--secrets-key`, and `--from-secrets-key` where the backup has another. It comes
  back encrypted. A backup of one carries its data keys, wrapped, and needs the
  secrets key alone. It is backup format 3, which a `wasmkeep` before 0.19 refuses;
  it reads every other backup as before
  ([restoring one](../deploy/backup-and-restore.md#an-app-that-is-encrypted-in-the-bucket),
  [#986](https://github.com/WasmKeep/wasmkeep/pull/986)).
- **A backup says which version wrote it:** `backup list` and `backup verify` show it.
  Look there for a backup job that still runs an older version before you encrypt an
  app. An older `wasmkeep` reads such a backup as before
  ([more](../deploy/backup-and-restore.md#online-archives),
  [#1013](https://github.com/WasmKeep/wasmkeep/pull/1013)).
- **`wasmkeep cluster diagnose --app TENANT/APP`** says, on each node, whether its
  credentials and its secrets key will do for an app whose state is encrypted in the
  bucket: run it before you encrypt one. It names the right that is missing, and
  writes nothing. A node that may not read an app's data keys warns at start and
  serves the app as before (`wasmkeep_state_keys_denied`)
  ([before you encrypt](../deploy/encrypted-state.md),
  [#1016](https://github.com/WasmKeep/wasmkeep/pull/1016)).
- **`wasmkeep cluster status` warns of a node with `--no-secrets` beside others** of
  the app that read its secrets
  ([#1016](https://github.com/WasmKeep/wasmkeep/pull/1016)).

### Changed

- **WasmKeep is alpha, no longer pre-alpha.** What that means and what it rests on:
  [what it is good for today](../../README.md#what-it-is-good-for-today) and
  [the way to 1.0](../../ROADMAP.md#the-way-to-10).
- **An actor that sets its alarm again no longer makes its next event wait for the
  old index entry to be deleted** (classes with `strict` writes)
  ([#997](https://github.com/WasmKeep/wasmkeep/pull/997)).
- **A rollback makes a copy of the previous version current, under a new version
  id.** It takes as long as that copy inside the bucket, and ends with
  `FROM -> TO (deploy N), as version V`. Change a script that expects `TO` as the
  current version
  ([details](../deploy/upgrading-to-0.19.md#a-rollback-ends-on-a-new-version-id),
  [#977](https://github.com/WasmKeep/wasmkeep/pull/977)).
- **`cluster verify` needs GET on `state/<tenant>/<app>/actors/` without
  `--deep` too**: it looks at the start of one history object of each app.
  Where that is denied, it ends with exit code 2
  ([verifying a bucket](../cluster-operations.md#verifying-a-bucket),
  [#957](https://github.com/WasmKeep/wasmkeep/pull/957)).
- **`backup restore` and `actor restore` need GET and LIST on
  `formats/<tenant>/<app>/state-keys/` in the bucket they write to**, for any app.
  Where that is denied they are refused, since they could write in the clear into
  an encrypted app
  ([#986](https://github.com/WasmKeep/wasmkeep/pull/986)).
- **`wasmkeep actor restore` refuses to put one shard of a sharded map back to
  before a split or a merge that moved its rows.** It would serve the rows of that
  moment instead of the newer ones, and `check` is clean over them. The command
  offers the first good moment after the last such change. It refuses too where it
  cannot tell whether such a change ran: before, it only warned. To go back further,
  restore the whole map or the app. `--accept-old-rows` restores all the same;
  `--accept-lost-writes` does not cover it: change a script that relies on that. On a
  map with automatic splits, the refused requests fill the keeper's list, which has
  256 places: a restore to an older moment will often need `--accept-old-rows`
  ([restoring a sharded store](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check),
  [#1008](https://github.com/WasmKeep/wasmkeep/pull/1008)).
- **`backup list` and `backup verify` print more:** each complete run in the list
  ends with `, written by VERSION`, and `verify` begins with a line `RUN: written by
  VERSION`. Change a script that matches the end of a line of `list`, or takes the
  first line of `verify`
  ([#1013](https://github.com/WasmKeep/wasmkeep/pull/1013)).

### Fixed

- **An alarm entry left behind by a deleted actor is now removed.** A node killed
  at the wrong moment could leave one. Once the actor's record was gone too, it
  was tried every five minutes for ever, each time with a write to the bucket
  ([#1005](https://github.com/WasmKeep/wasmkeep/pull/1005)).
- **On macOS, the command that `wasmkeep feed` prints to close an open output
  works.** In 0.18.2 it was `chmod -R go= -- PATH`, which ends with an error on
  macOS. It is now `chmod -R -- go= PATH`, right on Linux too
  ([#1017](https://github.com/WasmKeep/wasmkeep/pull/1017)).
- **An idle limit no longer deletes the parts of a sharded map.** If a class of a
  sharded map has `expire-after-idle`, **first take the limit off with a deploy**, off
  the shards' class and the directory's, **then upgrade**: an older node goes on
  deleting until every node is upgraded. Nobody else is concerned. Every version from
  0.12.0 to 0.18.2 deletes a shard, the keeper or the directory that nobody used for
  that long. A client then gets `404` for the shard's keys, the map takes new writes,
  and `check` can say `clean`. The history is erased at once, so only a backup brings
  the rows back
  ([has it happened, and the way back](../deploy/backup-and-restore.md#when-an-idle-limit-deleted-parts-of-a-map),
  [#1021](https://github.com/WasmKeep/wasmkeep/pull/1021)).
- **`wasmkeep actor restore --from` finds an actor whatever its name.** Since 0.5.0
  it said `actor is not in backup run` for a name with a capital letter, a `:`, a
  space or another byte outside `a-z 0-9 _ - .`. The directory of every sharded map
  has such a name (`shard:MAP`). The backups hold these actors: run the command again
  with this version. `backup verify` and `backup restore` were never concerned
  ([#1023](https://github.com/WasmKeep/wasmkeep/pull/1023)).
- **`wasmkeep actor restore --from` puts back the directory and the keeper of a
  sharded map.** They were refused as too close to a split or a merge, from any
  backup: the command took the time of the actor's last write for the moment, and
  their last write is most often the split or the merge itself. The moment is now that
  of the backup, by the clock of the machine that made it: keep that clock right
  ([restoring a sharded store](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check),
  [#1024](https://github.com/WasmKeep/wasmkeep/pull/1024)).
- **`wasmkeep actor restore` of a shard offers the moment after a split or a
  merge also if the shard's node stopped just as it ended.** Since 0.18.0 it then
  offered only the moment before, and refused the one after as too close to a
  split ([restoring a sharded store](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check),
  [#1007](https://github.com/WasmKeep/wasmkeep/pull/1007)).
- **A late delete of an old version can no longer break the version an app runs.**
  `wasmkeep deploy` removes versions beyond the five kept. If one of its deletes
  landed after six rollbacks in a row, or after the app was deleted and created
  again, the current version could lose its component or its manifest. An older
  `wasmkeep` still has the problem for its own rollbacks and deploys
  ([#977](https://github.com/WasmKeep/wasmkeep/pull/977)).
- **A rollback whose answer from the bucket was lost is no longer reported as
  failed.** Run again, it went two versions back
  ([#977](https://github.com/WasmKeep/wasmkeep/pull/977)).
- **`Admin::clear_aside` no longer deletes more rows than you say.** To drop a
  range that a `repair` set aside on a sharded map, you give the number of rows that
  `check` showed. Since 0.17.0 that number was ignored: if the range held more rows
  by the time of the call, for example after a restore of the shard, they were
  deleted too. Now the call is refused, deletes nothing, and says both numbers. This
  concerns you only if you drop such ranges, which only the Rust SDK can do. Rebuild
  the class that makes the call, and give the real number if it gave a made-up one
  ([restoring a sharded store](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check),
  [#1018](https://github.com/WasmKeep/wasmkeep/pull/1018)).
- **`cluster drain` could report `drained` for a moment while a release was still
  being sent,** in every version so far. A node stopped just then left one actor
  waiting for about 15 s, until another node took it over; nothing was lost
  ([#1011](https://github.com/WasmKeep/wasmkeep/pull/1011)).
- **An actor moved twice in a row stays where the last `actor move` sent it.**
  Two moves within about 3 s could leave it on the first target
  ([moving one actor](../cluster-operations.md#moving-one-actor),
  [#1019](https://github.com/WasmKeep/wasmkeep/pull/1019)).
