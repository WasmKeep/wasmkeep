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

- `wasmkeep_local_copies` and `wasmkeep_local_copies_bytes`: the copies set aside on a
  node's disk, and the bytes they take.
- **`wasmkeep serve --project PATH` puts a project on one server without a bucket.**
  Copy `wasmkeep.toml` and the built components, and start it. The app's rules are the
  file's, so a class without `access` is closed. The data goes on when you add a bucket
  later ([One server](../deploy/single-node.md)).
- **[Your first hour](../tutorials/first-actor.md)** replaces "Your first actor": one
  page from the download to a restored backup, in Rust or TypeScript, with nothing to
  clone. Every command on it is run nightly.
- New page: [What it costs to run](../deploy/cost.md).
- **Actors in Goose (experimental)**: the [Goose SDK](../../sdks/goose/README.md), a
  counter and a pinned installer, for Goose v2026.6. Storage, alarms and outbound HTTP;
  no WebSockets, actor calls or pattern clients yet. A growing array holds up to 4 MB
  unless `GOOSE_STACK` says otherwise; one that outgrows it ends the event with a 500.
- The Blood and Goose SDKs have `exec_durable`, for the writes an answer promises, and
  their counters use it.
- **Actors in Blood (experimental)**: the [Blood SDK](../../sdks/blood/README.md), a
  counter and a pinned installer, for Blood 0.0.22. Storage, alarms and outbound HTTP;
  no WebSockets, actor calls or pattern clients yet. Its counter passes the shared
  test every night. Blood is early pre-alpha: each of its releases may break your
  code ([tiers](../languages.md)).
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
- **A backup of such an app is a run of format 3,** which carries its data keys,
  wrapped. A `wasmkeep` before 0.19 refuses one; 0.19 makes and verifies it, and
  leaves restoring it to the release that encrypts. Every other backup is written and
  read as before
  ([more](../deploy/backup-and-restore.md#an-app-that-is-encrypted-in-the-bucket),
  [#986](https://github.com/WasmKeep/wasmkeep/pull/986)).
- **`actor restore` refuses below the app's upgrade floor,** as every other command that
  writes does: a `wasmkeep` older than the version an app was finalized at staged a
  restore into it before.
- **A backup says which version wrote it:** `backup list` and `backup verify` show it.
  Look there for a backup job that still runs an older version. An older
  `wasmkeep` reads such a backup as before
  ([more](../deploy/backup-and-restore.md#online-archives),
  [#1013](https://github.com/WasmKeep/wasmkeep/pull/1013)).
- **`wasmkeep cluster diagnose --app TENANT/APP`** says, on each node, whether its
  credentials and its secrets key will do for an app whose state is encrypted in the
  bucket, which a later release will do. It names the right that is missing, and
  writes nothing. No node looks for it by itself in 0.19
  ([before you encrypt](../deploy/encrypted-state.md),
  [#1016](https://github.com/WasmKeep/wasmkeep/pull/1016)).
- **`wasmkeep cluster status` warns of a node with `--no-secrets` beside others** of
  the app that read its secrets
  ([#1016](https://github.com/WasmKeep/wasmkeep/pull/1016)).

### Changed

- **A restarted node of a cluster over TLS is ready about 6 s sooner:** 10.2 s before,
  4.3 s now, with a bucket 90 ms away
  ([measured](../benchmarks.md#restarting-a-node-of-three)). It asks its peers whether
  they trust its new certificate instead of waiting 4.5 s, the start check no longer
  sleeps with nothing to wait for, and the check of download links runs beside the
  start. Beside a live peer that does not answer, the wait is as before. Started again
  within 15 s of its stop, a node still waits for its earlier lease.
- When every other node of the app stopped within a day, a starting node waits one
  heartbeat period (3 s) before it is ready.
- `wasmkeep actor restore` keeps 31 s, not 30, from a split or a merge and from the deploy
  that holds the map.
- A database that a restore sets aside is named `<name>.db.replaced.<n>`, `n` being the
  time in milliseconds.
- **`wasmkeep actor delete` refuses the keeper of a sharded map, and a directory,
  while an actor that they name is still there.** Without them nobody finds that actor
  any more, though its rows stay in the bucket. Delete the actors they name first, or
  the whole app with `wasmkeep app delete`. `--accept-orphans` deletes one all the same:
  add it to a script that relies on that, or that deletes many ordinary actors, since
  the command now reads each one first
  ([deleting one actor](../cluster-operations.md#deleting-one-actor)).
- Every option of `wasmkeep --help` says what it does. About 30 of them, in `backup`,
  `feed`, `actor` and `deploy`, said nothing.
- `wasmkeep new --lang rust` pins the SDK to its exact version (`=`). In a project you
  already have, write `wasmkeep-sdk = "=VERSION"`.
- When a port is taken, `serve` and `dev` name it and the option that chooses another.
- The toolchain image's page says how to use it on macOS, and its Docker command for
  `wasmkeep dev` publishes the port.
- **An actor that waits for a lost witness is no longer called whole.** `cluster
  verify` names each one, and `actor where` says for which node it waits, when that
  node was last heard of, and which command ends the wait. Exit codes are as before
  ([how](../cluster-operations.md#an-actor-that-waits-for-its-witness)).
- **`actor accept-loss` shows what it is about to give up and asks,** at a terminal.
  `--yes` answers for you; a script without a terminal is not asked, as before. A
  node that comes back holding writes given up meanwhile says so in its log.
- The `503` of an actor that waits for its witness says that it waits for a node that
  may have its last writes.
- **Actors come back sooner after a busy node dies.** The surviving nodes read the
  history of the actors they are asked for while they wait for the dead node's
  lease to run out, instead of after it. With 40 actors at once and a bucket 90 ms
  away, an actor took a write again after 16 s instead of 20 s
  ([measured](../benchmarks.md#a-nodes-death-under-many-actors-before-and-after-reading-during-the-wait)).
  New metric: `wasmkeep_early_objects_total`.
- **Deleting an actor no longer makes a second node load it.** After
  `wasmkeep actor delete`, another node often took the actor for a moment to find
  the delete done. That cost requests to the bucket, and the actor's next life could
  begin on that node.
- **WasmKeep is alpha, no longer pre-alpha.** What that means and what it rests on:
  [what it is good for today](../../README.md#what-it-is-good-for-today) and
  [the way to 1.0](../../ROADMAP.md#the-way-to-10).
- **The SQL CPU budget and the event's wall clock now stop a statement in the
  computation of one row and in a sort.** Up to 0.18 those ran to their end first,
  for hours in the worst case. A statement that relied on that now answers
  `quota-exceeded`: raise `--sql-cpu-budget-ms`, or do less per event
  ([current limits](../limitations.md),
  [#994](https://github.com/WasmKeep/wasmkeep/pull/994)).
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
- **`backup restore` and `actor restore` read
  `formats/<tenant>/<app>/state-keys/` in the bucket they write to.** Where the
  credentials may not, an app that was never encrypted is restored as before, with
  a warning. They refuse an app that is encrypted, or that nobody can tell of
  ([rights](../deploy/encrypted-state.md#1-rights-on-the-bucket),
  [#986](https://github.com/WasmKeep/wasmkeep/pull/986)).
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

- **`wasmkeep actor restore` that answered "refused" or "absent" can no longer restore the
  actor later.** If the node that answered died just then, before it removed the request,
  another node could still carry it out within 50 minutes and replace what the actor had
  written since.
- **`wasmkeep actor restore` no longer says "refused" of an actor that another node
  restored,** nor restores one after the command gave up and took its request back.
- **An actor restore that cannot be carried out any more is refused at once,** not tried
  again for 50 minutes: its staged database is gone, or the app's current version cannot
  be told.
- **Many leftover entries of one alarm no longer hold up the other alarms of a node.**
  They are removed 32 at a time.
- **A whole-app restore in place can no longer lose an alarm, or part of a restored
  history, to a late delete,** once every node of the app runs 0.19. It took a node that
  serves several apps, and a bucket that answered a delete with errors from before the
  restore until after it. A node of 0.18 can still remove objects of the restored history
  that way: stop the older nodes before you restore. An alarm is safe from them too.
- A client's request that a node forwards to one that is just starting no longer fails
  with a `503` because that node does not trust its certificate yet: it waits for it.
- **`wasmkeep actor restore` is refused, or changes nothing, in more cases where it could
  have taken newer writes with it:**
  - With `--from RUN --at T` and a time after the backup, it is judged as of the backup,
    and refused for a shard whose rows a split or a merge has moved since.
  - Of a shard's last state, it ends as a conflict if the shard has written since the
    command looked.
  - The directory of a sharded map is not put back to before a split or a merge that
    changed the map, unless `--accept-old-rows` is given.
  - An actor that is named like a shard or a directory of a sharded map is refused when
    the command cannot read whether it is one, unless both acceptances are given.
  - An actor of a held sharded map is refused if the app is deployed again before the
    restore is carried out: hold the map and ask again.
- `wasmkeep actor restore --if-head` no longer ends as a conflict each time a node first
  has to take the actor over. It still can if a node, or an answer of the bucket, is lost
  at that moment: if the actor has not changed, ask again with the head that the conflict
  names.
- A failed `wasmkeep actor restore` gives its operation ID and the command to ask what
  became of it, instead of taking the request back.
- **`wasmkeep actor restore --from` no longer trusts the clock of the machine that
  made the backup.** If that clock was more than 30 s fast, the command could take a
  backup for one made after a split or a merge of a sharded map that it does not hold,
  and put a shard back to before its rows moved. A backup made by this version says
  when it began by the bucket's clock; one made before is judged as before
  ([restoring a sharded store](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check)).
- **An actor that comes back to a node, as in a rolling upgrade, no longer leaves a
  full copy of its old database there,** as long as the bucket still lists the position
  that file is at (one hour by default). In an encrypted app, a copy is still left if
  the bucket's object at that position is larger than 8 MiB. Copies already there stay:
  [which may be removed](../cluster.md#copies-a-restore-set-aside).
- **The pusher of a large room that everyone has left no longer wakes every few
  seconds for ever** on a node with `--idle-timeout-secs` under 5 (the default is 30).
  It cost requests to the bucket, and no data. Build the class that runs the pusher
  again, with the Rust or the TypeScript SDK of this release, to get the fix.
- **`wasmkeep actor delete` can no longer delete an actor created after it answered
  "nothing was deleted".** If the actor was just being removed when you asked, and a
  client used the same name again at once, a second node could still carry the delete
  out, and writes already acknowledged were lost. In every version since 0.15; during an
  upgrade, until every node runs this one.
- **Build your C and D actors again.** The build command given for C since 0.1.0, in the
  C SDK's archive too, and the one for D let a call stack that overflows run over the
  actor's own static data without an error, with wasi-sdk 29 and other linkers that put
  the stack above the data. Use the command of this release, or add
  `-Wl,--stack-first -Wl,-z,stack-size=1048576` to yours: an overflow then ends the
  event with a 500, and the stack is 1 MiB instead of 64 KiB. To see whether a component
  has the fault: `python3 -I scripts/check-call-stack.py actor.wasm`. Only that actor's
  memory was ever at risk, not another actor's nor the node's. Actors in Rust and Zig
  need nothing.
- **After an error rolled an event's transaction back, its next statements are refused at
  once.** Before, SQLite prepared each of them first, and the time it took did not count
  in the event's SQL CPU budget.
- **The snapshot script of "One server" stops with an error** when it finds no database or
  cannot copy one, and copies the actors' files too.
- **An idle limit no longer deletes the parts of an aggregation tree or of a large
  room.** If a class of one has `expire-after-idle`, **first take the limit off with a
  deploy**, then upgrade. Before, a leaf that expired lost everything added to it
  afterwards, each add answered as done, and a root that expired lost the totals. A
  large room lost its directory, even while people were connected, and nobody could
  join any more. What does not expire is listed under
  [idle expiry](../cluster-operations.md#idle-expiry). In
  `wasmkeep_expiry_kept_total` the directory of a sharded map now counts as
  `directory`, no longer as `sharded_map`.
- **A feed of an app whose actors have names such as `bg:lobby` can be compacted.**
  `feed compact` failed with "Query returned no rows" on any actor name with a byte
  outside `a-z 0-9 _ - .`, a directory's among them. After a poll that was
  interrupted at the wrong moment, every later poll ended with status 2 as well:
  the next one puts that right by itself.
- **`wasmkeep new` writes a counter that keeps what it acknowledges:** its `POST`
  answers once the write is durable. Before, the last count could be lost with the
  node. In a project you already have, use `exec_durable` for the writes your callers
  rely on.
- **The Compose demo serves a counter with durable writes,** so the count survives the
  killed node.
- The chat rooms in Rust, C and D answer 500, and show the message to nobody, when it
  could not be stored. They answered `sent`.
- **A node that starts removes the database that a restore cut short by a crash left
  on its disk.** `wasmkeep actor restore`, and the delete of an actor, build a database
  in the node's data directory first; a node killed at that moment left it there for
  good.
- **A node lets go of an actor, or of its alarm, only on the other node's own
  word.** An answer from an app, or from anything else at that node's address, no
  longer counts as "held" or "armed"
  ([#484](https://github.com/WasmKeep/wasmkeep/issues/484)).
- **If you back up a single server with the script from our guide, your copies hold no
  data.** From 0.4.0 (2026-11-14) to 0.18, the snapshot script in
  [One server (VPS)](../deploy/single-node.md#4-back-up-the-data) looked in the
  folder `actors`. Databases are under `state` since 0.4.0, so it copied none, and at
  most said that `actors` does not exist. What such a backup holds is from before your
  upgrade to 0.4.0, or nothing. Take the script from the guide again, run it, and see
  that the `state` folder of your backup has your `.db` files. The databases
  themselves are not touched. Copies made in a bucket (`--bucket`,
  `wasmkeep backup`) are not concerned.
- **An alarm entry left behind by a deleted actor is now removed.** A node killed
  at the wrong moment could leave one. Once the actor's record was gone too, it
  was tried every five minutes for ever, each time with a write to the bucket
  ([#1005](https://github.com/WasmKeep/wasmkeep/pull/1005)).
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
- **`cluster drain` could report `drained` for a moment while a release was still
  being sent,** in every version so far. A node stopped just then left one actor
  waiting for about 15 s, until another node took it over; nothing was lost
  ([#1011](https://github.com/WasmKeep/wasmkeep/pull/1011)).
- **An actor moved twice in a row stays where the last `actor move` sent it.**
  Two moves within about 3 s could leave it on the first target
  ([moving one actor](../cluster-operations.md#moving-one-actor),
  [#1019](https://github.com/WasmKeep/wasmkeep/pull/1019)).
