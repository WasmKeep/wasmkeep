# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

- **`wasmkeep actor restore` needs every node of the app on 0.19,** stopped nodes
  included, and the restored actor answers `503` for about 31 s before it runs
  again: no call it sent before can still arrive then. Restore no single actor
  during the upgrade, with a 0.18 command either
  ([what to change](../deploy/upgrading-to-0.19.md#actor-restore),
  [#992](https://github.com/WasmKeep/wasmkeep/pull/992)).
- **`wasmkeep actor restore` of a 0.18 command is refused by nodes of 0.19,** with the
  reason. Upgrade the command with the nodes, and let every restore end before you go
  back to 0.18.
- **Names that start with `WASMKEEP_HOST_` are the host's.** `deploy --config`,
  `--requires`, `--env`, `--front-env`, `[dev] env` and `secrets set` refuse one: a
  node with one in such a file does not start. A value that a running app has under
  one is no longer read
  ([what to look for](../deploy/upgrading-to-0.19.md#names-that-start-with-wasmkeep_host_),
  [#992](https://github.com/WasmKeep/wasmkeep/pull/992)).
- **A start with a cluster refuses a data directory that was served without one.** Up to
  0.18 it took the directory over, but not all that was in it: files that actors had
  stored stayed behind, an actor that nobody used soon could begin empty, and a bucket
  that knew an app of that name as deleted, created again or restored had the directory
  removed, the only copy of its data. Nothing there is touched now. A node that is in its
  cluster already goes on
  ([what to do](../deploy/upgrading-to-0.19.md#a-server-without-a-cluster-that-gets-a-bucket)).

### What the next version will ask

- **0.19 is the last version that takes over an app from an older one.** 0.20 will refuse an app
  that has actors in the bucket, or registered nodes, and is not finalized at 0.19: before you
  install 0.20, start each app on 0.19 and run `wasmkeep cluster upgrade finalize`, also an app
  that no node serves now. 0.20 also removes `wasmkeep cluster records backfill`, and takes
  `--no-placement`, `--no-rebalance`, `--rebalance-by-load`, `--no-witness`,
  `--no-idle-compaction`, `--no-idle-sweep` and `--no-lease-removal` in the
  [node file](../reference/node-file.md) only, which has them already.

### Added

- **One shard, the keeper or the directory of a sharded map can be put back**
  (Rust classes, preview). A restored shard notices it, serves only what the map
  gives it now, and keeps the rest aside. Before, two shards could serve one range
  after a restore, or a repair could delete the only new copy of a row
  ([ADR 0058](../adr/0058-a-restore-brings-back-rows-not-rights.md)).
- `Admin::repair` compares rows before its first step and stops with a list if the
  map would leave newer ones behind. Export them, then `Admin::repair_accepting`.
- `Admin::advice` says what to do about a report of `check`, one step at a time.
- The TypeScript SDK's `shard.Admin` follows a map of 0.19: `repair` with its
  list, `clearAside` and `advice`. A class in TypeScript does not notice a restore
  itself: keep to the procedure of the guide.
- `wasmkeep_local_copies` and `wasmkeep_local_copies_bytes`: the copies set aside on a
  node's disk, and the bytes they take.
- **`wasmkeep serve --project PATH` puts a project on one server without a bucket.**
  Copy `wasmkeep.toml` and the built components, and start it. The app's rules are the
  file's, so a class without `access` is closed. With a bucket the app begins empty:
  decide before there is data that matters ([One server](../deploy/single-node.md)).
- **[Your first hour](../tutorials/first-actor.md)** replaces "Your first actor": one
  page from the download to a restored backup, in Rust or TypeScript, with nothing to
  clone. Every command on it is run nightly.
- New page: [What it costs to run](../deploy/cost.md).
- The [Watch example](../../examples/watch/README.md) has a second app: a private board
  behind a log-in, and a probe that checks web pages, certificates, mail, SSH, DNS and
  ping from several places. It reads Uptime Kuma's monitors.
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

- [What "saved" means](../what-saved-means.md) says when a node closes a connection
  without an answer, and whether the request ran.
- [Failover and scaling](../failover-and-scaling.md) says when a `503` may be sent again:
  with `Retry-After` the request did not run, so that is safe for a write too.
- **A sharded map with Rust classes needs 0.19 on every node** before you deploy
  classes built with the 0.19 SDK. On an older node its shards answer `503` and
  change nothing.
- After restoring a whole app from a backup, hold its sharded maps and run
  `repair`: they serve nothing until then.
- `AsideHow::Drop` has a second field, `of`: the incarnation of the shard that you
  read the rows from. A shard put back since refuses the drop.
- After a restore, repair a sharded map of 0.19 with the Rust or the TypeScript SDK. The
  `repair` of Go, Python, C and Zig refuses for a keeper that was put back.
- **A new sharded map with Rust classes of 0.19 is set up by an SDK of 0.19**, in any
  language. An older caller of `setup` is refused with a sentence that says so.
- **A keeper built with the 0.19 SDK begins no split or merge while the directory's
  class is written in TypeScript** or built with an older SDK. Every range is served
  meanwhile, and `check` says `old-directory`. Build that class with the Rust SDK.
- An app with its own store on `shard::node` gets the comparison inside `admit`,
  `serving` and `served_version`. An `Env` of its own must answer
  `var("WASMKEEP_HOST_INCARNATION")`; `test.0` will do in a unit test.
- `wasmkeep actor restore` of one actor of a sharded map asks for `--accept-old-rows` where
  the map's classes are not known to follow the rules for a restore (TypeScript, or an SDK
  before 0.19).
- `wasmkeep actor restore` wakes a shard or the keeper of a sharded map, so that it finds
  out that it was put back though nobody calls it.
- **A restarted node of a cluster over TLS is ready about 6 s sooner:** 10.2 s before,
  4.3 s now, with a bucket 90 ms away
  ([measured](../benchmarks.md#restarting-a-node-of-three)). It asks its peers whether
  they trust its new certificate instead of waiting 4.5 s, the start check no longer
  sleeps with nothing to wait for, and the check of download links runs beside the
  start. Beside a live peer that does not answer, the wait is as before.
- **A node started again right after a clean stop no longer waits 15 s** for its earlier
  lease: 19.7 s before, 4.1 s now, in a cluster of three with a bucket 90 ms away
  ([measured](../benchmarks.md#restarting-a-node-of-three)). An ordinary restart, an upgrade and a changed node file gain
  this. The node that stops must run 0.19 too, so the upgrade to 0.19 itself waits once
  more. It also waits if the stop left something unfinished, and after a crash
  ([when a node waits](../cluster.md#flags)).
- With several apps in one process, the ports open once the first app is ready, and
  another answers `503` until it is. Before, they opened with the last. A crashed node's
  wait for its earlier lease runs beside the compiling of its components.
- `wasmkeep serve` and `wasmkeep dev` lock their app's part of the data directory
  (`.locks/`) for as long as they run. A second process on the same directory and app is
  refused after 5 s, with the directory named. Two servers of components without a project
  file are one app, `default/default`: on one machine, give each its own `--data-dir`.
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
  the command now reads each one first, and refuses one that it cannot read
  ([deleting one actor](../cluster-operations.md#deleting-one-actor)).
- **It also refuses an actor that it cannot read,** instead of a warning. A script that deletes actors
  of an app encrypted in the bucket without `--secrets-key`, or with credentials that may not read, needs
  `--accept-orphans`.
- Every option of `wasmkeep --help` says what it does. About 30 of them, in `backup`,
  `feed`, `actor` and `deploy`, said nothing.
- `wasmkeep new --lang rust` pins the SDK to its exact version (`=`). In a project you
  already have, write `wasmkeep-sdk = "=VERSION"`.
- When a port is taken, `serve` and `dev` name it and the option that chooses another.
- The toolchain image's page says how to use it on macOS, and its Docker command for
  `wasmkeep dev` publishes the port.
- **An actor that waits for a lost witness is no longer called whole, and `cluster
  verify` ends with exit code 1 for it,** also when nothing else is wrong: nobody serves
  the actor before you act. A job on a timer sees it now. The code stays 0 while the
  witness is live, since the actor's next request ends the wait. `cluster verify` names
  each one, and `actor where` says for which node it waits, when that node was last heard
  of, and which command ends the wait
  ([what changes for a job](../deploy/upgrading-to-0.19.md#cluster-verify-ends-with-1-for-an-actor-that-is-down),
  [how to end the wait](../cluster-operations.md#an-actor-that-waits-for-its-witness)).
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

- **A bug of the node that panicked while it answered a request closed the connection
  without a reply.** The client now gets `500` with `x-wasmkeep-outcome: unknown`, and the
  log has an error with where it happened.
- **A request forwarded between nodes could end in a connection closed without an answer,**
  when the node that ran it stopped being trusted right as it answered. The client now gets
  `503` with `x-wasmkeep-outcome: unknown`: the request may have run.
- **A request sent right after a write that was cut or failed was often refused** with
  `503 this node cannot run the actor now; retry`. It now waits for the node to finish
  giving the actor up, at most 1 s. With a bucket that answers in 30 ms, 30 of 100 such
  requests were refused; none is now.
- **`wasmkeep actor restore` of a shard, a keeper or a directory of a held map is refused if
  a repair changed that part of the map before the restore was carried out.** Run `check`,
  and ask again if it is still needed. Run no `repair` and no `clear_aside` until a restore
  is done. Of two such requests for one member only the one that is carried out first counts:
  the other is refused, and can be asked again.
- `wasmkeep actor restore` no longer asks for `--accept-old-rows` because of a split or a
  merge that was cancelled and shut out by the directory.
- **A write over a file can no longer be undone by an earlier one.** A PUT that got no answer
  could reach the bucket after a later one of the same file had been acknowledged, and put the
  older content back without a word. A write now says which version it replaces
  ([what is not covered](../files.md#writing-over-a-file)). Writing over a file that this node
  did not write last costs one request more.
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
- **After an error rolled an event's transaction back, its next statements are refused at
  once.** Before, SQLite prepared each of them first, and the time it took did not count
  in the event's SQL CPU budget.
- **`wasmkeep new` writes a counter that keeps what it acknowledges:** its `POST`
  answers once the write is durable. Before, the last count could be lost with the
  node. In a project you already have, use `exec_durable` for the writes your callers
  rely on.
- **The Compose demo serves a counter with durable writes,** so the count survives the
  killed node.
- The chat rooms in Rust, C and D answer 500, and show the message to nobody, when it
  could not be stored. They answered `sent`.
- **A node lets go of an actor, or of its alarm, only on the other node's own
  word.** An answer from an app, or from anything else at that node's address, no
  longer counts as "held" or "armed"
  ([#484](https://github.com/WasmKeep/wasmkeep/issues/484)).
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
- **An actor of a `peer-held` class that writes all the time is snapshotted as often as
  one of another class.** It was only by chance: when the actor's node was lost, another
  one could have hundreds of writes to replay, or more than a thousand, before it served.
  Now it is about 64, and the writes do not wait for the snapshot. When the bucket is
  slower than the writes for more than 10 s, no snapshot is made, and the next try is
  30 s later. Before 0.19, upgrade every node to 0.18.5: beside an older one nothing
  changes ([why](../deploy/upgrading-to-0.19.md#an-app-with-a-peer-held-class)).
- **Moving actors, and draining a node:**
  - A node whose lease ran out while it took a moved actor said that it held it. The actor's alarm
    could then wait up to a minute for the next sweep. It now asks the sender to try again.
  - A drain that was withdrawn while an actor's writes were being flushed released that actor all the
    same, and a node told to stop could still release one for a move.
  - A move whose target first answered "retry" after more than two seconds was given up at once.
  - Two moves of one hibernated actor with open WebSockets could undo each other's routing.
  - A restarted node was avoided for a while because of a call that its previous process had failed.
- **After a pause of the whole process, an actor's code could run on for a moment after the node's lease
  had run out,** and send an outgoing request beside the actor's new node. None of its writes was
  acknowledged.
- **A node that was started while the one before it still ran could follow it too early,** if that one
  renewed its lease and stopped between two looks, about 1.5 s apart, of the new one. It now waits in
  full from the last change that it sees.
- A node that stood still for a moment right after its start could accept a call between nodes that was
  signed for the process before it.
- **A node that lost its lease goes on with no upload of an actor's history.** It could
  try one again for 20 s and a second more per megabyte. A whole-app restore waits 41 s
  for such a node, so a large first snapshot could land on the restored history
  ([the wait before a restore](../deploy/backup-and-restore.md#what-the-restore-waits-for)).
- **A server that lost its actor in the middle of a file write no longer writes over the
  file of the server that has it now.** It took a pause of the first one, or a write that
  the bucket kept refusing, for longer than the actor's hold lasted.
- **A file written with a condition is no longer reported as `conflict` when the write
  itself may have made it.** The bucket had answered it with an error and refused the
  repeat. It is `unavailable` now: read the file before you write it again
  ([writing over a file](../files.md#writing-over-a-file)).
- **What `wasmkeep actor restore` answers holds.** One that ended as "conflict" or "refused" cannot come
  into effect afterwards, and one that ran is not told as either, also when nodes are lost on the way,
  answers of the bucket get lost, or a second restore follows at once. One object for each request holds
  what became of it, and only one node at a time can change it.
- `wasmkeep actor restore --at` of an actor with `writes = "peer-held"` is refused if a write from before
  that moment was not in the bucket yet: ask again. Before, that write was gone after the restore.
- `wasmkeep deploy --recreate` removes the mark of a deleted app with one request. If the app was deleted
  again at once, a repeated request could take the new mark away.
- **A deploy whose list of required names, classes and rules is over 1 MiB is refused.** It was
  published, no node could load it, and no deploy or rollback after it worked.
- **A rollback can no longer end without its static files.** It took a collection that removed the old
  version's manifest while the rollback ran, and another one right after it. The rollback is refused
  then, and nothing changes.
