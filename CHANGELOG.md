# Changelog

Changes to WasmKeep, newest first. Before 1.0, any minor version (0.x) may
change the `wasmkeep:actor` WIT world, the formats in the bucket or the
command line; its notes say what changed and how to move.

The text under a version's heading is its GitHub release text
(`.github/workflows/release.yml` copies it).

## 0.18.0 (unreleased)

**Two things to check before you upgrade.** A node given a connection URL file
that others can open does not start: Kubernetes and Docker Swarm mount a
secret that way by default. And a guest can no longer call its own node's
machine through a public address, such as the app's own URL behind a proxy
there. [Upgrading to 0.18](docs/deploy/upgrading-to-0.18.md) says how to find out, and the settings.

### Added

- **An actor can tell that its caller was restored.** Calls between actors
  carry `x-wasmkeep-caller-incarnation` and `x-wasmkeep-incarnation`, set by
  the host: `actor restore` and a delete change the value, a failover or a
  deploy does not ([calls between actors](docs/concepts.md#incarnations),
  [#903](https://github.com/WasmKeep/wasmkeep/pull/903)).
- **`wasmkeep_app_up`** on the metrics page: 0 for an app of a node file that
  does not run, which showed only in the log. With a count of its failed
  starts and an alert rule ([#927](https://github.com/WasmKeep/wasmkeep/pull/927)).

### Changed

- **A connection URL file others can open is refused,** as `--env` files are:
  the node does not start, nor does `wasmkeep dev`. 0.17.5 and 0.17.6 warn of
  it ([#914](https://github.com/WasmKeep/wasmkeep/pull/914)).
- **Outbound HTTP to the node's own addresses is refused,** public ones
  included; `--allow-outbound ADDRESS` allows one, and the node logs the value
  to give. Calls between actors are not affected ([#904](https://github.com/WasmKeep/wasmkeep/pull/904)).
- **`wasmkeep backup restore` is 10 to 45 times faster for many small objects,**
  measured at 200 ms a request: up to 32 requests are in flight instead of
  one. Large databases gain less. It says every 10 seconds on stderr how many
  actors and objects are done. It writes the same objects, and stops, resumes
  and is undone as before.
  [How long a restore takes](docs/deploy/backup-and-restore.md#how-long-a-restore-takes)
  has the measures and a rule of thumb ([#934](https://github.com/WasmKeep/wasmkeep/issues/934)).
- **`wasmkeep backup verify` and `actor restore --from` read an archive of many
  small objects 15 to 70 times faster,** the same way: up to 32 requests in
  flight, and progress on stderr every 10 seconds
  ([#944](https://github.com/WasmKeep/wasmkeep/pull/944)).
- **`wasmkeep backup restore --in-place` reads the backup's files before it
  removes anything,** and refuses a damaged one while the app is still whole.
  Its undo run no longer counts on an archived copy that nobody has read.
  `--skip-file-bodies` leaves the check out
  ([#955](https://github.com/WasmKeep/wasmkeep/pull/955)).
- **`wasmkeep actor restore` needs every node of the app at 0.18,** stopped
  ones included (`wasmkeep cluster forget` removes one that is not coming
  back). Just after an upgrade or a node's start it first waits about 45
  seconds, and says so; it waits 120 seconds for its outcome by default,
  not 60 ([#903](https://github.com/WasmKeep/wasmkeep/pull/903)).
- **`wasmkeep actor restore` refuses a shard, the keeper or the directory of a
  sharded map while the map is not held** in the deployed configuration, and says
  what to do, in order. It also refuses a moment less than 30 s from a split or a
  merge, held or not. Restored alone while the map runs, one of them can cost
  acknowledged writes. `--accept-lost-writes` restores it all the same. For any
  other actor nothing is refused, but the command reads the latest state too
  ([guide](docs/deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check),
  [#939](https://github.com/WasmKeep/wasmkeep/pull/939)).
- **During the upgrade, use the 0.18 command for `actor restore`.** An older
  one still gets a restore done by an older node, uncounted. The restore
  itself loses nothing; until a 0.18 node runs the actor, its calls do not
  say that it was restored. The shards of a map do not use that yet: restore one
  as on 0.17
  ([guide](docs/deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check)).
  An actor restored before the upgrade gets a new
  incarnation once, at its first event on 0.18
  ([#903](https://github.com/WasmKeep/wasmkeep/pull/903)).
- **`--secrets-key` accepts root's file that its group can only read**
  (`0440`, `0640`), the only way a non-root server can use one mounted by
  Kubernetes. Whoever is in that group can read the key ([#918](https://github.com/WasmKeep/wasmkeep/pull/918)).
- **`backup --to-env`, `--from-env` and `actor restore --from-env`** warn about
  a file others can open, and refuse one over 1 MiB ([#914](https://github.com/WasmKeep/wasmkeep/pull/914)).
- **The name `_wasmkeep` is reserved,** as names starting with `_wasmkeep_`
  are: an actor cannot give it to a table, view, index, trigger or virtual
  table, nor rename one onto it. A database that has such a table opens as
  before, but `CREATE TABLE IF NOT EXISTS _wasmkeep`, `RENAME TO` and
  `RENAME COLUMN` on it are now refused: create a new table from it and drop
  the old one ([how](docs/deploy/upgrading-to-0.18.md#a-table-named-_wasmkeep))
  ([#947](https://github.com/WasmKeep/wasmkeep/pull/947)).
- **`secrets set --file` and `secrets reset --from`** warn about a file
  others can open, and still read it
  ([#947](https://github.com/WasmKeep/wasmkeep/pull/947)).

### Fixed

- **`wasmkeep backup restore --abort` of a restore in place no longer loses the
  app's files.** The app came back without a single one, and its nodes deleted
  them within about an hour. An abort by an older command still does, even of a
  restore that 0.18 began. If you aborted one, stop the app's nodes and see
  [#961](https://github.com/WasmKeep/wasmkeep/issues/961): it has the ways to get
  the files back ([#955](https://github.com/WasmKeep/wasmkeep/pull/955)).
- **`wasmkeep backup verify` reads the files too.** It passed a file damaged at
  the same size, or two files of one size put in each other's place: until
  now it checked only that each was there. **Run it again on an archive you count
  on.** It now downloads every file; `--skip-file-bodies` leaves them out, and
  the last line says so. A run it refuses no longer keeps the report of an
  earlier pass. A restore already refused such a file, but only as it copied
  it ([#949](https://github.com/WasmKeep/wasmkeep/pull/949)).
- **`backup restore --abort` with no restore in progress says that,** and no
  longer that an abort is only safe in `prepare`
  ([#949](https://github.com/WasmKeep/wasmkeep/pull/949)).
- **`wasmkeep backup restore --abort` no longer opens the app while one of its
  deletions can still land.** One the bucket did not answer, then sent again,
  could remove a key that a node started right after had written again. The
  command now waits first, up to 40 seconds, and only after a request without
  an answer ([#944](https://github.com/WasmKeep/wasmkeep/pull/944)).
- **A drain ends however long an actor's queue is.** With 30 s or more of
  events always waiting, a node could try to hand an actor over again and
  again and never report `drained`. The hand-over now keeps its place in the
  queue, and after a minute the log names the actor.
  [Draining a node](docs/cluster-operations.md#draining-a-node) says what a
  slow drain looks like and what stopping the node early costs
  ([#915](https://github.com/WasmKeep/wasmkeep/pull/915),
  [#925](https://github.com/WasmKeep/wasmkeep/pull/925)).
- **`wasmkeep actor move`: a request replaced by one to another node, or
  expired,** while its move waited no longer sends the actor to the first
  node ([#915](https://github.com/WasmKeep/wasmkeep/pull/915)).
- **Files left behind by a deleted actor are removed on a quiet node too.**
  When a delete cannot remove an actor's files at once, one node of the app
  removes them later. In an app that enabled the recorded-head format, that
  node skipped every idle actor until it had run an actor itself since its
  start. If it ran none for about a day, the files stayed for good and counted
  in the app's stored bytes. No file in use was affected. Files already left
  that way stay ([#942](https://github.com/WasmKeep/wasmkeep/pull/942)).
- **`--rebalance-by-load` (off by default): a node no longer gives away more
  actors than it holds above the cluster's fill** when its moves are slow
  ([#916](https://github.com/WasmKeep/wasmkeep/pull/916)).
- **An app of a node file could fail to start with `cannot open witness store …:
  Disk`,** rarely, when the last other app of the process was stopping at that
  moment. It was tried again a second later, and nothing was lost. It now waits
  for the store to be closed. The message names what failed, the path and the
  system's error, and says when another process uses the data directory
  ([#950](https://github.com/WasmKeep/wasmkeep/pull/950)).
- **SQL stops closer to its CPU and time budgets.** They were looked at every
  10,000 steps of SQLite, so a statement of few slow steps, such as a function
  over a large value in each row, ran far past them. They are now checked
  where a loop turns or a row is returned, at most once a millisecond.
  **Neither budget bounds the computation of a single row,** nor stops a sort
  before its end (seconds to tens of seconds on a large table), in this version
  as in earlier ones ([security](docs/security.md))
  ([#947](https://github.com/WasmKeep/wasmkeep/pull/947)).
- **An event that is cut stops its running SQL statement.** When its wall
  clock ended, the node lost the actor's lease, a clean stop reached its
  deadline or replication stopped (the last two for batched classes), the
  statement ran on, up to 30 s from its own start, and the caller's answer,
  the actor's next event, a move and a drain waited for it. A write cut this
  way is not committed, unless it had passed its last check; its outcome is
  answered as unknown, as before. The computation of a single row and a sort
  still run to their end
  ([#952](https://github.com/WasmKeep/wasmkeep/pull/952)).
- **A client's `x-wasmkeep-forwarded` header changes nothing** on a node's
  public port, unless the node takes plain HTTP from other nodes: the request
  is routed and counted by the ingress limits as any other, and the actor does
  not see the header ([#947](https://github.com/WasmKeep/wasmkeep/pull/947)).
- **A `%` escape in an actor's name takes two hex digits:** `%+4` is now a bad
  path (400) ([#947](https://github.com/WasmKeep/wasmkeep/pull/947)).
- **The 60-second limit on an answer nobody reads counts what the client's
  system acknowledged,** not what the node's own send buffer accepted. It
  acknowledges in steps of about its receive buffer: a reader that takes less
  than that in 60 s can be cut, as before, and now at the second look at the
  latest. Connections cut are counted in `wasmkeep_write_idle_cuts_total`.
  This is for Linux on x86-64, 64-bit Arm and RISC-V; on other systems the
  wait is bounded at about ten minutes ([limits](docs/security.md),
  [#958](https://github.com/WasmKeep/wasmkeep/pull/958)).
- **A busy actor with batched writes no longer refuses callers before its queue
  is full.** Since 0.5.0, each upload that landed took a place in the actor's
  queue, so with hundreds of events waiting, requests were answered `429`, and
  WebSockets closed with `1011`, from about half the documented 1,024. Only
  classes with `batched` writes were affected. An event refused this way did not
  run, and no write was lost. Uploads now take one place, however many land
  ([#964](https://github.com/WasmKeep/wasmkeep/pull/964)).

## 0.17.6 (2026-12-22)

**Fixes for actors that are deleted, expire or use files.** Upgrade soon if
you use `expire-after-idle`, or if a name in your app can pass from one person
to another: in rare cases an actor could be deleted shortly after it was used,
and a new actor could read a file left by a deleted one of the same name.
Nothing to change in your apps, and no storage format change. Before 0.18,
look for `0.18 will refuse it` in your nodes' logs.

### Changed

- **The warning about a connection URL file others can open says how to fix
  a mounted secret.** Kubernetes and Docker Swarm mount a secret readable by
  everyone by default, which **0.18 will refuse** for a `--connection` file,
  as `--env` files are already. A `chmod` cannot change such a file: the
  warning now gives the settings too, `defaultMode: 0440` with `fsGroup`, or
  `mode: 0440` with `gid`, for the group the server runs as.
  [Secret files in a container](docs/deploy/where-to-run.md#secret-files-in-a-container)
  has the YAML to copy. Look for `0.18 will refuse it` in your nodes' logs
  before you upgrade to 0.18.
- **`wasmkeep app delete` no longer tells you to destroy the app's secrets
  key.** One key often serves several apps, and a backup of the deleted app
  needs it to open its secrets. The command, its help and the guide now say
  when it is safe.

### Fixed

- **An actor could be deleted by idle expiry shortly after it was used.** Since
  0.6.0, for a class with `expire-after-idle`, in an app that enabled the
  recorded-head format (`wasmkeep app format --enable`). In the day after an
  actor is deleted, a node takes the address up to three times, for a moment, to
  check that the delete's files are gone. If the name had been used again and
  was idle, and a request or an alarm arrived during that
  moment, it ran, but the actor kept the idle age it had before it.
  It was then expired, database and files, when that older age reached the
  limit, or at the next pass if it already had. The request itself was answered as
  usual. Only actors whose name was deleted in the last day or so were exposed,
  and only in a bucket without a prefix: with one, the check did not run.
  A delete erases the actor's history at once, so data lost this way is only in a
  [backup](docs/deploy/backup-and-restore.md).
- **A deleted actor's last record is removed, whatever deleted it.** Since
  0.15.0, in an app with the recorded-head format, the same check wrote to the
  deleted actor's history, in a bucket without a prefix. The actor was then
  never removed as ended (one an operator had deleted, only if it was checked
  once; the check runs two or three times), and a class with
  `expire-after-idle` deleted it again each time the limit passed: a few
  requests and one more record to check, with no end. The check now writes
  nothing for a delete that happened. In a class with an idle limit, the
  records left are removed after the next expiry; in another they stay, a few
  small objects each.
- **In a bucket with a prefix, what a delete left of an actor's files is
  removed.** A delete removes the files at once; a sweep then finishes a
  removal that failed or was cut short, and takes uploads that landed late.
  Since 0.6.0, with `--bucket s3://BUCKET/PREFIX`, the sweep did nothing for an
  actor no node held: it dropped its note of the delete after 25 hours, counted
  in `wasmkeep_blob_sweeps_total{outcome="aged_out"}`, and the files stayed. It
  now works as in a bucket without a prefix, for an app that enabled the
  recorded-head format; in another, an actor no node holds is still not
  checked. After the upgrade a node takes, one at a time, the actors deleted in
  the last 25 hours, runs none of their code, and removes only files of a life
  that ended. Files left by earlier deletes have no note any more and are not
  found again
  ([files](docs/files.md#the-buckets-own-rules)).
- **In a bucket with a prefix, idle expiry keeps to an actor's real idle
  age.** Since 0.5.1, an idle actor whose ownership record a node had rewritten
  without running it expired late, by up to one more idle period. Such an actor
  may expire soon after the upgrade.
- **A node that was frozen past its lease no longer lands a write when it
  wakes.** Since 0.1.0, a node checked that it still held an actor before it
  sent an upload again, but not before the first try, for a class with strict
  writes (the default) and for snapshots. A process frozen at that point (a
  suspended machine, say) could upload one write much later, after another node
  had taken the actor. **No write confirmed as durable was lost by it**: that
  one had not been, and anything another node had written since won over it. But
  if nothing had been written since, the write appeared in the actor late, after
  others had read it without. Every upload now checks first. A write already on
  its way when its node stops can still land, as before: one that was not
  confirmed may be there or not
  ([what saved means](docs/what-saved-means.md)).
- **A new actor no longer reads files an earlier actor of the same name left
  behind.** Since 0.15.0, in an app whose upgrade floor is 0.15 or later, the
  last trace of a deleted actor is removed about a day after it ended. An actor
  created under that name after that began in the file namespace every name
  first begins in. If a file of an earlier actor was still there, because its
  removal had failed or an upload had landed after the last check, the new
  actor could list it, read it, and overwrite or delete it. Only the next actor
  of the same class and name in the same app could, never another actor or
  another app. A new actor now has a namespace of its own from its creation.
  - **An actor created this way before the upgrade stays where it is**, and
    still sees such files. Only the app's own code can list an actor's files
    (`blobs.list`) and compare them with the rows that name them. If a name can
    pass from one person to another in your app, do that for the actors created
    since 0.15.0, or delete the actor with `wasmkeep actor delete`: that removes
    its data and every file it can see, and its next life starts with none.
  - **Files an earlier actor left are not removed by this.** A new actor cannot
    reach them, but they stay in the bucket, and count in the app's stored
    bytes, until the app is deleted, recreated or restored.
  - **During a rolling upgrade**, a node before 0.17.6 still creates actors the
    old way. Any version from 0.6.0 reads an actor created the new way, so
    moving back needs nothing.

## 0.17.5 (2026-12-22)

**Upgrade soon if a node runs guests you do not fully trust and gives them a
Redis, Valkey, MySQL, MariaDB or PostgreSQL connection:** what those
connectors let through is checked more strictly.

### Added

- **`wasmkeep backup restore --from-env FILE`** opens the archive with its
  own `AWS_*` settings, read as `backup create --to-env` reads its file and
  with the same refusals. An archive in another account, region or endpoint
  than the target no longer has to be copied next to it first. The pin and
  an in-place restore's undo run are written to the archive, everything else
  to the target. A restore begun with it records the archive's endpoint, and
  is resumed only from there. Without the flag nothing changes.
- **`wasmkeep actor restore --from ARCHIVE --from-env FILE`**: the same for one
  actor. The run's pin is written to the archive; the staged database and the
  request go to the live bucket, where `--resume` finds them.

### Changed

- **Redis: the words of a command are checked.** A command's name is
  limited to the characters a command can have: 1 to 64 of `A-Z`, `a-z`,
  `0-9`, `_`, `.`, `|` and `-`, which module commands (`JSON.GET`) fit.
  So are a sub-command of `SCRIPT` or `FUNCTION` and the options of `XREAD`
  and `XREADGROUP`, which are now read with their values: a group or a
  consumer may have any name, and an option the node does not know is
  refused. Keys, values and other data are not restricted.
- **Redis: `SWAPDB` is refused,** and so are `PUBLISH` and `SPUBLISH` to a
  channel starting with `__sentinel__:`. The guide says why the database
  index is not a boundary, and which channels to give a script's user.
- **SQL connectors: the statement checks follow each server's own rules**
  for comments and white space (MySQL, MariaDB and PostgreSQL). A statement
  with an executable comment (`/*!`) holds no `;` after it but a last one.
  On MySQL and MariaDB, a block of statements (`IF`, `CASE`, `LOOP`,
  `WHILE`, `REPEAT`, `FOR`) is refused, and a statement other than a plain one (`SELECT`,
  `INSERT`, `CREATE`...) must be one statement whatever the server's
  `sql_mode` makes of a backslash.
- **A connection URL file others can open is warned about,** once at start:
  a `--connection` file, or `wasmkeep dev`'s `[dev] connections` file, that
  fails the check `--env` files have (other users can open it, its group can
  write it, or its group can read it while it is the server's user's own).
  It is still read. **0.18 will refuse it.** The warning gives the fix:
  `chmod 600`, or `0640` for root's with the server's group.
- **Guest SQL cannot read `dbstat`** (nor `sqlite_dbpage`), or create a table
  of that name. `wasmkeep actor sql` still can.
- **`trim(x, set)` takes no memory beside its arguments,** however large the
  set.

### Fixed

- **`wasmkeep actor restore` of a large actor works in a bucket with a
  prefix.** Since 0.5.0, when the database to restore made 8 MiB or more and
  `--bucket` had a prefix (`s3://live/prod`), the command sent it to the wrong
  key, next to the prefix instead of under it. It printed `Restore requested`
  and exited 0, no node ever found the database, and the request expired after
  50 minutes (`--resume` then says that it left no outcome). The actor was not
  restored; it kept its data and went on serving. Run such a restore again with
  the `wasmkeep` of 0.17.5; the nodes need no upgrade for it. Each attempt left
  a copy of the actor's database in the bucket, in the clear, which nothing
  removes: for `s3://live/prod`, list `s3://live/prodstate/` and delete what is
  under its `<tenant>/<app>/restores/`. A bucket without a prefix was not
  affected.
- **A failed `wasmkeep actor restore` removes what it staged**, whichever
  request failed. Before, a request that could not be written left the database
  until a node removed it, an hour later at most.
- **`backup create`, `backup restore` and `backup prune` read `AWS_*`
  variables only**, as every other command does. Since 0.5.0 they also took a
  setting's name without its `AWS_`: a `BUCKET` in the environment made them
  refuse to run (`bucket override forbidden`), and an `ENDPOINT`, `REGION` or
  `TOKEN` meant for another program changed the bucket's settings.
- **A malformed line of a `--to-env` file no longer prints its text.** A line
  such as `AWS_SESSION_TOKEN: abc==` split at the `=` inside the value, and the
  error repeated the token. Errors now give the file and the line number, never
  any part of the line; so do those of the S3 client about a value. The same
  slip in an `--env`, `--front-env`, `--config` or `[dev] env` file could show
  a name, only for a value with a control character: fixed too.
- **An archive copied under another prefix is read.** A run names its chunks
  with the prefix it was written under, so a copy elsewhere was refused as
  `invalid/duplicate chunk`, and listed as `incomplete or invalid`. Each
  chunk is now read at its place in the copy, under the same digest and
  membership checks. The archive format is unchanged: older versions read new
  archives, but still refuse a moved one.
- **The install guides verify the current release.** The signing identity in
  the single-node and the container guide's `cosign` commands was v0.9.0's,
  so the check failed on a genuine download. The version bump now moves it.

## 0.17.4 (2026-12-22)

### Fixed

- **`Admin::clear_aside` no longer reopens a range while a shard is
  silent.** It refuses to reopen a target's incomplete copy while the
  source holds a range over it, but a source that did not answer `check`
  was not counted. Reopened then, the map read clean once the source was
  back, and dropping the source's copy lost the rows only it held. It now
  refuses until `check` is complete. Rebuild the class that calls it with
  the 0.17.4 SDK.
- **Secret-store errors say why a bucket request failed.** Since 0.17.1
  every failure without a category of its own read `provider request
  failed`. It is now followed by the reason: cannot connect, timed out,
  interrupted, a wrong region's redirect, or the HTTP status. The
  provider's own text and the request's URL are still left out.
- **The docs name the current release again.** README's install command,
  the C and Zig SDK archives, the roadmap and the limitations page still
  said 0.17.1 after 0.17.2 and 0.17.3, and the toolchain page 0.14.1. The
  version bump now changes them, and the version check fails when one of
  them names another version.

### Development

- The mixed-version check knows 0.17.2 and 0.17.3, and starts from 0.17.2
  by default. The release job's `docutils` is updated to 0.23.2, past
  two advisories in its HTML and LaTeX writers.

## 0.17.3 (2026-12-22)

### Fixed

- **A secret set just before a deploy that requires it is open when the deploy
  is.** A node's secrets follower waited for its own period after the deploy
  follower saw the app's change marker, so a class that a deploy made require
  a value set a moment earlier refused its events (503) for up to one period
  on every node. The deploy follower now has the secrets follower read
  `secrets/current` first, and waits for that read (at most 2 s) before it
  applies the version. This was the nightly failure of the going-to-production
  tutorial.

## 0.17.2 (2026-12-21)

### Changed

- `wasmkeep inspect` writes its one-time launch URL to a private temporary
  file instead of terminal output. Open the printed file path locally and
  paste the URL into the browser; captured stdout and stderr no longer
  contain the bootstrap credential.

### Fixed

- **Move bookkeeping is released on cancellation before the first poll** (#856).
  Home and load moves own their bookkeeping before scheduling, and scheduling
  happens after releasing the pass lock so runtime shutdown can settle the
  reservation without deadlocking.
- **Placement forgets departed peers' expired history** (#856), preserving
  the full three-heartbeat no-return window during a temporary disappearance.
- Rust integration checks report missing TypeScript guest-build dependencies
  before compiling or running the suite, with the installation command needed
  to continue.

### Development

- Opt-in TypeScript interoperability validation and read-only change
  classification make targeted checks available without narrowing the default
  validation route.
- Server-error log-budget tests use a controlled clock. Alarm-placement tests
  hold delivery until the actor and WebSocket fixture are ready, replacing
  timing retries while retaining the placement assertions.
- Release pins, upgrade examples, roadmap and current-limit documentation now
  reflect 0.17.1 and the supported release procedure.

## 0.17.1 (2026-12-20)

### Added

- **`wasmkeep_unverified_markers_refused_total`** (#484): actor requests
  and WebSocket upgrades refused by the take or alarm hand-off marker
  check, including on standalone nodes.

### Changed

- **`serve --node-file` rejects the three trace flags** (#484). Move
  `otlp-endpoint`, `trace-sample` and `trace-trust-incoming` to
  `[process]` before upgrading. Previously the file silently took precedence.

### Fixed

- **Moves and drains: follow-ups** (#848).
  - A move's job checks once more, after its flush and just before it
    releases the actor, that the node is not draining and that the
    target can still take actors. The last check ran before the job was
    queued, up to the queue's wait and the flush earlier. If the target
    started draining meanwhile, it refused the take, and the actor was
    held by no node until its next event. The job now keeps the actor
    instead, and the move is tried again later.
  - A drain's hand-over waits for its job as a move does: its 30 s cover
    the queue and the job's start, and a job that started is waited for
    while the actor stays marked closing. Before, a hand-over whose job
    ran past the wait dropped that mark while the job still flushed. A
    client reconnecting in that gap opened a socket that the next pass
    closed with 1012, and that socket's close event was lost. A job that
    starts after the wait now does nothing, and the next pass hands the
    actor over.
  - A move task that panics now gives back its slot among the moves
    under way and its socket reservation. Before, both were kept for
    good, and the actor was never moved again by that node. The
    reservation is charged in full, since what the move closed is
    unknown.
  - Placement's per-peer budget forgets nodes gone from the view, as
    the budget of moves by load does. A cluster whose nodes keep coming
    back under new ids no longer grows it.
- TypeScript build tooling updates weval to 0.5.2, removing the vulnerable
  `tar` dependency and its archive helpers from the npm lockfile (#863).
  SDK interfaces and runtime behavior are unchanged.
- Secrets commands and follower logs report bucket-error categories without
  copying raw provider diagnostics, response bodies or request URLs.
- **Idle refused-actor cooldowns are swept without another refusal**
  (#484). The expiry timer also removes entries whose last step ended
  more than a minute ago. Forgetting an entry can only delay expiry.
- **A bad actor-marker signature produces one warning per cause per
  minute** (#484), including early refusals, instead of duplicate warnings.

- **`repair` on a clean report raises a plan error other than a refusal**
  (#850). The loop that plans on a clean report (#835) returned the
  report on any error of the plan, in all five SDKs; it now does so only
  when the plan is refused (a shard not held), and raises any other
  error instead of reading a map as clean. `Admin::clear_aside` now
  raises any range it reopens to the map version its shard knows
  (`max(version, 1, meta)`), not only a copy that was never opened: a
  reopened copy no longer reads as never opened (version 0). The C SDK
  adds `wk_shard_repair_run`, the loop over a `wk_shard_repair_io`, for
  tests; Go, Python and C test the loop over a fake io. ADR 0049 and the
  runbook name the two other actions `repair` takes on a clean report,
  and the ADR a cause of a target round ahead of its source with no
  restore.
- Release and mixed-version checks now require cosign 3 to verify the
  signed checksums. The mixed-version check preserves unmarked source
  directories and extracts the verified binary afresh on every run.

### Known limitations

- Shard restores still require the documented hold, check and repair
  procedure. The remaining restore-safety cases in #835 and #836 are not
  fixed by this patch. See [backup and restore](docs/deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check).
- Automatic moves by load remain off by default while #799's acceptance
  checks are incomplete.

## 0.17.0 (2026-12-20)

### Added

- **`wasmkeep_connect_rollback_seconds{binding}`** (#631): how long each
  rollback the node runs of a PostgreSQL transaction across calls took,
  from its `ROLLBACK` until the connection was given back or closed; a
  connection closed under its transaction is not observed.
- **The scaling patterns' callers in C and Zig.** The C SDK
  (`wasmkeep_patterns.h`, `wasmkeep_patterns.c`) has `wk_directory`,
  `wk_aggregate`, the mapped key-value client `wk_kv_map` and
  `wk_shard_admin`, a port of the Go SDK's, and the Zig SDK wraps them as
  `wk.directory`, `wk.aggregate`, `wk.kv.MapClient` and `wk.shard.Admin`.
  The C tests run the shared pattern vectors, and the new examples
  `c-sharded-kv` and `zig-sharded-kv` pass the cross-language map and
  tree tests. Builds now compile
  `wasmkeep_patterns.c` with the other SDK files; `wasmkeep.h` adds
  `wk_call_response_header_count` and `wk_call_response_header`, and
  `WK_KV_CLOSED` (Zig: `error.Closed`) is new.
- **A map can reshard itself, by size** (ADR 0049, amendment of
  2026-12-18). `Admin::auto(policy)` gives a map a policy: at each
  interval its keeper reads every shard's size and splits a shard above
  `split_above` (64 MiB by default), or merges two neighbours that stayed
  under `merge_below` together for `merge_after` readings, one change at
  a time and never within `gap` of the last. An automatic change is an
  ordinary one, which the keeper asks of itself. Off by default. The
  policy stops rather than insist (a held map, an unclean `check`, a
  single key larger than `split_above`, a change not committed, too many
  shard numbers), and `Admin::summary()` says why in its new `auto`
  field; only `auto` starts it again, and `auto_off()` turns it off. The
  keeper's rows are a new pattern, `shard.auto` version 1, created at
  the next `init`; the keeper's and shards' tables are unchanged, and an
  SDK of 0.16 ignores the new ones. TypeScript, Go and Python have the
  `Admin` calls and the summary's field; the policy runs on a Rust
  keeper only.
- **An `aside` range can be cleared** (#686). For a held map,
  `Admin::clear_aside` reopens a range a repair set aside on the shard the
  map names for it, or drops its rows once `check` shows another shard
  serving all of it, given the row count `check` reported.
- **Moving running actors by load**, off by default (`serve
  --rebalance-by-load`, `[process] rebalance-by-load = true`; ADR 0057).
  A node that stays above its app's fill for five minutes, by a quarter
  over a lighter node, moves ordinary actors to lighter nodes with the
  owner's move: one start per 3 s at most, two moves in flight shared
  with the rebalance's moves home (which go first), the same socket
  budget, and no actor moved again within ten minutes of a take. Spread
  actors, actors kept apart, actors in an event, with more than 100
  sockets or resident under five minutes stay. Paused as the rebalance
  is, while a live node's load is too old, and while a move home can
  start. Nodes with it on announce the word `load-moves` and write
  `above=` on the load line; only they receive such moves, so a cluster
  can turn it on node by node. Metrics: `wasmkeep_load_moves_started_total`,
  `wasmkeep_load_moves_total{outcome}`,
  `wasmkeep_load_moves_kept_total{reason}`,
  `wasmkeep_load_moves_paused{reason}`,
  `wasmkeep_load_moves_above_seconds` and
  `wasmkeep_load_moves_sockets_closed_total`. `cluster status` does not
  show it yet.
- **`wasmkeep_witness_acquired_not_set_below_total`** (#684): an
  acquisition whose ownership record is not set below its generation,
  which none should write, is counted and logged as a `WARN` with the
  record's key. Such a tenure counts its acquired record as its "no
  witness", so it cannot write one after naming a store that then leaves.
  Debug builds still assert it never happens; nothing is refused.

### Changed

- **A strict snapshot reads the database once** (#727). It used to read
  the whole file twice, once to check it against the capture's checksums
  and once to copy it, holding a second copy of the database in memory
  while it did. It now reads it once, page by page, checks each page
  against the checksum the capture recorded for it, and ships the pages
  it checked: peak memory is the database's size instead of twice that,
  and nothing read after the check can reach the snapshot. Every check of
  the old one is kept: a length that is not a whole number of pages is
  torn, and a page count or a page that differs from the capture loses
  the capture, as before. No format changes; snapshots are byte for byte
  the same.

- The Rust and TypeScript Redis clients now report an unknown outcome
  for server errors from `EVAL`, `EVALSHA`, `EVAL_RO`, `EVALSHA_RO`, `FCALL`
  and `FCALL_RO` only. A script or function can write before returning an
  error. A plain command that returns a server error still did not run.
  Rust callers matching `Error` must handle the new `ScriptServer` variant.
- **A SQL server's error text no longer reaches the guest** (#608, ADR
  0032, amendment of 2026-12-18). A PostgreSQL or MySQL error carries its
  SQLSTATE (and MySQL's error number) and the node's own text, such as
  `unique violation (integrity constraint violation); the server's text
  is in the node's log`; PostgreSQL's `detail` is always empty. A
  compromised server could have written the binding's credentials into
  that text. The server's message and detail go to the node's log at
  `info`, one line per error, with the app, the binding and the codes,
  escaped, cut at 4,096 bytes once escaped, with the binding's password
  replaced if it is 8 bytes or more (a shorter one would be confirmed by
  the marker), each whole occurrence, before the text is cut (a start of
  it at the cut is left as written); a guest chooses much of that text, so these lines have their
  own rate (50 a second per app, 1,000 per process), and those past it
  are dropped and counted in a warning.

  **Breaking for guests.** An error's `message` is the node's text, and
  PostgreSQL's `detail` is always none: constraint names, `RAISE` and
  `SIGNAL` messages no longer reach the guest. Code that read them uses
  its own SQLSTATEs (`RAISE ... USING ERRCODE`, `SIGNAL SQLSTATE`) or
  MySQL error numbers instead, and matches `sqlstate` or `code`, never
  the text. The error strings of the Rust and TypeScript SDKs change with
  it. A SQLSTATE that is not five characters of `0-9` and `A-Z` is given
  as `XX000` (PostgreSQL) or `HY000` (MySQL). Where a SQL error is
  given as `not-allowed` (the connect interface's own error), its text
  is now `SQLSTATE 23505: unique violation (...)`, or `error 1062,
  SQLSTATE 23000: ...` for MySQL, instead of the server's message.

  **For operators.** The node's log now holds what those texts quote at
  `info`: row values, and MySQL's `'user'@'host'`. A MySQL session sends
  one more statement when it opens (`SELECT CONNECTION_ID()`, in the
  round trip of its settings), and its connect now fails if the server
  answers that with anything but one number or an error.
- **A Redis server's error text no longer reaches the guest** (#808, ADR
  0032, amendment of 2026-12-19). As for SQL: a Redis or Valkey error
  keeps its first word when it is 1 to 16 letters `A-Z` (`WRONGTYPE`,
  `NOSCRIPT`, `BUSYGROUP`; else `ERR`), then the node's text, such as
  `WRONGTYPE wrong kind of value for the command; the server's text is
  in the node's log`. That holds for `command`'s `server` error, a
  `pipeline`'s and an `atomic`'s results, an error inside an array and
  a block refused at `MULTI` or while queueing (`command 1 was refused
  while queueing: ERR ...`). The server's text goes to the node's log at
  `info` with the app, the binding and the word, escaped, cut and with
  the binding's password replaced as a SQL error's is, under the same
  rate, which the two kinds share.

  **Breaking for guests.** The message text changes and only the leading
  word is kept: code that matched more than the first word (`ERR value
  is not an integer`, a script's own `error_reply` text) matches the
  word instead, and a script's error word of anything but capital
  letters (`MYAPP_LIMIT`) reads `ERR`. The error strings of the Rust and
  TypeScript SDKs change with it.

  **For operators.** The node's log now holds Redis error texts at
  `info`, which can quote keys and values. The kept word is the
  server's: an all-capital password of 16 letters or fewer, reflected as
  the first word, could still reach the guest, so a binding's password
  should not be one all-capital word.
- **A process with several apps reads each node's heartbeat once a round,
  not once per app** (ADR 0020, amendment of 2026-12-18; ADR 0038). One
  task of the process reads every node for all its runtimes, and each
  runtime applies every read as it lands and keeps its own verdicts. With
  two apps on three processes, the reads of `nodes/*` drop from 4 to 2
  GET/s per process (apps × nodes a round, not apps² × nodes). A runtime
  that stops does not stop the reads for the others, and should the
  process's reads stop (a fault in them), each runtime reads the nodes
  itself after a period and a quarter, as before. No format or protocol
  change; a process with one app reads as before, with one more round as
  it starts. `wasmkeep_listing_seconds` now times each round of the
  process, and `wasmkeep_heartbeat_age_milliseconds` is observed once per
  read for the process, leaving out all of its node ids (each app's
  runtime used to observe its siblings' heartbeats too).
- ADR 0046 states what the rule of #681 leaves: after its one "no
  witness", a tenure that names a new store which then leaves is `spent`
  and keeps naming it (`cluster forget` refuses that node) until the actor
  moves or hibernates. The witness simulation gains the case where a
  rewritten "no witness" differs from the acquired record in `set-at`
  alone, with its mutant.
- **One change marker per app: a node at rest reads one key of its app a
  period, not six** (ADR 0056, option 3; ADR 0028, amendment of
  2026-12-18). Every command that writes `current`, the tombstone, a
  restore's fence, `recreated`, `restored` or `secrets/current` then
  rewrites `apps/<tenant>/<app>/changed`. If that write fails, the command
  fails, except after a restore fence is removed. At that point the restore
  or `--abort` has succeeded and warns instead. Do not run it again.
  To raise the app's upgrade floor to 0.17, run
  `wasmkeep cluster upgrade finalize` with the 0.17 CLI and `--yes`.
  Once the floor is raised, nodes read the six keys only when the marker
  changed, at their start and once a minute: about 0.43 GET/s per app and
  node at rest instead of 2, almost none of them answered "not found".
  Before the finalize nothing changes, so a delete by a 0.16 `wasmkeep` is
  still seen within a period; the finalize writes each app's marker.
  `secrets rotate-key` and `deploy --recreate` now check the app's
  upgrade floor, as the other writers do
  ([upgrading to 0.17](docs/deploy/upgrading-to-0.17.md#one-change-marker-per-app-fewer-reads-at-rest-after-the-finalize)).

### Fixed

- **Connect follow-ups.** A call on a PostgreSQL transaction while the
  node's timer rolls it back, including while the timer waits for the
  preceding statement, now answers `timeout`, as one on an expired
  transaction does, not "a call on this transaction is already in
  flight". The reset after a `COMMIT` that answered is waited for no
  longer than the call has left (at most 1 s, as before). The docs say
  which rollbacks `wasmkeep_connect_rollback_seconds` observes, and the
  MySQL page gives the order of the password replacement and the cut.
- **A server-closed WebSocket keeps its slot until the client replies or
  the close wait expires**, even when its writer finishes before the
  reader observes the close notification. A load move or drain can no
  longer pass that socket's close wait because of this race.
- **`repair` no longer drops a target's copy when it cancels a change**
  (#830, ADR 0049, amendment of 2026-12-19). When a shard was put back
  behind its change's target and the keeper no longer held the grant,
  `repair` cancelled the change, and the target dropped the copy it had
  not opened. That copy could hold acknowledged writes newer than the
  source's restore point, and `check` then read clean. `repair` now sets
  the target's range `aside` before it cancels the change: kept, listed by
  `check`, the operator's to export and clear (`Admin::clear_aside`). All
  five SDKs' plans agree (`repair-vectors.txt`). A map where only the
  keeper was put back now gets the aside too: the plan cannot tell the two
  cases apart. When the directory already names the target, the source's
  range is then set aside as well, and a repair that used to end clean
  ends with the range served by none: neither copy is complete, and
  `docs/deploy/backup-and-restore.md` says what to do. This covers the
  cancel only: a change `repair` takes on from its commit, and the
  protocol's own guard after the hold is lifted, could still empty a
  target copy that is ahead of its source (#835, below).
- **C and Zig scaling-pattern callers: bounds, ownership and limits.**
  `wk_shard_line_format` (Zig `Report.line`) no longer reads or writes past
  a zero-length or small buffer; a mapped listing keeps at most `limit` keys
  while it merges the shards' pages and refuses a page larger than asked;
  a snapshot-routed `wk_kv_map` is single-owner (new `wk_kv_map_copy`, Zig
  `MapClient.clone`) and frees its old snapshot on a change of route; a
  routing hint with an embedded NUL names no shard; and the policy check
  accepts `max_shards` up to 4,096, as the Rust SDK does. The C and Zig
  sharded-kv examples no longer truncate a key over 1,019 bytes or a
  listing over 256 KiB. CI runs the Zig SDK's unit tests, the C sanitizer
  run stops on undefined behaviour, and the adapter inspection fails when
  `wasm-tools print` fails.
- **A deleted actor can be removed after another holder fenced its
  pending delete** (#661). The removal pass now recognizes a single
  fence directly above the delete when the restored database still
  holds only the delete and fence state. For older actors missing an
  ended entry, `wasmkeep cluster records backfill` now includes this
  history shape for the pass to check.
- **Shared heartbeat reads with more than 32 node IDs.** Slow reads
  could trigger a false stall warning and make each runtime repeat the
  reads on its own. Each batch that lands now counts as progress.

- **A move whose job runs past the move's 30 s wait is followed
  through.** The wait covered both the events queued before the move's
  job and the job itself. A job that started in time but whose flush or
  release ran past the wait could still release the actor's lease after
  the move was reported `busy`: nobody sent the take, and the actor was
  held by no node until its next event. The wait now covers only the
  queue and the job's start. A job that has started is waited for, then
  followed by the take and the usual cleanup, and the move reports how
  it really ended. A job that starts after the wait does nothing. This
  applies to an operator's move, a move home after a rejoin and a move
  by load.
- **A move of an actor with no socket checks that it may still go on.**
  A move that found no socket to close went on without checking again
  that it was still wanted and that its target could still take actors.
  A drain asked meanwhile, or a target that started draining, did not
  call it off (ADR 0057, section 6). It now checks both before the move's
  job is queued. A move that already closed sockets keeps waiting, within
  its window, for a target that blinks.
- Concurrent admissions now respect other apps' resident floors and
  can choose another idle actor when work interrupts an eviction.
- `secrets rotate-key` refuses deleted and restoring apps and reports a
  deletion racing the write. With `--all`, it reports each failure,
  attempts the remaining apps and fails at the end.
- `actor list` now reads bucket prefixes containing characters such as `%`.
- Aggregate roots in Rust and TypeScript log directory setup failures and
  wait one flush interval before retrying.
- A plain `delete-self` now counts as failed if replication gives up the
  actor or the database worker fails before the reset is recorded.
- An alarm that loses its batched hold while checking for state now
  retries later instead of reopening the database and running the guest
  without ownership.
- **`repair` no longer lets a target's copy ahead of its source be
  emptied** (#835, ADR 0049, second amendment of 2026-12-19). A source
  put back past a reopening, behind a target that took the new round's
  rows, was taken on from its commit; the target refused to open a copy
  not sealed, and the protocol's guard emptied it. A source put back
  inside its copy while the keeper still granted it read clean, and the
  guard emptied the target's copy once the hold was lifted. In both
  cases `repair` now sets the target's copy `aside` and cancels the
  change (or forgets the ask) under the hold. It plans on a clean report
  too, and acts when the plan has a step past the counters, so a change
  that was running when the map was held is cancelled once its target
  holds a copy: a copy and a `clear_aside`, never a row.
  `Admin::clear_aside` refuses to reopen a copy that was never opened
  while another shard holds a range over it, and names that shard. All
  five SDKs' plans agree (`repair-vectors.txt`, whose grammar gains a
  change's round and a grant's target). `actor restore` on a map that
  is not held, and a source that cancelled itself before the hold, can
  still lose a target's newer copy, until the guard itself sets the
  copy aside.
- **An `actors.call` whose callee gave no answer now says why** (#814).
  If the callee's event ended without answering, the caller got
  `failed:callee unavailable` with no cause, and the node neither
  counted nor logged it. The caller now gets
  `failed:callee unavailable: <why>`, and the node counts it in
  `wasmkeep_admission_unavailable_total` by one of these causes:
  - `cut`: the callee's wall clock, a lease lapse, a failed batched
    upload, or a stop's deadline cut the event.
  - `trapped`: the guest trapped, or the host failed the event.
  - `no_response`: the guest returned without setting a response.
  - `panicked`: the event panicked.
  - `interrupted`: the event was dropped with its actor while the node
    stopped.

  It is also logged at the rate-limited WARN of #663, with a line that
  says the event may have partly run, never as a retryable refusal. A
  call refused
  because the node is stopping (`stopping`), or because the callee's
  state could not be created (`init`), keeps its error text and is now
  counted and logged by cause too.
- **A PostgreSQL transaction's call dropped before it answered is
  counted** (#631): as `unknown_outcome` in
  `wasmkeep_connect_calls_total`, as a plain call is when its event is cut
  at its wall time. A transaction's `begin`, statements and `commit` also
  get a `connect` trace span each, as plain calls do.
- **A MySQL `KILL QUERY` names the session's id as `CONNECTION_ID()`
  answers it** (#608). A session reads `CONNECTION_ID()` when it opens, in
  the round trip of its settings: the handshake's id is a 32-bit field,
  and neither MySQL nor MariaDB documents that a session's id stays within
  it. The answer is used only when its low 32 bits are the handshake's id;
  otherwise (a proxy answering with its own session's id) the handshake's
  id is kept and the node warns once.
- **An app runtime whose start fails frees its node id at once** in a
  process serving several apps (#815). A start refused by the start
  check (the node's previous process still stopping, for one) kept its
  place in the process until every background loop holding its cluster
  state woke and saw it was gone (up to the expiry pass's 10 minutes),
  so the supervisor's retries failed with "node X already runs in this
  process" even after the other process had released the id. A failed
  start is now stopped as a stopped runtime is (its actors ended, its
  node lease released), and its place freed, so the next try starts as
  soon as the id is free.
- **An early read of a peer's heartbeat that never ends no longer holds
  up the other apps of its process** (ADR 0020, amendment of
  2026-12-18). If such a read was cancelled or panicked, the read stayed
  marked under way for that heartbeat, and the process's other runtimes
  waited for it until the peer wrote again. It now counts as failed, so
  the next runtime due reads the peer itself. A runtime still waiting for
  another's early read when its period ends also plans that read again
  in its next period.
- **A source put back by a restore never leaves its target a copy of the
  history the restore took back** (#686): `page` and `progress` carry the
  source's round after the fields of 0.16, a target refuses a page or an
  `open` of an older round, and a source empties a target whose copy is
  past the last page it sent or past its round, then copies again. A
  source records each attempt at a page (its seq and id) in its change
  row before the page leaves, and a mark of no page when the keeper grants
  the change, so a target holding another attempt at the same page, or a
  page the source never sent, is emptied too. `reset` carries the new
  round, and a late `reset` of a round the target already holds empties
  nothing. Rust and TypeScript. The protections need both the source and
  the target on this version: a change granted before the upgrade
  compares rounds alone until its next page. A target of 0.15 refuses the
  new `page` and `progress` (the round after their fields), and has no
  `reset` at all (0.16 added it); upgrade every shard before
  resharding.
- **`check` reports a range lost when a restore puts its target back
  behind a committed source** (#786): its source has cleaned the rows and
  no shard serves it. The new line `lost SOURCE OP RANGE` blocks, in the
  Rust, TypeScript, Go and Python analysers; the map no longer reads
  clean while those writes are missing. A target holding the copy sealed
  in the source's round is opened again instead. A source cleaning its
  rows sends `open` again before each batch, so it deletes nothing more
  once its target no longer serves the range (Rust and TypeScript). A
  target put back to a point where it served the range itself, before
  the change, is the line `stale SOURCE OP RANGE`, which blocks too.
  Each line names the newest change past its commit over the range, and
  `repair` refuses while either is reported (its rules would finish the
  change and hide the range).
- **`repair` sets a range aside only when the map names the source for
  none of it** (#686): a range it names in part serves again instead.
  Rust, TypeScript, Go and Python planners, with a shared vector.
- **A merge's keeper checks the target too** (#686): a change is held by
  the map only when the range's neighbour is the target it was granted
  for.
- **A mapped KV shard's size reads only the lengths**: `size` and
  `middle` (Rust) and `size` (TypeScript) scan the table instead of a
  lookup per row through the `(point, key)` index, which read every value's
  overflow pages. Same answers; a query-plan test checks the shape on the
  host's SQLite and node's.
- **A take or an alarm hand-off whose signature does not verify is
  refused, on every port** (issue #484, item 2; ADR 0043's table,
  amendment of 2026-12-18). On a port other than the cluster port, with
  `--cluster-plaintext accept`, such a request (from a peer whose clock
  was more than a minute off, for one) had its marker stripped and was
  served as a client's request: a guest's 200 then read as "held" or
  "armed" to the sending node. Any request carrying `x-wasmkeep-take` or
  `x-wasmkeep-alarm-handoff` that is not a verified node call now gets a
  503, which a take retries and then reports as the node unavailable.
  The node logs why, once a minute per cause (no signature, no secret
  loaded yet, the public port under `refuse`, or a bad, expired or
  misaddressed signature). A client sending either header also gets the
  503 now, where it was served before.
- **The cooldowns of actors refused here are bounded** (issue #484,
  item 4). An actor whose takeover waited on a recorded head that was
  not visible, or on its witness's store, kept its entry until it
  activated on this node again, for the life of the process. Past 10,000
  entries, a refusal of a new actor now drops those whose last step ended
  more than a minute ago (at most one such sweep every 5 seconds). An actor still cooling down is never dropped;
  one dropped starts its backoff again from the first step, and an idle
  expiry pass then reads its record's last write as its idle origin, so
  it expires later, never sooner.
- **A batched hold no longer loses its database's connection when the
  instance is replaced while database work is still running** (#757).
  When a hibernation's flush was cut short by a new event and that event
  then dropped the instance (its class gone or replaced by new code, a
  newer deploy already on the actor, a failed activation, or a WASI 0.3
  instance after `on-init`), the connection stayed with the cut work and
  closed on its own once that work ended, under the hold. The next
  instance would then open the file again and start a new capture, whose
  first checkpoint moves the commits not yet captured into the main file,
  where no segment holds them. The instance now waits for that work and
  keeps the connection. Database work a shutting-down runtime
  drops before it runs no longer trips the debug check on a database
  closed under a live hold: the process is ending, and the commits stay
  in the WAL for the next hold.
- **Opening a database recorded under another actor's address is
  refused, naming both actors** (#648). It used to rewrite the address in
  a local commit no segment held, so a history copied by hand under
  another actor's name served reads, then answered every write with 503
  "local database is ahead of the bucket" without saying why. Each event
  now fails with an actor error whose log line names the database, the
  actor it belongs to and the actor it was opened for. `actor delete`
  fails at the same open, and removing the node's local files alone is
  no remedy: the copied objects must leave the bucket prefix, and below
  the 0.15 upgrade floor the node's copy too
  ([Troubleshooting](docs/troubleshooting.md#a-database-that-belongs-to-another-actor)).
- **The remaining paths that could close a batched hold's database under
  it now keep the connection or give the hold up** (#812). An event's end
  that dropped the instance (a trap, a delete, a WASI 0.3 event) after a
  clean stop's deadline cut its capture's hand-off now waits for that
  work, as #757 did for the other sites. An activation that failed after
  taking the kept database (reading its metadata, starting capture or the
  first snapshot, or a component missing the actor's exports) gives the
  connection back. As a backstop, a batched hold whose database closed
  while its capture was on, or with boundaries marked and not captured,
  is given up (counted `failure`) instead of reported flushed: nothing
  opens the file again under that hold (an event, or a job that reads its
  alarm or metadata without an instance, such as a WebSocket upgrade's
  alarm probe, a move or an operator delete), and the next event restores
  from the bucket. An event's end whose instance could not be recovered
  counts a `delete-self` it asked for as a failed delete. The read of an
  operator delete's marks, dropped by a shutting-down runtime, no longer
  trips the debug check.
- **Local evidence of an actor's head is dropped on a record below its
  generation** (ADR 0035, hardening of 2026-12-18). A process that kept
  an actor's head from a hold, then read the actor's record at a lower
  generation (the app deleted and created again under a node without
  `--app`, its prefix removed by hand while the node ran), carried the
  old incarnation's floor into the new record. It now carries nothing,
  as on an absent record.
- **A crashed node that ownership records still name no longer costs a
  sweep of every record each ten minutes** (#600, ADR 0054, amendment
  29). The lease remover kept such a node's lease, as it must, but swept
  the records of the whole prefix again at each hold-back, for good:
  about one listing request per 1,000 records every ten minutes per such
  node. It now reads only the record that named the node: while that
  record still names it, the lease is held back again with that one
  read; once it no longer does, a full sweep judges the lease again, as
  before. Nothing is removed on that read alone.

## Older versions

- [0.16](docs/changelog/0.16.md)
- [0.15](docs/changelog/0.15.md)
- [0.14](docs/changelog/0.14.md)
- [0.13](docs/changelog/0.13.md)
- [0.12](docs/changelog/0.12.md)
- [0.11](docs/changelog/0.11.md)
- [0.10](docs/changelog/0.10.md)
- [0.9](docs/changelog/0.9.md)
- [0.8](docs/changelog/0.8.md)
- [0.7](docs/changelog/0.7.md)
- [0.6](docs/changelog/0.6.md)
- [0.5](docs/changelog/0.5.md)
- [0.4](docs/changelog/0.4.md)
- [0.3](docs/changelog/0.3.md)
- [0.2](docs/changelog/0.2.md)
- [0.1](docs/changelog/0.1.md)
