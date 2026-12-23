# Changelog

Changes to WasmKeep, newest first. Before 1.0, any minor version (0.x) may
change the `wasmkeep:actor` WIT world, the formats in the bucket or the
command line; its notes say what changed and how to move.

The text under a version's heading is its GitHub release text
(`.github/workflows/release.yml` copies it).

## 0.18.0 (2026-12-23)

**Backups of many small objects restore 10 to 30 times faster, and a restore in
place that you cancel no longer loses your app's files.** SQL that runs past its
limits stops sooner. **Two things can stop what works today:** a node does not start
with a database URL file that others can open, which is how Kubernetes and Docker
Swarm mount a secret by default, and an app no longer reaches its own node's machine
through a public address. [Check both before you upgrade](docs/deploy/upgrading-to-0.18.md).

### Breaking changes

- **Make each `--connection` file private before you upgrade.** One that others
  can open is refused, as `--env` files are: the node, or that app of a node
  file, does not start, nor does `wasmkeep dev`. 0.17.5 and 0.17.6 warn of it
  ([how to check](docs/deploy/upgrading-to-0.18.md#connection-files-others-can-open-are-refused),
  [#914](https://github.com/WasmKeep/wasmkeep/pull/914)).
- **Give `--allow-outbound ADDRESS` if an app calls a service on its own node's
  machine,** its own public URL behind a proxy there included. Outbound HTTP to
  the node's own addresses is refused without it, public ones too, and the node
  logs the value to give. Calls between actors are not affected
  ([#904](https://github.com/WasmKeep/wasmkeep/pull/904)).
- **Copy a table called `_wasmkeep` to another name before you upgrade.** The name is reserved,
  as names starting with `_wasmkeep_` are, for every kind of table, view, index
  and trigger. A database that has one opens as before, but `CREATE TABLE IF NOT
  EXISTS _wasmkeep`, `RENAME TO` and `RENAME COLUMN` on it are refused
  ([how](docs/deploy/upgrading-to-0.18.md#a-table-named-_wasmkeep),
  [#947](https://github.com/WasmKeep/wasmkeep/pull/947)).
- **Do not plan a `wasmkeep actor restore` during the upgrade:** it is refused
  until every node of the app runs 0.18, stopped ones included (`wasmkeep cluster
  forget` removes one that is not coming back). Just after an upgrade or a
  node's start it first waits up to about 45 seconds, and says so. It waits 120
  seconds for its outcome by default, not 60
  ([#903](https://github.com/WasmKeep/wasmkeep/pull/903)).
- **Hold a sharded map before you restore one of its actors.** `wasmkeep actor
  restore` refuses a shard, the keeper or the directory of a map that the deployed
  configuration does not hold, or has held for less than 30 seconds, and says
  what to do, in order. It also refuses a moment less than 30 seconds from a split
  or a merge, held or not. `--accept-lost-writes` restores it all the same. A map
  behaves as in 0.17 otherwise: without that order a restore can still lose
  acknowledged writes
  ([guide](docs/deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check),
  [#939](https://github.com/WasmKeep/wasmkeep/pull/939)).

### Added

- **An actor can tell that its caller was restored.** Calls between actors
  carry `x-wasmkeep-caller-incarnation` and `x-wasmkeep-incarnation`, set by
  the host: `actor restore` and a delete change the value, a failover or a
  deploy does not. The SDKs' own patterns do not use them yet
  ([calls between actors](docs/concepts.md#incarnations),
  [#903](https://github.com/WasmKeep/wasmkeep/pull/903)).
- **`wasmkeep_app_up`** on the metrics page: 0 for an app of a node file that
  does not run, which showed only in the log. With a count of its failed
  starts and an alert rule ([#927](https://github.com/WasmKeep/wasmkeep/pull/927)).

### Changed

- **`wasmkeep backup restore` is 10 to 30 times faster for many small objects,**
  measured at 200 ms a request: up to 32 requests are in flight instead of
  one. Large databases gain little or nothing. It says every 10 seconds on
  stderr where it is
  ([measures and a rule of thumb](docs/deploy/backup-and-restore.md#how-long-a-restore-takes),
  [#938](https://github.com/WasmKeep/wasmkeep/pull/938)).
- **`wasmkeep backup verify` and `actor restore --from` read an archive of a
  thousand small objects 15 to 65 times faster,** the same way. An archive with
  many files can take longer to verify than before, since the files are now read
  (below) ([#944](https://github.com/WasmKeep/wasmkeep/pull/944)).
- **`wasmkeep backup restore --in-place` reads the backup's files before it
  removes anything,** and refuses a damaged one while the app is still whole.
  `--skip-file-bodies` leaves the check out
  ([#955](https://github.com/WasmKeep/wasmkeep/pull/955)).
- **`--secrets-key` accepts root's file that its group can only read**
  (`0440`, `0640`), so a server that is not root can use one mounted by
  Kubernetes. Whoever is in that group can read the key
  ([#918](https://github.com/WasmKeep/wasmkeep/pull/918)).
- **Files of credentials and secrets given to a command are checked too.**
  `backup --to-env`, `--from-env` and `actor restore --from-env` warn about one
  that others can open, and refuse one over 1 MiB
  ([#914](https://github.com/WasmKeep/wasmkeep/pull/914)). `secrets set --file`
  and `secrets reset --from` warn ([#947](https://github.com/WasmKeep/wasmkeep/pull/947)).

### Fixed

- **`wasmkeep backup restore --abort` of a restore in place no longer loses the
  app's files.** From 0.6.0 to 0.17.6 the app came back without a single one, and
  its nodes deleted them within about an hour; its databases were not affected.
  **Abort with 0.18 only:** an older command still loses them, even of a restore
  that 0.18 began. If you aborted one, stop the app's nodes and see
  [#961](https://github.com/WasmKeep/wasmkeep/issues/961): it has the ways to get
  the files back ([#955](https://github.com/WasmKeep/wasmkeep/pull/955)).
- **`wasmkeep backup verify` reads the files too. Run it again on an archive you
  count on.** Until now it checked only that each file was there with its size,
  so it passed one damaged at the same size. A restore already refused such a
  file, but only as it copied it. It now downloads every file;
  `--skip-file-bodies` leaves them out. A run it refuses no longer keeps the
  report of an earlier pass
  ([#949](https://github.com/WasmKeep/wasmkeep/pull/949),
  [#955](https://github.com/WasmKeep/wasmkeep/pull/955)).
- **`wasmkeep backup restore --abort` no longer opens the app while one of its
  deletions can still land.** One the bucket did not answer, then sent again,
  could remove a key that a node started right after had written again. The
  command now waits first, up to 40 seconds, and only after a request without
  an answer ([#944](https://github.com/WasmKeep/wasmkeep/pull/944)). With no
  restore in progress, it says that
  ([#949](https://github.com/WasmKeep/wasmkeep/pull/949)).
- **SQL stops closer to its CPU and time budgets,** checked at most once a
  millisecond where a loop turns or a row is returned, no longer every 10,000
  steps of SQLite. A statement of few slow steps ran far past them, and can now
  fail where it used to end. **Neither budget bounds the computation of a single
  row,** nor stops a sort before its end (seconds to tens of seconds on a large
  table), in this version as in earlier ones ([security](docs/security.md),
  [#947](https://github.com/WasmKeep/wasmkeep/pull/947)).
- **An event that is cut stops its running SQL statement,** which ran on for up
  to 30 seconds while the caller, the actor's next event, a move or a drain
  waited. A write cut this way is not committed, unless it had passed its last
  check; its outcome is answered as unknown, as before. A single row and a sort
  still run to their end ([#952](https://github.com/WasmKeep/wasmkeep/pull/952)).
- **A drain ends however long an actor's queue is,** unless the queue stays full.
  With 30 seconds or more of events always waiting, a node might never report
  `drained`. After a minute the log now names the actor
  ([a drain that takes long](docs/cluster-operations.md#draining-a-node),
  [#915](https://github.com/WasmKeep/wasmkeep/pull/915),
  [#925](https://github.com/WasmKeep/wasmkeep/pull/925)).
- **`wasmkeep actor move`: a request replaced by one to another node, or
  expired,** while its move waited no longer sends the actor to the first
  node ([#915](https://github.com/WasmKeep/wasmkeep/pull/915)).
- **Files left behind by a deleted actor are removed on a quiet node too,** in an
  app that enabled the recorded-head format. If the node that removes them ran no
  actor for about a day, they stayed for good and counted in the app's stored
  bytes. No file in use was affected. Files already left that way stay
  ([#942](https://github.com/WasmKeep/wasmkeep/pull/942)).
- **`--rebalance-by-load` (off by default): a node no longer gives away more
  actors than it holds above the cluster's fill** when its moves are slow
  ([#916](https://github.com/WasmKeep/wasmkeep/pull/916)).
- **An app of a node file no longer fails its start with `cannot open witness
  store …: Disk`** when the last other app of the process was stopping at that
  moment. It was rare, tried again a second later, and nothing was lost. The
  message now says what failed, and when another process uses the data directory
  ([#950](https://github.com/WasmKeep/wasmkeep/pull/950)).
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

## Older versions

- [0.17](docs/changelog/0.17.md)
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
