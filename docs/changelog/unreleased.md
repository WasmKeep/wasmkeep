# Unreleased

[All versions](../../CHANGELOG.md)

### Breaking changes

[Upgrading to 0.19](../deploy/upgrading-to-0.19.md) has a table to go through before the first node.

- **`wasmkeep actor restore` needs every node of the app on 0.19,** stopped nodes included, and nodes
  of 0.19 refuse the 0.18 command. The restored actor answers `503` for about 31 s before it runs
  again: no call it sent before can still arrive then. Restore no single actor during the upgrade
  ([what to change](../deploy/upgrading-to-0.19.md#actor-restore)).
- **Names that start with `WASMKEEP_HOST_` are the host's.** `deploy --config`, `--requires`, `--env`,
  `--front-env`, `[dev] env` and `secrets set` refuse one, and a node with one in such a file does not
  start ([what to look for](../deploy/upgrading-to-0.19.md#names-that-start-with-wasmkeep_host_)).
- **A start with a cluster refuses a data directory that was served without one.** Up to 0.18 it took
  the directory over and could leave files behind, begin an actor empty, or remove the only copy of the
  data. Nothing there is touched now, and a node that is in its cluster already goes on
  ([what to do](../deploy/upgrading-to-0.19.md#a-server-without-a-cluster-that-gets-a-bucket)).
- **A rollback ends on a new version id:** it makes a copy of the previous version current, and says
  `FROM -> TO (deploy N), as version V`
  ([details](../deploy/upgrading-to-0.19.md#a-rollback-ends-on-a-new-version-id)).
- **`wasmkeep actor delete` refuses more:** the keeper or a directory of a sharded map while an actor
  that it names is still there, and any actor that it cannot read. `--accept-orphans` deletes it all the
  same: a script may need it ([deleting one actor](../cluster-operations.md#deleting-one-actor)).
- **`cluster verify` ends with 1 for an actor that waits for a lost witness,** since nobody serves it
  before you act ([what changes for a job](../deploy/upgrading-to-0.19.md#cluster-verify-ends-with-1-for-an-actor-that-is-down)).
  It also needs GET on `state/<tenant>/<app>/actors/` without `--deep`, and ends with 2 where that is
  denied ([verifying a bucket](../cluster-operations.md#verifying-a-bucket)).
- **SQL limits hold inside one row and one sort.** Up to 0.18 those ran to their end first, for hours in
  the worst case. A statement that relied on that answers `quota-exceeded`: raise
  `--sql-cpu-budget-ms`, or do less per event ([current limits](../limitations.md)).
- `backup list` and `backup verify` print which version wrote a run: change a script that matches the end
  of a line of `list` or the first line of `verify`.
- `serve` and `dev` lock their app's part of the data directory. Two servers of components without a
  project file are one app, `default/default`: on one machine, give each its own `--data-dir`.

### What the next version will ask

- **0.19 is the last version that takes over an app from an older one.** 0.20 will refuse an app
  that has actors in the bucket, or registered nodes, and is not finalized at 0.19: before you
  install 0.20, start each app on 0.19 and run `wasmkeep cluster upgrade finalize`, also an app
  that no node serves now. 0.20 also removes `wasmkeep cluster records backfill`, and takes
  `--no-placement`, `--no-rebalance`, `--rebalance-by-load`, `--no-witness`,
  `--no-idle-compaction`, `--no-idle-sweep` and `--no-lease-removal` in the
  [node file](../reference/node-file.md) only, which has them already.

### Added

- **`wasmkeep serve --project PATH` puts a project on one server without a bucket.** Copy
  `wasmkeep.toml` and the built components, and start it. The app's rules are the file's, so a class
  without `access` is closed. With a bucket the app begins empty: decide before there is data that
  matters ([one server](../deploy/single-node.md)).
- **[Your first hour](../tutorials/first-actor.md):** one page from the download to a restored backup, in
  Rust or TypeScript, with nothing to clone. Every command on it is run nightly. Also new:
  [what it costs to run](../deploy/cost.md).
- **An actor can tell that it was restored:** `env.get("WASMKEEP_HOST_INCARNATION")` answers its
  [incarnation](../concepts.md#incarnations), which changes with each restore, from every SDK that reads
  the environment.
- **`wasmkeep deploy --replace-lost-version`** replaces a current version whose manifest or configuration
  is gone from the bucket, and keeps the app's actors and files. Before, every deploy and rollback was
  refused ([how](../cluster-deploying.md#when-the-current-version-is-lost)).
- **Actors in Goose and in Blood (experimental):** SDKs, counters and pinned installers
  ([Goose](../../sdks/goose/README.md), [Blood](../../sdks/blood/README.md)). Storage, alarms and outbound
  HTTP; no WebSockets, actor calls or pattern clients yet ([tiers](../languages.md)).
- The [Watch example](../../examples/watch/README.md) has a second app: a private board behind a log-in,
  and a probe that checks web pages, certificates, mail, SSH, DNS and ping from several places.
- Metrics: `wasmkeep_local_copies` and `wasmkeep_local_copies_bytes`, the copies set aside on a node's
  disk, and `wasmkeep_early_objects_total`.
- `wasmkeep cluster status` warns of a node with `--no-secrets` beside others of the app that read its
  secrets.
- **Preparation for state encrypted in the bucket.** No release encrypts an app yet, and 0.19 serves no
  encrypted app. `cluster verify`, `backup create` and `backup verify` can read one with `--secrets-key`,
  its backup is a run of format 3, which an older `wasmkeep` refuses, and
  `wasmkeep cluster diagnose --app TENANT/APP` says whether each node is ready for it
  ([before you encrypt](../deploy/encrypted-state.md)). `backup restore` and `actor restore` look for its
  keys: where the credentials may not read `formats/<tenant>/<app>/state-keys/`, they warn.

### Sharded maps (preview)

- **One shard, the keeper or the directory of a map can be put back** (Rust classes). A restored part
  notices it, serves only what the map gives it now, and keeps the rest aside. Before, two shards could
  serve one range after a restore, or a repair could delete the only new copy of a row
  ([ADR 0058](../adr/0058-a-restore-brings-back-rows-not-rights.md)). A class in TypeScript does not
  notice a restore: keep to the [procedure](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check).
- **Every node must run 0.19 before you deploy classes built with the 0.19 SDK:** on an older node its
  shards answer `503` and change nothing. `setup` of a new map needs a caller of 0.19 too, and the keeper
  begins no split or merge while the directory's class is in TypeScript or of an older SDK; `check` says
  so ([the order](../deploy/upgrading-to-0.19.md#an-app-with-a-sharded-map-in-rust)).
- `Admin::repair` compares rows first, and stops with a list if the map would leave newer ones behind:
  export them, then `Admin::repair_accepting`. `Admin::advice` says what to do about a report of `check`,
  one step at a time. The TypeScript SDK's `shard.Admin` does the same; `repair` of Go, Python, C and Zig
  refuses for a keeper that was put back.
- After restoring a whole app, hold its maps and run `repair`: they serve nothing until then.
- `actor restore` refuses to put a shard or a directory back to before a split or a merge that moved its
  rows, also where it cannot tell, and offers the first good moment after it. `--accept-old-rows`
  restores all the same; `--accept-lost-writes` does not cover it.
- For an app with its own store on `shard::node`: `AsideHow::Drop` has a second field, `of`, the
  incarnation that you read the rows from, and an `Env` of its own must answer
  `var("WASMKEEP_HOST_INCARNATION")`.

### Changed

- **A restarted node is ready sooner.** After a clean stop it no longer waits 15 s for its earlier lease,
  and it asks its peers whether they trust its new certificate instead of waiting: 4.1 s instead of 19.7 s
  in a cluster of three with a bucket 90 ms away ([measured](../benchmarks.md#restarting-a-node-of-three)).
  The node that stops must run 0.19 too, so the upgrade itself waits once more, as does a node after a crash
  ([when a node waits](../cluster.md#flags)).
- **Actors come back sooner after a busy node dies:** with 40 actors at once and a bucket 90 ms away, an
  actor took a write again after 16 s instead of 20 s
  ([measured](../benchmarks.md#a-nodes-death-under-many-actors-before-and-after-reading-during-the-wait)).
- With several apps in one process, the ports open once the first app is ready, and another answers `503`
  until it is.
- An actor that waits for a lost witness is named by `cluster verify`, and `actor where` says for which
  node it waits and which command ends the wait. `actor accept-loss` shows what it gives up and asks at a
  terminal; `--yes` answers for you ([how to end the wait](../cluster-operations.md#an-actor-that-waits-for-its-witness)).
- An actor that sets its alarm again no longer makes its next event wait for the old index entry to be
  deleted, and deleting an actor no longer makes a second node load it.
- Every option of `wasmkeep --help` says what it does, and a port that is taken is named with the option
  that chooses another.
- `wasmkeep new` writes a counter that answers once its write is durable, and pins the Rust SDK to its
  exact version. In a project you already have, use `exec_durable` for the writes your callers rely on, and
  write `wasmkeep-sdk = "=VERSION"`. The Compose demo and the counters of Goose and Blood do the same.
- A database that a restore sets aside is named `<name>.db.replaced.<n>`, `n` being the time in
  milliseconds.
- [What "saved" means](../what-saved-means.md) says when a node closes a connection without an answer, and
  [failover and scaling](../failover-and-scaling.md) when a `503` may be sent again: with `Retry-After` the
  request did not run, so that is safe for a write too.
- WasmKeep is alpha: [what it is good for today](../../README.md#what-it-is-good-for-today) and
  [the way to 1.0](../../ROADMAP.md#the-way-to-10).

### Fixed

**Data**

- **What `wasmkeep actor restore` answers holds.** One that ended as "conflict", "refused" or "absent"
  cannot come into effect afterwards, and one that ran is not told as either, also when nodes or answers of
  the bucket are lost on the way. It is refused, or changes nothing, in more cases where it could have taken
  newer writes with it: beside a deploy, a repair or a second restore, by a backup from a machine whose clock
  was fast, and for a `peer-held` class whose earlier write was not in the bucket yet
  ([restoring one actor](../deploy/backup-and-restore.md)).
- **A whole-app restore in place can no longer lose an alarm, or part of a restored history, to a late
  delete or upload** of a node that lost its lease, once every node runs 0.19. Stop older nodes before you
  restore ([the wait before a restore](../deploy/backup-and-restore.md#what-the-restore-waits-for)).
- **A write over a file can no longer be undone by an earlier one** whose answer was lost, nor by a server
  that lost the actor in the middle of the write. Writing over a file that this node did not write last costs
  one request more. A conditional write that may have happened is `unavailable`, no longer `conflict`: read
  the file before you write it again ([writing over a file](../files.md#writing-over-a-file)).
- **A late delete of an old version can no longer break the version an app runs,** and a rollback whose
  answer was lost is no longer reported as failed: run again, it went two versions back. A rollback can no
  longer end without its static files, and a deploy whose list of names, classes and rules is over 1 MiB is
  refused instead of published where no node can load it.
- **After a pause of the whole process, an actor's code could run on for a moment after the node's lease had
  run out,** and send an outgoing request beside the actor's new node. None of its writes was acknowledged.
- **A node lets go of an actor, or of its alarm, only on the other node's own word,** not on an answer from
  anything else at that address ([#484](https://github.com/WasmKeep/wasmkeep/issues/484)).
- `wasmkeep deploy --recreate` could take away the mark of an app that was deleted again at once.
- The chat rooms in Rust, C and D answer 500 when a message could not be stored. They answered `sent`.

**Availability**

- **A request got no reply at all** when a bug of the node panicked while it answered, or when the node that
  ran a forwarded one stopped being trusted right then. The client now gets `500` or `503` with
  `x-wasmkeep-outcome: unknown`.
- **A request sent right after a write that was cut or failed was often refused** with `503`. It now waits
  for the node to finish giving the actor up, at most 1 s.
- **An actor of a `peer-held` class that writes all the time gets its snapshots:** after a node's loss about
  64 writes are replayed, where it could be more than a thousand
  ([every node must run 0.18.5 first](../deploy/upgrading-to-0.19.md#an-app-with-a-peer-held-class)).
- **Moving actors, and draining a node:** an actor moved twice in a row stays where the last `actor move` sent
  it, a withdrawn drain releases nothing more, a slow "retry" of the target no longer ends a move, and
  `cluster drain` no longer says `drained` while a release is still being sent.
- A node that starts while the one before it still runs waits in full from the last change that it sees, and
  a request forwarded to a node that is just starting no longer fails because its certificate is new.
- An alarm entry left behind by a deleted actor is removed; it was tried every five minutes for ever. Many
  such entries no longer hold up the other alarms of a node.

**Cost**

- An actor that comes back to a node, as in a rolling upgrade, no longer leaves a full copy of its old
  database there in most cases. Copies already there stay:
  [which may be removed](../cluster.md#copies-a-restore-set-aside).
- The pusher of a large room that everyone has left no longer wakes every few seconds for ever on a node with
  `--idle-timeout-secs` under 5. Build the class that runs it again to get the fix.
- After an error rolled an event's transaction back, its next statements are refused at once: SQLite prepared
  each of them first, outside the event's SQL CPU budget.
