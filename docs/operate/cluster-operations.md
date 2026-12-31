# Checking and repairing a cluster

Commands for a running cluster. Each reads or writes the bucket, so you can run
it from any machine with the bucket's `AWS_*` credentials.

| Task | Command |
| --- | --- |
| [See the nodes and apps](#checking-a-cluster) | `wasmkeep cluster status` |
| [Check that nothing in the bucket is broken](#verifying-a-bucket) | `wasmkeep cluster verify` |
| [Check what the bucket itself can do](../deploy/buckets.md) | `wasmkeep cluster diagnose` |
| [Take a node out of service](#draining-a-node) | `wasmkeep cluster drain`, `undrain` |
| [Restart nodes one by one](#a-rolling-restart) | `wasmkeep cluster drain`, `undrain` |
| [Remove a node for good](#removing-a-node-for-good) | `wasmkeep cluster drain`, `forget` |
| [Stop a lost node, or shut one out](#fencing-and-forgetting-a-node) | `wasmkeep cluster fence` |
| [Find an actor](#seeing-where-an-actor-runs) | `wasmkeep actor where` |
| [Move an actor](#moving-one-actor) | `wasmkeep actor move` |
| [Delete an actor](#deleting-one-actor) | `wasmkeep actor delete` |
| [Delete actors that nobody uses](#idle-expiry) | `expire-after-idle` |
| [Delete an app](#deleting-an-app) | `wasmkeep app delete` |
| [An actor answers `503` and waits for a node](#an-actor-that-waits-for-its-witness) | `wasmkeep actor accept-loss`, as a last resort |
| [A node says that its disk is older](#a-witness-with-an-older-disk) | |
| [After an upgrade](#after-an-upgrade) | `wasmkeep cluster upgrade finalize` |
| [A delete or a restore was interrupted](#resuming-an-interrupted-delete-or-restore) | the same command with `--resume` |

All flags are in the
[command line reference](../reference/cli.md#wasmkeep-cluster). What each
command records of who ran it is in [Who changed an app?](changes.md).

## Checking a cluster

**When:** first, whenever something looks wrong. It only reads, and works even
if no node answers.

```bash
wasmkeep cluster status --bucket s3://wasmkeep-demo
wasmkeep cluster status --bucket s3://wasmkeep-demo --json   # for scripts
```

You see, without the line on each app's
[upgrade floor](upgrading.md#versions-the-upgrade-floor-and-finalize):

```text
Cluster s3://wasmkeep-demo (live: heartbeat within 10.0s)

NODE  LIVE  AGE    STATE    ACTORS  SOCKETS  EV/MIN  FRONT/MIN  FILL   AWAY  VERSION  APP        ADDRESS        CLUSTER ADDRESS  TLS     WORDS
a     yes   979ms  serving  12      3        840     310        1.2%   0     0.29.0   acme/shop  http://a:8080  https://a:7443   pinned  place witness jobs
b     yes   2.2s   serving  4       0        95      288        -      2     0.29.0   acme/shop  http://b:8080  -                plain   place
c     no    14m    -        -       -        -       -          -      -     0.29.0   acme/shop  http://c:8080  https://c:7443   pinned  place

APP        DEPLOYED VERSION  SEQ  ACTORS  FRONT  FORMAT  REBALANCE
acme/shop  9cf4de9152d8dd29  1    16      yes    3       rebalancing

2 of 3 nodes live; TLS: 1 with a cluster listener, 1 plain; version: 0.29.0
warning: mixed plain and TLS nodes: b still plain while a use the cluster listener; give every node a cluster listener, then drop --cluster-plaintext accept (ADR 0011)
```

**Nodes**

| Column | Meaning |
| --- | --- |
| `LIVE` | `yes` if the node wrote its heartbeat in the last 10 s. `no (released)`: it stopped cleanly. `no (fenced)`: another node or you ended its lease. `no` alone: it crashed or is cut off. |
| `STATE` | `serving`; `draining`, also while it stops; `drained`: nothing left on it; `stuck`: no other node can take its actors |
| `ACTORS`, `SOCKETS` | Actors in memory, and open WebSockets |
| `EV/MIN`, `FRONT/MIN` | Actor events and front requests in the last minute |
| `FILL` | How full the node is for this app |
| `AWAY` | Parts of big rooms that have another home node |
| `TLS` | `pinned`: it has the encrypted port. `plain`: it has not. |
| `WORDS` | What the node offers that not every node does: `witness`, `place`, `load-moves`, `wasi3`, `traces`, `jobs`, `sealed-state`, `history-by-record` |

**Apps**

| Column | Meaning |
| --- | --- |
| `DEPLOYED VERSION`, `SEQ` | The version deployed last. Nodes follow within a few seconds. |
| `ACTORS` | The sum over its live nodes |
| `REBALANCE` | `balanced`; `rebalancing`; or `paused` with the reason: `<id> drains`, `<id> not serving`, `<id> stopped or silent` (for ten minutes), `mixed versions` |

`-` means not known: a node that is not live, or that just started. The load is
up to 3 s old.

**Warnings** name live nodes with and without TLS together, live nodes of
different versions, a node that is `stuck`, no live node, and a lease dated
ahead of this machine's clock.

**A lease dated in the future** never looks dead, so the actors of that node
stay held until that date. Fix the wrong clock: the node's, or this machine's if
it is behind.

The exit code is 0, or 1 if no node is live.

## Verifying a bucket

**When:** before and after an upgrade, after trouble with the bucket, and on a
schedule. It checks that every actor can be restored and that the records around
them can be read. It never writes, and is safe while the cluster runs.

```bash
wasmkeep cluster verify --bucket s3://wasmkeep-demo
wasmkeep cluster verify --bucket s3://wasmkeep-demo --deep           # read the contents too
wasmkeep cluster verify --bucket s3://wasmkeep-demo --app acme/shop  # one app
wasmkeep cluster verify --bucket s3://wasmkeep-demo --app acme/shop --actor room/lobby --deep
wasmkeep cluster verify --bucket s3://wasmkeep-demo --sample 100 --deep
wasmkeep cluster verify --bucket s3://wasmkeep-demo --json           # for scripts
```

The end of the output, for `--app acme/shop --deep`:

```text
app acme/shop: deployed 7d551a82e742945e (deploy 2), recorded-head format, floor 0.30
  actors: 4 with history, 4 restorable (34 objects, 17 KiB); 4 ownership records, 4 read; 4 read whole
  alarms: 2 entries; lease markers left: 0
  generation floor: 1, markers none
nodes: 3 leases
[...]
The bucket is whole.
```

| Exit code | Meaning | Do |
| --- | --- | --- |
| 0 | The bucket is whole, as far as [this run looks](#what-it-does-not-check) | Nothing |
| 1 | Something is broken, or an actor waits for a node that is gone | Read each `problem:` line, which names the object. For a `waiting:` line see [below](#an-actor-that-waits-for-its-witness). |
| 2 | Nothing broken was found, but something was not read | Read the `not read:` lines. Fix the access, or wait, and run it again. For `listing memory budget exceeded`, check that actor alone with `--actor`. A mistyped prefix or app also gives 2. |
| 3 | The bucket is whole, but the last writes of an actor may be on the disk of a live node only | **Keep the data directory of every node.** Run it again until it exits with 0. |

- **A `problem:` with one actor:** look closer with `--actor` and `--deep`. If
  the actor cannot be restored, bring it back
  [from a backup](backup-and-restore.md).
- **A `problem:` for a key under `actors/` that is no history object,** such as a
  folder marker left by a sync tool: remove that object. `backup create` and the
  change feed stop at it.
- **A `waiting:` line with exit code 3** mostly ends by itself: in about a
  minute, or some minutes for a thousand actors. After 15 minutes, look at
  `wasmkeep_witness_owed_oldest_seconds` and at the log of the node it names. An
  actor with a very long name needs one request; the line says so.
- **A `note:` line** changes nothing. One can say that a `cluster forget` did
  not finish: run it again, since no node can start under that id until then.

**"Whole" does not mean that no write is missing.** If the newest object of an
actor was deleted, the rest can still be a whole, older history. WasmKeep
notices only in an app that
[records heads](upgrading.md#the-recorded-head-ownership-format). To be sure,
compare with a list of confirmed writes that you keep elsewhere.

**Before you delete a node's data directory**, stop the nodes cleanly, wait 15
s, and run `cluster verify`. Only a 0 then says that nothing is on a disk alone.
While the nodes run, the last seconds of a
[`peer-held`](../build/what-saved-means.md#peer-held-writes) class can be on two
disks only, and the code is still 0. Check the whole bucket: `--sample`, `--app`
and `--actor` look at a part only.

### What it does not check

- **Without `--deep`: damage inside a history object.** Only missing, misnamed
  or cut objects are found. `--deep` reads all that a restore would read, and
  its checksums. It does not open the databases: `actor export` and
  `backup verify` do.
- History older than the snapshot that a restore starts from.
- The content of [files](../build/files.md). They are counted only.
- Secrets, and requests that wait (moves, deletes, restores).
- A deleted app, and an app during `backup restore`.

**An encrypted app** needs `--secrets-key FILE` with `--deep`. Without the key
you get no verdict (2). The credentials need GET and LIST on
`formats/<tenant>/<app>/state-keys/`, and GET on `state/<tenant>/<app>/actors/`.
If an app's data keys are gone, a run without `--secrets-key` can miss it.

**What it costs:** without `--deep`, about one small read per actor, plus the
listings. With it, the history of every actor, old versions and static files. An
encrypted app adds a small read for each object. `--sample N` reads N actors of
each app, chosen at random. On storage that moves unused objects to a cheaper
tier, `--deep` moves them back. An object in an archive tier is `not read`.

It is not `cluster diagnose`, which tests the bucket's API on scratch objects,
nor `backup verify`, which checks
[a backup](backup-and-restore.md#check-that-a-backup-can-be-restored).

## Draining a node

**When:** before you stop, replace, resize or upgrade a node. A drain hands its
actors to the other nodes of the app without cutting events.

```bash
wasmkeep cluster drain node-b --bucket s3://wasmkeep-demo
wasmkeep cluster status --bucket s3://wasmkeep-demo   # wait for STATE drained
```

The node takes no new actor, finishes the events that each actor has queued,
closes the sockets with 1012, and moves alarms with their actors. A request to
an actor may get `503` with `Retry-After: 1` for a moment. The node goes on
forwarding until you stop it.

- For a room that sleeps with open sockets, the sockets close with 1012 and
  `on-websocket-close` does not run.
- `drained` does not count sockets that this node only passes on to another
  node. They are cut when you stop it, and the clients reconnect.

To let it take actors again:

```bash
wasmkeep cluster undrain node-b --bucket s3://wasmkeep-demo
```

**Be careful:**

- **`drained` does not mean that you can delete the disk.** See
  [Removing a node for good](#removing-a-node-for-good).
- **Read its log when it says `drained`.** It warns if it has
  [copies that no other node has](#an-actor-that-waits-for-its-witness).
- **`stuck`** means that no other node can take the actors. Start another node,
  or undrain one.
- An id that no live node has is refused. `--force` writes the request anyway,
  for a node about to start. `--process ID` drains all node ids of one process.

**If a drain takes long,** an actor has a long queue. After a minute the log
names it: `this actor holds the drain`, with `events_waiting` and `sockets`.
Send it less, wait, or undrain. New sockets to it can get `503` for as long as
its queue takes, and an actor whose queue stays full (`429`) can hold the drain.

**If you must stop the node before it is `drained`,** use `SIGTERM`, never a
kill. Confirmed writes are kept. After 10 s the running event is cut (`500` with
`x-wasmkeep-outcome: unknown`), and the waiting ones get `503` with
`Retry-After: 1`.
[A clean stop](failover-and-scaling.md#a-node-that-stops-cleanly) takes about 31
s. After a kill the actors wait 15 to about 16 s, and
[plain writes can be lost](failover-and-scaling.md#what-can-be-lost).

### A rolling restart

One node at a time:

1. Drain it, and wait for `drained`. If its log warns of copies that no other
   node has, [bring them in first](#an-actor-that-waits-for-its-witness).
2. Stop it, change what you need, and start it.
3. Undrain it, and wait for `serving`.
4. Wait 6 s more. If your app has big rooms, then wait until `REBALANCE` is
   `balanced`, for two minutes at most. During an upgrade it stays
   `paused (mixed versions)`: go on.
5. Take the next node.

For a new version of WasmKeep, follow [Upgrading WasmKeep](upgrading.md).

### Removing a node for good

**Do not delete the data directory before step 2 is done.** With `peer-held`
classes, the disk of a drained node can hold the only copy of confirmed writes
of an actor on another node. If you delete it and that other node dies, its
actors answer `503`.

1. Drain it, and wait for `drained`.
2. Read its log. It counts the actors that still name it as their
   [witness](#an-actor-that-waits-for-its-witness), every minute. Wait for
   `no ownership record names this node as its witness`. An app without
   `peer-held` classes logs nothing, and you can go on.
3. Stop it, disable its service, and take it out of the load balancer.
4. Nothing else is needed: the live nodes remove its lease after a day. To
   remove it now, see [below](#fencing-and-forgetting-a-node).

You can restart or upgrade a drained node with its data directory at any time,
unless its log warns of
[copies that no other node has](#an-actor-that-waits-for-its-witness).

## Fencing and forgetting a node

| Command | When | Refuses |
| --- | --- | --- |
| `cluster fence <node>` | A node is gone, cut off, or must be shut out. It ends the node's lease. | A lease that it cannot read. One that has already ended is only reported. |
| `cluster forget <node>` | A node stopped cleanly and will not come back. It removes the lease. | A live or fenced node, one that stopped less than 41 s ago, one that an actor's record still names |

**A fence stops a running node.** Its process exits at its next heartbeat, and
its actors start elsewhere 15 s after its last one. If the lease object is
missing, it takes 55 s. Before you fence a node that looks dead to finish an
upgrade, make sure that its process has ended.

```bash
wasmkeep cluster fence node-b --bucket s3://wasmkeep-demo    # it is lost
wasmkeep cluster forget node-c --bucket s3://wasmkeep-demo   # it stopped cleanly
```

**To shut a machine out,** also stop and disable its service, or its supervisor
starts it again as a new process. Then change its bucket credentials. The other
nodes stop trusting it within about 3 s of the fence, or 10 s if they cannot
read the bucket ([security](../reference/security.md#shut-a-node-out)).

**`forget` is seldom needed.** The live nodes remove the leases of stopped nodes
after a day. Use it for an app with no live node, or with `--no-lease-removal`.
If it stops halfway, no node can start under that id: it reports
`this node's lease is being removed by cluster forget`. Run the command again.
It also removes an object under `nodes/` that cannot be read. Stop whatever
writes that object first.

## Seeing where an actor runs

```bash
wasmkeep actor where --app acme/shop room/lobby cart/u-1842 --bucket s3://acme-wasmkeep/prod
```

```text
ACTOR         OWNER       LIVE  SINCE
room/lobby    node-b      yes   14m ago
cart/u-1842   not placed  -     -
```

`not placed` means that no node has it: it sleeps, or never existed. The command
only reads, and wakes nothing. `--json` is for scripts. The header
`x-wasmkeep-node` of an answer names the node that ran one request.

**How to name an actor**, here and in the commands below: `CLASS/NAME` with
`--app TENANT/APP`. For nodes started without `--app`, write
`default/CLASS/NAME` and leave `--app` out.

## Moving one actor

**When:** to separate two busy actors, such as a large room and
[its pusher](../build/hot-actors.md).

```bash
wasmkeep actor move --app acme/shop room/lobby --to node-c --bucket s3://acme-wasmkeep/prod
```

Within a few seconds the owner finishes the queued events, closes the sockets
with 1012 and hands the actor over. If nobody has the actor, `node-c` takes it.

- **A move is not a pin.** After the actor sleeps, it wakes wherever its next
  request arrives. To keep actors off a node, drain that node.
- **The target** must be live, serve the same app and not drain. Else the
  request waits, and ends after 5 minutes. An id that no live node has is
  refused without `--force`.
- **A part of a big room goes back** to its own node after a minute. To place
  such parts by hand, start the nodes with `--no-rebalance`.
- **The last request counts** if you ask twice.
- **Exit code 3:** the request was written, but the command cannot tell if it
  stands. Look with `actor where` after a few seconds, and ask again if needed.
  This is safe. Any other error means that nothing was asked, but an earlier
  request may be gone.

## Deleting one actor

**This cannot be undone**, except from a [backup](backup-and-restore.md) or an
old version in the bucket. To delete all that you hold about somebody, follow
[Delete a person's data](delete-a-persons-data.md).

```bash
wasmkeep actor delete --app acme/shop cart/u-1842 --bucket s3://acme-wasmkeep/prod
```

It waits up to 60 s (`--wait SECS`, or `--no-wait`) and prints `Deleted` once
the delete is in the bucket. Otherwise it exits with an error, and the cluster
goes on trying for an hour. **To see how it ended,
[resume it](#resuming-an-interrupted-delete-or-restore).** Do not run it anew: a
second delete can remove an actor created since. With `--no-wait` it exits with
0 before anything is deleted.

- The actor's sockets close with code 1000, `actor deleted`. Events that were
  queued still run.
- **The next request to that name starts a new, empty actor.** In a class with
  `existing` access the name still counts as existing for about a day.
- An actor created at that name while the command waits may be deleted too.
- A name with nothing in the bucket is refused.
- **After you restore an older backup, delete it again.**

**It refuses a directory or the keeper of a sharded map** while an actor that
they name is still there, or is being restored. Without them nobody finds those
actors, and their rows stay in the bucket. Delete the named actors first, and
make sure that nothing writes to the map: the check looks once.
`--accept-orphans` deletes it all the same.

To know what an actor is, the command reads its state first. An encrypted app
needs `--secrets-key` for that. A script that deletes thousands of ordinary
actors can skip the check with `--accept-orphans`.

## Idle expiry

**When:** you want actors to go away after nobody used them for some time.

**Expired actors are deleted with their files, without a question.** None of
their code runs.

```toml
[classes.carts]
component = "carts.wasm"
expire-after-idle = "7d"
```

Or with a flag: `wasmkeep deploy --app acme/shop --expire-after-idle carts=7d`.
Later deploys keep it, and `carts=` removes it. The limit is a whole number and
`s`, `m`, `h` or `d`, one hour at least. A rollback brings back the limit of
that version.

**Idle means that no event ran**: no request, call, alarm or socket message. A
[file](../build/files.md) that is downloaded through a link does not count as
use.

| Expires | Does not expire |
| --- | --- |
| A queue whose messages nobody takes | An actor with an alarm set |
| A workflow that waits for an event | An actor with an open WebSocket |
| A shard of a store with a fixed number of shards | A part of a [sharded map](../build/sharded-maps.md), an aggregation tree or a large room |
| A room itself, with its history | A name longer than about 200 bytes |
| | Anything on a server without a cluster |

So set no limit on a class whose actors wait without an alarm, or one longer
than they ever wait. Parts that you no longer use stay: delete them with
`actor delete`, the shards of a map before its keeper and its directory.

**It can be late, never early.** One node of the app does the work, every 10
minutes. Each time it looks at up to 10,000 actors of a class and deletes up to
1,000 in all. So it takes about 17 hours to look at a million actors, and a week
to delete them. After that node restarts, some actors can stay for one more
limit. Watch `wasmkeep_expiry_due`, `wasmkeep_expiry_candidates_total`,
`wasmkeep_expiry_kept_total{reason}` and
`wasmkeep_actor_deletes_total{how="expired"}`
([metrics](../reference/metrics.md)). The log line `idle expiry: a pass took
longer than its period` means that the bucket is slow. The rules are in [ADR
0028](../adr/0028-actors-that-end.md#4-idle-expiry).

## Deleting an app

**This cannot be undone**, except from a [backup](backup-and-restore.md) or a
bucket that keeps old versions. It removes every actor, version and secret of
the app. Make a backup first if you may need any of it.

```bash
wasmkeep app delete --app acme/legacy --bucket s3://acme-wasmkeep/prod
```

1. The command marks the app as deleted. From then on, deploys and changes are
   refused. Within about 3 s its nodes close its sockets with 1001,
   `app deleted`, remove its local files, and `serve` exits with an error. With
   several apps in the process, the others go on.
2. It waits up to 60 s (`--wait SECS`) until no node of the app is live. If one
   still is, it stops and nothing was removed yet. Stop that node and run the
   command again.
3. It removes the app's data, and looks again until nothing is left. If it is
   interrupted, [resume it](#resuming-an-interrupted-delete-or-restore).
4. **If the app gave out upload links, run it twice more**, an hour and 25 hours
   later, with the command that it prints. A file can still arrive through such
   a link.

**Do not use `--force` before you ran
[`cluster fence`](#fencing-and-forgetting-a-node) for each node still listed.**
It removes the data although nodes look live.

**Destroy the secrets key only** if no other app uses it and you will not
restore a backup of this app: the secrets in a backup open with that key alone.

**To use the name again,** wait 41 s, then run
`wasmkeep deploy --app acme/legacy --recreate ...`. An app that was encrypted
also needs `--secrets-key`
([why](../deploy/encrypting-an-app.md#delete-the-app-and-use-its-name-again)).

**The app `default/default`**, of nodes started without `--app`, is refused. To
empty it, stop all its nodes, then remove `state/default/default/` from the
bucket. With a node running, actors can answer `503` from then on.

## A witness with an older disk

You are here because of the alert `WasmKeepWitnessDiskOlder`, a line of
`wasmkeep cluster status`, or this line in a node's log:
`this node's witness store is an older copy of its disk`.

**What happened.** The node started from an older copy of its data directory,
for example because its machine was put back from a snapshot. The copy lacks
writes that the node held for other nodes. The node noticed, moved that store to
`witness-older-<id>` in the data directory, and started an empty one.

**What is lost: so far nothing.** Most actors do not notice. Only an actor whose
own node also died, with its last writes not yet in the bucket, needs the right
disk. It answers `503` until then.

**What to do:**

1. Ask which actors wait:
   `wasmkeep cluster verify --bucket s3://acme-wasmkeep/prod`. Ask again some
   minutes later.
2. **None waits, and no line says `not read`:** nothing was lost. Go to step 5.
3. **Some wait, and the right disk or a later copy exists:** stop the node, put
   back that data directory **as a whole**, and start the node. The writes then
   reach the bucket by themselves.
4. **The right disk is gone for good:** the last confirmed writes of those
   actors are lost, unless their own node still runs. Read
   [the next section](#an-actor-that-waits-for-its-witness) before you give them
   up.
5. Remove the folder `witness-older-<id>`. This ends the alert. Until then it is
   the one place that may show what an actor had written up to the copy.

**If the disk that you know to be right is set aside too,** an app of the node
started more than 20 s after the others, which had already used the older copy.
Neither disk may then have everything. Check first that the actors' own nodes
are gone. Then [accept the loss](#accepting-the-loss) of the waiting actors of
the app that the log names. With the node stopped, run `wasmkeep cluster forget`
for its node id, put the right disk back and start.

**Be careful:**

- **Do not put back a machine or a disk to repair a node.** Start it with an
  empty data directory: all but the last seconds of `peer-held` writes is in the
  bucket.
- **Do not put back `witness/` alone, and do not delete `witness-beat-<id>`.**
  The first can hide an older copy, the second makes the right disk look old.
- **The node does not notice every older copy.** It can miss one that lacks only
  the last 2 s of writes before a crash, one whose lease was removed or
  replaced, one put back together with the machine's memory (for up to 8 s), and
  one from more than eight stores ago.
- If the store cannot be moved within 10 s, for example because the disk hangs,
  the app does not start. The log says so.

## An actor that waits for its witness

This concerns classes with
[`writes = "peer-held"`](../build/what-saved-means.md#peer-held-writes). Such a
class confirms a write once a second node has it on disk, before the bucket has
it. That node is the actor's **witness**.

**What you see.** The actor answers `503`:
`the actor waits for a node that may have its last writes; retry`. Its own node
stopped without a clean stop, and its witness does not answer. WasmKeep does not
serve the actor without those writes.

```bash
wasmkeep actor where --app acme/shop cart/u-1842 --bucket s3://acme-wasmkeep/prod   # names the witness
wasmkeep cluster verify --bucket s3://acme-wasmkeep/prod                            # every actor that waits
```

**What to do,** in this order:

1. **Does the actor's own node still run? Do not restart or drain it.** It keeps
   the writes in memory for up to an hour, 64 MiB in all. Once the bucket
   answers, it brings them in by itself, within a minute or so. Wait until
   `wasmkeep_owner_tails_bytes` is 0 on it, then check that the actor answers.
2. **Start the witness's node again, with its data directory.** It then brings
   the writes into the bucket by itself, also for an actor that nobody calls.
   Its log says
   `writes that only this node's witness store held are in the bucket`. If it
   fails, `wasmkeep_witness_owed_oldest_seconds` rises, and the log says why
   after ten minutes. An actor with a name over about 200 characters needs one
   request.
3. **Only if both nodes are lost for good:**
   [accept the loss](#accepting-the-loss).

**If you must stop the actor's own node** while `wasmkeep_owner_tails_bytes` is
above 0:

| The witness's data directory | The bucket | Do |
| --- | --- | --- |
| Exists | | Stop the node. Start the witness with that directory. |
| Is lost for good | Answers | `cluster undrain` the node if it drains. Wait until the metric is 0, then drain and stop it. |
| Is lost for good | Does not answer | **Only this process has the writes. If you stop it they are lost.** |

### Accepting the loss

**This cannot be undone. The writes that only the lost node had are gone**, at
most 4 MiB and 2 s of each actor's writes. Those 2 s are how far an actor may
run ahead of the bucket: the lost writes can be older, if the upload hung
before. Do not hurry, and do not do it while the witness or the actor's own node
may come back.

```bash
wasmkeep actor accept-loss --app acme/shop cart/u-1842 --bucket s3://acme-wasmkeep/prod
wasmkeep actor accept-loss --app acme/shop --node n3 --bucket s3://acme-wasmkeep/prod
```

The first is for one actor. The second is for every actor of the app that names
node `n3` as its witness, also those that lost nothing. With both, the actor is
given up only if it waits for that node.

- It first shows the actors, the node, and since when their own node is gone. It
  cannot say how many writes go. If it says that the node is live again with the
  right store, stop here.
- At a terminal it then asks. Without a `yes` nothing is given up, and it exits
  with 1.
- **Without a terminal it does not ask: it gives the writes up at once, with or
  without `--yes`.** That is so in a pipe, a cron job or `ssh host wasmkeep ...`.
  To see first what it would give up, run it at a terminal and answer no.
- It leaves alone an actor that a live node has, one whose record changed or
  cannot be read, and one whose history in the bucket is not whole. Run it again
  for those.
- Afterwards an actor can answer `503` for up to 30 s more. It then has what the
  bucket has.

**The writes may still be in a file** on the node that ran the actor. If its
disk turns up, before that node starts:

1. Copy `<data_dir>/state/TENANT/APP/actors/CLASS/NAME.db`, with `NAME.db-wal`
   and `NAME.db-shm` if they are there, to another place.
2. Open the copy with `sqlite3` and compare it with what `wasmkeep actor export`
   gives. No command puts the difference back: only your app knows what it means
   now.

If the node already runs, look for `NAME.db.replaced.N` beside it. A restore
puts the old file there and logs `set aside the local database it replaced`
([more](cluster.md#copies-a-restore-set-aside)).

### When confirmed writes wait for the bucket

A `peer-held` actor without a witness is safe, only slower: its writes wait for
the bucket. This happens for a second or so after each start, when the witness
stops or drains, and when no other node can be one. It mostly ends by itself:

- if the witness answers again, the actor uses it again
  (`wasmkeep_witness_resumes_total`);
- if it is gone for 2 minutes, drains or lost its disk, the actor names another
  node (`wasmkeep_witness_rewrites_total{why,to,outcome}`), at most once in 5
  minutes.

After a rolling restart, `wasmkeep_witness_tenures{level="strict"}` should fall
back towards zero. If one stays with `reason="spent"`, move the actor or let it
sleep once: while it stays so, its record can go on naming a node that is gone.

### The `witness` word

Every node with an encrypted port between nodes offers to be a witness, and
shows `witness` in `cluster status`. **A `peer-held` class needs the word on
every live node of the app.** One live node without it is enough to change these
for the whole app:

- no actor names a new witness, so their writes wait for the bucket;
- an actor whose record names a witness cannot start, and answers `503`.

To mend this, give that node the word, or stop it. The word is missing on a node
with `--no-witness`, with `[process] witness = false`, or without
`--cluster-listen`.

**To stop using `peer-held`:** deploy the class with `writes = "strict"`, let
its actors sleep or move, drain the node, then restart it with `--no-witness`.

How it works is in [Witnesses](../protocols/witnesses.md).

## After an upgrade

When every node runs the new version:

1. **Finalize**, once you will not go back and no backup runs:
   `wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX --yes`
   ([how](upgrading.md#versions-the-upgrade-floor-and-finalize)). Do it before
   the next upgrade.
2. **Look at `REBALANCE`** in `cluster status`. It goes from `paused` to
   `rebalancing` to `balanced`. For a node gone for good, `cluster forget` ends
   `<id> stopped or silent`.
3. **Before the first deploy of a `peer-held` class**, check that every live
   node shows `witness`, and that the app
   [records heads](upgrading.md#the-recorded-head-ownership-format). Otherwise
   the deploy is refused and says what is missing. If
   `wasmkeep app format --enable` exits with 3, repeat it until it exits with 0.

## Generation floor and upgrade refusals

You are here because a node is not ready with
``the app's generation floor does not say `markers none` ``, or because
`wasmkeep cluster upgrade status` refuses an app. The node writes nothing and
logs the reason. In a process with several apps, the others go on.

**An app with actors or nodes needs an upgrade floor of at least 0.19:**

| What you see | Do |
| --- | --- |
| A node on 0.19.1 can still have floor 0.18 | Run `wasmkeep cluster upgrade finalize` with 0.19.1, read the plan, then repeat it with `--yes`. Then [upgrade with every node stopped](upgrading.md#with-every-node-stopped). |
| An older floor, or none | Follow the steps that `wasmkeep cluster upgrade status` gives for the app |
| An unreadable floor | The state is `refused`, with the reason. In `--json`, see `apps` and `detail`. |
| The bucket did not return a floor | In `--json`, `errors` names the app |

Each of these gives exit code 1, for a sleeping app too. In `--json`, `too_old`
lists the floors that are too old. A node lease that cannot be read can count
against every app. All this holds too for an app that you serve with `--app`
and without `--node-id`.

An app that was only deployed gets its floor from its next deploy or first node.
`app delete`, `deploy --recreate` after a delete, `cluster forget` and
`backup create` still work. If the floor stops a restore, restore into an empty
app or another prefix. For a restore in place that has begun, stop the nodes and
[resume or abort it](backup-and-restore.md#if-a-restore-stops-half-way).

The generation floor itself is explained in
[ADR 0045](../adr/0045-the-generation-floor-of-a-restored-app.md).

## What the bucket keeps for good

The nodes [delete old history](cluster.md#history-in-the-bucket), old versions
and the leases of stopped nodes. So the bucket grows with your live actors, not
with time. These stay longer:

| What | How long |
| --- | --- |
| Three small objects of each deleted actor | About a day (`--ended-record-age-secs`). `cluster verify` notes a removal that was interrupted; it ends by itself. |
| A version that you rolled back from or to | While a rollback can still reach it |
| What an interrupted deploy left | Until the clean-up of old versions is sure that nobody needs it. A version folder without a manifest is never deleted. |
| A fence that you wrote where no lease was | For good. It is one small object. |
| [Saved usage](monitoring.md#saved-app-usage) under `usage/` | 13 months, also after the app is deleted |

`wasmkeep app delete` removes the first three. Old versions are cleaned after
each deploy and by `wasmkeep assets collect`
([deploying](../deploy/deploying.md)). If a deploy or a restore ran at the same
moment as a clean-up and a component is missing, deploy the same components
again: this repairs it. Give a machine the same node id at every start, and
`nodes/` stays small. The rules are in
[ADR 0012](../adr/0012-bucket-garbage-collection.md).

## Resuming an interrupted delete or restore

Your terminal closed, or the wait ended, while an actor or an app was being
deleted or restored. The command printed `Operation ID: <id>` before it began to
wait. Run the same command again with `--resume <id>`, and the same bucket, app
and actor:

```sh
wasmkeep actor delete cart/alice --app acme/shop --bucket s3://live/prod --resume ID
wasmkeep app delete --app acme/shop --bucket s3://live/prod --resume ID
wasmkeep actor restore cart/alice --app acme/shop --bucket s3://live/prod --resume ID
wasmkeep backup restore --app acme/shop --bucket s3://live/prod --from s3://archive --resume ID
```

It follows the operation that you started. It never starts a second one.

- **`actor restore`:** leave out what chose the state: `--txid`, `--at`,
  `--from`, `--from-env`. The state that it names can be a newer one than
  before. It is the same restore, done once.
- **`backup restore`:** give the same `--from`, `--from-env`, run, deploy choice
  and in-place option as before. **Stop the earlier command first**, and wait
  until its requests to the bucket have ended before you clear a lock that it
  left ([if a restore stops half-way](backup-and-restore.md#if-a-restore-stops-half-way)).

**What the answer means:**

| Answer | Meaning |
| --- | --- |
| Done | The operation ended. You can ask again, until its ID is forgotten. |
| `no such actor`, for an `actor delete` | The node found nothing to delete. |
| `superseded`, for an `actor delete` | The actor was restored, or deleted in another way, after you asked. Your delete did nothing. |
| `expired`, for an `actor delete` | A node came to it more than an hour later. Another may have done it before. Look at the actor, and delete it again if it is still there. |
| The ID is unknown | **It does not say that the operation succeeded.** Nothing is started. Look at the actor or app itself. |

An ID becomes unknown:

- for `actor delete`, an hour after you asked; for `actor restore`, after 50
  minutes;
- for `app delete`, once the name was used again with `deploy --recreate`;
- for `backup restore`, once another restore of the app took its place.
