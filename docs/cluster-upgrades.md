# Upgrading WasmKeep

This page covers the `wasmkeep` binary. To roll out application code, see
[Deploying](cluster-deploying.md#deploying).

<a id="from-027-to-028"></a>
<a id="from-028-to-029"></a>
<a id="from-029-to-030"></a>

## From 0.30 to 0.31

**One node at a time, while the cluster serves.** Start from the last patch of 0.30.
Keep the cluster mixed only for the upgrade. From further back, either
[stop every node](#with-every-node-stopped) or move up one minor version at a time,
following the guide in the Git tag of each release you move to.

1. **Finalize every app at 0.30** with the 0.30 command. Stop scheduled backups and
   wait for any running backup to finish before you finalize. Check the plan before
   passing `--yes`.

   ```sh
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX --yes
   ```

2. With the **0.31** binary run `wasmkeep cluster upgrade status --bucket s3://BUCKET/PREFIX`.
   Check that every app shows `floor: 0.30`. Resolve any refusal before moving a node.
   [Make a backup](deploy/backup-and-restore.md) and let it finish.
3. **Move one node at a time.** Wait for `serving` and check
   [every app](deploy/several-apps.md) before the next node. Include nodes that
   were offline. Clients may need to retry a request and reconnect a socket.

   ```sh
   wasmkeep cluster drain node-b --bucket s3://BUCKET/PREFIX
   wasmkeep cluster status --bucket s3://BUCKET/PREFIX   # wait for drained
   # Stop node-b cleanly and install the new binary.
   wasmkeep cluster undrain node-b --bucket s3://BUCKET/PREFIX
   # Start node-b.
   wasmkeep cluster status --bucket s3://BUCKET/PREFIX
   ```

4. **Upgrade every machine that runs commands to 0.31**, including CI and backup hosts.
   End any commands still running the old binary.
5. **When you will no longer go back**, run the finalize commands of step 1 with 0.31.
   Check `cluster upgrade status` for every app. Keep backups stopped during finalization
   and through the switch below.
6. **Switch each app still on version 1 records.** A [live switch](#the-recorded-head-ownership-format)
   works from step 1 on, also before you finalize. No backup may run during the switch.

   ```sh
   wasmkeep app format --app TENANT/APP --bucket s3://BUCKET/PREFIX
   wasmkeep app format --app TENANT/APP --bucket s3://BUCKET/PREFIX --enable
   ```

   Wait for exit code 0 before resuming backups. On exit code 3 repeat `--enable`.
7. **Turn on what needs the new version everywhere.** A class can take
   [`writes = "gated"`](what-saved-means.md#opt-in-to-gated-writes), a preview, once its app has been finalized at 0.31
   and switched to version 2 records. A deploy that asks for it earlier is refused and says what is missing.

Until step 5 you can return to 0.30 by the same steps, one node at a time.
**If you may go back, do not create an app once the last 0.30 node is
gone.** The new app can start with a floor of 0.31. Once an app has that
floor, you cannot serve it with 0.30. You can restore a backup made before
finalization into another prefix.

For the command output and refusal cases see [the walkthrough](deploy/operating.md).

### What the check of a pair covers

**Classes with `writes = "peer-held"` during a roll.** The
[mixed-version check](releasing.md#the-mixed-version-check) of a release covers them:
under a small, steady load, it replaces three nodes one at a time, and kills an owner
of each version while writes that it acknowledged are on its witness only. The witness
is of the old version for some actors and of the new one for others, and a node of the
other version takes over. Every acknowledged write must then be there once, on each
node and in the bucket. **Not tested:** an owner and its witness lost together, which
[can lose writes](what-saved-means.md#opt-in-to-writes-held-by-a-peer) in any version,
and a roll while the bucket is slow or fails.

## Versions, the upgrade floor and `finalize`

[ADR 0043](adr/0043-rolling-upgrades.md) describes the checks. A patch
upgrade leaves the floor unchanged. Never lower or delete the floor.

- **A node refuses to start beside a version it cannot run with.** A node
  of minor version N starts only while every live node of its app runs
  N-1, N or N+1. Otherwise it writes no lease, logs the node and its
  version, and reports not ready. While nodes serve, upgrade one minor
  version at a time.
- **A node starts over an older floor once every other version has stopped.**
  The oldest supported floor is 0.19. If it is more than one
  minor version below the node, no node of another version may run, or
  possibly still run: the node names each such one, says what to do, and
  does not start. Before it serves it raises the floor to the version before its own.
- **Each app has an upgrade floor**, `formats/<tenant>/<app>/floor` in
  the bucket: the lowest minor version allowed to serve it. A node below
  the floor does not start. For a new app,
  the first deploy or first node sets the lower of its own version and the
  lowest version live under the bucket prefix, with a minimum of 0.19. A backup carries
  the floor. A whole-app restore never lowers it
  ([backup and restore](deploy/backup-and-restore.md#the-upgrade-floor-and-the-deploys-format)).
  For an encrypted app the record also contains `state-sealed`. **Do not
  remove it.** Upgrade command hosts before encrypting an app. `state seal`
  asks you to confirm this. An interrupted `state seal` can leave the line on an app
  that is not encrypted. That can stop nodes whose
  credentials may not read `formats/TENANT/APP/state-keys/`: give them GET and
  LIST there, and run `state seal` again. Nodes that start then may refuse the app, whatever
  their rights ([what to do](deploy/encrypting-an-app.md#2-encrypt-from-now-on)).
- **`wasmkeep cluster upgrade status`** shows, per app, each node's
  version, the floor, and one state: `one version`, `mixed`, `finalize
  pending` (every live node runs the new version, the floor is still the
  old one), `no live node`, `node below the floor`, or `refused`. It names
  the nodes that block a finalize. Exit code 0 for `one version`, 3 while
  an upgrade is under way or no node is live, 1 when something needs attention.
  An unreadable floor is reported even for a dormant app, with exit code 1. It also says
  for which app no node of the version that you ask with would start, and
  what to do first, or that every node is stopped and they start although the
  floor is several minor versions below: ask with the new `wasmkeep` before the first node.
  `wasmkeep cluster status` prints the same floor and state in one line
  per app.
- **`wasmkeep cluster upgrade finalize --yes`** ends the upgrade: it
  raises the floor to the version of the `wasmkeep` that runs it. It is
  refused, naming them, while a live node of the app is older. After the
  write it waits about 25 s and lists the nodes again; an older node live
  then is reported as an error and must be stopped. Without `--yes` it
  prints what it would do, with the same checks. Without `--app` it
  raises the floor of every app it can, names each app it refused with
  the reason and what to do, and exits with 1 if any was refused, even
  after raising the others.

```sh
wasmkeep cluster upgrade status --bucket s3://wasmkeep-demo
wasmkeep cluster upgrade finalize --bucket s3://wasmkeep-demo --yes
```

Until you finalize, any node may go back to the previous version, and
nothing the previous version cannot read is written. After it, no node of
an older version starts, and going back is not supported. A format a new
version introduces is refused until the app is finalized. Commands that
write (`deploy`, `secrets`, `app delete`, `app format --enable`) are
refused from a `wasmkeep` older than the app's floor, or while a live
node of the app is more than one minor version away from it. The way
out is in the message: use a `wasmkeep` within one minor version of
every live node, and not older than the floor. Commands that only read
(`cluster status`, `cluster upgrade status`, `actor where`) warn in that
case and go on.

`finalize` counts an older node as stopped only when its lease is
`released` or `fenced`. A lease that is merely stale (the machine
vanished, or is cut off) is refused: run `wasmkeep cluster fence <id>`
first; a fence counts 15 s after the node's last write.

`finalize` also works with every node of the app stopped. It is then accepted only when
every lease the app's nodes left is `released` or `fenced` and names the
version of the `wasmkeep` that finalizes or a later one: those leases
are the only record of which version last served the app. It is refused
when:

- a lease names an older version (a node that was not upgraded, or was
  stopped before the upgrade): start the app once on the new version,
  then finalize; or, for a released lease of a node that will not serve
  the app again, remove it with `wasmkeep cluster forget <id>` (a fenced
  lease cannot be forgotten: start a node of the app on the new version
  and finalize while it is live); or delete the app;
- a lease is stale but neither released nor fenced: run `wasmkeep
  cluster fence <id>`, wait 15 s, finalize;
- an object under `nodes/` does not decode (it may be a node of a
  version this one cannot read): start a node of the app and finalize,
  or delete the object from the bucket by hand once you know no running
  node writes it;
- the app has no lease at all: start a node of the app, then finalize.

A fence counts as a stop 15 s after the node's last write, the default
lease timings: the lease does not record a node's own. After the write,
the second listing also reports any object under `nodes/` that does not
decode, with exit code 1; the floor stays.

Finalize each upgrade before the next one if you upgrade while nodes serve: beside a
node of the version before, a new node starts only over a floor of that version. With every node
stopped, an app at floor 0.19 or higher can skip intermediate finalizations.

`node below the floor` means a node of an older version is live under a
floor above it. Either it started while the floor was being written, or
its read of the floor got no answer after its first lease write and it
keeps checking without serving; its `/_wasmkeep/ready` answer says which.
Stop it.

## With every node stopped

**Check each app's upgrade floor.** An app with state or registered nodes needs a floor
of at least 0.19. If a node runs 0.19.1 with floor 0.18, first
[finalize at 0.19](cluster-operations.md#generation-floor-and-upgrade-refusals).
From floor 0.19 on you can go straight to 0.31, even if the last upgrade was never
finalized. An app with only a deploy and no registered nodes can get its floor at
the next deploy or start. Plan for downtime.

1. With 0.31 run `wasmkeep cluster upgrade status --bucket s3://BUCKET/PREFIX`.
   A live node can block the jump until you stop it. Resolve any unreadable or
   unsupported floor first. [Make a backup](deploy/backup-and-restore.md) with
   the version that runs now. Wait for it to finish and suspend backup jobs.
   Once step 6 raises the floor, this backup is the only way back to a version
   older than 0.30.
2. Stop every node cleanly (`systemctl stop wasmkeep`, `SIGTERM`). Each
   finishes its requests and releases its actors. A clean stop usually
   ends within about 31 s, more on a node with `peer-held` classes
   ([stop timeouts](deploy/three-nodes.md#operating-it)).
3. With 0.31 run `wasmkeep cluster status --bucket s3://BUCKET/PREFIX`.
   Check for no live nodes (exit 1). Stop any still running. Check
   `cluster upgrade status` again. A clean stop shows `no (released)`.
   For `no (stale, not fenced)`, make sure the process has ended, then run
   `wasmkeep cluster fence ID --bucket s3://BUCKET/PREFIX` and wait 15 s.
4. **End every running or waiting command of the old version before starting
   the first new node.** Include reads such as `actor history`, deploys waiting
   for confirmation, backup jobs and CI. Replace the binary everywhere commands
   run, including CI runners and scheduled jobs. Replacing a file leaves an old
   process running. It can still publish a deploy or report the wrong history
   as soon as a new node raises the floor.
5. Install 0.31 on every node.
6. Start the nodes. The first start raises any supported floor below 0.30 to
   0.30 before serving. With `cluster status` check that every node is live,
   serving and on 0.31.
7. **When you will no longer go back**, finalize with 0.31. Keep backups stopped.
   Check the plan first.

   ```sh
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX --yes
   ```

8. **Run no backup during the [live switch](#the-recorded-head-ownership-format).**
   It works from step 6 on, also before you finalize. Check each app
   and run the second command for version 1 records.

   ```sh
   wasmkeep app format --app TENANT/APP --bucket s3://BUCKET/PREFIX
   wasmkeep app format --app TENANT/APP --bucket s3://BUCKET/PREFIX --enable
   ```

   On exit code 3 repeat `--enable`. Resume backups once all switches finish.

| The app's floor | Nodes of another version | A node of this version |
|---|---|---|
| One minor version below, or this one | live, at most one minor version away | starts: a rolling upgrade |
| Two or more minor versions below (0.19 and newer) | all `released`, or `fenced` for 15 s | raises the floor to the version before its own, then serves |
| Two or more minor versions below (0.19 and newer) | one is live | refuses, and names it |
| Two or more minor versions below (0.19 and newer) | one stale lease, no live node of another version | restart that node under its own ID once its old process has ended, or fence it first |
| One minor version below, or this one | one stale node older than 0.30 | only that node can restart under its own ID if the live versions allow it. Otherwise fence it first |
| Below 0.19, or none, and the app has actors or nodes | any | refuses |

**Going back before the finalize** is the same procedure, to the minor version before this one, whichever
ran before. A node of an older version refuses to start: the floor is above it. To return to that version,
[restore the backup](deploy/backup-and-restore.md) into another prefix; what was written since is not in it.

Do not start an old node and a new one together. They never both serve, but the new one may already have raised the floor
when it finds the old one. It then stops, and its log says that the floor is raised: stop both, and start the new version.

Builds made from
a git checkout report the release they follow and their commit
(`0.31.0+4f1c2a9e7b3d`), a release's tag the release alone, so the version
column tells two builds of `main` apart. A build without git (a source
tarball, a container image built locally) reports the release alone:
step 3 is what proves no old node is left.

**What goes wrong if nodes of versions that are not a supported pair run
together** (each is a reason for the rule; there may be others nobody has
listed):

- **Calls between nodes**: the format of signed calls can change between
  versions.
  Old and new nodes refuse each other's calls (logged as "bad, expired or
  misaddressed signature (... a node of an older version?)"), so calls to
  `internal` classes on the other kind fail, and a call cycle across them
  ends in a timeout instead of `reentrant`.
- **Formats in the bucket**: a version can change how heartbeats,
  ownership records or alarm index entries are written. A node of another
  version may skip what it cannot read, so it may not see its peers'
  ownership or alarms: actors refused, alarms late or missed.

A starting node refuses a live node more than one minor version away
([above](#versions-the-upgrade-floor-and-finalize)). The deploy `seq`
([ADR 0008](adr/0008-deploy-and-rolling-upgrades.md)) is no guard here: it
keeps an actor from running older *application* code, not from an older
WasmKeep.

## Rolling upgrades and new storage functions

For a new version, `wasmkeep deploy` checks readers and its own version
again after confirmation, before writing the deploy or removing a tombstone.
An unchanged deploy asks no question. It checks its own version before
repairs and collection, just as `assets collect` does.

For a new version the command reads the imports of each component of the version it would make
current (those it is given, and those it keeps or a `--rollback` brings
back, read from the bucket), and refuses,
naming the nodes and the classes, while a live node of the app lacks
what a component imports. A component built for
[WASI 0.3](wasi-0-3.md) needs every live node to be started with
`--experimental-wasi-0-3`.

There is no `--force`: such a node would stay not ready on the version.
TypeScript and Python components import the whole `storage` interface,
called or not; Rust, Go, C and Zig components import what they call. So
when a release adds a function:
**upgrade every node of the app, then deploy.**

What the check does not cover, during a rolling upgrade:

- It runs in `deploy`, from the heartbeats in the bucket, not on the
  nodes. A node started without `--node-id` writes no heartbeat, so the
  check cannot see it, nor a node that starts after the deploy.
- A node that misses it cannot link the component and stays not ready on
  the version ("cannot apply the deployed version"), but it still takes
  actors: their events are refused until it is upgraded. The data is
  safe (it uploads nothing it could not run); availability is not.

A class's `writes` (`strict`, the default, `batched` or `peer-held`) is part of its
version: `strict`, written or not, is the same.

## The recorded-head ownership format

A successful upload does not mean every S3-compatible bucket lists it at
once. When an actor changes hands, a listing that lags by a few seconds
can show a complete but older history: the next node would restore it
and write on, leaving acknowledged writes on an abandoned branch. The
recorded-head format ([ADR 0035](adr/0035-a-recorded-head-on-hand-over.md))
closes that gap for complete hand-overs (hibernation, drain, move, a
clean stop): the releasing node writes the position it acknowledged into
the actor's ownership record (`wasmkeep-owner 2`), and the next node
activates only once its restore provably reaches it. While the listing
does not show it yet, the node lists again (at most ten times within
15 s), then answers **503 with `Retry-After`**, keeps the requirement in
the record and waits 1, 2, 4, 8, 16, then 30 s before that actor's next
try. Nothing is served from the older history.

A first deploy into an empty app and a whole-app restore enable recorded heads,
unless the app's floor stays older than the version before this one. Encryption also requires them.
[Check the floor before deploying a peer-held class](cluster-operations.md#after-an-upgrade).

**Run no backup during the switch.** A backup can otherwise describe the app as
it was before the switch without saying so. Check the setting first.

```bash
wasmkeep app format --app acme/shop --bucket s3://my-bucket/prefix           # show
wasmkeep app format --app acme/shop --bucket s3://my-bucket/prefix --enable  # switch
```

**The app goes on serving.** Neither its floor nor a live node may be older than the version
before this one: an app that this version serves has such a [floor](#versions-the-upgrade-floor-and-finalize).
The command writes `formats/<tenant>/<app>/recorded-head`, outside
the app's own prefixes, which deploys, rollbacks, `deploy --recreate` and `backup restore` keep,
and tells the nodes. Each node then lets go of the actors that it had taken before: their open
sockets close with 1012, as before a move, and the next request takes the actor again. An actor is
let go right behind the requests that waited for it, however many come after them. Only a request
that runs is waited for, since its writes may still be on their way: the node names an actor in its
log if that takes longer than 10 s, and the others do not wait for it. The command waits up to three
minutes and names the nodes still behind.

- Exit code 0 means every live node has followed, or none is live.
- On exit code 3 the switch is made, but the wait timed out. The nodes continue.
  Repeat the same command with `--enable` to check the nodes and wait again.
- Exit code 1 means an error. Read the reason before retrying.

With every node of the app stopped, the command needs no finalize. It refuses for 40 s after
the last lease write.

A backup can still count sleeping actors as
[provisional](deploy/backup-and-restore.md#how-certain-a-backed-up-actor-is).
One node checks up to 500 every half hour. See
[`wasmkeep_unproven_actors`](monitoring.md#metrics) for what remains and what the count leaves out.

**There is no way back.** An enabled app cannot return to version 1
records.

What it does not cover: a node that crashes after writing (it records no
head), where the next owner relies on the bucket's strongly consistent
listing. What it then took is in the record
before anybody is answered ([which history is the actor's](protocols/hand-over.md#which-history-is-the-actors)). Nor does a clean stop always count as complete: a
node gives each actor 3 s for its release, after which it writes its own
lease `released` and its remaining actors take the crash path (their
last recorded floor still holds). `cluster diagnose` checks the bucket's
semantics, not this setting.
