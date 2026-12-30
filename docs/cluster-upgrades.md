# Upgrading WasmKeep

This page covers the `wasmkeep` binary. To roll out application code, see
[Deploying](cluster-deploying.md#deploying).

## From 0.27 to 0.28

**One node at a time, while the cluster serves.** From an older version (0.19 and newer),
[stop every node](#with-every-node-stopped) and start them all on the new one: one step, however
many minor versions lie between. To keep serving, move up one minor version at a time, by the
guide in the Git tag of each release you move to.

**Nodes of 0.27 and 0.28 may serve one app side by side.** Until step 5, a node of 0.28
writes nothing that one of 0.27 does not read, and takes over an actor by the same rules.
The new rule, by which [the ownership record says which history is an actor's](protocols/hand-over.md#which-history-is-the-actors),
begins for an app once it is finalized at 0.28 and each of its live nodes says that it follows
it. Until then a lost node can still take back what a read had answered. No acknowledged write
is at risk meanwhile. Keep the cluster mixed only for the upgrade.

1. **Finalize every app at 0.27** with the 0.27 command. Check the plan before
   passing `--yes`.

   ```sh
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX --yes
   ```

2. With the **0.28** binary run `wasmkeep cluster upgrade status --bucket s3://BUCKET/PREFIX`.
   Check that every app shows `floor: 0.27`. Resolve any refusal before moving a node.
   [Make a backup](deploy/backup-and-restore.md).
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

4. **Upgrade every machine that runs commands, including backup hosts, to 0.28.**
   A 0.27 backup job copies what the bucket lists, not what the ownership records say. A
   restore refuses such a run of an app that goes by its records, without
   [`--accept-provisional`](deploy/backup-and-restore.md#how-certain-a-backed-up-actor-is).
   A 0.27 command cannot read the runs that 0.28 makes of such an app.
5. **When you will no longer go back**, repeat the finalize with `--yes` using
   0.28. No backup may be running at that moment, by any version, nor at the switch of step 6: it
   can be of the app as it was before, and does not say so. Check `cluster upgrade status` for every app.
6. **Switch each app whose records carry no head.** `wasmkeep app format --app TENANT/APP`
   says which it is. [The switch](#the-recorded-head-ownership-format) is made while the app
   runs, and closes its open sockets once.

   ```sh
   wasmkeep app format --app TENANT/APP --bucket s3://BUCKET/PREFIX --enable
   ```

   An app that recorded heads already goes by its records from the finalize on. A node then keeps the actors that it
   has, and what one of them had read can still be taken back once, until it has been taken again. Actors that sleep are
   gone through in the background, up to 500 every half hour. Until then a backup counts them as provisional.
   `wasmkeep_unproven_actors` in [the metrics](monitoring.md#metrics) says how many of them the node still has to take. It
   does not count actors with very long names or without an ownership record: these stay provisional until their next wake.

Until step 5 you can return to 0.27 by the same steps, one node at a time.
**If you may go back, do not create an app once the last 0.27 node is
gone.** The new app can start with a floor of 0.28. Once an app has that
floor, you cannot serve it with 0.27. You can restore a backup made before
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
  The app's floor, below, may be any, 0.19 and newer. If it is more than one
  minor version below the node, no node of another version may run, or
  possibly still run: the node names each such one, says what to do, and
  does not start. Before it serves it raises the floor to the version before its own.
- **Each app has an upgrade floor**, `formats/<tenant>/<app>/floor` in
  the bucket: the lowest minor version allowed to serve it. A node below
  the floor does not start. A new app gets its floor at the version that creates it:
  the first deploy of an app that never ran (no deploy, no state, no
  registered node), or its first node. A deploy never sets the floor
  above the lowest version live under the bucket prefix, so the nodes
  that run the other apps can start into the new one. A backup carries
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
  an upgrade is under way, 1 when something needs attention. It also says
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
stopped it does not matter whether the last upgrade was finalized.

`node below the floor` means a node of an older version is live under a
floor above it. Either it started while the floor was being written, or
its read of the floor got no answer after its first lease write and it
keeps checking without serving; its `/_wasmkeep/ready` answer says which.
Stop it.

## With every node stopped

**From any older version (0.19 and newer) to this one in one step,** whatever lies between, and whether or not
the last upgrade was finalized. The app is away from the first stop to the last start.

1. With the new binary, on any machine, run `wasmkeep cluster upgrade status --bucket ...`. While the
   old nodes serve it warns that no node of the new version starts, and exits with 1. That is
   expected: it changes once they are stopped. An app that it names as too old goes
   [another way](cluster-operations.md#generation-floor-and-upgrade-refusals).
   [Make a backup](deploy/backup-and-restore.md) with the version that runs now: once step 5 is done
   it is the only way back to a version two or more minor versions older. No backup may be running at step 5.
2. Stop every node cleanly (`systemctl stop wasmkeep`, `SIGTERM`). Each
   finishes its requests and releases its actors; a clean stop usually
   ends within about 31 s, more on a node with `peer-held` classes
   ([stop timeouts](deploy/three-nodes.md#operating-it)).
3. Wait until `cluster status` exits with 1 (no live node), about 10 s after
   the last stop. A node still listed as live is still running the old
   binary: stop it first. This check does not depend on version strings. `cluster upgrade status` then
   shows each as `no (released)`, and says that the new version starts. For one that is `no (stale, not fenced)`, because it was killed or
   its machine went away, make sure that it has ended, run `wasmkeep cluster fence ID` and wait 15 s.
4. Install the same new binary on every node, and on every machine that runs commands.
5. Start every node, then run `cluster status` again: every node live, one
   version in the summary, no warning. The first node raises each app's floor to the version before its
   own.
6. **When you will no longer go back,** finalize once, with the new version. The versions
   between need none. Then make [the switch](#the-recorded-head-ownership-format) for each app whose
   records carry no head.

   ```sh
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX --yes
   ```

| The app's floor | Nodes of another version | A node of this version |
|---|---|---|
| One minor version below, or this one | live, at most one minor version away | starts: a rolling upgrade |
| Two or more minor versions below (0.19 and newer) | all `released`, or `fenced` for 15 s | raises the floor to the version before its own, then serves |
| Two or more minor versions below (0.19 and newer) | one is live | refuses, and names it |
| Two or more minor versions below (0.19 and newer) | one is stale: neither released nor fenced | refuses, and names it: `cluster fence` |
| One minor version below, or this one | one is older than that, and stale | refuses, and names it: `cluster fence` |
| Below 0.19, or none, and the app has actors or nodes | any | refuses |

**Going back before the finalize** is the same procedure, to the minor version before this one, whichever
ran before. A node of an older version refuses to start: the floor is above it. To return to that version,
[restore the backup](deploy/backup-and-restore.md) into another prefix; what was written since is not in it.

Do not start an old node and a new one together. They never both serve, but the new one may already have raised the floor
when it finds the old one. It then stops, and its log says that the floor is raised: stop both, and start the new version.

Builds made from
a git checkout report the release they follow and their commit
(`0.27.0+4f1c2a9e7b3d`), a release's tag the release alone, so the version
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

Before it writes anything, `wasmkeep deploy`
reads the imports of each component of the version it would make
current (those it is given, and those it keeps or a `--rollback` brings
back, read from the bucket when a live node lacks a word), and refuses,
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

A new app has it, and so has an app that a whole-app restore brings back, if the app's upgrade
floor is at this version. Switch any other app yourself:

```bash
wasmkeep app format --app acme/shop --bucket s3://my-bucket/prefix           # show
wasmkeep app format --app acme/shop --bucket s3://my-bucket/prefix --enable  # switch
```

**The app goes on serving.** [Finalize it](#versions-the-upgrade-floor-and-finalize) first: until then the
command refuses while a node runs the app. It writes `formats/<tenant>/<app>/recorded-head`, outside
the app's own prefixes, which deploys, rollbacks, `app delete --recreate` and `backup restore` keep,
and tells the nodes. Each node then lets go of the actors that it had taken before: their open
sockets close with 1012, as before a move, and the next request takes the actor again. An actor is
let go right behind the requests that waited for it, however many come after them. Only a request
that runs is waited for, since its writes may still be on their way: the node names an actor in its
log if that takes longer than 10 s, and the others do not wait for it. The command waits up to three
minutes until every node says that it is through, and says meanwhile which ones are not. They go on
without it. Run it again to look.

With every node of the app stopped, the command needs no finalize. It then refuses within 40 s of
the last node stopping.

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
