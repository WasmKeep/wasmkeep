# Upgrading WasmKeep

Upgrading the `wasmkeep` binary itself (not your application: that is
[Deploying](cluster-deploying.md#deploying), which rolls from node to node
safely). Which way a cluster moves between two versions is what the
upgrading page of the release you move to says
([0.15.0](deploy/upgrading-to-0.15.md), [0.16.0](deploy/upgrading-to-0.16.md),
[0.17](deploy/upgrading-to-0.17.md), [0.18](deploy/upgrading-to-0.18.md),
[0.19](deploy/upgrading-to-0.19.md), [0.20](deploy/upgrading-to-0.20.md), [0.21](deploy/upgrading-to-0.21.md),
[0.22](deploy/upgrading-to-0.22.md), [0.23](deploy/upgrading-to-0.23.md), [0.24](deploy/upgrading-to-0.24.md), [0.25](deploy/upgrading-to-0.25.md),
[0.26](deploy/upgrading-to-0.26.md)):
it is the rule for that release, and this page does not override it.

- **From 0.25 to 0.26: one node at a time**, with each app finalized at 0.25 first.
  [Upgrading to 0.26](deploy/upgrading-to-0.26.md) has the order, what changes by itself, what to look at, and what cannot
  be undone from which moment.
- **From 0.24 to 0.25: one node at a time**, with each app finalized at 0.24 first.
  [Upgrading to 0.25](deploy/upgrading-to-0.25.md) has the order, the right that the command needs, and what cannot be
  undone from which moment.
- **From 0.23 to 0.24: one node at a time**, with each app finalized at 0.23 first.
  [Upgrading to 0.24](deploy/upgrading-to-0.24.md) has the order, what to change in your code, and what cannot be undone
  from which moment.
- **From 0.22 to 0.23: one node at a time**, with each app finalized at 0.22 first.
  [Upgrading to 0.23](deploy/upgrading-to-0.23.md) has the order, and what cannot be undone
  from which moment.
- **From 0.21 to 0.22: one node at a time**, with each app finalized at 0.21 first.
  [Upgrading to 0.22](deploy/upgrading-to-0.22.md) has the order, what is gone from the SDKs, and what cannot be undone
  from which moment.
- **From 0.20 (0.20.1 or later) to 0.21: one node at a time**, with each app finalized at 0.20 first.
  [Upgrading to 0.21](deploy/upgrading-to-0.21.md) has the order, what to build again, and what cannot be undone
  from which moment.
- **From 0.19 (0.19.1 or later) to 0.20: one node at a time**, with each app finalized at 0.19 first.
  [Upgrading to 0.20](deploy/upgrading-to-0.20.md) has the order, how to find an app that 0.20 would
  refuse before the first node, and what cannot be undone from which moment.
- **From 0.18.7 to 0.19: one node at a time**, with each app finalized at 0.18 first.
  [Upgrading to 0.19](deploy/upgrading-to-0.19.md) has the order, what to change before the
  first node, and how to go back. Until every node runs 0.19, stopped ones included, restore no
  single actor, with a 0.18 command either.
- **From 0.17.6 to 0.18: one node at a time, or stop every node**, with each
  app finalized at 0.17 first. Some settings and apps that work on 0.17 stop
  working: [upgrading to 0.18](deploy/upgrading-to-0.18.md) says how to find
  out before the first node. Until every node runs 0.18, no single actor can be
  restored. Finalize once you will not go back.
- **Between 0.18 patches: one node at a time.** The notes of each patch name the
  versions to start from: 0.18.1 or 0.17.6 for
  [0.18.2](changelog/0.18.2.md), for example.
- **From 0.16.1 to the latest 0.17, or between 0.17 patches: one node at a
  time.** [Upgrading to 0.17](deploy/upgrading-to-0.17.md) lists the
  pairs that were tested and the tracing configuration change in 0.17.1.
  A patch upgrade leaves the app's upgrade floor unchanged. From 0.16.1,
  the 0.17 finalization and record-backfill steps still apply.
- **From 0.14.x to 0.15.0: one node at a time**, with each app finalized at
  0.14 first ([upgrading to 0.15](deploy/upgrading-to-0.15.md)).
- **Every other pair: stop every node, upgrade them all, start them
  all**, unless that release's page names the pair as one that can be
  upgraded one node at a time
  ([the steps](#with-every-node-stopped)). Without such a statement,
  WasmKeep does not support nodes of different versions in one cluster,
  even for the length of a rolling restart. The cluster then serves
  nothing between the last stop and the first start, so plan a short
  window.

**Classes with `writes = "peer-held"` during a roll.** From 0.19, the
[mixed-version check](releasing.md#the-mixed-version-check) of a release covers them:
under a small, steady load, it replaces three nodes one at a time, and kills an owner
of each version while writes that it acknowledged are on its witness only. The witness
is of the old version for some actors and of the new one for others, and a node of the
other version takes over. Every acknowledged write must then be there once, on each
node and in the bucket. **Not tested:** an owner and its witness lost together, which
[can lose writes](what-saved-means.md#opt-in-to-writes-held-by-a-peer) in any version,
and a roll while the bucket is slow or fails.

## Versions, the upgrade floor and `finalize`

The tools for an upgrade one node at a time are in the binary
([ADR 0043](adr/0043-rolling-upgrades.md)). Whether a given pair of
versions may be upgraded that way is still what the release's upgrading
page says; these are the checks and the commands it uses.

- **A node refuses to start beside a version it cannot run with.** A node
  of minor version N starts only while every live node of its app runs
  N-1, N or N+1. Otherwise it writes no lease, logs the node and its
  version, and reports not ready. Upgrade one minor version at a time.
  With every node stopped it reads the node leases they left: an app
  with no floor whose leases all name a version below N-1 is refused
  too, and so is a node stopped cleanly and restarted under its own id
  over a minor version.
- **Each app has an upgrade floor**, `formats/<tenant>/<app>/floor` in
  the bucket: the lowest minor version allowed to serve it. A node below
  the floor does not start. Without a record the
  floor is 0.8. A new app gets its floor at the version that creates it:
  the first deploy of an app that never ran (no deploy, no state, no
  registered node), or its first node. A deploy never sets the floor
  above the lowest version live under the bucket prefix, so the nodes
  that run the other apps can start into the new one. A backup carries
  the floor, and a whole-app restore leaves the higher of the target's
  and the backup's
  ([backup and restore](deploy/backup-and-restore.md#the-upgrade-floor-and-the-deploys-format)).
  For an app whose state is encrypted (from 0.22), the object
  has one more line, `state-sealed`: do not remove it. **Upgrade `wasmkeep` on every machine that
  runs its commands too**, a backup host for one, before you encrypt an app: with
  a version from before that line, `wasmkeep backup` ends with "the upgrade floor
  of TENANT/APP ... is unreadable", and completes no run for **any** app it was to
  cover. `state seal`, the command that encrypts an app, asks you to say that this
  is done; `wasmkeep backup list --from ARCHIVE` shows which
  version wrote each run of an archive. From a floor of 0.27 that line carries a
  number (`state-sealed 4`), which versions before 0.27 do not read either: upgrade
  those machines to 0.27 before you run `cluster upgrade finalize` for it. An interrupted `state seal` can leave the line on an app
  that is not encrypted. That stops the same old commands, and nodes whose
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
  what to do first: ask with the new `wasmkeep` before the first node.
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

Finalize before you stop the last node of the previous version for the
next upgrade. A node refuses to start two minor versions above an app's
floor, even alone: restarted in place from 0.17 on 0.18 in an app whose
floor is still 0.16, it does not start. Put 0.17 back, finalize, then
upgrade.

`node below the floor` means a node of an older version is live under a
floor above it. Either it started while the floor was being written, or
its read of the floor got no answer after its first lease write and it
keeps checking without serving; its `/_wasmkeep/ready` answer says which.
Stop it.

## Exceptions before 0.9.0

A cluster before 0.15 goes through the versions in between:
[Upgrading before 0.15](deploy/upgrading-before-0.15.md) has the steps for each
pair.

## With every node stopped

1. `wasmkeep cluster status --bucket ...`: note the nodes it lists as live.
2. Stop every node cleanly (`systemctl stop wasmkeep`, `SIGTERM`). Each
   finishes its requests and releases its actors; a clean stop usually
   ends within about 31 s, more on a node with `peer-held` classes
   ([stop timeouts](deploy/three-nodes.md#operating-it)).
3. Wait until `cluster status` exits with 1 (no live node), about 10 s after
   the last stop. A node still listed as live is still running the old
   binary: stop it first. This check does not depend on version strings.
4. Install the same new binary on every node.
5. Start every node, then run `cluster status` again: every node live, one
   version in the summary, no warning.

Going back to the previous binary is the same procedure, until the app is
finalized at the new version. Builds made from
a git checkout report the release they follow and their commit
(`0.18.2+4f1c2a9e7b3d`), a release's tag the release alone, so the version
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
what a component imports. Every node of 0.17.6 or later has all the
functions of `wasmkeep:actor`; a component built for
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

A class's `writes` (`strict`, the default, or `batched`) is part of its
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

It is off until you enable it, one app at a time:

```bash
wasmkeep app format --app acme/shop --bucket s3://my-bucket/prefix           # show
wasmkeep app format --app acme/shop --bucket s3://my-bucket/prefix --enable  # switch
```

Before `--enable`, **stop and drain the app**. The command refuses, writing
nothing, while a node still runs the app, or within 40 s of the last one stopping. It then
writes `formats/<tenant>/<app>/recorded-head`, outside the app's own
prefixes: deploys, rollbacks, `app delete --recreate` and `backup
restore` keep it. Start the nodes again: their records are converted on
first use, starting with no recorded position.

**There is no way back.** An enabled app cannot return to version 1
records.

What it does not cover: a node that crashes after writing (it records no
head), where the next owner relies on the bucket's strongly consistent
listing, as before. Nor does a clean stop always count as complete: a
node gives each actor 3 s for its release, after which it writes its own
lease `released` and its remaining actors take the crash path (their
last recorded floor still holds). `cluster diagnose` checks the bucket's
semantics, not this setting.
