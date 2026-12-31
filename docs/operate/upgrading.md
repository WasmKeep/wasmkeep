# Upgrading WasmKeep

How to move the `wasmkeep` program on your servers to a new version. For a new
version of your own app, see [Deploying](../deploy/deploying.md).

| You run | Do | Downtime |
| --- | --- | --- |
| The last patch of 0.30, and can go one node at a time | [From 0.30 to 0.31](#from-030-to-031) | None. Some requests are sent again, sockets reconnect. |
| Something older, or you prefer one short stop | [With every node stopped](#with-every-node-stopped) | From the last stop to the first start |
| Another patch of the same minor version | The same steps as from 0.30 to 0.31, without finalize | None |

**The rules:**

- **One minor version at a time while nodes serve.** A node does not start
  beside a live node that is more than one minor version away.
- **Finalize after each upgrade.** This raises the app's *upgrade floor*: the
  oldest version that may serve it.
- **Before you finalize you can go back one version. After it you cannot.**
- **Make a backup first**, and run no backup while you finalize or
  [switch the record format](#the-recorded-head-ownership-format).

If `finalize` refuses, [this table](#cluster-upgrade-finalize) says what to do.

## From 0.30 to 0.31

Start from the last patch of 0.30. Keep the cluster mixed only for as long as
the upgrade takes. From an older version, stop every node, or go up one minor
version at a time with the guide in the Git tag of each release.

1. **Finalize every app at 0.30**, with the 0.30 program. Stop scheduled backups
   and wait for a running one to end. Read the plan before you pass `--yes`.

   ```sh
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX --yes
   ```

2. **Check with the 0.31 program.** Every app must show `floor: 0.30`. Resolve
   any refusal first. Then [make a backup](backup-and-restore.md) and let it
   end.

   ```sh
   wasmkeep cluster upgrade status --bucket s3://BUCKET/PREFIX
   ```

3. **Move one node at a time.** A node that is already stopped needs no drain:
   install the new binary before you start it. Before you take the next one,
   wait for `serving` on 0.31 and for a `200` from `/_wasmkeep/ready`, for
   [every app](../deploy/several-apps.md).

   ```sh
   wasmkeep cluster drain node-b --bucket s3://BUCKET/PREFIX
   wasmkeep cluster status --bucket s3://BUCKET/PREFIX   # wait for drained
   # Stop node-b cleanly and install the new binary.
   wasmkeep cluster undrain node-b --bucket s3://BUCKET/PREFIX
   # Start node-b.
   wasmkeep cluster status --bucket s3://BUCKET/PREFIX
   ```

4. **Upgrade every machine that runs commands**, such as CI and backup hosts.
   End commands that still run the old program.
5. **When you will no longer go back, finalize with 0.31**: the commands of step 1.
   Check `cluster upgrade status` for every app. Backups stay stopped.
6. **Switch each app that still has version 1 records.** The first command shows
   it. Wait for exit code 0, and repeat `--enable` on exit code 3. Then start
   backups again.

   ```sh
   wasmkeep app format --app TENANT/APP --bucket s3://BUCKET/PREFIX
   wasmkeep app format --app TENANT/APP --bucket s3://BUCKET/PREFIX --enable
   ```

   This works from step 1 on, also before you finalize.
7. **Use what is new.**
   [`writes = "gated"`](../build/what-saved-means.md#gated-writes), a preview,
   needs an app that was finalized at 0.31 and has version 2 records. A deploy
   that asks for it earlier is refused and says what is missing.

**To go back to 0.30 before step 5**, use the same steps, one node at a time. **If
you may go back, do not create an app once the last 0.30 node is gone:** it can
start with a floor of 0.31, and 0.30 can never serve it. A backup from before
the finalize can always be restored into another prefix.

**Tested before each release:** three nodes replaced one at a time under a small
load, with owners of both versions killed while their
[`peer-held`](../build/what-saved-means.md#peer-held-writes) writes were on the
witness only ([the check](../about/releasing.md#the-mixed-version-check)). **Not
tested:** an owner and its witness lost together, which can lose writes in any
version, and an upgrade while the bucket is slow or fails.

## With every node stopped

Your app is down from the last stop to the first start. You can skip versions.

**Each app with actors or nodes needs a floor of at least 0.19.**
If a node runs 0.19.1 with floor 0.18, first
[finalize at 0.19](cluster-operations.md#generation-floor-and-upgrade-refusals).
From floor 0.19 on you can go straight to 0.31, even if the last upgrade was
never finalized: an app at floor 0.19 or higher can skip the finalizations in
between.

1. **Check with the 0.31 program:**
   `wasmkeep cluster upgrade status --bucket s3://BUCKET/PREFIX`. Resolve an
   unreadable or unsupported floor. A live node can block the jump until you
   stop it.
2. **[Make a backup](backup-and-restore.md) with the version that runs now.**
   Wait until it ends, then stop backup jobs. **After step 6 this backup is the
   only way back** to a version older than 0.30.
3. **Stop every node cleanly** (`systemctl stop wasmkeep`, or `SIGTERM`). This
   takes about 31 s, more with `peer-held` classes
   ([stop timeouts](../deploy/three-nodes.md#give-a-node-35-seconds-to-stop)).
   Then check that none is live:

   ```sh
   wasmkeep cluster status --bucket s3://BUCKET/PREFIX           # exits with 1
   wasmkeep cluster upgrade status --bucket s3://BUCKET/PREFIX   # each node: no (released)
   ```

   For a node that shows `no (stale, not fenced)`, **make sure that its process
   has ended**. Then run `wasmkeep cluster fence ID --bucket s3://BUCKET/PREFIX`
   and wait 15 s.
4. **End every command of the old version**, also those that wait or only read:
   deploys, `actor history`, backup jobs, CI. Replace the program everywhere. A
   process that was started from the old file goes on running, and can still
   publish a deploy.
5. Install 0.31 on every node.
6. **Start the nodes.** The first one raises the floor to 0.30. Check with
   `cluster status` that every node is live, `serving` and on 0.31.
7. **When you will no longer go back, finalize with 0.31.** Read the plan first.
   Backups stay stopped.

   ```sh
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX --yes
   ```

8. **Switch each app that still has version 1 records**, as in
   [step 6 above](#from-030-to-031). Then start backups again.

**Do not start an old node and a new one together.** The new one may already
have raised the floor when it finds the old one, and then stops. If its log says
so, stop both and start the new version. Versions that are not next to each
other refuse each other's calls, and may not read each other's records: actors
are refused, and alarms come late or never.

**To go back before the finalize**, use the same steps to go to 0.30, whatever
ran before. Older nodes do not start. To return to one of those versions,
[restore the backup](backup-and-restore.md) into another prefix. What was
written since is not in it.

### When a node starts

| The app's floor | Nodes of another version | A new node |
| --- | --- | --- |
| This minor version, or one below | Live, at most one minor version away | Starts |
| This minor version, or one below | One older than 0.30 that was not stopped cleanly | Refuses. Fence that node, or start it again under its own id if the live versions allow it. |
| Two or more below, but 0.19 or higher | All stopped cleanly, or fenced for 15 s | Raises the floor to the version before its own, then serves |
| Two or more below, but 0.19 or higher | One is live, or was not stopped cleanly | Refuses, and names it. Stop or fence that node. |
| Below 0.19 or missing, and the app has actors or nodes | Any | Refuses |

A build from a git checkout shows its commit too (`0.31.0+4f1c2a9e7b3d`). A
build without git, such as a container image built locally, shows the release
alone: two such builds look the same in `cluster status`.

## Versions, the upgrade floor and `finalize`

Each app has an upgrade floor: the oldest minor version that may serve it.
The oldest supported floor is 0.19. A new app gets the lower of its own version
and the oldest live one. A patch upgrade does not change it. A backup carries
it, and a restore never lowers it.

**Never lower, edit or delete the object `formats/<tenant>/<app>/floor`.** For
an encrypted app it also holds the line `state-sealed`: do not remove it. If
`state seal` was interrupted, that line can stop a node whose credentials may
not read `formats/TENANT/APP/state-keys/`. Give it GET and LIST there, and run
`state seal` again
([encrypting an app](../deploy/encrypting-an-app.md#2-encrypt-from-now-on)).

```sh
wasmkeep cluster upgrade status --bucket s3://wasmkeep-demo
wasmkeep cluster upgrade finalize --bucket s3://wasmkeep-demo --yes
```

### `cluster upgrade status`

It shows the floor, each node's version, what blocks a finalize, and whether a
node of the version that you ask with would start. The exit code is that of the
worst app, and 1 if such a node would not start.

| State | Meaning | Exit code |
| --- | --- | --- |
| `one version` | Nothing to do | 0 |
| `mixed` | An upgrade is under way | 3 |
| `finalize pending` | Every live node runs the new version. The floor is still the old one. | 3 |
| `no live node` | No node is live. One that shows `stale` may still run. | 3 |
| `node below the floor` | An older node is live, which should not be. Stop it. | 1 |
| `refused` | The floor cannot be read, or is not supported | 1 |

### `cluster upgrade finalize`

**After it, no older node starts, and going back is not supported.** Without
`--yes` it only shows what it would do, and exits with 2. It raises every app
that it can, or one with `--app`, and exits with 1 if it refused any. It then
waits about 25 s and looks for older nodes again.

It refuses while an older node is live, or was not stopped for sure.
Before you fence a node, **make sure that its process has ended**.

| It says | Do |
| --- | --- |
| `live nodes are older than 0.31: ...` | Upgrade or stop each node it names, then finalize |
| `nodes older than 0.31 are not live, but their lease was never released, nor fenced ...` | The node vanished without a clean stop. Run `wasmkeep cluster fence <id>`, wait 15 s, finalize. |
| `no node of this app is live, and stopped nodes name a version older than 0.31: ...` | Start the app once on 0.31, then finalize. For a node that will not come back: if it stopped cleanly, `wasmkeep cluster forget <id>`; if it was fenced, finalize while a 0.31 node is live. |
| `no node of this app is live, and leases were never released, nor fenced ...` | Run `wasmkeep cluster fence <id>`, wait 15 s, finalize |
| `no node of this app is live, and objects under nodes/ do not decode: ...` | Start a node of the app and finalize. Or remove the object, once no running node writes it: `wasmkeep cluster forget <id>`, or by hand if its name is no node id. |
| `no node of this app is live or registered under this prefix ...` | Start a node of the app, then finalize |
| `live nodes run a newer version than this ...` | Finalize with that version's `wasmkeep` |
| After the wait, with exit code 1: `objects under nodes/ do not decode at the listing after the write ...` | Find what writes each object and stop it, then remove the object as above. The floor stays. |
| After the wait, with exit code 1: `nodes older than the floor 0.31 are live ...` | A 0.30 node started meanwhile. Stop it, or fence it if it is gone. The floor stays. |

### Commands and the floor

A program older than the floor, or more than one minor version from a live node,
cannot change an app: `deploy`, `secrets`, `app delete` and
`app format --enable` are refused. Use a `wasmkeep` that is within one minor
version of every live node and not below the floor. Commands that only read
warn, and go on. [ADR 0043](../adr/0043-rolling-upgrades.md) has the reasons.

## Upgrade the nodes, then deploy new functions

**When your component uses something that a new release added, upgrade every
node first.** `wasmkeep deploy` checks the live nodes. It refuses a component
that one of them cannot run, and names the nodes and the classes. There is no
`--force`.

- TypeScript and Python components need all the storage functions of their SDK's
  version, used or not. Rust, Go, C and Zig components need only what they call.
- A component for [WASI 0.3](../build/wasi-0-3.md) needs
  `--experimental-wasi-0-3` on every node.
- The check cannot see a node that starts after the deploy, nor one without
  `--node-id`. Such a node reports `cannot apply the deployed version`. It can
  still take actors, and refuses their events until you upgrade it. No data is
  lost.

## The recorded-head ownership format

In this format a node that gives an actor up records its last write. The next
node then starts the actor only once it sees that write in the bucket. Without
it, a bucket that is slow to list new objects can bring back an older state, and
confirmed writes are lost.

New apps have it from their first deploy, and an app restored as a whole has it
too. Encryption, `peer-held` and `gated` writes need it.

**There is no way back to version 1 records. Run no backup during the switch:**
it could describe the app as it was before, without saying so.

```bash
wasmkeep app format --app acme/shop --bucket s3://my-bucket/prefix           # show
wasmkeep app format --app acme/shop --bucket s3://my-bucket/prefix --enable  # switch
```

The app goes on serving. Its open sockets close once with 1012, and the next
request takes each actor again. The floor and every live node must be at most
one minor version below this one. With every node stopped, wait 40 s after the
last one stopped.

| Exit code | Meaning |
| --- | --- |
| 0 | Every live node has followed, or none is live |
| 3 | The switch is made, but not every node had followed after three minutes. Run it again with `--enable` to wait on. The log names an actor whose request holds it up. |
| 1 | An error. Read it first. |

**What you may notice afterwards:**

- An actor that moved can answer `503` with `Retry-After` for some seconds,
  until the bucket shows its last write. No older state is served.
- A backup can count sleeping actors as
  [provisional](backup-and-restore.md#provisional-actors) for some time. A node
  checks up to 500 of them every half hour (`wasmkeep_unproven_actors`).

**What it does not cover:** a node that crashes records nothing. The next node
then relies on the bucket's listing, which must show the latest writes.
`cluster diagnose` checks that. The rules are in
[Hand-over](../protocols/hand-over.md) and
[ADR 0035](../adr/0035-a-recorded-head-on-hand-over.md).
