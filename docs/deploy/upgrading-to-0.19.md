# Upgrading to 0.19

This page covers the upgrade from 0.18 to 0.19. The previous page is
[upgrading to 0.18](upgrading-to-0.18.md).

**One node at a time, from 0.18.7.** From an older 0.18, go to 0.18.7 first: [0.18.6](../changelog/0.18.6.md)
and [0.18.7](../changelog/0.18.7.md) close faults that an upgrade can meet. The
[mixed-version check](../releasing.md#the-mixed-version-check) from 0.18.7 passed on 0.19.0 before
its tag: three nodes under load, moved one at a time, one of them back to 0.18 and up again.
Components need no rebuild, but for an app that calls `Admin::repair` of a sharded map.

**Look at each line of this table before the first node:**

| What | What changes | Are you concerned? |
| --- | --- | --- |
| [Names that start with `WASMKEEP_HOST_`](#names-that-start-with-wasmkeep_host_) | A node with one in an env file does not start | You use `--env` or `--front-env` files |
| [`actor restore`](#actor-restore) | Refused until every node runs 0.19; then the actor waits 31 s | You restore single actors, by hand or in a script |
| [Commands on other machines](#commands-of-018-after-you-finalize) | Some of 0.18 still run after the finalize, without the new checks | A backup job, a deploy job or an operator uses `wasmkeep` on another machine |
| [A server without a cluster that gets a bucket](#a-server-without-a-cluster-that-gets-a-bucket) | `--node-id` over a data directory that never had one is refused | You mean to add a bucket or a second node to a single server |
| [`actor delete`](#commands-of-018-after-you-finalize) | Refuses a part that others are found by, and an actor that it cannot read | A script deletes actors |
| [Rollback](#a-rollback-ends-on-a-new-version-id) | The version id after it is a new one | A script reads it |
| [`backup list` and `backup verify`](#what-backup-list-and-backup-verify-print) | They print more | A script reads their output |
| [`cluster verify`](#cluster-verify-ends-with-1-for-an-actor-that-is-down) | Exit code 1 for an actor that is down | A job looks at its exit code, and a class is `peer-held` |
| [Sharded maps](#an-app-with-a-sharded-map-in-rust) | The first deploy built with the 0.19 SDK has an order | An app has one (a preview) |

## The order

1. **Check the floor** with the 0.18.7 command: `wasmkeep cluster upgrade status --bucket
   s3://BUCKET/PREFIX` must say `floor: 0.18` and `state: one version` for each app. If not,
   [finalize at 0.18](../cluster-upgrades.md#versions-the-upgrade-floor-and-finalize) first: a 0.19 node
   does not start on an app whose floor is lower.
2. **Go through the table above,** and change what it asks for while every node still runs 0.18.
3. **Let every `actor restore` and `actor delete` end,** and ask for no new one until step 6.
4. **Make a backup** ([back up and restore](backup-and-restore.md)).
5. **Move one node at a time.** For each:

   ```bash
   wasmkeep cluster drain node-b --bucket s3://BUCKET/PREFIX
   wasmkeep cluster status --bucket s3://BUCKET/PREFIX     # until node-b is `drained`
   # stop node-b cleanly, install 0.19
   wasmkeep cluster undrain node-b --bucket s3://BUCKET/PREFIX
   # start node-b, and look at each of its apps before the next node
   ```

6. **Upgrade `wasmkeep` on every other machine** that runs it: backup jobs, deploys, operators.
7. **Finalize** when every node runs 0.19 and you will not go back:

   ```bash
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX         # says what it would do
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX --yes
   ```

   **An app that no node serves:** the last part of `wasmkeep cluster upgrade status` names every app
   with actors or a deploy; with `--app TENANT/APP` it shows that app's floor. Start such an app once on
   0.19, then finalize it. If 0.19 refuses because old nodes are still registered and the floor is below
   0.18, go through each minor version in turn. Or, if those nodes will not come back, remove each
   released lease with `wasmkeep cluster forget ID` and start again; a fenced one cannot be removed.

**To go back before that,** the same way, one node at a time. First let every restore end, its wait of
31 s included, and undo a deploy built with the Rust SDK of 0.19 that has a sharded map. After a crash of
0.19 in the middle of a restore from the bucket, a node of 0.18 can refuse one actor on that disk
(`beside the WAL of the copy set aside before; both kept` in its log). Stop the node, move the `-wal` file that
the line names out of the data directory, and start it: the actor is read from the bucket.

## An idle limit on a sharded map

From 0.18.3 there is nothing to do. **If a node still runs 0.18.2 or older** and a class of
a sharded map has `expire-after-idle`, take the limit off with a deploy first, off the
shards' class and the directory's: such a node deletes a shard, the keeper or the
directory that nobody used for that long, until the last of them is upgraded
([has it happened, and the way back](backup-and-restore.md#when-an-idle-limit-deleted-parts-of-a-map)).

## An app with a sharded map in Rust

For an app that has [a store on a map](../kv-and-queues.md#a-store-on-a-map-preview), a
preview. Nothing here applies while you upgrade nodes: it is for the first deploy of the
app **built with the Rust SDK of 0.19**.

1. **Upgrade every node first.** On a node before 0.19 such a shard answers `503`, says
   why, and stores nothing. Deploying the version before undoes it.
2. **Let no split or merge run.** Stop the policy, if there is one (`admin.auto_off()`), and
   wait until the keeper's status shows no change in progress. Start none, not by hand either, until the
   deploy is over.
3. **Deploy the shards' class and the directory's together**, both built with the new SDK.
4. **See that it is over.** `wasmkeep deploy` prints the version. Each node that serves the app logs
   `now running the deployed version` with it, within seconds. Then run `Admin::check`
   once: it asks the keeper, the directory and every shard, and each takes the new code
   at that call. Once it is clean, turn the policy on again.

**If a change runs during the deploy, no row is lost, but a range can be without a server.** A
shard with the new code opens the range that it is given only on the word of the
keeper, and a keeper with the old code does not know the question. Requests for those
keys are refused until the keeper has the new code too, and the change then ends by itself.
If the directory still has the old code, no change begins, and every range is served.

**A new map is set up by an SDK of 0.19,** in any language, once its shards' class is built with the Rust SDK of
0.19. An older caller of `setup` is refused with a sentence that says so, and nothing is stored. A map that
is set up already is not affected, nor are any other calls.

**Build the directory's class in Rust too.** With a directory written in TypeScript, or built with an SDK
before 0.19, a keeper of 0.19 begins no split and no merge, asked for or by a policy, for as long as it stays so.
Nothing else stops: every range is served. `check` says `old-directory`.

**If `check` says `unconfirmed`**, the keeper or the directory was put back by a restore at some time
before the upgrade, and nobody can say what came of it. The shards go on serving, except
one that was put back too, and no split or merge runs. Hold the map, wait 31 s and run
`Admin::repair` once ([how](backup-and-restore.md#a-sharded-key-value-store-hold-then-check)).

**Build the app that calls `Admin::repair` again, too, also if the shards' class stays on an older SDK.** The
repair's rules are in that app, not in the node: one of an SDK from 0.17.0 to 0.18.5 that stops half way can cost rows.

**A map whose classes are written in TypeScript is not covered.** Its shards do not notice that they
were put back, in 0.19 as before: after a restore two of them can serve one range. Hold the map, restore, check and
repair, as [the procedure](backup-and-restore.md#a-sharded-key-value-store-hold-then-check) says,
and use the Rust classes where that matters: they serve clients in every language. The same holds
for a map whose app you roll back to an SDK before 0.19.

**With the Rust classes of 0.19, a whole app restored from a backup serves nothing from its maps** until each is held and
repaired: every shard knows that it was put back, and waits for the map's word.

## A rollback ends on a new version id

`wasmkeep deploy --rollback` used to make `current` name the previous version
again. It now copies that version inside the bucket, under a new id, and makes
the copy current:

```text
rolling back acme/shop to b12d4cbcc397044d:
  front: changed
rolled back acme/shop: 22efbe932f640932 -> b12d4cbcc397044d (deploy 3), as version 5d0c1f7a92e846b3
```

- **Change a script that expects the old id after a rollback.** The version now
  current is the one after `as version`.
- **A rollback takes as long as the copy.** The bucket makes it: no component is
  uploaded for it. A deploy that changes only configuration has
  always done the same.
- **The same components no longer give the same id.** Each deploy that changes
  something gets a new one, also in an app deleted and created again. Deploying
  what is already current still changes nothing.
- **A deploy run again after it stopped uploads its components again.** What the
  first one left is removed by a later deploy, once it is old enough for the collection.

This is so that a delete of an old version, however late the bucket applies it,
never reaches the version your app runs
([ADR 0012](../adr/0012-bucket-garbage-collection.md), amendment of 2026-12-23).

## A way back from a current version that lost its manifest

If the manifest of the version an app runs, or a configuration it names, was gone
from the bucket, every deploy and rollback was refused, and `app delete` was the only way out. `wasmkeep deploy
--replace-lost-version` now replaces that version and keeps the app's actors and
files ([how](../cluster-deploying.md#when-the-current-version-is-lost)).

## Restores read whether the app is encrypted

`wasmkeep backup restore` and `actor restore` now read
`formats/<tenant>/<app>/state-keys/` in the bucket they write to. If your credentials
are limited by prefix and may not, an app that was never encrypted is restored as
before, with a warning that names the right to give. Nothing else changes for such an
app: its backups are written as by 0.18.

`wasmkeep cluster verify` needs GET on `state/<tenant>/<app>/actors/` without `--deep`
too, and ends with exit code 2 where that is denied.

## `cluster verify` ends with 1 for an actor that is down

An actor of a `peer-held` class whose node and witness are both lost answers `503` until
the witness is back, or until you accept the loss. `cluster verify` ended with 0 in that
case, so a job that looks only at the exit code did not see it. It now ends with 1, and
names the actor and the command that ends the wait. While the witness is live the code
stays 0: the actor's next request ends the wait
([what to do](../cluster-operations.md#an-actor-that-waits-for-its-witness)).

## What `backup list` and `backup verify` print

Each complete run in the list ends with `, written by VERSION`, and `verify` begins with
a line `RUN: written by VERSION`. Change a script that matches the end of a line of
`list`, or takes the first line of `verify`.

## Encrypting an app's state

**0.19 encrypts nothing**, and nothing has to be done for it. If you mean to encrypt an
app with a later release, you can [prepare it](encrypted-state.md) now: rights, keys and
jobs. `wasmkeep cluster diagnose --bucket URL --app TENANT/APP`, on each node, says what
is missing. Nothing else does: a 0.19 node does not look for those rights and does not
warn.

## `actor restore`

**Restore no single actor until every node runs 0.19,** stopped nodes included, and
not with a 0.18 command either.

- **The 0.19 command refuses,** names the nodes that are too old, and writes nothing.
- **A 0.18 command, for an actor that a 0.18 node holds, is carried out,** and the
  actor runs at once. A call it sent before the restore can still arrive.
- **A request of a 0.18 command that waits is not taken back when the command ends.**
  Its `--wait` is only how long it looks. For an actor that a 0.19 node holds, the
  request stays in the bucket for up to 50 minutes, and is refused as soon as the
  last node is upgraded.
- **Once every node runs 0.19, `actor restore` of a 0.18 command is refused,** and says
  why. Upgrade the command with the nodes, on every machine that you run it from.
- **`actor delete` of a 0.18 command goes on working,** but upgrade it too: it does not know that a
  sharded map's keeper or directory must stay. Of one of 0.18.5 or older, about one request in 6,000 is
  taken for one from long ago, and ends without deleting anything: ask again.
- **Before you go back to 0.18, let every restore end.** 0.18 does not read what 0.19
  writes about a request, and would carry one out again that had ended.

**Once every node runs 0.19, a restored actor waits about 31 seconds** before it runs
again. Until then it answers `503`, with the seconds left in `Retry-After`, and the
command says so. [Why, and what an operator sees](../actor-data-access.md#while-a-restored-actor-waits).
Change a script that asks the actor right after a restore: it must try again for
longer than that.

**One shard of a sharded map is not put back to before a split or a merge that moved
its rows,** nor its directory to before one that changed the map, nor where the
command cannot tell. It offers the first good moment.
`--accept-old-rows` restores all the same; `--accept-lost-writes` does not cover it
([more](backup-and-restore.md#a-sharded-key-value-store-hold-then-check)).

A node that goes back to 0.18 runs such an actor at once, even in the middle of its
wait.

## Names that start with `WASMKEEP_HOST_`

These names are the host's now: an actor reads what the host says of it there, first
its own [incarnation](../concepts.md#incarnations).

- **Look for one in the `--env` and `--front-env` files of your nodes before you
  upgrade.** A node of 0.19 does not start with one.
- `deploy --config`, `--requires`, `[dev] env` and `secrets set` refuse one too.
- A value that a running app already has under such a name is no longer read: rename it.

## A server without a cluster that gets a bucket

Nothing changes for a node that runs with `--node-id` today, also if it ran without one
once, or for a server that stays without. From 0.19, a start with `--node-id` over a data
directory that was only ever served without it is refused: that data is in no bucket, and
the start would not take all of it along, in 0.18 neither. It names the directory and
changes nothing there.

- To go on as before, start without `--node-id`.
- To begin with what the bucket has, or empty if the app is new there, give another
  `--data-dir`.

A server that runs with `--app` and no `--node-id` keeps its files when the app is deleted,
created again or restored in the bucket, if they are from before 0.19: the start says so
and names the directory. Remove it yourself.

Two rare states of a node that is in its cluster are refused too. Move the directory that the
start names out of the data directory, and the node restores its actors from the bucket:

- It ran without `--node-id` on 0.19, went back to 0.18 with it, and came to 0.19 again.
- Its bucket prefix is longer than 200 bytes, and no actor on its disk was ever uploaded.

## An app with a `peer-held` class

- **Upgrade its nodes to 0.18.5 or later before 0.19.** A node of 0.18.4 or older can refuse
  such an actor for good after the actor's own node was lost, and serves it again only
  once a newer node took it. Beside an older node, 0.19 makes this no more likely than
  that release does.
- **If you go back, go back to 0.18.5 or later, not to an older one.** Once no older node runs,
  0.19 shortens the history of an actor that writes all the time, and more actors are
  then in the state that 0.18.4 refuses.

## While both versions run

Nodes and commands of 0.18 read these versions as any other. While commands of
both versions deploy, do not give 0.18 `--version-retention-secs 0`: a rollback by
0.19 beside its collection is protected by that time in one rare case. A rollback or a
deploy made with a 0.18 `wasmkeep` still works as in 0.18, without this
protection.

A node of 0.18 still writes over a [file](../files.md#writing-over-a-file) without saying which
version it replaces: until the last one is upgraded, such a write of it that the network
delivers late can put older content back, as before.

## Commands of 0.18 after you finalize

A node of 0.18 does not start on an app finalized at 0.19, and a 0.18 command that deploys a change or
rolls back is refused. **These still run, without what 0.19 checks:** `actor delete`, `app delete --force`,
`cluster drain`, `undrain`, `fence` and `forget`, a deploy that changes nothing, and `backup create`. So upgrade
`wasmkeep` on each machine that has one. If a node starts at the very moment of the finalize, the command names it
in its second list: stop it.

`wasmkeep actor accept-loss` asks before it gives anything up, at a terminal. A script is not asked.

`wasmkeep actor delete` of 0.19 refuses the keeper or the directory of a sharded map while an actor that it names is
still there, and an actor that it cannot read. `--accept-orphans` deletes it all the same
([deleting one actor](../cluster-operations.md#deleting-one-actor)).
