# Upgrading to 0.18

This page covers the upgrade from 0.17 to 0.18. The previous page is
[upgrading to 0.17](upgrading-to-0.17.md). Go straight to the latest 0.18:
0.18.1 to 0.18.3 change no format, and go one node at a time from 0.17.6 or from
the version before ([what each fixes](../../CHANGELOG.md)).

**One node at a time, from 0.17.6.** From an older 0.17, go to 0.17.6 first;
from 0.16, go to 0.17.6 and finalize there. The
[mixed-version check](../releasing.md#the-mixed-version-check) from 0.17.6
passed on 0.18.0 before its tag: three nodes under load, moved one at a time, one of them back to
0.17 and up again. 0.18.0 changes no storage format and no WIT world, so
components need no rebuild.

**A node or an app that works on 0.17 can stop working on 0.18.** Look at each
line of this table before the first node:

| What | What stops | Are you concerned? |
| --- | --- | --- |
| [A `--connection` file others can open](#connection-files-others-can-open-are-refused) | The node, or that app of a node file, does not start | You use `--connection` files, or `[dev] connections`. **Secrets of Kubernetes and Docker Swarm are concerned by default** |
| [Outbound HTTP to the node's own addresses](#outbound-http-to-the-nodes-own-addresses) | The app's request fails | An app calls a service on the machine it runs on, by a public address |
| [A table named `_wasmkeep`](#a-table-named-_wasmkeep) | An actor may not start | An app of yours made such a table |
| [SQL that runs long](#sql-that-runs-long) | The statement fails with `quota-exceeded` | An event uses more than 2 s of SQL |
| [`actor restore`](#actor-restore) | The command refuses, or waits longer | You restore single actors, by hand or in a script |
| [Aborting a restore in place](#aborting-a-restore-in-place) | With an older command, the app loses its files | You use `backup restore --in-place` and the app has files |

## The order

1. **Check the floor**, the oldest version allowed to serve the app, with the
   0.17.6 command:

   ```bash
   wasmkeep cluster upgrade status --bucket s3://BUCKET/PREFIX
   ```

   Each app must say `floor: 0.17` and `state: one version`. If the floor is
   lower, run `wasmkeep cluster upgrade finalize` with the 0.17.6 command first:
   a 0.18 node does not start on such an app, and says so in its log.
2. **Go through the table above, and change what it asks for while every node still
   runs 0.17.** 0.17 accepts all of it: the file modes, `--allow-outbound`, and a
   deploy without the table.
3. **Make a backup** ([back up and restore](backup-and-restore.md)).
4. **Move one node at a time.** For each:

   ```bash
   wasmkeep cluster drain node-b --bucket s3://BUCKET/PREFIX
   wasmkeep cluster status --bucket s3://BUCKET/PREFIX     # until node-b is `drained`
   # stop node-b cleanly, install the latest 0.18
   wasmkeep cluster undrain node-b --bucket s3://BUCKET/PREFIX
   # start node-b
   ```

   Then [check every app of the node](#check-each-app-of-a-node-file) before the next.
   A node of 0.17 may never say `drained` if one of its actors always has 30 s
   or more of events waiting. Send that actor less, or stop the node cleanly:
   [what that costs](../cluster-operations.md#draining-a-node).
5. **Finalize** when every node runs 0.18 and you will not go back:

   ```bash
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX         # says what it would do
   wasmkeep cluster upgrade finalize --bucket s3://BUCKET/PREFIX --yes
   ```

   It raises the floor to 0.18, **for good**. It turns nothing on in 0.18.0, so
   there is no hurry; the next minor version needs it.

Or stop every node, upgrade them all and start them
([the steps](../cluster-upgrades.md#with-every-node-stopped)). The app then
answers nothing in between.

## While both versions run

As always, an actor runs on one node at a time, and a write acknowledged on
one version is there on the other: they read and write the same formats. Deploys,
secrets, drains and backups work from either command. What differs:

- **Each node applies the rules of its own version.** So a request to the node's own
  address, or a long SQL statement, can pass on one node and fail on another.
- **Restore no single actor.** The 0.18 command refuses while a node of the app,
  a stopped one included, is older. The 0.17 command still gets it done by a 0.17
  node; if a 0.18 node holds the actor, the request waits until every node runs
  0.18, for 50 minutes at most. The 0.17 command does not check for a sharded map.
- **A call to or from a 0.17 node carries no
  [incarnation](../concepts.md#incarnations).** It means "not known".

## Going back

**Before the finalize**, a node goes back to 0.17.6 with the same steps: drain, stop,
install, undrain, start. Undo first what 0.17 does not accept: a
[`--secrets-key` file of root's](#a-secrets-key-mounted-by-kubernetes) that its
group can read. If a restore in place was begun with 0.18, finish it with 0.18;
do not abort it with 0.17.

**After the finalize**, a node of 0.17 stops at its start, and its log names the
floor. Going back is not supported. Do not delete or lower the floor.

## Connection files others can open are refused

**A node that fails this check does not start.** 0.18
refuses a `--connection` file, or a `[dev] connections` file of
`wasmkeep dev`, that other users can open, as `--env` files have been since
0.8. **Kubernetes and Docker Swarm mount a secret that way by default.**
With several apps in a [node file](../reference/node-file.md), the app whose
file fails does not start, and the others are served: **the node looks
healthy with that app missing**
([check each app](#check-each-app-of-a-node-file)).

To find out, on every node:

- if it runs 0.17.5 or 0.17.6, search its log since its last start. The line names
  the file and the fix, which 0.17.6 words for mounted secrets too:

  ```bash
  journalctl -u wasmkeep | grep '0.18 will refuse it'
  ```

- **0.17.4 and older say nothing.** Look at the mode and owner of each file:

  ```bash
  stat -L -c '%a %U:%G %n' FILE
  ```

  It must be `600` or `400` and the
  server's user's, or `640` or `440` and another user's (root's), with the
  server's group.
  The image has no shell: look at the pod's or the service's definition
  instead. No `defaultMode` in Kubernetes, or no `mode` in Swarm, is refused.

For a file on the machine: `chmod 600 FILE` if the server's user owns it,
else `chown root:GROUP FILE && chmod 640 FILE`, with the server's group. For
Kubernetes, in the pod's spec (65532 is the image's user and group):

```yaml
spec:
  securityContext:
    fsGroup: 65532          # or the server cannot open the files
  volumes:
    - name: connections
      secret:
        secretName: wasmkeep-connections
        defaultMode: 0440
```

Swarm takes `gid: "65532"` and `mode: 0440` on the service's secret. The
whole of both, Compose and systemd are in
[secret files in a container](where-to-run.md#secret-files-in-a-container).

`wasmkeep dev` stops at a `[dev] connections` file made with the usual umask
(`0644`): `chmod 600 .connections.local`, or the name your project gives it.

A file given to `backup --to-env`, `--from-env` or `actor restore --from-env`
is only warned about, and may be 1 MiB at most.

### Check each app of a node file

`/_wasmkeep/ready` answers for the app of the hostname it is asked with: 503 for
the app that did not start, 200 for the others; `/_wasmkeep/health` answers 200.
The metrics page of a 0.18 node tells about all of them at once, those without a
hostname included. After each node, before the next:

```bash
curl -s http://10.0.0.11:9100/metrics | grep -E '^wasmkeep_(app_up|ready)[{ ]'
```

Go on when every line ends in ` 1`:

```text
wasmkeep_app_up{tenant="acme",app="shop"} 1
wasmkeep_app_up{tenant="acme",app="blog"} 1
wasmkeep_ready 1
```

`wasmkeep_app_up` at 0 is an app that does not run, which `wasmkeep_ready`
does not show. The node's log says why, at each try: `the app's runtime did
not start`. The node tries again by itself, at most a minute apart, so once
the file is right it needs no restart. Without a metrics listener, ask
`/_wasmkeep/ready` with a hostname of each app:

```bash
for host in shop.example.com blog.example.com; do
  curl -s -o /dev/null -w "$host %{http_code}\n" -H "Host: $host" \
    http://10.0.0.11:8080/_wasmkeep/ready          # 200 for each
done
```

## Outbound HTTP to the node's own addresses

**An app that calls a service on its own node's machine, by a public address, needs
`--allow-outbound` for it.** Up to 0.17 such a call passed; 0.18
refuses it, since that traffic passes no firewall in front of the machine
([security](../security.md)). The usual cases:

- the app's own public URL, when its name resolves to the node's machine (a
  reverse proxy on the same machine). Through a proxy, a load balancer or a
  CDN elsewhere, nothing changes;
- another site or API served by the same machine;
- a link to a [file](../files.md) of the app, or a presigned one to a
  bucket on the same machine, that a guest fetches itself.

Calls between actors (`actors.call`) and the node's own use of its bucket
are not concerned. Connections to databases and brokers keep their own
list, `--allow-connection`.

**To find out**, on each node, ask where each name that your apps call leads. In a
container, ask from the container's network:

```bash
for host in shop.example.com api.example.com; do
  getent ahosts "$host" | awk '{print $1}' | sort -u | xargs -n1 ip route get
done
```

A line that begins with `local` is the machine's own address: give that address
to `--allow-outbound`, or to the app's `allow-outbound` in a node file. The IP
addresses in the node's own settings, such as `--advertise`, count as its own too.
0.17 does not log these calls, so the names come from your code and configuration.

0.17 accepts `--allow-outbound` with such a value, where it
changes nothing for a public address, so set it before the upgrade.
A name with an IPv4 and an IPv6 address of the node's needs both allowed, one
value each: with one alone, the request goes to that one only, and fails if
nothing answers there.

In the app, a request to a **name** that resolves only to the node's own
addresses fails as a name that does not resolve does (a DNS error), and one
to an address with `destination-ip-prohibited`. So look for the cause in
the node's log: the first refusal for each app and address is a warning,
with the name or address asked for and the value to add:

```text
outbound HTTP to "shop.example.com" refused: 203.0.113.10 is this node's own address; to let this app's guests reach every service on it, start the node with --allow-outbound 203.0.113.10 (in a node file, the app's allow-outbound = ["203.0.113.10"])
```

The value opens every service on that address, on any port HTTP may use:
prefer `actors.call` for the app's own actors, and close the other services
with a firewall on the machine or by binding them to `127.0.0.1`.

In a cluster, each node refuses its own addresses only: give each node its
own, or all of them to every node.

## A table named `_wasmkeep`

The name `_wasmkeep` is reserved from 0.18, as names starting with
`_wasmkeep_` are. If an actor of yours has a table so named, it opens as
before and its rows can be read and written, but three statements that name
it are refused with `not-allowed`: `CREATE TABLE IF NOT EXISTS _wasmkeep`,
`ALTER TABLE _wasmkeep RENAME TO ...` and
`ALTER TABLE _wasmkeep RENAME COLUMN ...`. The first is often in `on-init`,
where a refusal keeps the actor from starting.

**To find out**, search your apps' sources:

```bash
grep -rnwi _wasmkeep src/
```

Or ask the bucket, for each class. This reads the history of every actor of the
class, so it takes a while on a large one:

```bash
wasmkeep actor list acme/shop cart --bucket s3://BUCKET/PREFIX | while read -r name; do
  wasmkeep actor sql acme/shop "cart/$name" 'SELECT count(*) FROM _wasmkeep' \
    --bucket s3://BUCKET/PREFIX </dev/null >/dev/null 2>&1 && echo "cart/$name"
done
```

It prints the actors that have the table.

**Copy it to a table of another name, in a deploy before the upgrade.** Do not use
`ALTER TABLE ... RENAME TO`: an actor that sleeps through the upgrade runs your
migration on 0.18 only, which refuses it. These statements work on both versions.
Run them where the old table is there, and declare the new one as the old one was,
since `CREATE TABLE ... AS SELECT` keeps no key, default or index:

```sql
CREATE TABLE mine (id INTEGER PRIMARY KEY, value TEXT);  -- your columns
INSERT INTO mine SELECT * FROM _wasmkeep;
DROP TABLE _wasmkeep;
```

## SQL that runs long

The limits did not change: 2 s of SQL CPU for each event (`--sql-cpu-budget-ms`)
and the event's 30 s. They are now looked at more often. **A statement that ran past them
unnoticed and ended on 0.17 can now fail** with `quota-exceeded`. And when an event is cut, its
running statement stops with it, where it ran on before.

**To find out**, ask each 0.17 node's metrics page for the events that took more than a
second, by class. An event that took less cannot have passed the limit:

```bash
curl -s http://10.0.0.11:9100/metrics \
  | grep -E '^wasmkeep_event_duration_seconds_bucket.*le="(1|\+Inf)"' \
  | awk 'index($1, "le=\"1\"") { under = $2; next } $2 > under { print $1, $2 - under }'
```

It counts since the node started. A class it names is not always concerned: the time
can be a wait, for an outbound request for instance. For one that is, use an index or
do less in one event, or raise `--sql-cpu-budget-ms` on every node, which 0.17 takes
too.

The computation of a single row, and a sort before its end, are stopped by neither
limit, as before ([current limits](../limitations.md)).

## `actor restore`

**No single actor can be restored until every node of the app runs 0.18.** The command
names a node that does not. A stopped node counts until its lease is gone:
start it on 0.18, or remove it once it has been stopped for 41 seconds:

```bash
wasmkeep cluster upgrade status --bucket s3://BUCKET/PREFIX    # every node, stopped ones too
wasmkeep cluster forget node-c --bucket s3://BUCKET/PREFIX
```

Just after the upgrade, or a start of the actor's node, a restore first waits up to
about 45 seconds and says so. The command now waits 120 seconds for its outcome, not
60: give a script that stops it earlier more time, or `--wait`.

**A shard, the keeper or the directory of a sharded map is refused** unless the map is
held in the deployed configuration, for 30 seconds or more, and the moment is 30
seconds or more from a split or a merge. The refusal gives the steps. This class
of an app has a map if the command below prints a shard, with MAP the name your code gives the
map:

```bash
wasmkeep actor list acme/shop kv --map MAP --bucket s3://BUCKET/PREFIX
```

If you have a map, read [hold, then
`check`](backup-and-restore.md#a-sharded-key-value-store-hold-then-check) before
you need it. **The shards themselves behave as in 0.17:** without that order, a
restore can lose acknowledged writes, in either version.

## Aborting a restore in place

From 0.6.0 to 0.17.6, `backup restore --abort` of a restore begun with `--in-place`
gives the app back without its [files](../files.md), and its nodes delete them within
about an hour. 0.18.0 gives them back. **Abort with the 0.18 command only,** also on
the machine that runs your backups: an older one loses the files even if 0.18
began the restore. 0.18.0 refuses to abort a restore that an older version began if
files would be lost: finish it, then restore its undo run
([recovery by phase](backup-and-restore.md#recovery-by-phase)).

To find out whether a restore is under way, look for its journal; no output means none:

```bash
aws s3 ls s3://BUCKET/PREFIX/apps/acme/shop/restoring
```

## After the upgrade

- **Run `wasmkeep backup verify` again on an archive you count on.** Until 0.17 it did
  not read the files' content. It now downloads every file, which costs time and
  the bucket's egress at each scheduled run; `--skip-file-bodies` leaves them out
  ([files and assets](backup-and-restore.md#files-and-assets)).
- **Leave `backup restore` 200 MiB more scratch space than before** (`TMPDIR`)
  ([how long a restore takes](backup-and-restore.md#how-long-a-restore-takes)).
- **Credentials that may read only an app's history** now give a warning on stderr with
  `actor export`, `actor sql` and `feed`: these commands also look under
  `formats/TENANT/APP/state-keys/`, where 0.18.0 writes nothing. The app is read as
  before. Allow GET and LIST there to end the warning.
- **Add the alert `WasmKeepAppDown`** from
  [`alerts.yml`](../../deploy/prometheus/alerts.yml), if a node serves several apps.

### A secrets key mounted by Kubernetes

0.18 accepts a `--secrets-key` file owned by root that its group can only
read (`0440`, `0640`), which is how Kubernetes gives one to a server that is
not root ([secret files in a container](where-to-run.md#secret-files-in-a-container)).
A key that works today needs no change. **Change its owner or mode only once
every node runs 0.18 and you will not go back:** 0.17 refuses such a file
and does not start.
