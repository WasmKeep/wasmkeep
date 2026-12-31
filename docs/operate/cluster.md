# How a cluster works

What the nodes of a cluster share, how they agree on who runs an actor, and the
few settings you have to choose.

| You want to | Read |
| --- | --- |
| Build a cluster | [Three nodes](../deploy/three-nodes.md), or [try one on your machine](../deploy/one-node-to-three.md) |
| Know what callers see when a node dies | [When a server dies](failover-and-scaling.md) |
| Check, drain, move, delete or repair | [Checking and repairing a cluster](cluster-operations.md) |
| Deploy a version of your app | [Deploying](../deploy/deploying.md) |
| Upgrade the `wasmkeep` program | [Upgrading WasmKeep](upgrading.md) |

> **Alpha.** Failover is tested in simulations and on Cloudflare R2 and
> OVHcloud Object Storage, with nodes killed under load and no acknowledged
> durable write lost
> ([measured](../about/benchmarks.md#three-nodes-against-a-real-bucket)).
> It has not run under heavy production traffic, nor on AWS S3. Keep
> [backups](backup-and-restore.md), try a restore once, and read the
> [current limits](../reference/limitations.md).

## How it works

The nodes share one S3-compatible bucket. There is no leader, no quorum and
nothing else to run.

1. **Each node has a lease.** It is the object `nodes/<id>` in the bucket, also
   called the node's heartbeat. The node writes it every 2 s. A node runs actors
   only while its lease is valid: 8 s after its last write.
2. **Each actor has an ownership record.** It names the node that runs the
   actor. A node writes it when it takes the actor and when it gives the actor
   up. So one node at a time runs an actor.
3. **Any node takes any request.** If another node runs the actor, the request
   is forwarded to it, once. The answer names the node that ran it in
   `x-wasmkeep-node`.
4. **An actor that nobody holds starts where its request arrives**, or on a
   [clearly lighter node](failover-and-scaling.md#placement-at-wake-up).
5. **Its data follows it.** The owner uploads every write to the bucket. The
   next owner rebuilds the database from there ([replication](#replication)).
6. **A node that stops cleanly** gives its actors up. They start on another node
   at once.
7. **A node that dies** is *fenced* by another node: that node marks the lease
   as ended. This happens once the lease was not written for 15 s. The dead
   node's actors are then free, mostly 15 to about 16 s after its last write.

| Time | Default |
| --- | --- |
| A node writes its lease | Every 2 s |
| A node stops acting without a successful write | After 8 s |
| A node reads the leases of the others | Every 3 s |
| A silent node leaves the others' view | After 10 s |
| Its actors are free | After 15 to about 16 s |
| Clocks of two nodes may differ by | 1 s |

**Keep the clocks in sync** on every node, and on the machine you run commands
from. The bucket must refuse conditional writes that do not match, and its
listings must show the latest writes. [`cluster diagnose`](../deploy/buckets.md)
checks a bucket for that. Each node also tests conditional writes at start, and
stops if they do not work.

**A slow bucket makes healthy nodes look dead.** A node gives up a read of
another node's lease after 2.67 s, and a write of its own after 2 s. If they
keep taking longer, requests get `503`. If a node cannot write its lease for 8
s, it closes its WebSockets and lets go of its actors. It takes them again when
the bucket answers. Watch `wasmkeep_heartbeat_read_milliseconds` and
`wasmkeep_node_lease_write_milliseconds` ([metrics](monitoring.md#metrics)).

**Never delete an object under `nodes/` by hand.** The actors of that node then
stay held, and a running node with that id stops. Use
[`cluster fence` or `cluster forget`](cluster-operations.md#fencing-and-forgetting-a-node).

The exact rules are in
[Node leases and ownership records](../protocols/leases.md).

### WebSockets

A client may open a socket on any node. The node relays it to the actor's owner,
so everyone in a room meets in one actor.

- **A socket closes with code 1012** when its actor moves, when its node drains
  or stops, and when its node loses its lease. Clients then open it again. Make
  them wait a random time first, and longer after each failure: all sockets of a
  node can close at once.
- **A room that sleeps with open sockets stays on its node** until the last
  socket closes. If that node dies, the room is free like any other actor.
- **`on-websocket-close` does not run** when the node lost the actor. Rebuild a
  list of who is in a room from `connections()`.
- A client that does not answer a close within 5 s is dropped.
- A front can hand a socket to a room, an `internal` one too
  ([ADR 0027](../adr/0027-sockets-through-the-front.md)).

## Replication

- **After each event** the owner uploads what the event wrote. Every 64 uploads
  it adds a snapshot of the whole database.
- **A plain write can be lost** if the node dies before the upload ends. A
  durable write (`exec-durable`) returns once the bucket has it, and survives
  the node. In a `peer-held` or `gated` class it can return earlier: see
  [What saved means](../build/what-saved-means.md).
- **The bucket is the durable copy.** The local file is not synced to disk for
  each write. Start a node again on the same bucket and prefix: after a crash
  its local files may lack writes that the bucket has.
- **A delete is replicated too.** `storage.delete-self` can be lost like a plain
  write. `storage.delete-self-durable` returns once the bucket has it.
- **Alarms are listed in the bucket**, so one still fires when its node died
  ([how late](failover-and-scaling.md#alarms)).

### When the bucket is slow

| What | Limit | Then |
| --- | --- | --- |
| Upload of a write | 3 attempts, 20 s in all plus 1 s per megabyte | The node gives the actor up. The next request restores it from the bucket. |
| One request to the bucket | 30 s, whatever the size | An object that needs longer cannot be uploaded |
| A periodic snapshot | 10 s, one attempt; 6 s under a megabyte | No write is lost. It is tried again later. A database that never fits in 10 s gets no snapshot, and a restore replays every write since the last one. |
| A restore | 30 s, plus 1 s per megabyte and 1 s per 8 files | `503` with `Retry-After`. Nothing local is changed. |

A node restores several actors at once, with 32 reads and 256 MiB in flight at
most. After a node with many large actors dies, a caller can wait longer for its
turn. A history that cannot be restored without losing data answers `500`.

Watch `wasmkeep_snapshot_upload_failures_total` and
`wasmkeep_restore_failures_total` ([metrics](../reference/metrics.md)).

## Flags

The flags of `wasmkeep serve` that matter in a cluster. The
[command line reference](../reference/cli.md#wasmkeep-serve) has all of them,
and the [node file](../reference/node-file.md) the same settings as a file.
Credentials, region and endpoint of the bucket come from the `AWS_*` environment
variables.

**Every node needs these:**

| Flag | Meaning |
| --- | --- |
| `--node-id` | Its [own id](#give-every-node-its-own-id), of `[a-z0-9-]` |
| `--bucket` | `s3://BUCKET[/PREFIX]`. Two clusters can share a bucket under two prefixes. |
| `--advertise` | The URL at which other nodes reach this one |
| `--cluster-listen`, `--cluster-advertise` | The [encrypted port between nodes](#encrypt-traffic-between-nodes), and its `https://` URL |

**These have a default that suits most clusters:**

| Flag | Default | Meaning |
| --- | --- | --- |
| `--cluster-plaintext` | `refuse` | `accept` allows plain HTTP between nodes |
| `--failover-wait-secs` | 25 | How long a [request waits](failover-and-scaling.md#requests-that-wait-for-the-takeover) for an actor whose node died. 0 turns it off. Your load balancer's timeout must be longer. |
| `--history-retention-secs` | 3600 | How long [old history](#history-in-the-bucket) stays in the bucket. 0 is allowed. |
| `--ended-record-age-secs` | 86400 | How long the record of a deleted actor stays; 7200 at least |
| `--local-copy-retention-secs` | 604800 | How long [unused local copies](#unused-local-copies) stay; 3600 at least, or `never` |
| `--no-placement`, `--no-rebalance`, `--rebalance-by-load` | placement on, by load off | [Where actors run](failover-and-scaling.md#placement-at-wake-up) |
| `--no-idle-compaction`, `--no-idle-sweep` | both run | Do not [compact the history](#history-in-the-bucket) of actors at rest, or skip only the sweep for those that were missed |
| `--no-lease-removal` | removed | Keep the leases of stopped nodes. By default the live nodes remove them after a day. |
| `--no-witness` | on | Hold no writes for [other nodes](cluster-operations.md#the-witness-word) |
| `--no-alarms` | alarms fire | Fire no alarms here. For a node on a [restored copy](backup-and-restore.md#try-a-change-on-a-copy). |
| `--secrets-key`, `--no-secrets` | | The key of the [app's secrets](../deploy/deploying.md#secrets-in-the-bucket), or run without them |

Set `--no-idle-compaction`, `--no-idle-sweep` and `--no-lease-removal` on every
node of an app, or on none. One node does this work for all, and if it is off
there, nobody does it.

### Give every node its own id

**Two processes with one node id could both run the same actor.** Stop the old
process before you start a new one with its id.

A node checks its id before it takes any actor:

- **A first start, or a restart after a crash, waits about 15 s** before the
  node listens. It logs `checking that no other process runs with this node id`.
- **A restart after a clean stop does not wait**, if the node could finish all
  its requests to the bucket. Else it waits until the last lease write is 15 s
  old.
- If another process runs with that id, the new one exits with an error that
  names the other's address.
- If the old process still uses the data directory, the new one waits 5 s, then
  exits. Let the service manager start it again.
- If the bucket cannot be read, the node keeps trying and does not serve.

Give each node a data directory of its own. Do not share one between machines:
over NFS mounted with `nolock` the lock protects nothing.

### Encrypt traffic between nodes

Nodes talk to each other over mutual TLS 1.3, on a port of their own:

```bash
wasmkeep serve ... --node-id a --advertise http://10.0.0.11:8080 \
  --cluster-listen 0.0.0.0:7443 --cluster-advertise https://10.0.0.11:7443
```

There are no certificates to install. Each node makes one at start and publishes
its fingerprint in its lease. So **whoever can write to the bucket controls the
cluster** ([ADR 0011](../adr/0011-node-to-node-mtls.md)).

- **Firewall:** only the other nodes need this port. Do not open it to clients
  and do not put it behind the load balancer. Clients use `--listen`.
- A node is not ready for a few seconds after start, until the others have seen
  its fingerprint.
- The port takes 1,024 connections, fewer if the limit of open files is low.
- TLS adds about 9 to 12 µs to a forwarded request
  ([measured](../about/benchmarks.md#between-nodes-plain-http-against-mutual-tls)).

**Without a cluster port a node does not start**, unless you give
`--cluster-plaintext accept`. Then nodes also talk over plain HTTP. Calls
between actors are still signed, but nothing is encrypted and answers are not
signed. Use it only on a private network.

**To move a running cluster from plain HTTP to TLS**, in this order:

1. Restart the nodes one at a time with `--cluster-listen`,
   `--cluster-advertise` and `--cluster-plaintext accept`.
2. Run [`wasmkeep cluster status`](cluster-operations.md#checking-a-cluster).
   Every live node must show a cluster address and `pinned`, with no warning
   about plain nodes.
3. Restart them one at a time again, without `--cluster-plaintext accept`.

**In the wrong order the cluster breaks while it is mixed.** A node that refuses
plain HTTP answers `503` for the actors of a plain node, and still reports that
it is ready. To go back, add `accept` everywhere before you remove a cluster
port.

**A peer can refuse a node's certificate for a moment**, when it saw that node's
lease expire. A forwarded request then gets `503` at once. A call between actors
or a new WebSocket is tried once more, which can take 12 s.

### Several apps in one process

One process can serve several apps on the same ports. Each app keeps its own
node id, lease and state. See
[Several apps on one node](../deploy/several-apps.md) and the
[node file](../reference/node-file.md).

## History in the bucket

Every upload is an object in the bucket. The nodes delete what no restore needs,
in the background:

- **After a snapshot**, the history before it goes, once it is older than
  `--history-retention-secs` (one hour). Until then you can
  [read or restore](actor-data-access.md) an earlier state.
- **When an actor goes to sleep**, its node adds a snapshot: after 8 writes, or
  after one if the database is 256 KiB or less, and never above 64 MiB. One
  retention time later the node removes what is under it. Two objects remain.
  The snapshot and the clean-up are lost if the node stops first. A sweep every
  30 minutes finds most of these actors, and the others are cleaned after their
  next write and rest.
- **When an actor is deleted**, its history goes at once, whatever the
  retention. If that fails, some is left: [look for
  copies](delete-a-persons-data.md#2-look-for-copies). Two small objects and its
  record stay for a day (`--ended-record-age-secs`). Then the name is unknown
  again.

A node whose clock runs ahead keeps history for that much less.

Watch `wasmkeep_history_collected_total`,
`wasmkeep_history_collect_failures_total`,
`wasmkeep_idle_compactions_total{outcome}` and
`wasmkeep_records_removed_total{by}` ([metrics](../reference/metrics.md)). What
stays for longer is under
[What the bucket keeps for good](cluster-operations.md#what-the-bucket-keeps-for-good).
The rules are in [ADR 0012](../adr/0012-bucket-garbage-collection.md),
[ADR 0042](../adr/0042-compacting-an-idle-actors-history.md) and
[ADR 0054](../adr/0054-ownership-records-that-are-removed.md).

## Files on a node's disk

### Unused local copies

When an actor sleeps or moves away, its database stays on the node, so that the
next start there downloads nothing. The node removes a copy that nobody used for
seven days (`--local-copy-retention-secs`). If the disk is almost full (less
than 1 GiB free, or 5% of a smaller disk), the time falls to one hour, unless
you set `never`.

**A copy goes only if the bucket has exactly the same data.** These stay:

- the copy of an actor that another node wrote since; the next start here
  replaces it;
- a file changed after its last upload, or without its replication file;
- a file beside [a copy that a restore set aside](#copies-a-restore-set-aside);
- a file from before this node used this bucket and prefix;
- the file of an actor with a very long name, shortened with a hash.

`wasmkeep_local_copies_not_in_use_bytes` counts them all.

### Copies a restore set aside

A file `<name>.db.replaced` or `<name>.db.replaced.<n>` is an older database of
that actor, whole. A restore moved it there because it could not prove that the
bucket had all of it. No node reads it again. An actor that comes back after
more than the history retention often leaves one. They stay until the actor is
deleted or you remove them.

**Keep a copy, or move it elsewhere, if one of these is true.** It may be the
only place where some writes exist:

- you ran `wasmkeep actor accept-loss` for the actor
  ([why](cluster-operations.md#an-actor-that-waits-for-its-witness));
- the bucket was restored, rolled back or replaced since, or the node was given
  another bucket or prefix;
- the database is from before the node joined the cluster, or something other
  than WasmKeep changed it;
- the actor misses data that it should have.

**Otherwise you do not need it.** To make sure, open the copy with
`sqlite3 -readonly` and compare a table that only grows with what
[`wasmkeep actor sql`](../reference/cli.md#wasmkeep-actor-sql) shows. If the
copy has no `-wal` file, look at the copy with the next number too: the first
can lack the latest writes.

Count the copies on a node (`wasmkeep_local_copies` and
`wasmkeep_local_copies_bytes` say the same):

```bash
find "$DATA_DIR/state" -type f -regextype posix-extended \
  -regex '.*\.db\.replaced(\.[0-9]+)?(-wal|-shm)?' -printf '%s\n' |
  awk '{ n++; b += $1 } END { print n+0, "files,", b+0, "bytes" }'
```

Delete those set aside more than 30 days ago. Leave out `-delete` to look first.
This is safe while the node runs. Do not use a plain `*.db.replaced*`: it could
match the live database of an actor with such a name.

```bash
find "$DATA_DIR/state" -type f -regextype posix-extended \
  -regex '.*\.db\.replaced(\.[0-9]+)?(-wal|-shm)?' -ctime +30 -print -delete
```

### Data written without a cluster

**It does not join a cluster.** If you served an app without `--node-id`, its
data is in no bucket. A start with `--node-id` on that data directory is
refused, names the directory and changes nothing. You can:

- go on without the cluster;
- give the node another `--data-dir`: the app then begins with what the bucket
  has ([start with a bucket](../deploy/single-node.md#5-start-with-a-bucket));
- if a cluster's node ran once without its cluster, move the directory that the
  message names out of the data directory. The node restores its actors from the
  bucket, without what it wrote alone.

## What an idle cluster asks of the bucket

Requests each process sends with nothing to do: three processes, one finalized
app, no actors, default settings. What it costs is on
[What it costs to run](../deploy/cost.md).

| What | Per second |
| --- | --- |
| Its own lease | 0.500 PUT |
| The leases of all nodes | 1.100 GET, 0.033 LIST |
| Requests of an operator: drain, move, delete, restore | 0.333 GET, 0.067 LIST |
| The app's change marker, and what it stands for | 0.433 GET |
| File usage | 0.017 GET |
| The alarm index | 0.017 LIST |
| **Total** | **1.883 GET, 0.500 PUT, 0.117 LIST** |

The node with the lowest id adds 0.067 LIST/s to remove old leases and 0.017
LIST/s to sweep files. An app with work adds 0.0033 PUT/s per node for its
[saved usage](monitoring.md#saved-app-usage). Small passes every half hour, hour
and day are left out.

**With more nodes, the reads of the leases grow fastest**: 0.367 GET/s for each
pair. That is 3.3 GET/s for three nodes together, 13 for six and 30 for nine.
Old objects under `nodes/` cost reads too, until they are removed.

**With more apps**, for A apps on each of N processes, each process sends per
second:

- GET: N × A / 3 + N × A / 30 + (A + 1) / 3 + 7 × A / 60
- PUT: A / 2
- LIST: 1 / 30 + 1 / 60 + 4 × A / 60

| Apps, on three processes | GET | PUT | LIST | All |
| --- | --- | --- | --- | --- |
| 1 | 1.88 | 0.50 | 0.12 | 2.50 |
| 2 | 3.43 | 1.00 | 0.18 | 4.62 |
| 5 | 8.08 | 2.50 | 0.38 | 10.97 |
| 10 | 15.83 | 5.00 | 0.72 | 21.55 |

A [script](../../bench/idle-requests.py) checks this model against every request
on the wire
([latest run](../../bench/results/2026-12-29-7213284c-dirty-idle-requests/README.md)).
See your own numbers in `wasmkeep_bucket_requests_total`.

## Upgrading WasmKeep

Follow [Upgrading WasmKeep](upgrading.md). In short: upgrade one minor version
at a time, one node at a time. From further back, stop every node first. Then
finalize.
