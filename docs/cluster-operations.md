# Checking and operating a cluster

The commands an operator runs against a running cluster: checking it,
verifying its bucket, draining a node, moving or deleting an actor,
deleting an app. Part of [Running a cluster](cluster.md). For a
walk-through, see
[An upgrade, a verify and a trace](deploy/operating.md).

## Checking a cluster

`wasmkeep cluster status` reads the bucket alone, so it works from any
machine with read access to the bucket, whether or not any node answers:

```bash
wasmkeep cluster status --bucket s3://wasmkeep-demo
wasmkeep cluster status --bucket s3://wasmkeep-demo --json   # for scripts
```

An example, from an older version: a node of today announces more words, and a
line for each app gives its [upgrade
floor](cluster-upgrades.md#versions-the-upgrade-floor-and-finalize).

```text
Cluster s3://wasmkeep-demo (live: heartbeat within 10.0s)

NODE  LIVE  AGE    STATE    ACTORS  SOCKETS  EV/MIN  FRONT/MIN  FILL   AWAY  VERSION  APP        ADDRESS        CLUSTER ADDRESS  TLS     WORDS
a     yes   979ms  serving  12      3        840     310        1.2%   0     0.10.0   acme/shop  http://a:8080  https://a:7443   pinned  take front handoff ends flush rate_limits restore actor-restore recorded-head place
b     yes   2.2s   serving  4       0        95      288        -      2     0.10.0   acme/shop  http://b:8080  -                plain   take front handoff ends flush rate_limits restore actor-restore recorded-head
c     no    14m    -        -       -        -       -          -      -     0.10.0   acme/shop  http://c:8080  https://c:7443   pinned  take front handoff ends flush rate_limits restore actor-restore recorded-head

APP        DEPLOYED VERSION  SEQ  ACTORS  FRONT  FORMAT  REBALANCE
acme/shop  9cf4de9152d8dd29  1    16      yes    3       rebalancing

2 of 3 nodes live; TLS: 1 with a cluster listener, 1 plain; version: 0.10.0
warning: mixed plain and TLS nodes: b still plain while a use the cluster listener; give every node a cluster listener, then drop --cluster-plaintext accept (ADR 0011)
```

- **Nodes** come from their heartbeats (`nodes/<id>`): the WasmKeep version
  each runs, the capability words it announces of those that not every node
  does (`WORDS`, `words` in `--json`: `witness`, `place`, `load-moves`,
  `wasi3`, `traces`, `sealed-state`: a setting, a missing cluster listener or a
  missing key withholds them), the app it serves, its advertised and cluster addresses, and
  whether it publishes a TLS pin. **State** is whether it takes actors:
  `serving`, or, while it is drained ([ADR 0014](adr/0014-draining-a-node-and-moving-an-actor.md)),
  `draining`, `drained` (no actors or WebSockets left) or `stuck` (actors
  or WebSockets left and no node of the same app to hand them to). A node
  that got its stop signal says `draining` too until it stops: it takes
  no actor from then on, and hands nothing over (its stop releases what it
  holds); `-` for a node not live (fenced, released or stale:
  it serves nothing, whatever its last heartbeat said; `state` is `null`
  in `--json`). A node is **live** if its heartbeat was
  written within 10 s (three heartbeats plus the allowed clock skew), the
  rule the nodes themselves use with the default settings. Ages are
  measured on the clock of the machine running the command, so keep it in
  sync too. A heartbeat written `fenced` (a peer took its lease) or
  `released` (a clean stop) is shown as `no (fenced)` or `no (released)`
  whatever its age, and as `lease` in `--json`. A stopped or crashed node
  stays listed, not live, until its heartbeat object is removed from the
  bucket.
- **Load** is what each live node says with every heartbeat: **actors**
  resident in memory, open **WebSockets** (`SOCKETS`), **events per
  minute** (`EV/MIN`: actor events) and **front requests per minute**
  (`FRONT/MIN`, [ADR 0023](adr/0023-the-front.md)) over the last minute
  or more, each `-` for its first minute. A node that only answers
  through the front shows its traffic under `FRONT/MIN`, and `EV/MIN`
  counts only what reaches its actors. It is read as each heartbeat is written, with the state of the
  same moment, so it lags what the node runs by at most one heartbeat
  period (3 s by default): an actor a node just took over shows at its
  next heartbeat. A node that crashed keeps showing its last load until
  its heartbeat is older than the horizon. **FILL** is its app's
  resident fill: actors over actors plus `actor_room`, how many more
  residents the app could have there now (its `max-resident`, its
  `min-resident` floor and the process's limit counted). [Placement at wake-up](cluster.md#how-it-works) reads the rooms
  of a heartbeat first seen less than three periods ago, to choose a
  candidate, never to decide who holds an actor.
  A node not live shows `-` (a fenced or released heartbeat keeps the
  last load it wrote, which no longer holds). In `--json`: `actors`, `sockets`,
  `events_per_min`, `front_per_min`, `actor_room`, `socket_room` and
  `fill` (thousandths), `null` when unknown. Events and
  front requests are counted per process, so nodes sharing one process
  (tests) share one count. **AWAY** is how many spread actors (a big
  room's edges) the node holds whose home is another node
  ([edges return home](adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#amendment-2026-11-26-edges-return-home)), `misplaced`
  in `--json`.
- **Apps** come from `apps/<tenant>/<app>/current`: the deployed version and
  its `seq`, and **front** (`yes` or `no`) from that version's manifest:
  whether the app has a front (`-` when the manifest cannot be read;
  `front`, `true`, `false` or `null`, in `--json`). **Actors** is the sum over the app's live nodes that say
  their load (`-` if none does; `actors` in `--json`): while some of its
  live nodes do not say it (a node just started),
  the sum leaves them out. Which version each node has picked up is not
  in the bucket (nodes follow within a few seconds). **Rebalance** says
  whether the app's spread actors are on their homes: `balanced` when
  every live node shows `AWAY` 0, `rebalancing` while one does not, or
  `paused` with why (a node that drains or is not serving, a node
  stopped less than ten minutes ago and not live again, or `mixed
  versions` during an upgrade between minor versions); `-` when no live
  node publishes the count. In `--json`: `rebalance` and
  `rebalance_paused`. A node started with `--no-rebalance` publishes no
  count (`AWAY` `-`), so it never reads `rebalancing`. The drain it names
  is read from the nodes' heartbeats (`STATE`), which follow a `cluster
  drain` within a heartbeat period: right after one, the word can still
  say `balanced`.
- **Warnings**: no live node; live nodes still plain while others use the
  cluster listener (the state [ADR 0011](adr/0011-node-to-node-mtls.md)
  says not to stay in, and not to refuse plain HTTP from); live nodes on
  different WasmKeep versions (see [Upgrading WasmKeep](cluster-upgrades.md#upgrading-wasmkeep));
  a draining node that is stuck; a node lease dated ahead of this clock by
  more than the allowed skew (`ahead_ms` in `--json`). Such a lease never
  goes stale, so no node fences it and the actors it holds stay held until
  that date: fix the clock that is wrong (that node's, or this machine's
  if it is behind). `wasmkeep cluster fence` stops the node, but the fence
  keeps the date, so its actors free 15 s after it; a fenced or released
  node whose date is still ahead is warned about too, until then. The
  nodes log the same, at most once a minute.
- The exit code is 1 when no node is live (an empty prefix included), 0
  otherwise, warnings or not; a bucket it cannot read is an error.

To check the bucket itself rather than the nodes, `wasmkeep cluster
diagnose --bucket s3://wasmkeep-demo` runs WasmKeep's bucket conformance
checks under a scratch prefix and prints a verdict: required behaviour
observed by these checks (exit 0), not safe (1), or no verdict (2). See [Buckets](deploy/buckets.md).

Both `cluster status` and `cluster verify` ignore `usage/`. It can name
an app that no longer exists. Read it with [`app usage`](monitoring.md#saved-app-usage).

### Verifying a bucket

`wasmkeep cluster verify` checks that what the bucket holds is whole:
every actor can be restored from it, and the records around the actors
read. It only reads. No write is ever sent, so read access is enough,
and it is safe on a running cluster.

```bash
wasmkeep cluster verify --bucket s3://wasmkeep-demo
wasmkeep cluster verify --bucket s3://wasmkeep-demo --deep           # read every history object too
wasmkeep cluster verify --bucket s3://wasmkeep-demo --app acme/shop  # one app
wasmkeep cluster verify --bucket s3://wasmkeep-demo --app acme/shop --actor room/lobby --deep
wasmkeep cluster verify --bucket s3://wasmkeep-demo --sample 100 --deep
wasmkeep cluster verify --bucket s3://wasmkeep-demo --json           # for scripts
```

With `--app acme/shop --deep`, on the small bucket of the test suite
(in memory, hence the time; an old run: an app of today shows a higher floor and no
lease markers):

```text
Verifying s3://wasmkeep-demo, bodies read
app acme/shop: deployed 7d551a82e742945e (deploy 2), recorded-head format, floor 0.8
  actors: 4 with history, 4 restorable (34 objects, 17 KiB); 4 ownership records, 4 read; 4 read whole
  alarms: 2 entries; lease markers left: 4
nodes: 3 leases
Read 18 objects (400 KiB) and listed 47 keys in 38 requests, 0.0 s.
The bucket is whole.
```

It is a third command beside two that sound alike:

| Command | What it checks | Writes |
| --- | --- | --- |
| `cluster verify` | What the cluster's bucket holds now: deploys, histories, records | Never |
| `cluster diagnose` | What the bucket's API does (conditional writes, listings, clocks), on scratch objects | Under `diagnose/`, deleted afterwards |
| `backup verify` | A backup's own contents, in the backup's bucket ([online archives](deploy/backup-and-restore.md#online-archives)) | A verification mark in the backup |

What it checks:

- **Per app.** `current` parses, the current version's manifest parses,
  and each component, front and configuration it names has the SHA-256
  it names. A static assets index has its digest and every content it
  names is listed with its size. The recorded-head setting and the
  upgrade floor decode. An app with state and no deploy (served with
  `--actor`) is `not deployed`, which is not a problem. A deleted app is
  not checked. An app under `backup restore` (running, or left
  unfinished) is not checked either, and that is reported as not read.
- **Per actor.** A restore plan exists: from the listing, the chain
  from the head back to a snapshot (or to transaction 1) has every
  segment, as a node's restore plans it. Each object on it is at least
  as long as a history object's header and trailer. The ownership record
  decodes. In an app that records heads
  ([the recorded-head format](cluster-upgrades.md#the-recorded-head-ownership-format)), the
  recorded head is reached by that chain, by the rule a restore uses: it
  is on the chain, or the chain's snapshot links back to it, or the
  chain holds an object of a later generation. A version 2 record in an
  app that has not enabled the format is a problem. A key under
  `actors/` that is no actor's history object (a directory marker from a
  sync tool, a stray file) is a problem too: `backup create` and `feed`
  stop at one.
- **Alarms.** Each entry of the alarm index names an actor that has
  history or an ownership record.
- **Files.** The count of stored files and each sweep record of a deleted
  actor's files decode, and a sweep record names the actor its key names.
  Files are listed and counted by epoch. The count the cluster publishes
  lags by up to an hour, so a difference is shown and is not a problem.
- **Nodes.** Each node lease decodes. Anything else under `nodes/` is a
  problem, but for the mark of a `wasmkeep cluster forget` (below).
- **Lease markers and the generation floor.** The per-actor markers
  left under `leases/` are counted, never read or deleted
  ([removing them](#removing-the-per-actor-lease-markers)). The app's
  generation floor (`state/<tenant>/<app>/generation-floor`, ADR 0045)
  decodes in its exact form. Markers left under a floor that says
  `markers none` are counted as redundant, not as a problem: a node that
  read the floor just before the finalize may still have written one,
  and nodes ignore them.
- **An app that is encrypted in the bucket**
  ([how](deploy/encrypting-an-app.md), from 0.22). Its encrypted and its plain objects are counted, by the
  first bytes of each, which takes no key and one small read per object (not
  with `--sample` or `--actor`). Of any other app one object is looked at, the
  newest of one actor: an encrypted one means that the app's data keys are gone.
  **This misses** an app whose keys are gone and whose history is only partly
  encrypted, if that object is a plain one: with `--secrets-key` every object is
  looked at, and `--deep` reads all that a restore would. `--deep` opens encrypted
  objects with `--secrets-key FILE`, the file `serve` takes. Without the key, or with another, `--deep` reads no
  history of that app and gives no verdict (exit code 2), naming the key it
  needs. Data keys that are missing, an altered `state-keys/current`, a plain
  object in an app that takes none, or one under a data key that was retired
  are problems. Read access to `formats/<tenant>/<app>/state-keys/`
  (GET and LIST) is needed: without it a note says that this was not checked.
  From 0.19, `cluster verify` needs GET on `state/<tenant>/<app>/actors/`
  without `--deep` too: where that is denied, it ends with 2.

What it does not check:

- Secrets (`apps/<tenant>/<app>/secrets/`), the cluster secret, and the
  requests under `moves/`, `deletes/`, `restores/` and `control/` (from 0.21 also `control/asks/` during `wasmkeep map check` and `map repair`).
  A repair leaves its note under `control/map-repair/` with no active run,
  even when no maps remain held. The next repair replaces it conditionally.
- The bodies of files (`blobs/`). They are listed and counted, never
  read, with or without `--deep`: nothing in the bucket says what a
  file should hold.
- Anything below the snapshot a restore starts from. A gap in older
  history, which only `actor export --txid` or `--at` and `backup create
  --history all` read, is not reported.
- A history cut at its end. With the newest segments gone, what is left
  is still a whole chain to an older head, and it passes. It is found
  only in an app that records heads, when the actor's ownership record
  names a head the chain no longer reaches.

`--deep` also reads every object a restore would read (the snapshot and
each segment after it). It checks each file's checksum, that it is the
transaction its key names, and that each follows the one before it by
its database checksum. In an app that records heads it compares the
checksum at the recorded head. It also reads the previous versions a
deploy keeps for rollbacks and every static asset. It does not replay
the pages into a database: `wasmkeep actor export` and `backup verify`
do that. **Without `--deep`, damage inside a history object is not
found.** A missing or misnamed object, or one cut to almost nothing, is.

`--sample N` reads the ownership record (and with `--deep` the history)
of N actors of each app, chosen at random. The listing is still whole,
so every actor's chain is still checked by its key names. `--actor`
checks one actor's history and record, nothing else.

On a running cluster, nodes collect old history and replace records
while the command reads. What looks wrong is listed and read again, up
to three times, before it is reported. Before an app's problems are
reported, its `deleted` and `restoring` marks are read again: an app
deleted or put under restore meanwhile is not checked. A version 2
record is a problem only if the format setting, read again, is still
absent.

A read the bucket refuses (an error, a timeout, access denied) is not a
problem with what the bucket holds. It is sent again, three times with
a pause, and then listed apart, as `not read:` lines and `unread` in
`--json`. So is an actor with more history keys than the listing budget
holds (32 MiB of key names and ETags), which is not checked, and an app
under restore.

A `waiting:` line (`waiting` in `--json`) names an actor that
[waits for its witness](#an-actor-that-waits-for-its-witness), or will at its next
event: writes it acknowledged may be on that node and not in the bucket. The last
line then says that what the bucket holds is whole, and how many actors wait; an
actor asked for with `--actor` is not called whole. The exit code depends on the
witness:

- its node is live: the code is 3 (0 before 0.20). The actor's next request ends the
  wait, or from 0.19.1 the node itself within some minutes. Until the code is 0, keep
  the data directory of every node. The bucket does not show
  whether that node just started or fails again and again: watch
  `wasmkeep_witness_owed_oldest_seconds` for that. `waiting_live` counts these, and
  `comes_home` says of each whether its witness needs no request;
- its node is gone, or came back without its data directory: nobody serves the
  actor before you act, and the code is 1. `waiting_down` counts these;
- its lease could not be read: no verdict, 2.

An actor that a live node holds waits for nobody, and leaves the code at 0, though
the writes of its last seconds may be on two nodes only. A `note:` line and
`held_with_witness` count them. So a 0 lets you remove a data directory only once the nodes
are stopped, and for 15 s at least
([the exit codes](deploy/operating.md#2-a-cluster-verify)).

At most 20 are printed and 1,000 are in `--json`; all are
counted. With `--sample`, only the actors sampled are looked at.

A `note:` line (`notes` in `--json`) is neither: it changes neither the
verdict nor the exit code. One is for the mark a `wasmkeep
cluster forget` left at `nodes/<id>` more than 5 s ago: the command did
not finish, and no node starts under that id until it is run again. The
mark itself is not a node and not a problem.

Each problem is one line with the key it is about, and `check` and
`detail` in `--json`. For a missing segment the key is the one it would
have, with `*` for the one part its neighbours do not tell:

```text
problem: state/acme/shop/actors/room/lobby/wal/0000000000000005-0000000000000001-*.ltx: the segment of transaction 5 (generation 1) is missing from the chain to the head, and no snapshot stands in for it: state/acme/shop/actors/room/lobby/wal/0000000000000006-0000000000000001-0000000000000001.ltx is built on it (history)
```

The last lines say what the run cost: objects read and their bytes, keys
listed, requests and time. A GET is one request; a listing is one, and
one more for every 1,000 keys it returns. Without `--deep` it is about
one small GET per actor plus the listings and the current components.
`--deep` reads the restorable history of every actor once.

The exit code:

- **0**: the bucket is whole, and everything was read. Every actor can be
  restored; that is [not proof that no write is
  missing](deploy/operating.md#2-a-cluster-verify).
- **1**: a problem was found, or an actor waits for a witness that is gone
  (from 0.19), whether or not the run was complete.
- **2**: neither was found, but there is no verdict, because
  something was not read or not checked: an object the bucket refused
  to give, an actor over the listing budget, an app under restore, a
  listing the bucket refused or that stalled for 30 s, `--app` naming
  an app the prefix holds nothing of, `--actor` in a deleted app, or a
  prefix that holds no app and no node at all (a mistyped prefix is not
  a whole bucket). Also when the command could not start (a bucket URL
  it cannot read).

A run that stops early still prints what it found until then, in text
and in `--json` (`stopped`, and `stopped` in the app whose listing
failed; the other apps and the nodes are still checked). `--json` also
has `whole`, `complete`, `exit_code` and `writes_refused`, which is
always 0. At most 1,000 problems and 1,000 unread objects are printed;
all are counted.

`--deep` reads every history object on a restore's path. On a bucket
with access-based tiering (S3 Intelligent-Tiering and the like), a read
moves an object back to the frequent tier, so a deep run undoes the
tiering of that history. Objects in an archive class that needs a
restore before a GET are reported as not read.

What it keeps in memory:

- The listing of an app's history is one stream, grouped by actor, 16
  actors at once. One actor's group is at most 32 MiB of key names and
  ETags; an actor over that is not checked.
- An actor that looked wrong is listed again alone, and that listing
  has no such limit. Neither has the listing of an app's static assets
  (the contents of every version it keeps).
- With `--deep`, at most 256 MiB of history objects at once, unless one
  object alone is larger. Components are read one at a time, whole.
- 16 bytes per actor with history, up to 4 million actors per app
  (about 100 MiB). Past that, each further ownership record and alarm
  entry costs one listing request instead.

## Removing the per-actor lease markers

Up to 0.9, creating an actor wrote one small object beside its ownership
record, `state/<tenant>/<app>/leases/<class>/<name>`. No node reads or writes
them since 0.11: one object per app, its generation floor
([ADR 0045](adr/0045-the-generation-floor-of-a-restored-app.md)), took their
place. **A node refuses to start for an app whose markers were never cleaned.** An
app that a node of 0.11 or later has served has been.

The command that removes them, `wasmkeep cluster markers clean`, went with 0.15.
For an app of such an old bucket, take the `wasmkeep` of 0.14:

```bash
wasmkeep cluster markers clean --bucket s3://my-bucket --app acme/shop       # counts, writes nothing
wasmkeep cluster markers clean --bucket s3://my-bucket --app acme/shop --yes
wasmkeep cluster verify --bucket s3://my-bucket --app acme/shop              # lease markers left: 0
```

- It is refused while the app's upgrade floor is below 0.10, or a live node of
  the app is older than 0.10.
- It loses no generation that a marker alone carries (a restore before 0.10
  left such ones): it folds it into the app's generation floor first.
- When none is left, the generation floor says so (`markers none`).
- It may run with nodes live, and be interrupted and run again at any
  point. Without `--yes` it prints the counts and exits with 2.

A node says so in its log at its start, is never ready and writes no live
lease; it never cleans by itself. An app that holds nothing (new, or deployed
and never served; a front's files do not count) is given `markers none` by its
first acquisition.

## Apps from before 0.19

**This version takes an app over from 0.19 on.** An app that has actors in the
bucket or registered nodes, and whose upgrade floor is below 0.19 or was never
set, is refused by a node, by a server without a cluster and by every command
that writes to it. Nothing is written. A node file's process goes on with its
other apps, and tries that one again.

`wasmkeep cluster upgrade status` ends with every such app under the prefix,
dormant ones included, and exits with 1 while there is one (`too_old` in
`--json`). For each:

1. Start it once on 0.19 (0.19.1 or later). With a floor below 0.18 and nodes still registered, 0.19
   refuses it too: go through each minor version in turn, and finalize at each. Or, if those nodes will
   not come back, remove each released lease with `wasmkeep cluster forget ID`, then start it on 0.19; a
   fenced lease cannot be removed.
2. Run `wasmkeep cluster upgrade finalize` with that `wasmkeep`.
3. Come back to this version.

Not refused: an app that holds nothing but a deploy, whose floor the next deploy
or the first node raises; `wasmkeep app delete`, and `deploy --recreate` after it;
`cluster forget`; and `backup create`. A backup of any age restores into an
app that holds nothing, which then ends on a floor of 0.19 or later. Over an app
from before 0.19 a restore is refused: restore into another app or prefix.
A restore in place that an older version began goes on once the app's nodes are
stopped, or is called off with `--abort` while it has replaced nothing.

**A server with `--app` and no `--node-id`** keeps its data on its own disk, and
normally has nothing in the bucket. It is refused only if a cluster served the app
too. Its data is not what is old, and it needs no upgrade: the bucket's part does.
Start a node on 0.19 (0.19.1 or later) for it, with an empty data directory and `--no-alarms`,
finalize, stop that node, and start the server again as it was. The refusal has the
command.

## Fencing and forgetting a node

Two commands act on a node's lease, and both are described with the
lease itself, under [How it works](cluster.md#how-it-works):

- `wasmkeep cluster fence <node>` writes a fence over the lease of a node
  that is gone or cut off, so that its actors are free 15 s later (55 s
  when its lease object is missing and the fence is created). It is
  also what `cluster upgrade finalize` asks for when an older node's
  lease is stale without a release.
- `wasmkeep cluster forget <node>` removes the lease a node left when it
  stopped cleanly, once no ownership record names it.

Released leases do not pile up: the live nodes remove them a day
after their release, the way `cluster forget` does. A `fenced` lease goes the same
way a day after its node's last write, and a `live` lease not written
for a day is fenced first, then removed
([how it works](cluster.md#how-it-works)). `cluster forget` is
the way for an app with no live node, or with `--no-lease-removal`.

**What the removal costs.** Before it removes a lease, the removing node
reads the ownership records of every app under the prefix, as `cluster
forget` does, in a sweep spread over rounds: at most ten listing pages
of 1,000 records a round, eight reads at once, and never past the
round's 15 s, going on from where the round before stopped (a failed
request ends the round, not the sweep). A sweep of an app with a
million actors takes about 100 rounds, 25 minutes. What a record names
is kept by its `ETag`, so the next sweep reads only the records written
since: a lease that some record still names, checked again ten minutes
after the sweep ends, costs the listings and few reads. The node keeps
those judgments in memory, up to a million records (tens of
megabytes); past that, the rest are read at each sweep. A lease that
becomes due while a sweep runs waits for the next one.

## After an upgrade

When every node runs the new version, check these, in this order. The
release's upgrading page says what else applies.

- **Finalize.** `wasmkeep cluster upgrade status` shows `finalize
  pending`; run `wasmkeep cluster upgrade finalize --yes` once you will not
  go back: the next minor version needs it.
- **Leases.** Released node leases are removed by the live nodes a day
  after their release. For an app with no live node, or with
  `--no-lease-removal`, run
  `wasmkeep cluster forget <node>` ([above](#fencing-and-forgetting-a-node)).
- **Edges.** `cluster status` shows `REBALANCE` as `paused` until the
  last node runs the new version, then `rebalancing`, then `balanced`.
  The first reason that applies is shown: `<id> drains` or `<id> not
  serving` while a node is drained or starting, `<id> stopped or
  silent` for ten minutes after a node stopped (or its heartbeat went
  stale) and is not live again (`cluster forget`
  ends it for a node gone for good), and `mixed versions` once every
  node serves with two minor versions live.
- **Idle histories.** An actor released by a node that then restarted
  keeps its uncompacted history until it next writes and rests for a
  window ([history in the bucket](cluster.md#history-in-the-bucket)); nothing
  to run.
- **Writes held by a peer.** A class may
  be deployed with `writes = "peer-held"`
  ([what saved means](what-saved-means.md#opt-in-to-writes-held-by-a-peer)).
  While a node lacks the `witness` word, the
  deploy is refused naming the node, and while the app
  writes version 1 ownership records it is refused naming `wasmkeep app
  format --enable`, which needs every node of the app stopped
  ([enabling the recorded-head format](what-saved-means.md#enabling-the-recorded-head-format)).
  Every node with a cluster listener announces the word; check
  `cluster status` shows each live node with it before such a deploy.

## Draining a node

To take a node out of service without stopping it first (to replace the
machine, resize it, or upgrade it), drain it:

```bash
wasmkeep cluster drain node-b --bucket s3://wasmkeep-demo
wasmkeep cluster status --bucket s3://wasmkeep-demo   # wait for STATE drained
```

While it drains, the node ([ADR 0014](adr/0014-draining-a-node-and-moving-an-actor.md)):

- **claims no actor.** A request, a call or a WebSocket upgrade for an
  actor it does not hold goes to another live node serving the same app,
  which takes it;
- **hands over the actors it holds,** up to 16 at a time:
  - their queued events finish and are uploaded;
  - their WebSockets close with 1012 (clients reconnect and land on the
    new owner);
  - the lease is released, and each pending alarm moves to the new
    owner's timer, so it fires on time even after this node stops;
- **closes the WebSockets of rooms that hibernated with sockets open**
  with 1012, and releases their ownership records at once. Their clients
  reconnect through another node; their `on-websocket-close` events do not
  run, since the draining node does not take the room back to run them;
- **reports `drained`** once it holds nothing, no WebSocket included, and
  keeps running and forwarding until you stop it. You can then stop it
  with nothing left to hand over, unless its log warns of
  [copies that only it has](#an-actor-that-waits-for-its-witness). A WebSocket this node relays to another
  node is not counted, and is cut when the node stops.

**A drain that takes long.** Each actor is handed over once the events
already queued before its hand-over ran, so an actor with a long queue
keeps the node `draining` for as long as that queue takes, and nothing
bounds it but the queue itself. Events sent later do not push it back
(since 0.18.0), unless the queue is full. The other actors go on meanwhile, though sixteen slow ones
can hold them up for about two minutes, and each sixteen more for as long
again.

- `cluster status` shows `draining`, with the actors left in `ACTORS`. It
  does not name them.
- After a minute the node's log names each actor that still holds the
  drain, once: `this actor holds the drain`, with `events_waiting` and
  `sockets`.
- **WebSockets on such an actor** close with 1012 when its turn is near,
  not when the drain starts. From then until it is handed over, an upgrade
  to it is answered `503` with `Retry-After: 1`: usually briefly, but for as long as the events queued at that moment take, which can be
  minutes. HTTP requests are accepted throughout; those still queued at the
  hand-over run on the new owner.
- An actor whose queue stays full (its callers get `429`) can keep a
  hand-over from joining it: the drain tries again every period, from the
  start. If the queue was full just after the actor's WebSockets were
  closed, those that reconnected are closed again at the next try.
- Sending the actor less ends the drain sooner. `undrain` ends the wait at
  once.

**Stopping the node before it is `drained`** is safe for what was
acknowledged, if the stop is clean (`SIGTERM`), but cuts events. Measured
with events of 33 s back to back on one actor and the actors' usual 10 s to
finish:

| | Result |
| --- | --- |
| A write acknowledged before the stop | kept |
| The event running when the 10 s end | cut: `500` with `x-wasmkeep-outcome: unknown`, what it had not saved is lost |
| The events waiting | not run: `503` with `Retry-After: 1` |
| The actor | answered on the other node 11.7 s after the stop began |

That is the actors' part of a stop: requests under way get up to 10 s
before it, so allow [about 31 s](failover-and-scaling.md#a-node-that-stops-cleanly),
and some callers may see their connection close instead of these answers.
Do not kill the node: its actors then wait 15 to about 16 s for another
node, and [plain writes still uploading can be lost](failover-and-scaling.md#a-node-that-dies).

A node with no other node to hand to (alone, or every other node draining) keeps serving its actors and reports `stuck`.
`cluster status` warns about it. Start another node, or undrain one.

```bash
wasmkeep cluster undrain node-b --bucket s3://wasmkeep-demo   # take actors again
```

Nodes read a drain or an undrain within a heartbeat period (3 s): the
command rewrites `control/changed` after its request, and nodes list the
requests when that object changes
([ADR 0014](adr/0014-draining-a-node-and-moving-an-actor.md), amendment
of 2026-11-14).

Both refuse an id that no live node has (as `cluster status` counts it): a
drain request for a mistyped id would stay in the bucket until an undrain
with the same typo. `undrain` still withdraws a request no node answers to.
`--force` writes or deletes the request anyway (for a node about to start).

During each actor's hand-over its requests may get a 503 with
`Retry-After: 1` for a moment. A peer that fails to take an event is
skipped for about 10 s. A request that hits a dead peer before that gets
its one error.

**A rolling restart.** Drain, stop, restart and undrain one node at a
time. While any node drains, no node moves a big room's edges; the
drained node's edges wake on the others. When it serves again, the
edges whose home it is come back to it once it has served for three
heartbeat periods (9 s), two at a time from each node, their clients
reconnecting once more ([edges return home](adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#amendment-2026-11-26-edges-return-home)).
Before draining the next node, wait two heartbeat periods (6 s) after
the node reports `serving` (until then the others' counts were written
before they saw it, so `balanced` can be stale), then until `cluster
status` shows the app's `REBALANCE` as `balanced` (during an upgrade
between minor versions, `paused (mixed versions)`: nothing moves until
the last node runs the new version), for at most two minutes; then go on
and note it. Before that, while the node is drained, stopped or
starting, the word is `paused (<id> drains)`, `paused (<id> stopped or silent)` or
`paused (<id> not serving)`: wait for the node to serve rather than for
these to clear. The pacing is per app on each node: two moves in flight and
500 sockets closed a heartbeat period.

## Moving one actor

```bash
wasmkeep actor move --app acme/shop room/lobby --to node-c --bucket s3://acme-wasmkeep/prod
```

The actor is `CLASS/NAME` of the app `--app` names. Without `--app`, it is
written `default/CLASS/NAME`, of the implicit app `default/default` (nodes
started without `--app`); another tenant in front is refused, asking for
`--app`.

The target must be a live node: an id no live node has is refused without
`--force`, and a target that is draining
gets a warning (the request is written; the owner keeps the actor), as
does one that serves another app.

A new request replaces the actor's earlier one to another target: the
later `actor move` counts.

Two commands run at the same time for one actor, to different targets,
may both be written. The one that finds the other's request waits up to
15 s for the nodes to keep one. It then says which target stands, or
which one the nodes' rule keeps, and exits with code 3, meaning the
request was written but the nodes decide the outcome. The other command
may succeed, as if it had run first.

Exit code 3 also means the request was written but the listing after
the write failed, so it was not checked against other requests, or that
the second listing no longer showed the request: a node may already have
carried it out and deleted it, which is rare. Asking again is safe: each
request carries an id of its own in its key, and a node deletes exactly the
request it acted on or set aside, never one written after its listing. So after
exit code 3, check in a few seconds where the actor is held, and ask again if it
is not where you want it, from a script too.

Any other error means the request was not written, although an earlier
request for the actor may already be removed.

Within a few seconds the actor's owner hands it to `node-c`
([ADR 0017](adr/0017-moving-one-actor.md)):

1. its WebSockets close with 1012 and their close events run;
2. its queued events finish and are uploaded;
3. the lease is released, and from that moment every event for it on the
   old owner (requests, calls, alarms, reconnecting sockets) goes to
   `node-c`;
4. `node-c` takes it: it acquires the lease, restores the actor and arms
   its alarm.

If no node holds the actor, `node-c` takes it itself. A room that
hibernated with sockets open on a node is that node's to move: it records
the move, releases the room's record, closes its sockets with 1012 (their
close events do not run) and asks `node-c` to take it. A name that was
never an actor is not created.

- **The target** must be live, serve the same app, and not be draining or
  blocked.
  Otherwise the request waits, tried on every heartbeat, until it expires.
- **Not a pin.** Once idle, the actor hibernates on `node-c`, and its next
  event claims it wherever that event lands. A draining node does not act
  on move requests; its drain moves everything.
- **Spread actors go back.** A big room's edge moved off its home is
  moved back a minute after the move
  ([edges return home](adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#amendment-2026-11-26-edges-return-home)). To keep
  actors off a node, drain it; to place edges by hand, start the nodes
  with `--no-rebalance`.
- **Big rooms.** For a large room, move its pusher so it does not share a
  node with the room; placement does not yet keep them apart. See
  [Place a large room's pusher on another node](designing-for-hot-actors.md#place-a-large-rooms-pusher-on-another-node).
- **Retries.** A move that cannot finish (a socket that will not close, a
  target that does not answer) is tried again on every heartbeat until it
  works or the request expires (5 minutes).

## Seeing where an actor runs

```bash
wasmkeep actor where --app acme/shop room/lobby cart/u-1842 --bucket s3://acme-wasmkeep/prod
```

```text
ACTOR         OWNER       LIVE  SINCE
room/lobby    node-b      yes   14m ago
cart/u-1842   not placed  -     -
```

The actors are named as for `actor move` (one or more `CLASS/NAME`). For
each, the command reads its ownership record and the heartbeats, and prints
the node that owns it, whether that node is live (as `cluster status`
counts it), and how long ago the record was written, which is when that
node took the actor. An actor with no record, or one released by its
owner (idle), is `not placed`: its next event claims it wherever it lands.
A record the command cannot decode (written by a newer `wasmkeep`, or
damaged) is an error naming its key, never `not placed`.
Use it to check that two actors, a busy room and the pusher that feeds it,
run on different nodes before and after an `actor move`. `--json` prints
the same for scripts (`actor`, `app`, `placed`, `owner`, `live`,
`since_ms`).

It is read-only: it writes nothing, claims nothing and wakes no actor, and
read access to the bucket is enough. The answer is the bucket's at that
moment; an actor may move right after. The `x-wasmkeep-node` response
header names the node that served one request.

## The records of actors that ended

The nodes remove
the ownership record and last history of an actor deleted (or acquired
and never written) a day after its record was last written
(`--ended-record-age-secs`; [ADR 0054](adr/0054-ownership-records-that-are-removed.md)).
They find such an actor through the ended index, an empty object the
release of a delete's hold writes under `state/<tenant>/<app>/ended/`. An
actor that ended before 0.15 has none, and keeps a few small objects, unless
`wasmkeep cluster records backfill` was run on a version up to 0.19.

The nodes remove up to 1,000 actors per pass (ten minutes) on the
collecting node; `wasmkeep_records_removed_total` counts them. `wasmkeep
cluster verify` notes a removal's mark older than a removal takes (a node
stopped during it): the actor's next request, or the next pass, finishes it.

## Deleting one actor

```bash
wasmkeep actor delete --app acme/shop cart/u-1842 --bucket s3://acme-wasmkeep/prod
```

The actor is named as for `actor move`. The command refuses an actor
with nothing in the bucket (a mistyped name: nothing is written), writes
a request under the app's root (`state/<tenant>/<app>/deletes/`), and
waits until the delete is recorded, 60 s by default (`--wait SECS`;
`--no-wait` returns at once). It prints "Deleted" only once a node has
recorded the delete in the bucket; otherwise it exits non-zero and the
cluster keeps trying until the request is an hour old. Running it again is
safe ([ADR 0028](adr/0028-actors-that-end.md)).

It refuses the **keeper of a sharded map, and any directory, while an actor that
they name is still there**, or has an `actor restore` that has not ended: without
them nobody finds that actor any more, though its rows stay in the bucket. Delete the actors they name first, or the whole app with
`wasmkeep app delete`, which this does not concern. `--accept-orphans` deletes one all
the same. To see what an actor is, the command first reads its newest state from the
bucket: a few requests for most, more for one that changed a lot since its last snapshot,
which it says first. It stops reading at a database of 64 MiB, which no directory has. A
script that deletes thousands of ordinary actors saves the time and the traffic with
`--accept-orphans`. Of an app that is encrypted in the bucket it needs `--secrets-key` for
that. What it cannot read it refuses, too: try again, or delete the actor without the check
with `--accept-orphans`.

The check is one look before the delete is asked for. It does not see an actor that is
created, or a restore that is asked for, after it: delete a map or a directory when nothing
writes to it any more.

Every node of the app reads the requests once per heartbeat (3 s):

- **The node that holds the actor** (resident, or a room that hibernated
  with sockets open on it) closes its WebSockets with **1000 "actor
  deleted"** (not 1012: clients reconnecting at once would recreate an
  open class's actor), lets their close events run, then deletes it after
  the events already queued.
- **If nobody holds it** (hibernated, or its node died), any node serving
  the class acquires it, restores it and deletes it, running none of its
  code. The actor of a node that died is free once that node's lease has
  run out (about ttl plus grace, as for any takeover); `wasmkeep cluster
  fence` makes that sooner.
- **The delete** is the one `delete-self` writes: the database and the
  alarm go, the bucket records an empty database at the head of the
  actor's history, and its older history is erased. A request read twice
  (its key could not be deleted, or two nodes acted) is carried out once:
  the empty database records the request. One that has ended, for whatever
  reason, deletes nothing any more. If the command answers "no such actor ...
  nothing was deleted", that is true of what existed when you asked; an actor
  created at that address while the command still waited may have been deleted.

The next event to the address starts a new, empty actor; under `existing`
it still counts as existing ([ADR 0010](adr/0010-who-may-create-an-actor.md))
until its record is removed, a day after its last write
([ADR 0054](adr/0054-ownership-records-that-are-removed.md)):
then the name is unknown again, as on a single node.
A delete cannot be undone, except from a bucket that keeps old
versions ([backup and restore](deploy/backup-and-restore.md)).

## A witness with an older disk

You are here because of the alert `WasmKeepWitnessDiskOlder`, a line of `wasmkeep
cluster status`, or this one in a node's log: `this node's witness store is an older
copy of its disk`.

**What happened.** The node was started from an older copy of its data directory, for
example because its machine was put back from a snapshot. The witness store in it
lacks what the node had promised to hold since. The node saw this before it answered
anybody: its lease in the bucket says a number that its disk does not have. It moved the
store to `witness-older-<id>` in the data directory, whole, and started an empty one.

**What is lost.** So far nothing. Most actors do not notice: their writes are in the
bucket. Only an actor whose own node also stopped, uncleanly, with its last writes
not yet in the bucket, needs the right disk. It answers 503 and is not served without
them.

**What to do.**

1. Ask which actors wait: `wasmkeep cluster verify --bucket s3://acme-wasmkeep/prod`.
   Look again some minutes later: an actor that nobody asked for shows once its own
   node was given up.
2. **None waits:** nothing was lost. Go to step 5.
3. **Some wait, and the right disk still exists,** or a later copy: stop the node, put
   that data directory back as a whole, and start the node. The right one is
   recognised, and the writes come into the bucket by themselves. One that is still too
   old is set aside as well. If the disk you know to be right is set aside, one app of
   the node started more than 20 s after the others, and those ran on the older copy
   meanwhile. They may have had writes held on it, and then neither disk has everything;
   the node cannot always tell. Accept the loss of the waiting actors of the app that the
   log line names, run `wasmkeep cluster forget` for its node id with the node stopped,
   put the right disk back again and start.
4. **The right disk is gone for good:** the last acknowledged writes of those actors
   are lost. Read [the next section](#an-actor-that-waits-for-its-witness) first: the
   actor's own node may still have them. Then give them up with `wasmkeep actor
   accept-loss`.
5. Remove the folder `witness-older-<id>`. WasmKeep never reads it, and it ends the
   alert. Before that it is the one place that may show what an actor had written up
   to the copy.

**What the node cannot see:**

- **the last two seconds.** The number goes out with the node's lease, every 2 s. If
  the actor's node and the witness both died before the first lease after a write, a
  copy that lacks only such writes, however old it is, passes for the right disk. A
  lease write that takes long, or fails, makes that time longer by as much. After a
  start, the first number goes out with the second lease write, about 2 s later, or as
  much later as the first write takes;
- **a copy whose lease says nothing:** from before the node's first start with 0.25, or
  after the node ran an earlier version in between. That version drops the number;
- **a store that was replaced eight times since.** The lease goes on naming the last
  eight stores that the node had before, and forgets the ninth;
- **`witness/` alone put back,** beside a newer `witness-beat-<id>`. Always put the data
  directory back as a whole. A copy made file by file while the node runs has the
  same weakness for the time that the copying took;
- **a machine whose memory was put back too.** Its process goes on as if nothing had
  happened, for up to 8 s, until it finds its lease gone;
- **a lease that is gone:** removed by hand, or with `wasmkeep cluster forget`. That
  command refuses while an actor waits for the node.

The other way round, **do not delete `witness-beat-<id>`:** without it the right disk is
taken for an older one and set aside. Nothing is lost by that, and actors may wait.

**If the older store cannot be moved** within 10 s, for example because the disk hangs, the
app does not start, and the log says so. A node with one app exits, for its supervisor to
start again. A node with several tries that app again, and its witness answers for none.

Restoring the machine of a node is never needed: start it with an empty data
directory. Everything but the last seconds of `peer-held` writes is in the bucket.

## An actor that waits for its witness

A class whose writes are acknowledged once a second node holds them
([ADR 0046](adr/0046-a-write-acknowledged-once-another-node-holds-it.md))
names that node, its **witness**, in the actor's ownership record. When
the owner stops uncleanly, the node that takes the actor over first asks
the witness to seal what it holds of the old tenure, uploads it to the
bucket, and only then restores. If the witness does not answer, or its
node came back with another disk, the takeover **waits**: the actor
answers 503 and its acquisitions back off for 1, 2, 4, 8, 16 then 30 s,
as for a recorded head the bucket does not show yet. The node logs the
actor, the witness and its store, and counts the wait in
`wasmkeep_witness_takeover_waits_total{reason}`
([monitoring](monitoring.md)). Nothing is restored without the writes
the witness may hold.

The caller's 503 says that the actor waits for a node that may have its last
writes, and names no node. `wasmkeep actor where` names it, when its lease was
last written, and what ends the wait; `wasmkeep cluster verify` lists every actor
that waits. `wasmkeep cluster status` reads no actor's record, and does not count
them. All only read, with the rights they had. They cannot say when the
wait began: the record is written again at every try. The date of the witness's
lease is the nearest thing to it.

Bringing the witness's node back with its data directory ends the wait:
its store keeps its id across restarts, and the next try resolves. From 0.19.1
that node starts one itself, also for an actor nobody calls: once nobody has
called about it for 15 s and its owner is gone, some actors at a time. It logs
each one, `writes that only this node's witness store held are in the bucket`. If
its tries fail, `wasmkeep_witness_owed_oldest_seconds` rises above 0 and the log
says why, as a warning after ten minutes. A node of 0.19.0 waits for a call.

**If the actor's own node still runs,** you may have nothing to do. A node that gave an actor
up because the bucket did not answer keeps those writes in memory for an hour. Once
the bucket answers it takes the actor again by itself, without the witness, within a
minute or so. So look whether the node that had the actor lives before you accept a
loss, and do not restart it: the copy goes with the process.

**Do not drain it either,** until `wasmkeep_owner_tails_bytes` is 0 on that node. A node that
drains takes no actor, and no other node has its copies. It warns when it reports `drained`
with copies left, and when it stops with them. If you have to stop it now:

- **the witness's data directory still exists:** stop the node. The witness has the same
  writes on its disk. Start it with that directory, and it brings them into the bucket;
- **the witness is lost for good, and the bucket answers:** `wasmkeep cluster undrain` the
  node if it drains, wait until the metric is 0, some minutes at most, then drain and stop it;
- **the witness is lost for good, and the bucket does not answer:** only this process has the
  writes. If you stop it they are lost, and the actors wait until you accept that.

**Not from an older copy of its disk.** A machine put back from a snapshot or a
backup lacks the newest writes. From 0.25 the node finds that out at its start and
the actors go on waiting: see [A witness with an older
disk](#a-witness-with-an-older-disk). Up to 0.24 nothing tells the copy from the
right disk, and those writes would be gone without a word: with these versions
remove `witness/` from the data directory before you start such a node.

If that node is lost for good, together with the owner it witnessed,
the writes acknowledged on it and not yet in the bucket are gone (at most
4 MiB and 2 s of each actor's writes). The 2 s are how far an actor's
acknowledged writes may run ahead of the bucket, not how old they are: if
the upload hung before the nodes were lost, the last writes acknowledged,
and so the ones lost, can be older than that. Give them up with:

```bash
wasmkeep actor accept-loss --app acme/shop cart/u-1842 --bucket s3://acme-wasmkeep/prod
wasmkeep actor accept-loss --app acme/shop --node n3 --bucket s3://acme-wasmkeep/prod
```

**Do not hurry.** The command cannot be undone, and it cannot say how many writes
go: only the two lost nodes know. It shows the actors, the node and the generation
first. At a terminal it then asks, and without a `yes` gives nothing up and exits
with 1; `--yes` goes on without the question. Run without a terminal it does not ask, as before it
had a question, so that no script stops: write `--yes` in a new one, which says
what is meant. Each record is written only if it is still as it was shown.

Afterwards an actor can answer 503 for up to 30 s more: a node that waited for it
asks again less and less often.

The question tells the actors apart. For each of the first 20 it says since when
its own node is gone; or that no node has it, and when one last tried, which is
not when the wait began; or that a live node has it, and it waits for nobody. If
the node named is live again with the store that has the writes, the command says
so: do not give them up then. An actor written beside `--node` is given up alone,
and only if it is that node that it waits for.

The first names one actor (as for `actor move`). The second takes every
actor of the app whose record names node `n3` as its witness, or as the
witness of an earlier generation: a record names its witness even when
nothing is waiting on it, so after two nodes are lost together every
actor of that pair waits, not only those that wrote in the last seconds.

For each record that names nobody, or whose holder is free by the same
evidence a takeover needs (its node lease names another process, or
ended more than a lease and its grace ago by this machine's clock and by
the bucket's time for that lease, and does not change while the command
watches it for that long, 15 s, once for each node), the command writes it one generation
up, naming nobody, with no witness and no recorded head, and prints the
actor, the node and store given up and the generation whose writes they
may have held. A record held by a live node is left alone, and so is one
that changed while it was read; run the command again. Each actor's line
is printed as its record is written, so an error at a later actor (the
bucket not answering, say) still shows every change already made; run
the command again for the rest. The actor's next event serves what the
bucket holds. It cannot be undone: if the node comes back after all, its
store drops the bytes given up about an hour later.

A record that cannot be read while the actors are shown is named and left alone,
also if it reads a moment later: run the command again.

A witness that comes back after its writes were given up logs a warning a few
seconds after its start, `… whose loss was accepted while the node was away`, for
each actor it still has writes of. It cannot tell any more once the actor was
released since.

**The writes given up may still be in a file.** The node that ran the actor wrote
them to its own database first. If its disk turns up later, take them out before
that node starts:

1. Copy `<data_dir>/state/TENANT/APP/actors/CLASS/NAME.db`, with `NAME.db-wal` and
   `NAME.db-shm` if they are there, to another place.
2. Open the copy with `sqlite3` and compare it with what the actor holds now
   (`wasmkeep actor export`). No command puts the difference back: the actor went on
   without those writes, and only its application knows what they mean now.

Once the node runs, the actor may come back to it. Its restore then sets the old
file aside, whole, as `NAME.db.replaced.N` (`N` is the time in milliseconds), and
logs `set aside the local database it replaced` with the file's path.
That line is not proof of a loss: an actor back after a long time leaves such copies too. Keep
one of an actor whose loss was accepted until it was looked at.

### A tenure that gets its level back

A tenure of a `peer-held` class that lost its level gets it
back without its actor being released.

- **Its witness answers again** under the same store id (a restart, an
  upgrade, a network cut): the owner tells it where the bucket is and
  acknowledges on it again. Nothing is written to the ownership record.
  It asks again after waits of 1, 2, 4, 8 and 16 s, then 30 s each, and
  less often after a witness that keeps failing; it needs a moment with
  every earlier write in the bucket, so a slow bucket delays it.
  `wasmkeep_witness_resumes_total` counts these. After a rolling restart
  the share of strict tenures
  (`wasmkeep_witness_tenures{level="strict"}`) should fall back towards
  zero once the last node serves; a tenure that stays strict says why in
  its `reason`.
- **Its witness is gone, or it has none**: the owner writes its own
  ownership record again, at the same generation, to name another node's
  store, or none. `wasmkeep_witness_rewrites_total{why,to,outcome}`
  counts these by `why`:
  - `tail`: it took the actor over after an unclean stop, uploaded what
    the earlier witness held, and now names a witness of its own;
  - `unnamed`: its record names no witness, and one can be named now.
    Every tenure of a `peer-held` class starts this way: the acquisition names no witness,
    and the owner names one right after its restore, so expect one
    `unnamed` rewrite per tenure. Its writes wait for the bucket until
    then (a second or so);
  - `gone`: its witness's node answers as another store (an empty or
    replaced data directory);
  - `leaving`: its witness's node drains, withholds `witness`, or has
    been out of the cluster's view for 2 minutes;
  - `silent`: its witness has not answered for 2 minutes and another
    node can be named.

  `to` is `witness` or `none`, and `outcome` is `written`, `conflict`
  (another node had taken the actor: this hold is over) or `unresolved`
  (no answer: the same write is sent again, and the actor's writes wait
  for the bucket until it is known). A tenure writes its record again no
  sooner than 10 s after it started and at most once in 5 minutes, except
  the first write of a tenure whose record names no witness, which comes
  right after its restore and counts as its start: these say when it may
  try, not by when it is done. It tries only with every
  earlier write in the bucket and the bucket answering.

Three kinds of tenure keep the record they have: one whose actor
hibernated with sockets open (a parked record: nothing runs to write it,
until the actor wakes), one whose record names a witness its level never
started on (`reason="refused"`), and one that is `spent` (below).

A draining node's count of the records that name it (below) therefore
falls as their owners name another witness, without waiting for each
actor to be released. With no other node to name (two nodes, or three
with one away), they write "no witness".

**`reason="spent"`.** A tenure names each store at most once, and "no
witness" at most once: a late copy of one of its own writes must never
find the record it was meant for a second time. A tenure that has
nothing left to write is counted in
`wasmkeep_witness_tenures{level="strict",reason="spent"}` while its
level is off. It keeps the record it has, still resumes if the store it
names answers again, and its actor's next tenure starts fresh. The
record a tenure acquired with does not count as its "no witness" (its
acquisition names none and its holder names the witness
after the restore). So it takes a tenure that has already dropped one
store to "no witness", named another, and lost that one too: two
witnesses lost under one tenure, whatever the cluster's size. While a
record names a drained node, `cluster forget` refuses that node, and if
the owner then stops uncleanly, calls answer 503 until the node's store
answers again or the loss is accepted. If it shows, moving the actor
(`wasmkeep actor move`) or letting it hibernate ends that tenure.

**What is left of the wait after two failures.** A witness whose data
directory is lost stays in the record until its owner has written the
record again, which the pace above allows but does not promise by a
given time, and which the three kinds of tenure above do not do. An
owner lost before then leaves a takeover that waits for that store,
and `wasmkeep actor accept-loss` ends it. So does an owner lost
together with its witness.

**The `witness` word.** Every node with a cluster
listener announces `witness`, opens its witness store under
`<data_dir>/witness/` and answers the witness calls on its cluster port.
A node without a cluster listener never does: the calls arrive on that
port only. `serve --no-witness`, or `[process] witness = false` in a
node file ([node file](reference/node-file.md)), withholds it, for a test
or to roll the feature back. Withholding it on one live node is enough to
close the gate, since the gate needs every live node: no new tenure names a
witness, while a tenure already acknowledging on another node's witness
keeps it until it ends. A node that withholds the word does not open its
store, so it answers no seal: a takeover that needs it waits until the
word is back. To roll back, deploy the class back to strict first, let its
actors be released cleanly (a drain, a move or idle hibernation), drain
the node, then restart it with the word withheld.

**A node without the `witness` word.** A record that names a witness or
carries an earlier one is written only while every live node of the app
announces `witness`. So a node that starts without
the word (withheld, or without a cluster listener) closes that gate for the whole app: no new tenure names a witness,
and a `peer-held` class's next tenures acknowledge at the bucket. Actors whose records carry a pointer are then
refused at acquisition (503, retried), and the releases that must keep
one stay pending, on every node: by design, nothing is written that
forgets writes a witness may hold. The way out is either to give that
node its word back (or stop it, so that every live node announces the
word again), or to give the pointers up with `wasmkeep actor accept-loss`
as above, which loses what those witnesses hold and the bucket does not.
A gate read open is trusted for 10 s at most; then it is read again
before such a record is written.

**Draining a witness.** A node that drains refuses new appends at once,
which ends the level for the tenures that ask (their writes wait for the
bucket until they end), and keeps answering seals and landings. It
reports `drained` once the store holds nothing more of the app, or after
30 s with bytes left (a landing that never reached it, for instance),
and then logs those bytes and their tenures.

**Bytes whose landing was lost.** An owner tells its witness when what
it held has landed in the bucket, a second's try, and once more when its
hold ends. A store that missed both (it was restarting) keeps the bytes. Each node sweeps them: a tenure
of an app it serves that holds bytes and that no owner or takeover has
called about for an hour (a day before 0.18.1; counted on the node's own
clock, from its last call or from the process's start) is looked up in the
bucket, at most 16 tenures every ten minutes. Its bytes go in two cases:

- **The actor's ownership record shows the tenure over** (since 0.18.1):
  the tenure ended, and the record names no witness for it any more; or the
  record was removed with the actor, in the bucket this node has used since
  the tenure began. Its writes reached the bucket, or their
  loss was accepted, and no takeover will ask for them.
- **The bucket shows every segment the tenure holds**: the last one with
  the same bytes, each earlier one listed.

They stay, and are judged again an hour later, while the tenure is still
held or its record still points at this store and the bucket does not show
them (an owner cut off before its upload), and when the bucket does not
answer (`wasmkeep_witness_sweeps_total` says which, and what each drop
rested on). The store holds an actor whose name has a capital, `:`, `@`, a
space, an accent or more than about 200 characters under a digest: its sweep
first lists the ownership records of the class to find the name, at most 100
list requests every ten minutes, and only while such a tenure is due. The
drain stops listing a tenure the sweep emptied. Bytes of apps the node no
longer serves are not swept. After a sweep the store is no longer a second
copy: if you put the bucket back to an earlier state by hand, a takeover of
that tenure can be told "behind" until its loss is accepted.

**`drained` does not mean the node can be removed.** A drained node
holds no actor, but tenures held on other nodes may still name it as
their witness: a record names its witness for the whole tenure, with or
without writes on it. If such an actor's owner then stops uncleanly, its
takeover asks this node's store to seal, and waits (503) while the store
does not answer. So:

- **Restarting or upgrading** a drained node, with its data directory, is
  safe: it comes back as the same store.
- **Before removing a node for good**, read its log. Once drained, it
  counts the app's ownership records that name it as their witness, or as
  the witness of an earlier tenure, and says so: a warning with the
  count and the first few actors, or `no ownership record names this node
  as its witness`. It counts again every minute and logs when the count
  changes. A record stops naming the node at its actor's next clean
  release (a hibernation, a move, its owner's drain or clean stop), and
  no new tenure names a draining node. Remove the node when the count is
  zero, or keep its data directory until then; `wasmkeep cluster forget`
  refuses a node that a record still names.
- If the node is already gone, with its data directory, `wasmkeep actor
  accept-loss --node <id>` ends the wait of the actors that named it
  ([above](#an-actor-that-waits-for-its-witness)).

The count is one listing of the app's `owners/` folder and one read per
record, as the removal of node leases reads them. An app whose current
version has no `peer-held` class does not count, and logs neither line.

**What a store keeps.** A tenure's directory under
`<data_dir>/witness/tenures/` is removed once it holds nothing and a
later tenure of the same actor is on the store; an actor's newest tenure
there is kept, a few small files. What a store holds of an app goes when its node reads the app's
tombstone, and at a node's first start after the app was deleted and
created again (`deploy --recreate`): the store keeps beside it, under
`<data_dir>/witness-apps/`, which creation of the app it last served. A
restore removes nothing from a store, prepared, done or called off.

`wasmkeep cluster forget` and the removal of released node leases keep
the lease of a node that a record names as its witness, as they keep the
lease of a node that holds an actor. `wasmkeep actor export` labels such a
record (`wasmkeep-owner 3`) with its witness or the tail it carries.

## Idle expiry

A class may say how long its actors may stay idle before they are
deleted ([ADR 0028](adr/0028-actors-that-end.md), section 4):

Idle means no event: a [file](files.md) downloaded through a link every
day runs no code and does not keep its actor alive. The actor's files
are deleted with it.

```toml
[classes.carts]
component = "carts.wasm"
expire-after-idle = "7d"
```

or, with flags, `wasmkeep deploy --app acme/shop --expire-after-idle
carts=7d` (per class, kept by later deploys that do not name it;
`carts=` removes it). The limit is a whole number and one unit, `s`,
`m`, `h` or `d`, at least one hour. It is part of the version, so a
rollback restores the limit the version had.

- **Idle** means no event ran the actor's code: no request, call, alarm,
  WebSocket open, message or close. An actor with a **pending alarm** is
  never expired (the alarm is activity to come), nor one with an **open
  WebSocket** (its node holds it, or keeps its record parked).
- **A part of something larger does not expire.** The limit of its class does not
  apply to:

  | Part | Kept from | What an earlier version loses |
  | --- | --- | --- |
  | A shard, the keeper or the directory of a [sharded map](kv-and-queues.md#a-store-on-a-map-preview) | 0.18.3 | Rows, without an error ([whether it has happened](deploy/backup-and-restore.md#when-an-idle-limit-deleted-parts-of-a-map)) |
  | A leaf, a middle or the root of an aggregation tree | 0.18.4 | A deleted leaf: everything added to it afterwards, though each `add` is answered as done. A deleted root: the totals |
  | An edge, the pusher or the directory of a large room | 0.18.4 | The room: without its directory or an edge nobody can join any more, and with a new pusher clients join and hear nothing. The directory goes even while people are connected |
  | Any other directory that has a map | 0.18.4 | What its owner recorded there |

  On an earlier version set no limit on a class of these. The room itself expires as
  asked, with its history, and goes on. Parts that you no longer use stay, a shard
  that a merge has emptied too: `wasmkeep actor delete` removes them, the shards of a
  map before its keeper and its directory. The collecting
  node restores each part once to see what it is, and again after a restart. With more
  than 1,000 idle parts, its first passes are spent on them, and other idle actors
  wait.
- **What waits is not in use.** An actor that waits without an alarm expires with
  what it holds: a queue whose messages nobody pulls, a workflow that waits for an
  event, one shard of a store with a fixed number of shards. Set no limit on their
  class, or one longer than they ever wait.
- **Who collects.** One node of the app: the live node with the lowest id
  that serves, once every 10 minutes. Per class with
  a limit, it lists a window of `owners/<class>/` (an actor's ownership
  record is written when it wakes and when it hibernates, so its
  last-modified time says how long it has been idle; two seconds are added
  to the limit, for clocks that differ and because a bucket tells whole
  seconds), and a part of the
  app's alarm index (at most ten pages of 1,000 entries, going on from
  where the previous pass stopped). An actor with an entry in that part,
  or whose alarm this node's timer holds, is not a candidate; any other
  is checked for an alarm in its own database before it is deleted, so
  an entry the pass did not read never lets an actor with an alarm go.
  A pass deletes at most 1,000 actors, four at a time;
  another node takes over once that one stops heartbeating.
- **The delete** runs none of the actor's code. The node acquires the
  actor only if its record still names nobody and is exactly the version
  listed, restores it, checks its database for an alarm, then deletes it
  as `delete-self` does (the database and its history in the bucket, an
  empty database recorded at the head).
- **An actor already deleted** (by an earlier expiry, `delete-self` or
  `actor delete`) keeps its ownership record, which names nobody and so
  looks idle again one limit later. The job finds the delete's own empty
  database at the head and, if the actor's history in the bucket is down
  to the reset and the snapshot at it, deletes nothing and counts
  `wasmkeep_expiry_kept_total{reason="deleted"}`; the collecting node
  then skips that record while it is unchanged. With anything else left
  in the history (an erase that failed), it deletes the actor again,
  which erases it. It remembers deleted records in memory only: after a
  restart, or when another node takes over the collection, each costs
  one more acquisition and restore. Those visits have a cap of their own,
  1,000 a pass, and do not count against the 1,000 deletes: deleted
  records keep their old idle origin and come first, and a node that
  forgot them still reaches the live actors behind them in the same pass.
  With more deleted records than that, each pass works through 1,000 of
  them before any live actor behind them.
- **An event arriving meanwhile** either wakes the actor before the
  expiry acquires it (the record changes, nothing is deleted) or is
  forwarded to the expiring node and queued after it, and finds a new,
  empty actor, as any event after the expiry would.
- **Ceilings.** Each pass lists at most ten pages of the alarm index,
  and for every class with a limit a window of `owners/<class>/`: at
  most ten pages of
  1,000 records, from where the class's previous pass stopped, wrapping
  at the class's end. It ends at most 1,000 actors a pass, in key order
  within the window, and starts none once the pass period (ten minutes)
  has passed; a pass stopped by either lists again from just after the
  last actor it visited. On a bucket so slow that the listings alone take
  the period, a pass still ends up to 100 actors, and the node logs
  `idle expiry: a pass took longer than its period`. A pass's cost no longer grows with the records a
  class holds, but a full cycle of a class with a million records takes
  about 100 passes (17 hours), so an actor may wait that long past its
  limit. The alarm index is keyed by due time, so a pass cannot read one
  actor's entry alone: with more than 10,000 pending alarms, an idle
  actor whose entry the pass did not read is acquired and restored once
  to find its alarm, which is then armed on the collecting node and keeps
  the actor out of later passes until it is delivered. Such visits
  have a cap of their own too, 1,000 a pass (`wasmkeep_expiry_kept_total{reason="alarm"}`).
  It costs one
  again on a new collecting node; on a collecting node started with
  `--no-alarms` (its timer fires nothing) it costs one each cycle. An
  alarm the collecting node armed and that was since cleared elsewhere
  keeps the actor out of its passes until the time it was armed for.
  `wasmkeep_expiry_candidates_total` counts the actors a pass
  chose (at most 1,000, besides its visits to deleted actors);
  `wasmkeep_expiry_due` is the backlog in view, the records past their
  limit in the windows the last pass listed. The idle sweep streams its
  listing of all of `owners/` every 30 minutes and keeps only the oldest
  1,000 records it may judge, at most 500 queued per round
  ([cost](cluster.md#history-in-the-bucket)).
- **One node, no cluster**: nothing expires (there are no ownership
  records to list). A name longer than about 200 bytes once encoded (its
  record key holds a hash) is never expired.

`wasmkeep_actor_deletes_total{how="expired"}`,
`wasmkeep_expiry_candidates_total` and `wasmkeep_expiry_kept_total{reason}`
show what the passes do ([monitoring](monitoring.md)).

## Deleting an app

```bash
wasmkeep app delete --app acme/legacy --bucket s3://acme-wasmkeep/prod
```

([ADR 0028](adr/0028-actors-that-end.md), section 5.)

1. **The tombstone first**: `apps/<tenant>/<app>/deleted`, written once,
   holding who and when, as soon as the command has checked that the app
   exists and no restore holds it (a few reads, whatever the app's size). From then `deploy` (and `--rollback`), `secrets
   set`, `actor move` and `actor delete` refuse the app, and a node
   refuses to start serving it. A node serving it reads the tombstone's
   key at the first 3 s after the
   app's change marker, which the command writes right after the
   tombstone, changed, also while it backs off from a deploy it could
   not apply, and so sees it within about 3 s of the bucket answering it: it
   stops taking events, closes the app's
   WebSockets with **1001 "app deleted"**, stops its alarms, releases its
   actors and its node lease, removes its local files of the app, and
   `serve` exits with an error. No node acquires an actor of an app with a
   tombstone, nor before it has checked for one since its lease was valid.
2. **Then the data**, once no live node of the app is left: the command
   waits up to `--wait SECS` (60) for them, then removes every key under
   `state/<tenant>/<app>/` and `apps/<tenant>/<app>/` but the tombstone:
   every actor's history, the ownership records, the alarm index, the
   requests, every deployed version and the sealed secrets. First it
   fences any node lease of the app still written live (a node paused or
   cut off past its horizon), so that node can never act again. It lists
   again until a listing finds nothing at least 40 s after the app's
   nodes last wrote (a write sent before a node stopped may land late).
   The secrets key is a file of yours, outside the bucket. Destroy it only
   if no other app uses it and you will restore no backup of this one: the
   app's secrets in a backup open with that key alone.
3. **The tombstone stays.** `wasmkeep deploy --app acme/legacy --recreate
   ...` uses the name again: it removes the tombstone only once nothing
   else is left under the two prefixes, and not within 41 s of the moment
   the last `app delete` began to delete objects, which that command
   writes down under `probe/delete/<tenant>/<app>`. An app whose state was encrypted takes its secrets key too, with
   `--secrets-key` ([why](deploy/encrypting-an-app.md#deleting-the-app-and-using-its-name-again)).
   A node whose data directory still
   holds files of the app from before the delete (it was down throughout)
   removes them before it serves the new app, and so does its witness
   store with what it held of the deleted app's actors (ADR 0046). A
   node that was serving the app when it was deleted removed that when
   it read the tombstone.

The command refuses the implicit app `default/default` before writing anything
(its nodes do not follow deploys): to
empty that one, stop all its nodes, then remove `state/default/default/`
from the bucket. Removed under a running node, some of its actors can answer
503 from then on.
Nodes still live after the wait: it stops, the tombstone written and
nothing removed; run it again (it goes on where it stopped). `--force`
removes the data anyway: only after `wasmkeep cluster fence` of each node
still listed. A delete cannot be undone, except from a bucket that keeps
old versions ([backup and restore](deploy/backup-and-restore.md)).

## What the bucket keeps for good

History collection, version collection and the removal of released node
leases keep most of the bucket bounded by the live actors, the recent
versions and the live nodes ([ADR 0012](adr/0012-bucket-garbage-collection.md)).
Three kinds of object are not collected, or only in part:

- **Three objects per actor that ended before 0.15.** A delete
  (`delete-self`, `wasmkeep actor delete`, idle expiry) erases the
  actor's history but keeps its reset segment, the snapshot under it and
  its ownership record, so that a later actor at the same address starts
  at a higher generation. The nodes remove the three a day after the record's
  last write, the app's generation floor carrying the generation
  ([ADR 0054](adr/0054-ownership-records-that-are-removed.md)), so an app
  keeps about a day of endings above its live actors
  ([above](#the-records-of-actors-that-ended)).
- **Versions a deploy left outside the chain of rollbacks**,
  only while they can still be needed or their chain is not known.
  Version collection (after each deploy, and `wasmkeep assets collect`)
  also deletes a version directory outside the current version's chain
  of previous versions once no rollback and no deploy can ever make it
  current again, and every object in it is older than
  `--version-retention-secs`. A version you rolled back from, or to, stays
  as long as the version before it is in the chain, so until version
  collection has removed that one; so does what a deploy from 0.19 left
  when it stopped. A directory without a manifest (a deploy before 0.19
  that failed while uploading) is never deleted. Nothing outside the chain is deleted while a manifest in
  the chain cannot be read: the versions behind such a manifest stay,
  with their Wasm components. A collection cut short right after a
  version's manifest leaves that directory without one, and it then
  stays too.
  A restore and an app deleted and deployed again may run
  beside a deploy or `wasmkeep assets collect` of the same app: version
  and asset collection send a delete only right after a read of the app
  that found no tombstone and no restore fence and took at most 2 s,
  the restore and `deploy --recreate` wait out a delete already sent
  (timed on the bucket's clock, so a machine whose clock runs ahead
  does not cut the wait short), and every command that writes `current`
  checks the version's objects afterwards (a deploy of what is already
  current checks it too, and writes again a missing component it was
  given: deploying the same components again repairs it). A collection
  sends its deletes through a bucket client that never resends one, and
  gives each up 10 s after the read before it, whatever `AWS_TIMEOUT`
  says; it sends a failed one again only after reading the app again
  ([ADR 0012](adr/0012-bucket-garbage-collection.md), amendments for
  #563, #576 and #577, which also name what it does not cover: a
  collecting machine frozen or suspended right as it sends a delete, a
  delete the bucket applies long after the client gave up on it, and
  six rollbacks in a row while one delete is in flight). From 0.19 none
  of these can take an object of a version directory an app runs, unless
  the app was restored in place meanwhile: no version id is used twice.
  Static assets are named by their content, and keep the protection
  above.
- **A fence that `wasmkeep cluster fence` created over an absent lease.** It
  names no app, and stays. The live nodes remove every other node lease, a day
  after a clean stop or after a crashed node's last write. Reusing node ids
  across restarts (the same id for the same machine or volume) still keeps
  `nodes/` smallest.

The first two go with the app (`wasmkeep app delete`).
