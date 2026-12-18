# Roadmap

What is being worked on, what comes after, and what is already built.
Dates are not promised; the order is, and features come before speed.
For what each release contained, see the [changelog](CHANGELOG.md); for
the numbers behind every claim here, [benchmarks](docs/benchmarks.md).

WasmKeep is **pre-alpha**. Its releases so far, `0.1.0`, `0.2.0`,
`0.3.0`, `0.4.0`, `0.4.1`, `0.4.2`, `0.5.0`, `0.5.1`, `0.6.0`, `0.7.0`, `0.8.0`, `0.8.1`, `0.9.0`, `0.9.2`, `0.10.0`, `0.10.1`, `0.11.0`, `0.12.0`, `0.13.0`, `0.13.1`, `0.14.0`, `0.14.1`, `0.15.0` and `0.15.1`, are pre-releases for trying it,
side projects and staging.

## Now

`0.16.0`: **the scaling patterns settled and checked.** Aggregation trees
([ADR 0047](docs/adr/0047-aggregation-trees-on-the-directory.md)) and
sharded maps ([ADR 0049](docs/adr/0049-sharding-on-the-directory.md))
get a settled interface, callers in more languages, and a way to check
and repair them after a restore. Nothing is released yet; the last
release is `0.15.1`, which fixed a witness taken for one that left, a
deleted actor taken by a second node, and a NATS request left
subscribed ([changelog](CHANGELOG.md)). How to move to 0.16 will be on
its [upgrading page](docs/deploy/upgrading-to-0.16.md).

1. **One interface for aggregation trees and sharded maps**: a caller
   of any SDK version reaches a node of any other, so an app can
   rebuild its classes and its callers in any order.
2. **Sharded maps you can check and repair**: `check` after a restore
   says which ranges are served twice, by none or in doubt, a hold
   stops the shards while you look, `repair` puts them right, a
   boundary moves on request, and `status` shows each shard's size.
3. **Callers in Go and Python** for the directory, aggregation, the
   mapped key-value store and the shard admin.
4. **Pool limits for a whole cluster**: one bound on a binding's
   connections across all nodes, not per node
   ([ADR 0055](docs/adr/0055-pool-limits-for-a-whole-cluster.md)).
5. **Wasmtime stays on 50.x (50.0.5)**. 51.0.1 was measured against 0.15 and
   held: one restore row was 1.2 % slower with no cause found, and 51
   brings nothing 0.16 needs. 0.17 moves to Wasmtime 52. The WASI 0.3
   re-check on 51.0.1 is in
   [ADR 0048](docs/adr/0048-wasi-0-3-beside-0-2.md).
6. **A large room under node kills**, shown to hold, and the fixes it
   called for.
7. **Follow-ups** to witness stores, the removal of ended actors'
   records, expiry and the connectors.
8. **Both patterns keep "preview" in 0.16.** Sharded maps: their tests
   pass on three servers (splits and merges under kills lost and doubled
   nothing), but the latency target (p99 at or below 500 ms) was not met
   on a bucket whose own durable write is 0.42 s at p99
   ([#727](https://github.com/WasmKeep/wasmkeep/issues/727)).
   Aggregation trees: on TypeScript nodes a root stops applying past
   about 150 new series per apply under the default 50 ms CPU budget
   ([#728](https://github.com/WasmKeep/wasmkeep/issues/728)); a fix that
   guarantees progress is planned for 0.16.1.

0.16 measures for regressions only; targets, comparisons and speed
work are 0.17's.

## Next

After `0.16.0`, in this order. The first names a direction: it needs its
design record accepted first, and it changes place if a user's need or a
measurement says so.

1. `0.17.0`: **scaling that runs itself.** The removal of ended actors
   keeps up with fast churn (more work per pass when a backlog exists,
   and fair across classes); resharding and moves started automatically,
   slowly and within limits, on top of `0.16`'s on-request tools; a
   single large room past 10,000 clients, by moving the room's own
   housekeeping out of its mailbox; NATS subscriptions that wake actors.
   Languages: the C and C++ SDK moves to the native `wasm32-wasip2`
   target, `wasmkeep build` checks and packages components from any
   language, and a C# SDK arrives at the Experimental tier.

Performance targets on dedicated hardware, the comparison with celld on
a cloud bucket and a run against AWS S3 come last, right before `1.0`,
on the finished feature set, followed by one optimization pass. Until
then, every release is checked for regressions on three small nodes and
one bucket, and its numbers say so.

Required before a stable `1.0`: within `1.x`, every upgrade is rolling,
one node at a time. Each release above proves it once more.

## After that

Not before the releases above.

- **Actor state encrypted in the bucket**, per app and opt-in (L)
  ([ADR 0051](docs/adr/0051-actor-state-encrypted-in-the-bucket.md),
  proposed).
- **Asynchronous variants of `wasmkeep:actor`** for components built
  for WASI 0.3 (L)
  ([ADR 0052](docs/adr/0052-asynchronous-variants-of-wasmkeep-actor.md),
  proposed).
- **A component loaded at run time** (a user's plugin, a tenant's
  script, generated code) with only the capabilities its caller grants,
  designed once for both WASI worlds
  ([ADR 0053](docs/adr/0053-a-component-loaded-at-run-time.md),
  proposed).
- **Languages, continued**: TypeScript, Python and TinyGo on the 0.3
  world as their tools build such components; Java, Kotlin and PHP
  cannot produce an actor yet, and languages that need Wasm garbage
  collection wait on a decision of their own
  ([tiers](docs/languages.md)).
- An idea needing a design first: a bucket per app, so that an app's
  data can stay in its owner's account or a chosen country (the cluster
  itself keeps one bucket).

## Later, on demand

These do not block the releases above. Each needs a concrete workload
or an explicit owner decision.

- **Automatic resharding**, on `0.12.0`'s sharding, only if resharding
  by hand turns out to be needed often.
- **More change-feed sinks** (M) after PostgreSQL, using the same
  ordering and resume contract.
- **Automatic moves of running actors** (L), slowly and within
  limits, only if placement at wake-up and spread classes are not
  enough.
- **More of `wasmkeep:connect`**: NATS subscriptions (messages that wake
  actors), connectors beyond the four above, and a `wasi:sockets` grant
  per class for a protocol no connector covers
  ([ADR 0032](docs/adr/0032-external-databases-and-brokers.md)).
- **Google Cloud Storage and Azure Blob Storage** (L) are on hold
  until the owner says otherwise
  ([ADR 0031](docs/adr/0031-google-cloud-storage-and-azure-blob-buckets.md)).
- **Isolation tiers per app** (L each): a sandboxed process per app,
  then a launcher supplied by the operator for a microVM or another
  isolation system. Both reuse the supervisor and the same three
  ports, with local sockets between processes. WasmKeep does not
  manage microVMs or choose a tenant's tier. Each tier documents
  what it protects against.
- **Whole-app point-in-time restore** (L), with an explicit
  cross-actor consistency contract.
- **Multi-region** (L): an actor's home region, a cluster and bucket
  per region. Until then, keep a cluster near its bucket
  ([why](docs/deploy/three-nodes.md#one-region)).
- **Other demand-led work** (S–L): additional client and guest
  languages, native key-value or queue interfaces, vector search,
  cron triggers, built-in TLS and a Helm chart.
- **M5, raw Linux workloads** (L): programs rather than components,
  behind the same routing and storage API.

## Not planned

A hosted cloud, a global anycast network, Cloudflare Workers API
compatibility, or our own JavaScript engine. WasmKeep is meant to be run by
you, for standard Wasm components.

## Built

By milestone, the names the [design decisions](docs/adr) use. In `0.1.0`
unless marked with a later release.

### M0: Hello component

A WebAssembly component served over HTTP with microsecond instantiation
([measured](docs/benchmarks.md#wasmkeep-on-its-own)).

### M1: Actors on one node

One instance per name, events one at a time, SQLite per actor,
hibernation, alarms, calls between actors, WebSockets that survive
hibernation, `on-init` per version, hot reload with `wasmkeep dev`, and a
Rust SDK ([concepts](docs/concepts.md)).

### M2: Cluster and durability

Several nodes on one S3-compatible bucket
([running a cluster](docs/cluster.md)).

- Replication of each actor's changes to the bucket as LTX files
  ([ADR 0005](docs/adr/0005-replication-format-ltx-v3.md)).
- Ownership: one lease per node since
  [ADR 0020](docs/adr/0020-one-lease-per-node.md), which replaced a lease
  per actor. A dead node's actors are free 15 to about 21 s after its last
  write, then restored on another node.
- Forwarding between nodes: HTTP, actor calls and WebSockets.
- `wasmkeep deploy` and rolling upgrades of application code
  ([ADR 0008](docs/adr/0008-deploy-and-rolling-upgrades.md)).
- Every change to these protocols tested in deterministic simulation,
  under thousands of seeded failures
  ([ADR 0006](docs/adr/0006-simulation-tool.md)).
- Soaked on real buckets, R2 and OVHcloud Object Storage: 36 kills under
  load in four runs and twelve hours with 35 more, no acknowledged write
  lost or duplicated
  ([measured](docs/benchmarks.md#three-nodes-against-a-real-bucket)).

### M3: First public release

Languages, documentation, hardening, and `0.1.0`
([changelog](CHANGELOG.md)). What is left of it is under [Now](#now) and
[Next](#next).

- Languages ([tiers and numbers](docs/languages.md)). Recommended: Rust.
  Supported: Zig, C/C++, TypeScript (QuickJS by default,
  [ADR 0018](docs/adr/0018-quickjs-the-default-typescript-engine.md)),
  Python, and in `0.2.0` Go on TinyGo with a full [SDK](sdks/go).
  Experimental, in `0.2.0`: D and MoonBit, each with an SDK, a counter
  and a chat room; a C# counter and a standard-Go counter.
- **Installable, in `0.2.0`**: the Rust, TypeScript and Python SDKs from
  their registries (crates.io, npm, PyPI) and the Go module by its tag,
  published by the release itself ([releasing](docs/releasing.md)); the C
  and Zig SDKs as archives in the release; prebuilt example components,
  so trying WasmKeep needs no toolchain; a getting-started path from a
  release, not a clone ([languages](docs/languages.md)).
- In `0.2.0`: a durable write on a cluster node no longer syncs to the
  local disk as well as the bucket.
- Mutual TLS between nodes by default
  ([ADR 0011](docs/adr/0011-node-to-node-mtls.md)); alarms that survive
  their node ([ADR 0009](docs/adr/0009-alarms-in-a-cluster.md)); a clean
  shutdown hands a node's actors over at once.
- Who may create an actor, per class
  ([ADR 0010](docs/adr/0010-who-may-create-an-actor.md)); access rules and
  configuration carried by `wasmkeep deploy`
  ([ADR 0013](docs/adr/0013-access-rules-and-config-in-deploys.md));
  outbound HTTP limited to public addresses.
- Garbage collection of old history in the bucket
  ([ADR 0012](docs/adr/0012-bucket-garbage-collection.md)).
- `wasmkeep cluster status`, `fence` and `forget`; Prometheus metrics,
  health and readiness endpoints, a
  [Grafana dashboard](deploy/grafana/wasmkeep.json), and what actors print
  in the node's log ([monitoring](docs/monitoring.md)).
- A distroless image, a three-node Compose example
  ([`deploy/compose/`](deploy/compose/README.md)), binaries and image
  built and signed by CI, an SBOM, and an opt-in anonymous usage ping, off
  by default ([what is sent](docs/telemetry.md)).
- A documentation site with a generated API reference and deployment
  guides; an internal security review in ten parts
  ([security](docs/security.md)); the [legal basics](docs/legal.md); CI on
  every pull request, with a benchmark regression check.
- Watch, an uptime monitor built on WasmKeep
  ([what it taught me](docs/dogfood.md)); and in `0.2.0` a comparison
  with celld on one machine
  ([WasmKeep and celld](docs/compared-with-celld.md)).

### M4: Operating a cluster

Started alongside M3; what is left of it is under [Now](#now) and
[Next](#next).

- Draining a node and moving one actor: `wasmkeep cluster drain` and
  `wasmkeep actor move`
  ([ADR 0014](docs/adr/0014-draining-a-node-and-moving-an-actor.md),
  [ADR 0017](docs/adr/0017-moving-one-actor.md)).
- Secrets sealed in the bucket, changed without a deploy or a restart
  ([ADR 0016](docs/adr/0016-secrets-in-the-bucket.md)).
- Key-value and queues as SDK patterns on actors
  ([guide](docs/kv-and-queues.md),
  [ADR 0015](docs/adr/0015-kv-and-queues-as-sdk-patterns.md)), in the
  Rust, TypeScript, Python, Go, C and Zig SDKs.
- Durable workflows as an SDK pattern ([guide](docs/workflows.md),
  [ADR 0019](docs/adr/0019-workflows-as-an-sdk-pattern.md)): runners in
  Rust and TypeScript, clients in the Go, Python, C and Zig SDKs.
- In `0.3.0`, reliable enough to leave running: a request for a dead
  node's actor waits for the takeover instead of being refused; a
  snapshot upload and a restore are bounded, tried again and counted; a
  request body the handler did not read no longer costs the answer;
  WebSockets close when their node loses the actor
  ([what a caller sees](docs/failover-and-scaling.md)).
- In `0.3.0`: guides to [back up and restore](docs/deploy/backup-and-restore.md)
  a cluster's bucket, alert rules as a
  [file](deploy/prometheus/alerts.yml), and the app model
  ([ADR 0021](docs/adr/0021-the-app-model.md),
  [ADR 0022](docs/adr/0022-app-owned-state-and-the-one-time-migration.md)).
- In `0.4.0`, an app is one thing: a front for each app, deployed,
  versioned and rolled back with its classes
  ([ADR 0023](docs/adr/0023-the-front.md)); each app owns its actors'
  state, two apps never share an actor, with a one-time migration
  ([ADR 0022](docs/adr/0022-app-owned-state-and-the-one-time-migration.md),
  [upgrading](docs/deploy/upgrading-to-0.4.md)); a project file,
  `wasmkeep.toml`, with classes `internal` unless it says otherwise
  ([ADR 0026](docs/adr/0026-the-project-file.md)).
- In `0.4.0`: load per node and per app in the metrics and in `wasmkeep
  cluster status`; WebSocket rooms that wake where their sockets are
  ([ADR 0024](docs/adr/0024-socket-home.md)); calling several actors at
  once, in Rust and TypeScript first
  ([ADR 0025](docs/adr/0025-calling-several-actors-at-once.md)); and
  `wasmkeep cluster diagnose`, which checks a bucket
  ([buckets](docs/deploy/buckets.md)).
- In `0.4.1`, sockets through the front: the front hands a client's
  WebSocket to an actor of the app, so a room class can be `internal`
  ([ADR 0027](docs/adr/0027-sockets-through-the-front.md)); several
  outbound HTTP requests at once in the Rust, TypeScript and Go SDKs
  ([languages](docs/languages.md#several-outbound-requests-at-once)).
- In `0.4.2`, actors that end
  ([ADR 0028](docs/adr/0028-actors-that-end.md)): an operator deletes an
  actor (`wasmkeep actor delete`) or an app (`wasmkeep app delete`), a
  class expires actors left idle (`expire-after-idle`), and
  `storage.delete-self-durable` returns once the delete is in the bucket.
- In `0.4.2`, a database kept by one actor, as an SDK pattern
  ([guide](docs/database.md),
  [ADR 0029](docs/adr/0029-a-database-client-as-an-sdk-pattern.md)): the
  handler, the client and migrations in Rust and TypeScript.
- In `0.4.2`, starting a project: `wasmkeep new` writes a Rust or
  TypeScript app with its `wasmkeep.toml`
  ([ADR 0026](docs/adr/0026-the-project-file.md),
  [starting a project](docs/tutorials/first-actor.md#starting-a-project-with-wasmkeep-new)),
  a toolchain image builds every Recommended and Supported SDK's
  components ([the toolchain image](docs/deploy/toolchain.md)), and the
  release carries the counter prebuilt in each of those languages.
- In `0.4.2`, an idle node lists the bucket about 13 times less
  ([what an idle cluster asks of the bucket](docs/cluster.md#what-an-idle-cluster-asks-of-the-bucket)).

- In `0.5.0`, batched plain writes, opt-in per class
  ([ADR 0034](docs/adr/0034-batched-plain-writes.md)), with
  `storage.flush`, manifest format 5 and strict-versus-batched soaks
  ([measured](docs/benchmarks.md#two-hours-strict-and-batched)).
- In `0.5.0`, data access
  ([ADR 0033](docs/adr/0033-data-access-export-and-online-backup.md),
  [guide](docs/actor-data-access.md)): actor export and read-only SQL,
  online backup, backup prune, whole-app and single-actor restore, and a
  backup and restore drill.
- In `0.5.0`, a big-room baseline
  ([measured](docs/benchmarks.md#one-big-room)), configurable socket
  caps and a file-descriptor budget that counts sockets
  ([ADR 0037](docs/adr/0037-socket-session-admission.md)).
- In `0.5.0`, declarative per-node rate limits in `wasmkeep.toml`
  (manifest format 6,
  [ADR 0036](docs/adr/0036-per-node-ingress-rate-limits.md)).
- In `0.5.0`, a recorded head on hand-over, off by default and one way
  per app ([ADR 0035](docs/adr/0035-a-recorded-head-on-hand-over.md),
  [upgrading](docs/deploy/upgrading-to-0.5.md)).
- In `0.5.0`, typed TypeScript actor clients and structured errors
  ([guide](docs/typed-clients.md)).
- In `0.6.0`, several apps per process behind one node's three ports
  ([ADR 0038](docs/adr/0038-several-apps-per-process.md),
  [the node file](docs/reference/node-file.md)), for one owner's apps
  and trusted tenants.
- In `0.6.0`, files and static assets
  ([ADR 0030](docs/adr/0030-files-and-static-assets.md),
  [files](docs/files.md), [static assets](docs/static-assets.md)).
- In `0.6.0`, the change feed to Parquet
  ([ADR 0039](docs/adr/0039-the-change-feed.md),
  [guide](docs/change-feed.md)).
- In `0.6.0`, a room past one actor: a directory, a broadcast group,
  edges and relays
  ([ADR 0040](docs/adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md),
  [measured](docs/benchmarks-archive.md#a-big-room-on-three-nodes-preview)). A
  preview then; no longer one since `0.7.0`
  ([measured](docs/benchmarks.md#a-big-room-on-three-nodes-070)).
- In `0.6.0`, placement at wake-up, on by default
  ([ADR 0041](docs/adr/0041-placement-at-wake-up.md),
  [measured](docs/benchmarks.md#a-node-coming-back-with-and-without-placement)).
- In `0.6.0`, a read-only [inspector](docs/inspector.md), typed Rust
  clients ([guide](docs/typed-clients.md)) and a React quickstart.
- In `0.7.0`, a room's delivery in a pusher of its own, so publishes and
  history no longer wait on delivery rounds
  ([ADR 0040, section 13](docs/adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#13-the-pusher-amended-2026-11-20),
  [upgrading](docs/deploy/upgrading-to-0.7.md)).
- In `0.7.0`, heartbeat reads that keep trusting healthy peers on a slow
  bucket (ADR 0020 and ADR 0011, amendments of 2026-11-20).
- In `0.7.0`, parallel change-feed listing ([guide](docs/change-feed.md)),
  restores that wait on the bucket's clock instead of fixed periods
  ([backup and restore](docs/deploy/backup-and-restore.md)), and
  allocator trimming once activity drops
  ([socket limits](docs/reference/socket-limits.md#room-memory-after-clients-leave)).
- In `0.7.0`, metrics of mailbox wait, event and front work, alarm
  deliveries, segment uploads and bucket requests
  ([monitoring](docs/monitoring.md)), the idle node's GETs modelled
  ([measured](docs/benchmarks.md#bucket-requests-at-rest)), and
  `wasmkeep actor where` ([cluster](docs/cluster.md)).
- In `0.7.0`, a big room measured on three nodes and a real bucket, the
  room and its pusher on different nodes: 4,500 clients at 10 messages/s
  with delivery p99 under 1 s, 6,000 the measured edge
  ([measured](bench/results/2026-11-22-43119bd-room-group-ovh-bhs-3vps-r07-room-apart.json)).
- In `0.8.0`, a big room that needs no hand placement: a room and its
  pusher wake on different nodes by default
  ([ADR 0041, amendment](docs/adr/0041-placement-at-wake-up.md#amendment-2026-11-22-keeping-a-room-and-its-pusher-apart)),
  and a room's edges wake spread over the nodes
  ([ADR 0040, section 14](docs/adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#14-edges-spread-over-the-nodes-amended-2026-11-22)).
  Measured on three nodes and a real bucket with default placement:
  4,500 clients at 10 messages/s with delivery p99 under 1 s, the layout
  kept through a rolling restart; 6,000 missed narrowly
  ([measured](docs/benchmarks.md#a-big-room-on-three-nodes-080)).
- In `0.8.0`, an idle actor's history compacted: a snapshot at the head
  when it hibernates, and the history below it collected a retention
  window later
  ([ADR 0042](docs/adr/0042-compacting-an-idle-actors-history.md)).
- In `0.8.0`, a quiet room's first publish after a full hibernation is
  pushed, not fetched by every client
  ([ADR 0040, section 13](docs/adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#13-the-pusher-amended-2026-11-20)).
- In `0.8.0`, hardening from an internal audit of the guest boundary,
  the cluster's signatures, uploads and local files
  ([security](docs/security.md),
  [upgrading](docs/deploy/upgrading-to-0.8.md)).
- In `0.8.1`, 0.8 settled, with no format change: a `LIKE` or `GLOB`
  pattern that could stop a node is fixed, reads of other nodes' leases
  never trust an older copy, an idle pass stopped at its deadline
  continues, and the mixed-version check against the previous release is
  a release gate ([changelog](CHANGELOG.md),
  [upgrading](docs/deploy/upgrading-to-0.8.md)).
- In `0.9.0`, operating without the author: a cluster upgraded from
  `0.8.1` one node at a time, with no stop of the whole cluster, and
  ended by `wasmkeep cluster upgrade finalize`; a node that refuses to
  start beside a version it cannot run with, and an upgrade floor per
  app that holds back what the previous version cannot read
  ([ADR 0043](docs/adr/0043-rolling-upgrades.md),
  [upgrading](docs/deploy/upgrading-to-0.9.md)). Also `wasmkeep cluster
  verify`, a read-only check that a bucket is whole
  ([how](docs/cluster-operations.md#verifying-a-bucket)); optional traces
  over OTLP ([ADR 0044](docs/adr/0044-traces.md)); and `wasmkeep cluster
  migrate` removed, with `0.8.1` the last version that carries it
  ([changelog](CHANGELOG.md)).
- In `0.10.0`, a cluster that cleans up after
  itself: released node leases removed by the live nodes a day after
  their release ([ADR 0020](docs/adr/0020-one-lease-per-node.md),
  amendment of 2026-11-27); a generation floor per restored app, with no
  per-actor lease marker written and `wasmkeep cluster markers clean`
  ([ADR 0045](docs/adr/0045-the-generation-floor-of-a-restored-app.md)); and a big
  room's edges returned to their home node after a node rejoins
  ([ADR 0040, section 14](docs/adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#amendment-2026-11-26-edges-return-home),
  [upgrading](docs/deploy/upgrading-to-0.10.md)). Also a lease renewal
  that no longer runs a node's lease out, `cluster status` and
  `cluster upgrade status` reading concurrently, and fixes to
  `actor move` and `cluster drain --process`
  ([changelog](CHANGELOG.md)).
- In `0.11.0`, nothing left behind by a restart: an idle actor's
  history compacted even when its node restarted, by one node per app
  sweeping released ownership records
  ([ADR 0042](docs/adr/0042-compacting-an-idle-actors-history.md)); the
  per-actor lease marker no longer read, with `cluster upgrade status`
  naming every app still to clean
  ([ADR 0045, section 6](docs/adr/0045-the-generation-floor-of-a-restored-app.md#as-built-in-011-2026-11-30));
  aggregation trees in Rust and TypeScript, as a preview
  ([ADR 0047](docs/adr/0047-aggregation-trees-on-the-directory.md)); and
  a PostgreSQL target for `wasmkeep feed`
  ([the feed guide](docs/change-feed.md),
  [upgrading](docs/deploy/upgrading-to-0.11.md)).
- In `0.12.0`, writes held by a peer: a class with
  `writes = "peer-held"` acknowledges a durable write once a second node,
  the actor's witness, holds it fsynced, the bucket's upload right
  behind; one node lost loses no acknowledged write, and `wasmkeep actor
  accept-loss` gives up what a lost owner and witness held together
  ([ADR 0046](docs/adr/0046-a-write-acknowledged-once-another-node-holds-it.md),
  [what saved means](docs/what-saved-means.md#opt-in-to-writes-held-by-a-peer)).
- In `0.12.0`, sharding with controlled resharding, as a preview: a
  key-value store on a map of shards, split and merged while it serves,
  in the Rust and TypeScript SDKs, with
  [`examples/sharded-kv`](examples/sharded-kv)
  ([ADR 0049](docs/adr/0049-sharding-on-the-directory.md),
  [guide](docs/kv-and-queues.md#a-store-on-a-map-preview)).
- In `0.12.0`, channels: several actors over one WebSocket, each channel
  decided by the app's front and with its own windows, and a bound on
  the bytes a node's sockets hold queued
  ([ADR 0050](docs/adr/0050-channels-several-actors-over-one-websocket.md),
  [concepts](docs/concepts.md#channels-several-actors-over-one-socket),
  [socket limits](docs/reference/socket-limits.md#queued-bytes)).
- In `0.12.0`, the heartbeat formats from before node leases and
  whole-app restore's per-actor marker writer removed, with `0.11.x` the
  last version that carries them
  ([upgrading](docs/deploy/upgrading-to-0.12.md)).
- In `0.13.0`, a PostgreSQL connector: an app declares a binding in
  `[connections]`, and its actors and front call `query`, `exec` and
  `batch` over a pool the node keeps, the URL never in the guest, with
  `--allow-connection` for private addresses, in the Rust and TypeScript
  SDKs with [`examples/pg`](examples/pg) and
  [`examples/ts-pg`](examples/ts-pg)
  ([ADR 0032](docs/adr/0032-external-databases-and-brokers.md),
  [guide](docs/connect-postgres.md),
  [upgrading](docs/deploy/upgrading-to-0.13.md)).
- In `0.13.0`, a witness store that removes the tenures it no longer
  needs, is told the landings it was owed, and tells a draining node
  whether records still name it
  ([cluster operations](docs/cluster-operations.md#an-actor-that-waits-for-its-witness)).
- In `0.13.1`, a tenure of a `peer-held` class that gets its level back
  without a release
  ([cluster operations](docs/cluster-operations.md#a-tenure-that-gets-its-level-back)).
- In `0.14.0`, components built for WASI 0.3, as experimental: an actor
  class built for the 0.3 world runs beside 0.2 classes on a node
  started with `--experimental-wasi-0-3`, Rust first, with
  [`examples/counter-p3`](examples/counter-p3)
  ([ADR 0048](docs/adr/0048-wasi-0-3-beside-0-2.md),
  [WASI 0.3](docs/wasi-0-3.md)).
- In `0.14.0`, a Redis and Valkey connector: a `kind = "redis"` binding
  in `[connections]`, and `command`, `pipeline` and `atomic` over a pool
  the node keeps, in the Rust and TypeScript SDKs with
  [`examples/redis`](examples/redis) and
  [`examples/ts-redis`](examples/ts-redis)
  ([guide](docs/connect-redis.md),
  [upgrading](docs/deploy/upgrading-to-0.14.md)).
- In `0.14.0`, the Go SDK on standard Go, and outbound HTTP and the
  key-value, queue and workflow clients for D and MoonBit, all
  Experimental ([languages](docs/languages.md)).
- In `0.14.0`, a move request with an id of its own, so that asking
  `actor move` again is safe, and immutable asset names that keep their
  bytes across deploys, both from the finalize at 0.14
  ([upgrading](docs/deploy/upgrading-to-0.14.md)).
- In `0.15.0`, connections fit for managed databases: several hosts per
  URL, PostgreSQL failover, `read-only` and `pooler = "transaction"`,
  Redis and Valkey clusters and Sentinel, and a circuit breaker and
  metrics per binding
  ([PostgreSQL](docs/connect-postgres.md), [Redis](docs/connect-redis.md),
  [upgrading](docs/deploy/upgrading-to-0.15.md)).
- In `0.15.0`, a MySQL and MariaDB connector and a NATS connector
  (publish, JetStream acknowledgement, request/reply), and PostgreSQL
  transactions across calls within one event, in the Rust and TypeScript
  SDKs with [`examples/mysql`](examples/mysql) and
  [`examples/nats`](examples/nats)
  ([MySQL](docs/connect-mysql.md), [NATS](docs/connect-nats.md)).
- In `0.15.0`, the ownership records of ended actors removed
  ([ADR 0054](docs/adr/0054-ownership-records-that-are-removed.md)), the
  passes over records and the alarm index bounded, fenced and stale node
  leases removed, and witness stores that sweep bytes no owner will land.
- In `0.15.0`, `cluster markers clean`, the per-actor lease and the 0.8
  migration tombstones removed; clean with a 0.14 `wasmkeep` first
  ([upgrading](docs/deploy/upgrading-to-0.15.md#before-you-start)).
- In `0.15.1`, a witness whose process stops is no longer taken for one
  that left, a deleted actor taken by a second node is removed again, and
  a NATS request answered "no responders" no longer leaves a
  subscription behind.

## Stretch goal: the benchmark showdown

I would love WasmKeep to be put head to head with the alternatives, measured
by someone other than me, in the style of independent performance
benchmarkers such as [Anton Putra](https://www.youtube.com/@AntonPutra): same
hardware, real load, latency percentiles, throughput, CPU and memory on a
dashboard.

Today `bench/compare` compares one workload, a counter, on WasmKeep
(Rust, Zig, C, Go on TinyGo, TypeScript and Python), `workerd` and celld,
as plain processes on one machine (`bench/run.sh`), and three nodes of
WasmKeep and celld with a node killed under writes (`bench/cluster.sh`);
the results are in [benchmarks](docs/benchmarks.md). The plan is a
comparison suite anyone can run unchanged:

- The same workloads implemented on each platform: a stateless "hello", a
  counter actor (write per request), a chat room (WebSocket fan-out), and
  wake-from-idle for many actors.
- Contenders where the comparison is fair: Cloudflare `workerd` (self-hosted),
  celld, Rivet, and Spin for the stateless case.
- Containers, a load generator, Prometheus and a Grafana dashboard; one command
  to run everything; raw results committed.
- My own numbers published only when anyone can reproduce them.

This is an aspiration and an invitation, not an endorsement by anyone named
here.

---

Want something on this list sooner, or something new on it? Open an issue. The
design decisions behind the roadmap are in [docs/adr](docs/adr).
