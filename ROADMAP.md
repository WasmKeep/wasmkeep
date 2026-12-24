# Roadmap

What is released, what is being worked on, and what still needs a design
or evidence. WasmKeep is **alpha**: releases suit side projects,
internal tools and staging
([what it is good for today](README.md#what-it-is-good-for-today)). The latest
published release is [0.18.3](https://github.com/WasmKeep/wasmkeep/releases/tag/v0.18.3).

The [changelog](CHANGELOG.md) records shipped changes and merged work for
the next release. The [upgrade guides](docs/deploy/upgrading-to-0.18.md)
state compatibility requirements; [benchmarks](docs/benchmarks.md) hold
measured results. This roadmap describes priorities, not release dates or
a guarantee that every item will ship in the next version.

## Now

**0.18 is the current line; 0.19 is being built.** 0.18.0 brought restores that
check first and limits that hold, with no new storage format:
[upgrading to 0.18](docs/deploy/upgrading-to-0.18.md) says what can stop a node or
an app that worked on 0.17. Three patches followed, all worth having soon:

- **[0.18.1](docs/changelog/0.18.1.md):** a write with `RETURNING` that answered an
  error could be there all the same, and a group of writes under a `SAVEPOINT`
  could be kept in part.
- **[0.18.2](docs/changelog/0.18.2.md):** `check` on a sharded map no longer says
  clean while a shard serves old rows (the fix is in the SDKs: build your app
  again), and the files of `wasmkeep feed` with `--secrets-key` are private.
- **[0.18.3](docs/changelog/0.18.3.md):** an idle limit no longer deletes the parts
  of a sharded map; if you set `expire-after-idle` on one, take it off first.
  `actor restore --from` finds every actor of a backup.

What 0.18.0 itself changed:

- **Backups.** A restore of many small objects is 10 to 30 times faster, measured at
  200 ms a request. A restore in place reads the backup's files before it removes
  anything, and aborting one no longer loses the app's files. `backup verify`
  reads the files' content.
- **Restoring one actor.** `actor restore` refuses an actor of a sharded map that is
  not held, and an actor can tell that its caller was restored.
- **What an app may do.** Outbound HTTP to the node's own addresses needs
  `--allow-outbound`; SQL that runs past its limits stops sooner, and stops when its
  event is cut.
- **Operating.** A connection URL file that others can open is refused, a drain
  ends however long an actor's queue is unless it stays full, and
  `wasmkeep_app_up` shows an app that does not run.

The [release gates](docs/releasing.md) apply to each selected release
commit, including relevant cluster compatibility checks. A new API,
protocol or storage-format floor belongs in a minor release. The changelog
and published tag are the release record.

**Restoring a part of a sharded map can still lose acknowledged writes.** No
0.18 fixes that: its shards behave as those of 0.17. Follow the
[hold, check and repair procedure](docs/deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check).
[Current limits](docs/limitations.md) lists what else remains.

## The way to 1.0

WasmKeep is alpha since 2026-12-24. Each step is earned by what is on its line, not by a date:

| Step | What it tells you | What has to be true first |
| --- | --- | --- |
| **Alpha** | Side projects and internal tools are a good fit | Servers killed under load on the current release, no acknowledged durable write lost, and the result published: **reached with 0.18.2** ([the kill test](bench/results/2026-12-24-v0.18.2-kill-test/README.md)) |
| **Beta** | Real applications, with backups | The known ways to lose writes in a [restore of a part of a sharded map](docs/limitations.md) are closed; SQL limits hold inside one row and one sort; the kill test passes on each minor release, and once on AWS S3; applications have run for weeks |
| **1.0** | Production | The compatibility contract below is kept from release to release; an upgrade goes one node at a time within 1.x; months of real use; a security review by someone outside the project |

**Also before 1.0,** decided on 2026-12-24, in this order and after the work under
[Next](#next). Each starts with its design, and what helps developers may come
before what helps operators:

1. **A ready-made browser client** with live updates and reconnection. Today the
   [React guide](docs/build/react.md) has you write it.
2. **AI agents:** a guide, a template and what an agent needs around one actor for
   each agent. Today there is [one example](examples/agent).
3. **Kubernetes:** a tested guide and a Helm chart.
4. **Alerts, and a web page to watch and manage a cluster.** Today's
   [inspector](docs/inspector.md) is local and read-only.
5. **Google Cloud Storage and Azure Blob Storage**
   ([ADR 0031](docs/adr/0031-google-cloud-storage-and-azure-blob-buckets.md)).
6. **A record of who changed what:** deploys, secrets, moves, deletes, restores.
7. **A connector for external buckets** (S3 API), beside PostgreSQL, MySQL, Redis and
   NATS: an app reads, writes, lists and signs links in a bucket of its own.
8. **APIs outside:** a guide (retries, timeouts, keys against doubles, webhooks, sending
   mail through a provider), and answers read as a stream in every main language.
9. **Limits and usage per app.**
10. **Gradual rollouts:** a part of the traffic to a new version first.
11. **Roles for operators:** someone who may look and not delete.
12. **A test kit for app developers,** with "the node dies here".
13. **Easier install, and a support promise for 1.x:** how long a version gets fixes.
14. **An SMTP connector,** off until the operator turns it on.

## Next

In no fixed order, and with no date:

- **The fixes for restoring a part of a sharded map**
  ([#835](https://github.com/WasmKeep/wasmkeep/issues/835),
  [#836](https://github.com/WasmKeep/wasmkeep/issues/836),
  [#919](https://github.com/WasmKeep/wasmkeep/issues/919),
  [#920](https://github.com/WasmKeep/wasmkeep/issues/920),
  [#922](https://github.com/WasmKeep/wasmkeep/issues/922),
  [#930](https://github.com/WasmKeep/wasmkeep/issues/930),
  [#932](https://github.com/WasmKeep/wasmkeep/issues/932),
  [#943](https://github.com/WasmKeep/wasmkeep/issues/943)), in the Rust and
  TypeScript SDKs.
- **Actor state encrypted in the bucket**, per app and opt-in
  ([ADR 0051](docs/adr/0051-actor-state-encrypted-in-the-bucket.md), proposed).
  This is the main work for 0.19. Backups, restores and checks of an encrypted
  app are in the sources, and so are its keys; the nodes' part is being built.
  No release encrypts anything yet.
- **An app's files encrypted too**, after its actor state
  ([#967](https://github.com/WasmKeep/wasmkeep/issues/967)).
  Until then, files stay readable in the bucket.
- **A limit on the computation of a single SQL row,** which no budget stops today
  ([security](docs/security.md)), and long SQL of one app that weighs less on the
  others. Both are in review.
- **A restored actor that waits until calls from before its restore are over,**
  about 31 s, and `actor restore` that refuses to put a shard back to before its
  last split or merge. Both are in review.
- **Alerts:** a node that tells you when something needs you. This needs a design
  first; today there are [metrics and a file of alert rules](docs/monitoring.md).

**Maintainability.** Reduce duplicated maintenance work and make large
modules and release tooling easier to change. The largest test
modules are split, and one script keeps the packaged copies of the WIT files
the same; the larger source modules are still to do. Preserve existing SDK interfaces, generated artifacts and
compatibility checks. Each change must identify what it removes or
simplifies and validate the affected behavior; moving files alone is not
an improvement. This work has no release of its own and
promises no new features. Any change requiring a new API or format moves
to a minor release.

**Finish the existing safety and acceptance work before widening
claims.** These tracks can progress beside the maintenance work; they do
not all gate the same patch:

| Track | Remaining work | Completion evidence |
| --- | --- | --- |
| Shard restores | Keep the newest copy of a range in the cases listed above | A reviewed compatibility contract and restore/cancellation coverage in both implementing SDKs |
| Moves by load | Keep the feature off by default while [#799](https://github.com/WasmKeep/wasmkeep/issues/799) remains open | Cumulative socket-budget coverage across live moves, plus ADR 0057's L1 and L4 cells passing on two releases |
| Durable formats and upgrades | Complete the outstanding actor-local and SDK compatibility work in [#480](https://github.com/WasmKeep/wasmkeep/issues/480) | Documented migration and rollback behavior, with cross-version and cross-language tests where applicable |
| Scaling patterns | Keep preview limits visible and validate improvements against the workloads in [ADR 0047](docs/adr/0047-aggregation-trees-on-the-directory.md) and [ADR 0049](docs/adr/0049-sharding-on-the-directory.md) | Published measurements meeting each pattern's acceptance criteria |
| Storage efficiency | Finish and measure the remaining work in [ADR 0056](docs/adr/0056-storage-efficiency.md) | Request and object counts attributed by family, compared with the stated model and prior release |

Wasmtime remains at 50.0.5 in 0.18. A later engine update needs its own
validation. WASI 0.3 remains experimental
([ADR 0048](docs/adr/0048-wasi-0-3-beside-0-2.md)).

## After that

Feature releases are scoped after their designs and dependencies are
settled. No version number or delivery date is assigned to these items:

- **Asynchronous variants of `wasmkeep:actor`** for components built for
  WASI 0.3 ([ADR 0052](docs/adr/0052-asynchronous-variants-of-wasmkeep-actor.md),
  proposed).
- **A component loaded at run time**, with only the capabilities its
  caller grants, designed for both WASI worlds
  ([ADR 0053](docs/adr/0053-a-component-loaded-at-run-time.md), proposed).
- **Languages, continued:** TypeScript, Python and TinyGo on the 0.3
  world as their tools support it; more SDK coverage where a workload
  needs it. Current support is in the [language tiers](docs/languages.md).

Before stable **1.0**, finish the compatibility contract for rolling
upgrades within 1.x, one node at a time; validate upgrade and failure
behavior; and complete the operator documentation. Performance targets
on dedicated hardware, comparisons with celld on a cloud bucket and AWS
S3 measurements follow the finished feature set, then an optimization
pass. Routine regression checks continue meanwhile, with the hardware,
workload and limitations stated alongside every result.

## Later, on demand

These need a concrete workload or an explicit scope decision. They do
not block the patch and maintenance batches above.

- **More change-feed sinks** after PostgreSQL, using the same ordering
  and resume contract.
- **More of `wasmkeep:connect`:** NATS subscriptions that wake actors,
  connectors beyond the existing four, and a `wasi:sockets` grant per
  class for a protocol no connector covers
  ([ADR 0032](docs/adr/0032-external-databases-and-brokers.md)).
- **Isolation tiers per app:** a sandboxed process per app, then an
  operator-supplied launcher for a microVM or another isolation system.
  Each tier must document what it protects against; WasmKeep does not
  manage microVMs or choose a tenant's tier.
- **Whole-app point-in-time restore with an explicit cross-actor
  consistency contract.** Existing backups and restores do not promise
  an application-wide consistent transaction.
- **A bucket per app**, so its data can stay in its owner's account or
  a chosen country; this needs a design first.
- **Multi-region:** an actor's home region, a cluster and bucket per
  region. Until then, keep a cluster near its bucket
  ([why](docs/deploy/three-nodes.md#one-region)).
- **Other demand-led work:** additional client and guest languages,
  native key-value or queue interfaces, vector search, cron triggers and
  built-in TLS.
- **M5, raw Linux workloads:** programs rather than components, behind
  the same routing and storage API.

Automatic resharding and moves by load are already opt-in features of
0.17.0, not demand-led proposals. Their limits and remaining acceptance
work are described above.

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
([changelog](docs/changelog/0.1.0.md)). What is left of it is under [Now](#now) and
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
  a release gate ([changelog](docs/changelog/0.8.1.md),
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
  ([changelog](docs/changelog/0.9.0.md)).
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
  ([changelog](docs/changelog/0.10.0.md)).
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

- In `0.16.0`, aggregation and sharding wire contracts with shared
  conformance vectors, Go and Python callers, shard hold/check/repair
  tools and boundary moves; cluster-wide connection-pool limits and
  binding-scoped connection destinations
  ([changelog](docs/changelog/0.16.0.md),
  [upgrading](docs/deploy/upgrading-to-0.16.md)). The scaling patterns
  remain preview.
- In `0.16.1`, aggregation progress under the default CPU budget,
  cheaper alarm-index updates, fairer removal of ended actors, improved
  shard-copy scheduling and status, outbound HTTP in Python/C/Zig, and
  `wasmkeep build` for supported reactor modules
  ([changelog](docs/changelog/0.16.1.md)).
- In `0.17.0`, opt-in automatic resharding on a Rust keeper and moves of
  running actors by load; C and Zig scaling-pattern callers; shard
  repair that preserves copies under the documented hold procedure;
  shared heartbeat reads, a change marker per app after finalization,
  single-read snapshots, and connector-error hardening
  ([changelog](docs/changelog/0.17.0.md),
  [upgrading](docs/deploy/upgrading-to-0.17.md)). The remaining restore
  limitations are listed under [Next](#next); neither automatic feature is on
  by default.
- In `0.17.1` to `0.17.6`, fixes: moves, drains and shard repair; secrets and
  the inspector's launch token; stricter command checks in the connectors;
  restores straight from an archive in another account or region; and actors
  expired or files seen after a delete
  ([changelog](docs/changelog/0.17.6.md)).
- In `0.18.0`, restores that check first and limits that hold: faster restores
  of many small objects, `backup verify` that reads the files, outbound HTTP to
  the node's own machine only when allowed, SQL that stops closer to its limits
  ([changelog](docs/changelog/0.18.0.md),
  [upgrading](docs/deploy/upgrading-to-0.18.md)).
- In `0.18.1` and `0.18.2`, fixes: writes with `RETURNING` and `SAVEPOINT`;
  `check` of a sharded map after a restore; the feed's private files; sockets
  and requests around a move, and on a slow bucket
  ([0.18.1](docs/changelog/0.18.1.md), [0.18.2](docs/changelog/0.18.2.md)).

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
