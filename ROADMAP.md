# Roadmap

What is released, what is being worked on, and what still needs a design
or evidence. WasmKeep is **alpha**: releases suit side projects,
internal tools and staging
([what it is good for today](README.md#what-it-is-good-for-today)). The latest
published release is [0.18.7](https://github.com/WasmKeep/wasmkeep/releases/tag/v0.18.7).

The [changelog](CHANGELOG.md) records shipped changes and merged work for
the next release. The [upgrade guides](docs/deploy/upgrading-to-0.18.md)
state compatibility requirements; [benchmarks](docs/benchmarks.md) hold
measured results. This roadmap describes priorities, not release dates or
a guarantee that every item will ship in the next version.

## Now

**0.18 is the current line; 0.19 is being built.** 0.18.0 brought restores that
check first and limits that hold, with no new storage format:
[upgrading to 0.18](docs/deploy/upgrading-to-0.18.md) says what can stop a node or
an app that worked on 0.17. Seven patches followed, all worth having soon:

- **[0.18.1](docs/changelog/0.18.1.md):** a write with `RETURNING` that answered an
  error could be there all the same, and a group of writes under a `SAVEPOINT`
  could be kept in part.
- **[0.18.2](docs/changelog/0.18.2.md):** `check` on a sharded map no longer says
  clean while a shard serves old rows (the fix is in the SDKs: build your app
  again), and the files of `wasmkeep feed` with `--secrets-key` are private.
- **[0.18.3](docs/changelog/0.18.3.md):** an idle limit no longer deletes the parts
  of a sharded map; if you set `expire-after-idle` on one, take it off first.
  `actor restore --from` finds every actor of a backup.
- **[0.18.4](docs/changelog/0.18.4.md):** an idle limit no longer deletes the parts of
  an aggregation tree or of a large room, `actor delete` can no longer delete an actor
  created after it answered, and the snapshot script of our guide for a single server
  copies the databases: until now its copies held no data. Build C and D actors again.
- **[0.18.5](docs/changelog/0.18.5.md):** an actor of a `peer-held` class no longer
  answers `503` for good after the node that held it for over an hour is lost. No write
  was lost. If you use no such class, there is no hurry.
- **[0.18.6](docs/changelog/0.18.6.md):** closes a group of faults that could lose data in
  rare moments, such as a node that dies or an answer of the bucket that is lost at one
  exact point: in deletes, files, alarms, idle limits, `actor restore`, backups beside a
  restore, and repairs of sharded maps. Upgrade soon, and build an app that calls
  `Admin::repair` again.
- **[0.18.7](docs/changelog/0.18.7.md):** `flush` no longer says that everything is durable
  when the writes of an event that was cut never reached the bucket, and an alarm set in the
  first moments after a node started fires on time. Upgrade soon if you run a cluster.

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

**Already in the sources for 0.19**
([every change](docs/changelog/unreleased.md),
[upgrading to 0.19](docs/deploy/upgrading-to-0.19.md)):

- SQL limits that stop the computation of a single row and a sort too
  ([security](docs/security.md)).
- A restored actor waits until calls from before its restore are over, about 31 s,
  and `actor restore` refuses to put a shard back to before its last split or
  merge.

## The way to 1.0

WasmKeep is alpha since 2026-12-24. Each step is earned by what is on its line, not by a date:

| Step | What it tells you | What has to be true first |
| --- | --- | --- |
| **Alpha** | Side projects and internal tools are a good fit | Servers killed under load on the current release, no acknowledged durable write lost, and the result published: **reached with 0.18.2** ([the kill test](bench/results/2026-12-24-v0.18.2-kill-test/README.md)) |
| **Beta** | Real applications, with backups | The known ways to lose writes in a [restore of a part of a sharded map](docs/limitations.md) are closed; SQL limits hold inside one row and one sort; the kill test passes on each minor release, and once on AWS S3; applications have run for weeks |
| **1.0** | Production | The compatibility contract below is kept from release to release; an upgrade goes one node at a time within 1.x; months of real use; a security review by someone outside the project |

**Also before 1.0,** decided on 2026-12-24, after the work under [Next](#next). It is
what nearly every application needs; each starts with its design:

- **Easier install.**
- **A test kit for app developers,** with "the node dies here".
- **A ready-made browser client** with live updates and reconnection. Today the
  [React guide](docs/build/react.md) has you write it.
- **A connector for external buckets** (S3 API), beside PostgreSQL, MySQL, Redis and
  NATS: an app reads, writes, lists and signs links in a bucket of its own.
- **APIs outside:** a guide (retries, timeouts, keys against doubles, webhooks, sending
  mail through a provider), and answers read as a stream in every main language.
- **Limits and usage per app.**
- **A record of who changed what:** deploys, secrets, moves, deletes, restores.
- **A support promise for 1.x:** how long a version gets fixes.

**When someone needs it,** and before or after 1.0: a kit for AI agents (today
[one example](examples/agent)); a tested guide and a Helm chart for Kubernetes; alerts,
and a web page to manage a cluster; Google Cloud Storage and Azure Blob Storage
([ADR 0031](docs/adr/0031-google-cloud-storage-and-azure-blob-buckets.md)); gradual
rollouts; roles for operators; an SMTP connector, off until the operator turns it on.
Tell us [what you miss](https://github.com/WasmKeep/wasmkeep/issues).

## Next

In no fixed order, and with no date:

- **The fixes for restoring a part of a sharded map**, in the Rust and
  TypeScript SDKs. [#835](https://github.com/WasmKeep/wasmkeep/issues/835)
  lists every known case.
- **Actor state encrypted in the bucket**, per app and opt-in
  ([ADR 0051](docs/adr/0051-actor-state-encrypted-in-the-bucket.md), proposed).
  It comes after 0.19 and after a release that only makes things smaller. Backups,
  restores and checks of an encrypted app are in the sources, and so are its keys;
  the nodes' part is being built. No release encrypts anything yet, and 0.19 serves no
  encrypted app.
- **An app's files encrypted too**, after its actor state
  ([#967](https://github.com/WasmKeep/wasmkeep/issues/967)).
  Until then, files stay readable in the bucket.
- **Long SQL of one app that weighs less on the others.**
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
| Shard restores | Keep the newest copy of a range in the cases listed in [#835](https://github.com/WasmKeep/wasmkeep/issues/835) | A reviewed compatibility contract and restore/cancellation coverage in both implementing SDKs |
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

- Languages: SDKs for Rust, TypeScript (QuickJS by default,
  [ADR 0018](docs/adr/0018-quickjs-the-default-typescript-engine.md)),
  Python, Go, C/C++ and Zig; D, MoonBit and C# are experimental
  ([tiers and numbers](docs/languages.md)).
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
- [Watch](examples/watch), an uptime monitor built on WasmKeep; and in `0.2.0` a comparison
  with celld on one machine
  ([WasmKeep and celld](docs/compared-with-celld.md)).

### M4: Operating a cluster

Started alongside M3; what is left of it is under [Now](#now) and
[Next](#next). By subject, as it is today; the [changelog](CHANGELOG.md)
says which release brought what.

- **Apps.** A front for each app, deployed, versioned and rolled back with
  its classes ([ADR 0023](docs/adr/0023-the-front.md)); each app owns its
  actors' state
  ([ADR 0022](docs/adr/0022-app-owned-state-and-the-one-time-migration.md));
  a [project file](docs/project-file.md), `wasmkeep.toml`, and
  `wasmkeep new`; [files](docs/files.md) and
  [static assets](docs/static-assets.md); rate limits per node
  ([ADR 0036](docs/adr/0036-per-node-ingress-rate-limits.md)); several apps
  per process ([the node file](docs/reference/node-file.md)), for one
  owner's apps and trusted tenants.
- **Actors that move and end.** Draining a node and moving one actor
  ([ADR 0014](docs/adr/0014-draining-a-node-and-moving-an-actor.md),
  [ADR 0017](docs/adr/0017-moving-one-actor.md)); placement at wake-up
  ([ADR 0041](docs/adr/0041-placement-at-wake-up.md)); moves by load, off by
  default ([ADR 0057](docs/adr/0057-moving-running-actors-by-load.md));
  deleting an actor or an app, and expiry of idle actors
  ([ADR 0028](docs/adr/0028-actors-that-end.md)).
- **Writes.** `strict` by default; `batched`
  ([ADR 0034](docs/adr/0034-batched-plain-writes.md)) and `peer-held`
  ([ADR 0046](docs/adr/0046-a-write-acknowledged-once-another-node-holds-it.md))
  per class ([what saved means](docs/what-saved-means.md)).
- **Failover.** A request for a dead node's actor waits for the takeover
  instead of being refused
  ([what a caller sees](docs/failover-and-scaling.md)).
- **Backups and data.** Online backup, whole-app and single-actor restore
  ([back up and restore](docs/deploy/backup-and-restore.md)), export and
  read-only SQL ([guide](docs/actor-data-access.md)), a
  [change feed](docs/change-feed.md) to Parquet and PostgreSQL, a read-only
  [inspector](docs/inspector.md).
- **Upgrades.** One node at a time, ended by `wasmkeep cluster upgrade
  finalize` ([ADR 0043](docs/adr/0043-rolling-upgrades.md),
  [how](docs/cluster-upgrades.md)).
- **Checks and telemetry.** `cluster diagnose` for what a
  [bucket](docs/deploy/buckets.md) does, `cluster verify` for
  [what it holds](docs/cluster-operations.md#verifying-a-bucket);
  [metrics, alert rules](docs/monitoring.md) and optional traces
  ([ADR 0044](docs/adr/0044-traces.md)).
- **Secrets** sealed in the bucket, changed without a deploy or a restart
  ([ADR 0016](docs/adr/0016-secrets-in-the-bucket.md)).
- **What a cluster asks of its bucket.** Idle actors' history compacted
  ([ADR 0042](docs/adr/0042-compacting-an-idle-actors-history.md)), ended
  actors' records and old node leases removed
  ([ADR 0054](docs/adr/0054-ownership-records-that-are-removed.md)), and few
  requests at rest
  ([what an idle cluster asks](docs/cluster.md#what-an-idle-cluster-asks-of-the-bucket)).
- **SDK patterns.** [Key-value and queues](docs/kv-and-queues.md),
  [workflows](docs/workflows.md), a [database](docs/database.md) kept by one
  actor, [typed clients](docs/typed-clients.md), several calls at once
  ([ADR 0025](docs/adr/0025-calling-several-actors-at-once.md)).
  [Languages](docs/languages.md) says which SDK has what.
- **Sockets.** Rooms that wake where their sockets are
  ([ADR 0024](docs/adr/0024-socket-home.md)), sockets through the front
  ([ADR 0027](docs/adr/0027-sockets-through-the-front.md)), several actors
  over one WebSocket
  ([ADR 0050](docs/adr/0050-channels-several-actors-over-one-websocket.md)),
  and a room past one actor
  ([ADR 0040](docs/adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md)):
  4,500 clients at 10 messages/s with delivery p99 under 1 s, on three nodes
  and a real bucket
  ([measured on 0.8.0](docs/benchmarks.md#a-big-room-on-three-nodes-080)).
- **Scaling patterns, in preview.** Aggregation trees
  ([ADR 0047](docs/adr/0047-aggregation-trees-on-the-directory.md)) and
  sharded maps, split and merged while they serve
  ([guide](docs/kv-and-queues.md#a-store-on-a-map-preview)), by hand or,
  opt-in, by size.
- **Connections** ([guide](docs/connections.md)) to
  [PostgreSQL](docs/connect-postgres.md), [MySQL and
  MariaDB](docs/connect-mysql.md), [Redis and Valkey](docs/connect-redis.md)
  and [NATS](docs/connect-nats.md), over a pool the node keeps, the URL never
  in the guest.
- **WASI 0.3 components**, experimental, beside 0.2 classes on a node started
  with `--experimental-wasi-0-3` ([WASI 0.3](docs/wasi-0-3.md)).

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
