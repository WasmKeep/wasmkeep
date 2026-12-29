# Roadmap

WasmKeep is **alpha**: releases suit side projects,
internal tools and staging
([what it is good for today](README.md#what-it-is-good-for-today)). The latest
published release is [0.27.0](https://github.com/WasmKeep/wasmkeep/releases/tag/v0.27.0).

<a id="built"></a>
<a id="m0-hello-component"></a>
<a id="m1-actors-on-one-node"></a>
<a id="m2-cluster-and-durability"></a>
<a id="m3-first-public-release"></a>
<a id="m4-operating-a-cluster"></a>

The [changelog](CHANGELOG.md) records shipped changes and merged work for
the next release. The [upgrade guide](docs/cluster-upgrades.md)
explains compatibility requirements. See [benchmarks](docs/benchmarks.md)
for measured results. This roadmap describes priorities, not release dates or
a guarantee that every item will ship in the next version.

## Now

**[0.27.0](docs/changelog/0.27.0.md)** encrypts the files that an app already has
([how](docs/deploy/encrypting-an-app.md#the-files-of-an-app-that-is-there-already)) and lists and deletes the dead
letters of a queue page by page, in every SDK with a queue client. A release has 7 files instead of 50.
Before it, **[0.26.0](docs/changelog/0.26.0.md)** brought [scheduled jobs](docs/scheduled-jobs.md),
[limits per app](docs/deploy/several-apps.md), [HTTPS](docs/deploy/https.md),
[scheduled backups](docs/deploy/backup-and-restore.md#schedule-a-backup),
[`wasmkeep logs`](docs/monitoring.md#read-one-apps-logs) and a cluster page in the [inspector](docs/inspector.md).

## Next

| Release | Theme | Planned work |
| --- | --- | --- |
| **0.28** | Recovery and backups to trust | After two crashes in a row an actor never goes back behind an answer that it gave ([#1169](https://github.com/WasmKeep/wasmkeep/issues/1169)), and backups and restores follow the same record. A count of local copies that are not in use ([#484](https://github.com/WasmKeep/wasmkeep/issues/484)). Deploys from GitHub. |
| **0.29** | Stability, speed and measurements | No new features. The simulation runs the server's own code for ownership and uploads. The kill test also pauses a node and moves its clock. A shorter pause when a node dies, and one upload for several durable writes of a busy actor ([#816](https://github.com/WasmKeep/wasmkeep/issues/816), [designed](docs/adr/0067-answers-held-until-their-write-is-durable.md)). Fewer requests at rest. Then new measurements beside `workerd`, celld and Rivet, with everything needed to repeat them. |
| **0.30** | Comfortable to run | Drain a node or go back one deploy from the local web page, delete everything about one person, try a copy of an app with its own data, and certificates that a node orders and renews. |

Then Beta and 1.0, below. The [release gates](docs/releasing.md) apply to each release commit, with the checks of a
cluster that runs two versions. A new API, protocol or stored form belongs in a minor release. The changelog and the
published tag are the release record. [Current limits](docs/limitations.md) lists what else remains.

## The way to 1.0

| Step | What it tells you | What has to be true first |
| --- | --- | --- |
| **Alpha** | Side projects and internal tools are a good fit | Published [kill tests](docs/benchmarks.md#three-nodes-against-a-real-bucket) under load with no acknowledged durable write lost on a single node failure |
| **Beta** | Real applications, with backups | Safe partial restores of sharded maps, SQL limits within a row and a sort, passing kill tests on each minor release and once on AWS S3, and weeks of use by applications |
| **1.0** | Production | The compatibility contract below is kept from release to release; an upgrade goes one node at a time within 1.x; months of real use; a security review by someone outside the project |

**Also before 1.0:** the releases [above](#next), and a support promise for 1.x: how long a version gets fixes.

**When someone needs it,** most likely after 1.0: a kit for AI agents (today
[one example](examples/agent)); a tested guide and a Helm chart for Kubernetes; alerts
without Prometheus; a login block for apps; Google Cloud Storage and Azure Blob Storage
([ADR 0031](docs/adr/0031-google-cloud-storage-and-azure-blob-buckets.md)); gradual
rollouts; roles for operators; an SMTP connector, off until the operator turns it on.
Tell us [what you miss](https://github.com/WasmKeep/wasmkeep/issues).

## Beside the releases

**Maintainability.** Reduce duplicated maintenance work and make large
modules and release tooling easier to change. Preserve existing SDK interfaces, generated artifacts and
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
| Moves by load | Keep the feature off by default pending acceptance tests | [Moves share one socket budget](crates/wasmkeep-server/tests/cluster/load_moves.rs). [ADR 0057](docs/adr/0057-moving-running-actors-by-load.md) requires L1 and L4 to pass on two releases before proposing a change |
| Durable formats and upgrades | Check changes to actor data and SDK formats against the [compatibility rules](docs/adr/0066-what-two-sdk-releases-share.md) | Documented migration and rollback behavior, with cross-version and cross-language tests where applicable |
| Scaling patterns | Keep preview limits visible and validate improvements against the workloads in [ADR 0047](docs/adr/0047-aggregation-trees-on-the-directory.md) and [ADR 0049](docs/adr/0049-sharding-on-the-directory.md) | Published measurements meeting each pattern's acceptance criteria |
| Storage efficiency | Finish and measure the remaining work in [ADR 0056](docs/adr/0056-storage-efficiency.md) | Request and object counts attributed by family, compared with the stated model and prior release |

Wasmtime remains at 50.0.5. A later engine update needs its own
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
  additional connectors, and a `wasi:sockets` grant per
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
  native key-value or queue interfaces, and vector search.
- **Raw Linux workloads:** programs rather than components, behind
  the same routing and storage API.

## Not planned

A hosted cloud, a global anycast network, Cloudflare Workers API
compatibility, or our own JavaScript engine. WasmKeep is meant to be run by
you, for standard Wasm components.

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
