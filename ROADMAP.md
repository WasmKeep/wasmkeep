# Roadmap

WasmKeep does what it set out to do: actors with their own database, on your
servers, that go on when a server dies. The work now is to make it **ready for
production**. This page gives priorities, not dates.

## Now

**[0.32.0](CHANGELOG.md)** is the latest release, one of more than 60 since
November 2026. It is for busy apps: long SQL of one app leaves room for the
others, and a class can change how it writes while its actors are busy. Many
callers can write to one actor quickly with
[`writes = "gated"`](docs/build/what-saved-means.md), a preview.

## The way to 1.0

| Step | Good for | What it takes |
| --- | --- | --- |
| **Alpha** (now) | Side projects, internal tools, staging | Done: published [kill tests](docs/about/benchmarks.md#when-a-server-dies), where servers die under load and no confirmed durable write is lost |
| **Beta** (next) | Real applications, with backups | Safe partial restores of sharded maps. SQL limits inside a row and a sort. A kill test for each minor release that changes how data is saved, copied or moved, and one on AWS S3. Weeks of use by applications |
| **1.0** | Production | Compatible from release to release. Upgrades one node at a time within 1.x. Months of real use. A security review by someone outside the project. A promise on how long a version gets fixes |

## Next

| Work | What you get |
| --- | --- |
| New benchmarks | WasmKeep beside `workerd`, celld and Rivet, with all you need to repeat them |
| `writes = "gated"` for daily use | Fast writes to one busy actor, after its kill test and some weeks of use ([#816](https://github.com/WasmKeep/wasmkeep/issues/816)) |
| Lower bucket costs | Fewer requests and objects ([ADR 0056](docs/adr/0056-storage-efficiency.md)) |
| Busy actors that move to a lighter node | On by default, once its tests pass on two releases ([ADR 0057](docs/adr/0057-moving-running-actors-by-load.md)) |
| Sharded maps and counting trees out of preview | Data and counters that grow past one actor, measured against their targets ([ADR 0047](docs/adr/0047-aggregation-trees-on-the-directory.md), [ADR 0049](docs/adr/0049-sharding-on-the-directory.md)) |

## Later, when someone needs it

[Tell us](https://github.com/WasmKeep/wasmkeep/issues) if that is you:

- **Running it:** a tested Kubernetes guide and Helm chart, alerts without
  Prometheus, gradual rollouts, roles for operators, a bucket per app.
- **Storage:** Google Cloud Storage and Azure Blob Storage
  ([ADR 0031](docs/adr/0031-google-cloud-storage-and-azure-blob-buckets.md)), more
  targets for the change feed, one restore point for a whole app.
- **Building:** a kit for AI agents (today: [one example](examples/agent)), a
  login block, an SMTP connector, NATS messages that wake actors, other
  connectors, more languages, vector search, asynchronous WASI 0.3 actors
  ([ADR 0052](docs/adr/0052-asynchronous-variants-of-wasmkeep-actor.md)),
  components loaded while the app runs
  ([ADR 0053](docs/adr/0053-a-component-loaded-at-run-time.md)).
- **Isolation:** a separate process or microVM per app.
- **Several regions**, each with its own cluster and bucket. Until then, keep a
  cluster [near its bucket](docs/deploy/three-nodes.md#one-region).

## Not planned

- A hosted cloud.
- A worldwide edge network.
- Compatibility with the Cloudflare Workers API.
- Our own JavaScript engine.

## Wanted: an independent benchmark

I would love someone else to measure WasmKeep against the alternatives: same
hardware, real load, latency, throughput, CPU and memory. The
[benchmark suite](bench/README.md) is there to start from, and
[our own results](docs/about/benchmarks.md) say how they were made. Useful
contenders: `workerd`, Rivet, and Spin for the stateless case. Useful
workloads: a stateless "hello", a counter, a chat room, and waking many idle
actors.
