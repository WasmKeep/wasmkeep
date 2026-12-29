# WasmKeep

**Run many tiny stateful actors on servers you own, using languages whose
toolchains support WasmKeep's WASI 0.2 component interfaces.**

WasmKeep is a self-hosted platform for *actors*: small programs that each own a
piece of state (a chat room, a user's session, a game lobby, a rate limit, a
device) and handle one event at a time. Each actor is a WebAssembly component
with its own SQLite database. Think **Cloudflare Durable Objects, but for
standard Wasm components, on your own machines.**

[Documentation](https://docs.wasmkeep.dev) ·
[Your first hour](docs/tutorials/first-actor.md) ·
[What it is good for today](#what-it-is-good-for-today) (alpha) ·
[Changelog](CHANGELOG.md)

## Start here

On Linux, x86_64 or aarch64 (glibc 2.28 or newer). The latest version, into `~/.local/bin`:

```bash
curl -fsSL https://wasmkeep.dev/install.sh | sh
```

It checks the download's checksum, and its signature if you have cosign
([the script](scripts/install.sh)). One fixed version, with the script of that release:

```bash
v=0.27.0
curl -fsSL "https://raw.githubusercontent.com/WasmKeep/wasmkeep/v$v/scripts/install.sh" | sh -s -- --version "$v"
```

Or by hand:

<!-- test: download -->
```bash
v=0.27.0
f=wasmkeep-$v-$(uname -m)-unknown-linux-gnu.tar.gz
for file in "$f" SHA256SUMS; do
  curl -fsSLO "https://github.com/WasmKeep/wasmkeep/releases/download/v$v/$file"
done
```

<!-- test: install -->
```bash
grep "  $f\$" SHA256SUMS | sha256sum -c - && tar xzf "$f"
mkdir -p ~/.local/bin && install -m 755 "${f%.tar.gz}/wasmkeep" ~/.local/bin/
export PATH="$HOME/.local/bin:$PATH"
wasmkeep --version
```

Make an app in Rust ([in TypeScript](docs/tutorials/first-actor.md#2-make-an-app)
too) and run it. Rust needs [rustup](https://rustup.rs) and a C linker (`cc`: `sudo apt install build-essential`, or `sudo dnf install gcc`);
TypeScript needs Node.js 22 or later, newer than Debian 13 and Ubuntu 24.04 install it; Python
needs 3.10 or later, on Debian and Ubuntu with `python3-venv`.

<!-- test: new-rust -->
```bash
wasmkeep new hits --lang rust && cd hits
rustup target add wasm32-wasip2
```

<!-- test: dev -->
```bash
wasmkeep dev
```

In a second terminal:

<!-- test: try -->
```bash
curl -X POST localhost:8080/actor/counter/alice   # 1
curl -X POST localhost:8080/actor/counter/alice   # 2
curl localhost:8080/actor/counter/bob             # 0, another actor
```

**[Your first hour](docs/tutorials/first-actor.md)** goes on from here, with the
same app and nothing to clone: change the code, restart it, run it on three
nodes, kill the one that holds your data and see the data come back, then
restore a backup somewhere else. Then put the app on
[one server](docs/deploy/single-node.md): no account and no bucket.

On macOS and Windows there is no binary yet:
[what to do there](docs/deploy/toolchain.md#on-macos). Every file of a release
is signed: [check the signature](docs/deploy/single-node.md#1-install-the-binary).
Other ways to install, and an SDK for each language: [below](#install).

> **Status: alpha.** What works today: actors with their own SQLite
> database, one-event-at-a-time execution, hibernation, alarms that fire at
> least once, calls between actors, WebSockets that stay open while an actor
> sleeps, hot reload, and **clusters**: several nodes on one S3-compatible
> bucket, each actor on one node at a time, its database replicated to the
> bucket and restored elsewhere when a node dies (free on another node 15
> to about 16 s after its last write, then the restore;
> [how it works](docs/cluster.md#how-it-works)), and `wasmkeep deploy` for new versions of
> an app. **39 nodes killed under load in two hours on 0.18.2:
> 868,801 acknowledged durable writes, none lost, none doubled**
> ([the kill test](bench/results/2026-12-24-v0.18.2-kill-test/README.md)), and none by itself in the runs
> [on 0.19.0](bench/results/2026-12-25-v0.19.0-kill-test/README.md), which lists those that did not pass too. Plain
> writes may be lost; a durable one is answered once it is in the bucket (or on
> another node, where a class asks for that).
> [What it is good for today](#what-it-is-good-for-today), and the
> [roadmap](ROADMAP.md).
>
> **Scale, as measured so far** (before 0.1.0, builds of 2026-11-05; one
> workstation, data in RAM, in-memory bucket; [benchmarks](docs/benchmarks.md#restart-and-alarm-recovery-against-actor-count)):
> a node with 100,000 actors on its disk serves 4 ms after a restart and
> re-arms their alarms within 12 s; the 10,000 pending alarms of a node
> that dies fire on the others within about 4 minutes at default timings
> (23.2 s measured with timings at a tenth of the defaults; the 4 minutes
> is a ×10 estimate). Millions of actors are a goal, not
> yet measured.

## Why WasmKeep

- **No locks, no data races on an actor's state.** Each actor handles one
  event at a time, in arrival order. Two requests to the same chat room can
  never interleave. Different actors run in parallel, so what an actor
  learns from another actor or an outside system can still change between
  two of its events.
- **State next to the code.** Every actor gets a real SQLite database, private
  to it. No separate database to run, size or connect to.
- **Cheap when idle.** An idle actor's Wasm instance is released: it costs
  disk, plus a little host state for any open WebSocket. It wakes in about
  a millisecond on the node that holds its data (measured before 0.1.0), with
  its pending alarm and even its open WebSockets. In a cluster, a wake first
  takes the actor's ownership in the bucket: 116 ms at the median on three
  servers ([measured](docs/benchmarks.md#durable-counter-writes-and-wake-from-idle)).
- **Languages with WASI 0.2 component toolchains.** Actors implement
  WasmKeep's component interfaces; an app can be polyglot, its actors in
  different languages calling each other. SDK capabilities and runtime
  tradeoffs vary. Rust, TypeScript, Python, C, Zig and Go (TinyGo and
  standard Go) have SDKs and pass the same
  tests; D, MoonBit, Blood and Goose are experimental, and a C# counter
  builds through componentize-dotnet; more are next ([languages](docs/languages.md)). An
  actor imports WasmKeep's own interfaces (`wasmkeep:actor`, for storage,
  alarms, calls and sockets) besides WASI, so it runs on a host that
  implements them: WasmKeep today.
- **Sandboxed.** Each actor runs in its own Wasm instance with no
  filesystem, raw sockets or environment access, outbound HTTP to public
  addresses only by default (the node's own left out), and no data but its own
  database. A CPU
  budget per event, memory limits and SQL limits per actor: a guest that
  loops forever is stopped and its caller gets a 500, while other actors
  keep running. Every actor
  of a node shares one process, so this is not a boundary for hostile
  tenants yet
  ([security model](docs/security.md)).
- **Survives a dead server.** Run several nodes on one S3-compatible bucket
  and each actor's database is replicated to it; when a node dies, another
  takes its actors over (15 to about 16 s after the node's last write,
  then the restore). Writes made with `exec-durable` are
  acknowledged only once they are in the bucket, so they survive the node
  (a class may opt in to an acknowledgement once a second node
  holds the write, the bucket's upload right behind:
  [writes held by a peer](docs/what-saved-means.md#opt-in-to-writes-held-by-a-peer));
  ordinary writes are replicated right after the event and can be lost with
  the node in that moment ([the replication contract](docs/cluster.md)). No
  consensus cluster to operate: the bucket holds the leases, the ownership
  records and each actor's replicated database. A node cut off from it for
  8 s stops serving its actors until it reaches the bucket again.
- **Built to operate.** `wasmkeep cluster status` reads a cluster's state
  from the bucket alone; `wasmkeep cluster drain` empties a node before you
  replace it, moving its actors and their alarms, and `wasmkeep actor move`
  moves one; `wasmkeep secrets` keeps
  an app's secrets sealed in the bucket and changes them without a deploy;
  old history and deploys are garbage-collected
  ([running a cluster](docs/cluster.md)).
- **Yours to run.** One binary on a VPS is a complete deployment. Apache-2.0.
  No WasmKeep account or service fee. You pay your provider's compute,
  storage, request and network charges.

## Who it is for

- **Teams that like the Durable Objects programming model** but want to run
  it themselves, in Rust, TypeScript, Python, C, Zig or Go.
- **Companies that need on-premises or sovereign deployments**: everything
  runs on your hardware, and replication goes to any S3-compatible bucket
  (AWS S3, Cloudflare R2, MinIO, Ceph...).
- **SaaS products with a state for each customer**: automations, limits,
  sessions, each with its own database and resource limits, in code you wrote.
  Code your customers write is not for today: the sandbox protects the host
  from buggy actors, and is not yet a promise against a hostile one
  ([security model](docs/security.md)).
- **Edge and IoT deployments**: a single small binary per site.

It is not a replacement for Postgres and stateless servers: it is for the
parts of an application where that stack gets awkward (state many requests
fight over, WebSockets that must meet, timers, per-customer isolation).
[Who it is for, and real-world use cases](docs/use-cases.md) compares the
two and walks through each pattern.

## How it compares

| | Language of your code | Stateful actors | Self-hosted, with failover | Wake / cold start |
| --- | --- | --- | --- | --- |
| **WasmKeep** | Any WASI 0.2 component (Rust, TypeScript, Python, C, Zig, Go today) | Yes, SQLite per actor | Yes: nodes on one S3 bucket, actors free on another node 15 to about 16 s after a node dies, then the restore | ~1 ms wake on one node, 116 ms in a three-server cluster (median); ~20 µs instantiate |
| Cloudflare Workers + Durable Objects | JS/TS; Rust, Python and others via Wasm inside a JavaScript isolate | Yes | The managed platform: no. `workerd`: yes since December 2026, on one bucket ([experimental](https://workerd.dev/docs/cluster/)) | ms |
| [celld](https://daily.dev/posts/celld-self-hosted-distributed-durable-objects-sxggesxkd.md) | JavaScript | Yes, SQLite per cell | Yes (alpha), S3 as coordinator | ~4 ms wake |
| [Rivet](https://rivet.dev) | Mostly JS/TS | Yes | Yes | ms |
| [Golem](https://github.com/golemcloud/golem) | TypeScript, Rust, Go and others, compiled to Wasm | Yes, durable actors that replay recorded results | Self-hosted; not compared yet | Not compared yet |
| [Spin](https://spinframework.dev) / wasmCloud | Wasm components | No (stateless functions) | Yes | µs |

Cloudflare can run Rust and other languages, compiled to Wasm and hosted inside
a V8 JavaScript isolate with JavaScript glue, against Cloudflare's own APIs.
WasmKeep runs standard components directly on Wasmtime, with no JavaScript in
between, and you run it. [WasmKeep and Cloudflare Workers](docs/compared-with-workers.md)
says where each is the better choice, and why;
[WasmKeep and celld](docs/compared-with-celld.md) does the same for
celld, measured on one node and on three.

Our numbers come from [`bench/`](bench/) and are reproducible with
`./bench/run.sh`: see [Benchmarks](docs/benchmarks.md), including a first
comparison with Cloudflare's workerd on the same counter. WasmKeep with Rust
used 81% of workerd's server CPU per request on a 16-core workstation and
39% on a 4-vCPU VM; its memory per resident actor was about workerd's on
both (250 KB against 277 KB on the workstation). WasmKeep with TypeScript (on
QuickJS, the default engine) used about twice Rust's CPU per request.
We want this comparison measured independently too: see the
[benchmark showdown goal](ROADMAP.md#stretch-goal-the-benchmark-showdown).

## Install

- **The binary**, for Linux: [Start here](#start-here).
- **The container image**, for linux/amd64 and linux/arm64:
  `ghcr.io/wasmkeep/wasmkeep:0.27.0`
  ([running it](deploy/compose/README.md#the-image-on-its-own)). It serves apps;
  it does not build them.
- **The toolchain image**, `ghcr.io/wasmkeep/toolchain:0.21.0`, with `wasmkeep`
  and the build tools of the languages: for macOS, or to install nothing else
  ([how](docs/deploy/toolchain.md)).
- **From source**: `git clone https://github.com/wasmkeep/wasmkeep && cd wasmkeep
  && cargo build --release -p wasmkeep-cli`, with [rustup](https://rustup.rs).

To try an actor with no toolchain at all, a release carries the counter example
already built, in an archive with the ready classes that apps in every language use:

```bash
# $v as in "Start here"
c=wasmkeep-components-$v
curl -fsSL "https://github.com/WasmKeep/wasmkeep/releases/download/v$v/$c.tar.gz" |
  tar xz --strip-components=1 "$c/counter.wasm"
wasmkeep serve --actor counter=counter.wasm
```

It answers at `localhost:8080/actor/counter/<name>`, and keeps its data under
`.wasmkeep/data/`. The same counter comes in five other languages:
`counter-typescript.wasm`, `counter-python.wasm`, `counter-go.wasm` (TinyGo),
`counter-c.wasm` and `counter-zig.wasm`. The archive's README says what else is
in it, and `THIRD_PARTY_NOTICES-components.txt` there holds the notices of what is
compiled into them.

`wasmkeep new` writes a project in Rust, TypeScript, Python or Go, and in the first
two with a front (a page and an API) if you ask for one:
[what it writes](docs/tutorials/first-actor.md#starting-a-project-with-wasmkeep-new).
For the other languages, install the SDK, at the version of your server:

| Language | Install | Start from |
| --- | --- | --- |
| Rust | `cargo add wasmkeep-sdk` | [Your first hour](docs/tutorials/first-actor.md) |
| TypeScript | `npm install @wasmkeep/sdk` | [its README](sdks/typescript/README.md) |
| Python | `pip install wasmkeep` | [its README](sdks/python/README.md) |
| Go (TinyGo) | `go get github.com/wasmkeep/wasmkeep/sdks/go@v0.27.0` | [its README](sdks/go/README.md) |
| C, Zig | `wasmkeep-c-sdk-0.27.0.tar.gz`, `wasmkeep-zig-sdk-0.27.0.tar.gz` from the release | the README in each archive |

[Languages](docs/languages.md) has the trade-offs of each, with numbers.

## See it survive a kill

[Your first hour](docs/tutorials/first-actor.md#7-kill-the-node-that-holds-it)
does it with the binary alone. With containers instead,
[`deploy/compose/`](deploy/compose/README.md) runs three nodes on one
machine, sharing a MinIO bucket, with mutual TLS between them, serving the
same counter. Kill the node that runs an actor, and another node restores
it from the bucket:

```bash
git clone https://github.com/wasmkeep/wasmkeep && cd wasmkeep/deploy/compose
docker compose up -d --build     # the first build takes a few minutes; then wait a few seconds for the nodes
alice=actor/counter/alice
curl -X POST http://127.0.0.1:8081/$alice                                      # 1
node=$(curl -si -X POST http://127.0.0.1:8081/$alice | tr -d '\r' | sed -n 's/^x-wasmkeep-node: //p')
docker compose kill "$node"      # the node that just answered 2: a, b or c
[ "$node" = a ] && port=8082 || port=8081                                      # a node still up
curl -fsS --retry 40 --retry-delay 1 http://127.0.0.1:$port/$alice             # 2, after the wait
```

The actor is free 15 to about 16 s after the killed node's last heartbeat;
then another node restores it from the bucket and answers. Meanwhile a
request waits, or gets a `503` that `--retry` asks again. The `2` is there
because this counter answers a `POST` only once its write is in the bucket
(`exec-durable`); with a plain write, the last one could be lost
([what saved means](docs/what-saved-means.md)). This was tried with
Podman (`podman compose`); with Docker, the kill is not tested yet. The
[example's README](deploy/compose/README.md) has the clean stop, a new
deploy, and Prometheus and Grafana on the same cluster;
[Running a cluster](docs/cluster.md) has replication, failover and
`wasmkeep deploy` on your own nodes.

## Learn more

- [What is WasmKeep?](docs/overview.md): the model, use cases, and when *not* to use it
- [Your first hour](docs/tutorials/first-actor.md), in Rust or TypeScript
- [Languages](docs/languages.md): which languages work today and how
- [Language support policy](docs/language-support.md): the tiers, what each promises, and how a language moves
- [Concepts](docs/concepts.md): addresses, events, life cycle, storage, alarms, calls, WebSockets
- [API reference](docs/reference/api.md): every host function and hook, with its name in the Rust, TypeScript, Python, C and Zig SDKs
- [CLI reference](docs/reference/cli.md) and [metrics reference](docs/reference/metrics.md): every command, flag and metric
- [Troubleshooting](docs/troubleshooting.md): what a 503, 421, 403, 431, 408 or 409 means, a node that is not ready or will not start, and what to do; and a [glossary](docs/glossary.md)
- Deploying: [one server (VPS)](docs/deploy/single-node.md), [three nodes](docs/deploy/three-nodes.md), [back up and restore the bucket](docs/deploy/backup-and-restore.md), [what it costs](docs/deploy/cost.md)
- Examples: [counter](examples/counter), [chat room](examples/chat-room) (WebSockets),
  [rate limiter](examples/rate-limiter) (alarms), [AI agent](examples/agent) (a model over
  HTTP, a reminder tool on an alarm), [jobs](examples/jobs) (the SDK's
  [key-value and queue](docs/kv-and-queues.md) patterns, with its clients in every SDK),
  [sharded KV](examples/sharded-kv) (split and merge ranges under writes),
  [shop](examples/shop) ([calling outside APIs](docs/apis-outside.md) from an alarm),
  [orders in PostgreSQL](examples/pg) (a connection binding, writes keyed to be safe to
  retry; also [in TypeScript](examples/ts-pg)),
  [Redis and Valkey](examples/redis) (a connection binding, commands, pipelines and atomic
  blocks; also [in TypeScript](examples/ts-redis)), a
  [counter built for WASI 0.3](examples/counter-p3) (experimental, opt-in per node), and
  the counter, chat room and jobs app in TypeScript, Python, C, Zig and Go (TinyGo and standard Go), the counter,
  chat room and jobs app in D and MoonBit, a counter in C#, Blood and Goose,
  [workflows](examples/workflows) and [Watch](examples/watch), an uptime monitor (`examples/`)
- [Running a cluster](docs/cluster.md): replication, failover, forwarding, `wasmkeep deploy`
- [When a node dies, and how it scales](docs/failover-and-scaling.md): what callers get meanwhile, what adding a node does, what does not happen, and when to keep a database
- [Roadmap](ROADMAP.md): what is built, what comes next, and what is not planned
- Design decisions: [docs/adr](docs/adr); how the pieces fit: [Concepts](docs/concepts.md) and [Running a cluster](docs/cluster.md#how-it-works)
- [Security model](docs/security.md): what is protected, the limits, the known gaps; report vulnerabilities as in [SECURITY.md](SECURITY.md)

All of it also builds as a site: `./scripts/docs-site.sh` (needs
`cargo install mdbook --version 0.5.4`), then open `target/book/index.html`.

## Status

WasmKeep is young and **alpha**: releases remain pre-releases
([changelog](CHANGELOG.md)). See [current limitations](docs/limitations.md)
for the restrictions and acceptance work that remain open.

- **Works, and is tested**: everything in the status note at the top,
  each feature with automated tests, the node lease,
  replication, the alarm index, draining and moving an actor checked in
  deterministic simulation on node leases, and an internal
  security review in ten parts, done during development with AI-assisted
  adversarial review; no independent third-party audit yet
  ([security model](docs/security.md#audits)).
- **Killed under load, on the current line**: 0.18.2 on three servers and
  OVHcloud Object Storage, two hours, a node killed every three minutes, 39 in
  all. 868,801 acknowledged durable writes: none lost, none doubled, read through
  each node and from the bucket alone. All 312 alarms fired. An actor of a killed
  node takes writes again in 20.8 s at the median, 24.5 s at worst. Two plain
  writes were lost, as the contract permits
  ([gates, numbers and what it does not cover](bench/results/2026-12-24-v0.18.2-kill-test/README.md)).
- **Again on 0.19.0**, eight runs, the longest three hours: servers killed, stopped and started, actors held
  for longer than their history is kept, and a node killed together with its witness. No
  acknowledged durable write was lost by itself and none doubled; where a node and its witness died together and the loss
  was accepted, the newest 2 s at most. Four runs passed; the others are listed with the
  reason ([results](bench/results/2026-12-25-v0.19.0-kill-test/README.md)).
- **A short one on 0.20.1**, two hours, 39 nodes killed: 647,561 acknowledged durable writes, none lost, none doubled;
  the other cells of the test were not run ([results](bench/results/2026-12-26-v0.20.1-kill-test/README.md)).
- **Earlier, on real infrastructure**: three-node soaks against Cloudflare
  R2 and OVHcloud Object Storage, from a desktop and from three VPS next
  to the bucket, 36 nodes killed under load without losing or duplicating
  an acknowledged durable write (builds from before 0.1.0)
  ([benchmarks](docs/benchmarks.md#three-nodes-against-a-real-bucket)).
- **On node leases** (one lease per node, which replaced one per actor:
  [ADR 0020](docs/adr/0020-one-lease-per-node.md)): a twelve-hour soak
  before 0.1.0 (build `82dab617`)
  with no acknowledged durable writes lost or duplicated over 35 kills,
  writable again in 18.2 s at the median, 24.4 s at p99. Those historical
  runs included a 90 s recovery (most of it a 56 s restore) and durable
  write p99 about 1.7 times that of per-actor leases, measured side by side
  ([benchmarks](docs/benchmarks.md#three-nodes-against-a-real-bucket)).
  After the upload and restore fixes, the 0.4.2 candidate
  (`563cb94`, in 0.4.2) ran for two hours: 39 kills, 378,472 acknowledged durable
  writes, none lost or duplicated; writable again at 17.4 s median,
  22.5 s p99 and 29.0 s maximum. One plain write was lost, as the contract
  permits ([result CSV](bench/results/2026-11-14-563cb94-soak-ovh-bhs-3vps-2h-0.4.2-rc.csv)).
- **Not yet**: weeks of real traffic, a run against AWS S3. What is left is on the [roadmap](ROADMAP.md).

### What it is good for today

- **Side projects, internal tools, prototypes and staging,** on one server or
  three, with code you wrote or trust. Set up
  [backups](docs/deploy/backup-and-restore.md) and try a restore once, as for
  any database; use durable writes for what must not be lost.
- **Not yet:** the only copy of data you cannot lose, or code from people you do
  not trust. Before 1.0 a minor version may change the interface or a format;
  each comes with an [upgrade guide](docs/deploy/upgrading-to-0.18.md).
- **Read first** if you restore a part of a sharded map whose shards are written in
  TypeScript, or built with a Rust SDK before 0.19: that can lose acknowledged writes. Move
  the map to the release's classes first ([current limits](docs/limitations.md)).

If you run WasmKeep for something real, I would like to hear what worked and
what did not: [open an issue](https://github.com/WasmKeep/wasmkeep/issues/new).

## Contributing

Contributions are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md). Your first
pull request asks you to sign the [CLA](CLA.md), with one comment.

## License

Copyright 2026 Julien Turbide. Licensed under the Apache License 2.0
([LICENSE](LICENSE), [NOTICE](NOTICE)). The name is covered by
[TRADEMARK.md](TRADEMARK.md).
Dependencies and what you inherit when you ship an actor:
[Licensing and compliance](docs/legal.md).

Cloudflare, Durable Objects, AWS, S3 and the other product names in these
docs belong to their owners. They are named only to describe and compare;
WasmKeep is not affiliated with or endorsed by any of them.

## Authors

- **Julien Turbide** (Nuagerie): the idea, the
  design and architecture, every decision on scope and priorities, review
  of every change, and running it.
- **Claude** (Anthropic), through Claude Code: most of the implementation,
  tests, simulations, benchmarks and documentation, and adversarial
  reviews of designs and code.
- **Codex** (OpenAI): whole features, each with its tests and
  documentation, among them online and scheduled backups, scheduled jobs,
  limits for each app, the bucket connector, the record of changes, usage
  for each app, alerts, and `wasmkeep logs`; and planning, repairs, audits
  and adversarial reviews.
- **Kimi** (Moonshot AI): implementation and reviews, as second opinions
  on designs and code.

## History and use of AI

I wanted a Durable Objects-style platform I could run myself, with actors
in languages with WASI 0.2 component toolchains and their data in a bucket
I own, without a WasmKeep service fee. WasmKeep is that, and it is also an
experiment: how far infrastructure software can go when
AI writes most of the code under a human's design and review.

It started from a design document I wrote: the architecture, the
guarantees, the milestones and the rules of the codebase. Its decisions are
recorded in the [ADRs](docs/adr). It is written with AI models: Claude in
Claude Code wrote most of it, Codex built many of its features and
reviewed much of the rest, and Kimi helped with parts and reviews. I set the direction
and the priorities, take the decisions the ADRs record, and review and
merge every change; the models write most of the code, the tests and the
docs.

What keeps that honest is the same as for any codebase, applied
strictly:

- **Finished changes land in batches.** Several reviewed changes are tested
  together and go to `main` as one pull request, with the required hosted checks
  on its last commit; each change keeps its own tests and docs. Full CI runs
  after the merge and on release branches, adding the other Linux architecture,
  S3, PostgreSQL and language suites; macOS runs nightly. A release requires the
  full-suite gate on its selected commit, or on its parent when the release
  commit changes only version numbers and notes
  ([the validation flow](CONTRIBUTING.md#building-and-testing)). Some tests
  remain sensitive to timing on shared runners; a passing subset is not
  presented as a full run.
- **A bug fix starts with a failing test**; anything about ordering,
  leases or failover gets a simulation case.
- **Risky changes get adversarial reviews**: independent reviewers that
  try to break a design or a diff, each finding checked before it counts.
  The lease redesign in [ADR 0020](docs/adr/0020-one-lease-per-node.md)
  went through several rounds.
- **Numbers come from files** written by the benchmark scripts, never
  from memory, and the docs say what was not measured.
- **Decisions are written down** in the ADRs, including the ones revised
  after a mistake.

Branch commits and release tags are signed with my key; pull requests
are squash-merged, so commits on main carry GitHub's signature. They are
in my name: I answer for every one of them.
