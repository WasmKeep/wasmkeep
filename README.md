# WasmKeep

WasmKeep runs **stateful actors on your own servers**. Write a WebAssembly
component once and give each chat room, device or customer a name. WasmKeep
creates an actor for each name, with its own SQLite database. The actor
handles one event at a time. Different actors run in parallel.

If you know Cloudflare Durable Objects, the model will feel familiar.
You choose the machines, the language and, for a cluster, the bucket
that holds your data. A single server needs no bucket.

[Documentation](https://docs.wasmkeep.dev) ·
[Your first hour](docs/tutorials/first-actor.md) ·
[What it is good for today](#what-it-is-good-for-today) (alpha) ·
[Changelog](CHANGELOG.md)

<a id="install"></a>

## Start here

Install WasmKeep 0.30.0 on Linux (x86_64 or aarch64, glibc 2.28 or newer).
You need `curl`. For this Rust example, install [rustup](https://rustup.rs)
with Rust 1.97 or later and a C linker (`sudo apt install build-essential`
on Debian or Ubuntu, `sudo dnf install gcc` on Fedora).

<!-- test: download -->
```bash
v=0.30.0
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

Check for `OK` and the version number. The checksum detects a damaged
download. To check who built the binary, [verify the signature](docs/deploy/single-node.md#1-install-the-binary).

Create a counter app and add the Rust target it uses.

<!-- test: new-rust -->
```bash
wasmkeep new hits --lang rust && cd hits
rustup target add wasm32-wasip2
```

Build the app and leave the development server running.

<!-- test: dev -->
```bash
wasmkeep dev
```

In a second terminal, increment one counter twice and read another.

<!-- test: try -->
```bash
curl -X POST localhost:8080/actor/counter/alice   # 1
curl -X POST localhost:8080/actor/counter/alice   # 2
curl localhost:8080/actor/counter/bob             # 0, another actor
```

The URL names the class (`counter`) and the actor (`alice` or `bob`).
Both run the same code. Each has its own count. Save a change to the
handler and `wasmkeep dev` rebuilds it. Restart the server in the same
directory and the counts are still there.

If a reply gets lost, retrying this `POST` counts the hit twice.
[Your first hour](docs/tutorials/first-actor.md#4-change-the-handler)
shows how to give each hit an ID so a retry counts only once. Continue
with the same app to try three nodes and restore a backup.

For other setups, see the [installer](docs/tutorials/first-actor.md#other-ways-to-install),
[prebuilt counter](docs/tutorials/first-actor.md#try-the-counter-without-a-compiler),
[source build](docs/tutorials/first-actor.md#building-from-source),
[server image](deploy/compose/README.md#the-image-on-its-own) and
[toolchain image](docs/deploy/toolchain.md). There is no native release
binary for macOS or Windows. See [the tutorial](docs/tutorials/first-actor.md)
for options on those systems.

## What it is good for today

WasmKeep is **alpha**. Use it for side projects, internal tools, prototypes
and staging with code you trust. Keep [backups](docs/deploy/backup-and-restore.md)
and test a restore. Keep another copy of data you cannot afford to lose.
Before 1.0 a minor release can change an interface or a stored format.
Read the [upgrade guide](docs/cluster-upgrades.md) before changing versions.

A good use case has many independent pieces of state. Choose a name for
each piece and let the requests that need it meet at that actor.

- **One actor per [chat room](examples/chat-room).** WebSocket messages
  and HTTP requests queue up together. When the room goes quiet, its
  Wasm instance leaves memory. Its database, pending alarm and open
  WebSockets survive hibernation.
- **One actor per [API key](examples/rate-limiter).** Check and update a
  limit in one handler. No other event on that actor can change the count
  in the middle. An alarm can reset the window.
- **One actor per [order](examples/shop).** Save the order and use an
  alarm to [call an outside API](docs/apis-outside.md). Alarms can fire
  more than once. Make the effect safe to repeat. For work on a calendar,
  [schedule a job](docs/scheduled-jobs.md) and save the run ID with its effect.

Adding nodes helps when the work divides among actors. One busy actor
still handles one event at a time. See [designing for hot actors](docs/designing-for-hot-actors.md)
for ways to split the work. For joins, reporting or transactions across
customers, keep a shared database such as [PostgreSQL](docs/connect-postgres.md).
[Use cases](docs/use-cases.md) walks through that choice.

Actors run on Wasmtime. You can mix Rust, TypeScript, Python, Go, C and Zig
in one app. A class implements WasmKeep's interfaces alongside WASI 0.2.
[Languages](docs/languages.md) covers SDKs, experimental languages, build
tools and runtime costs.

Each actor has limits on CPU, memory and SQL. Guests have no direct access
to the host filesystem, raw sockets or the host environment. Outbound HTTP
defaults to public addresses excluding the node's own. Actors on a node
share a process. **Do not run hostile tenants together.** There has been
no independent security audit. Read the [security model](docs/security.md)
and [current limits](docs/limitations.md).

## How it survives a dead server

Run several nodes on one S3-compatible bucket. The bucket holds a lease
for each node, a record of which node owns each actor and the changes
to each database. A node cut off from the bucket for 8 seconds stops
serving its actors. After a node dies, its actors become available for
takeover about 15 to 16 seconds after its last heartbeat. Another node
then restores the data. A request can wait or get a `503`.

**Choose what a successful write means.** A plain write can be lost if
the node dies before the upload. By default, `exec-durable` waits for
the bucket in a cluster and for a disk sync on a standalone node.
A class can opt into [writes held by a peer](docs/what-saved-means.md#opt-in-to-writes-held-by-a-peer).
Then a second node can hold the write on disk while the upload follows.
Losing both copies before the upload can lose acknowledged writes.

In the [2026-12-31 kill test](docs/benchmarks.md#three-nodes-against-a-real-bucket)
on WasmKeep 0.30.0, three servers underwent 39 process kills in two hours,
including an upgrade under load. All 896,175 acknowledged durable writes
survived exactly once. The ledgers lost one plain write. A separate test
lost acknowledged peer-held writes when both holders failed. <!-- PAIRS2-PENDING: true once the pairs cell of 0.30.0 says so --> These tests
did not cut power to the servers or test AWS S3.

A backup lets you undo changes that replication faithfully copied. A
restore rolls back writes after the chosen point. For part of a sharded
map, [hold the map and follow the repair procedure](docs/deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check)
before reopening it.

### See it survive a kill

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

## How it compares

- [Cloudflare Workers and Durable Objects](docs/compared-with-workers.md)
  offer a managed global network and a JavaScript ecosystem. WasmKeep
  runs standard components directly on Wasmtime. You operate the servers
  and pay your provider for compute, storage, requests and traffic.
  There is no WasmKeep account or service fee.
- [celld](docs/compared-with-celld.md) also runs SQLite-backed objects
  on your servers with an S3-compatible bucket. It fits existing Workers
  code. Compare what each system waits for before acknowledging a write.
- [Benchmarks](docs/benchmarks.md) compares the same counter on WasmKeep,
  workerd and celld, with the builds, dates and limits of each test.
  [Run it yourself](bench/README.md) with `./bench/run.sh` or join the
  [independent comparison](ROADMAP.md#stretch-goal-the-benchmark-showdown).

## Learn more

- [Concepts](docs/concepts.md), [examples](examples), [SDK installation](docs/languages.md#getting-an-sdk)
  and the [API reference](docs/reference/api.md)
- [One server](docs/deploy/single-node.md), [three nodes](docs/deploy/three-nodes.md),
  [failover and scaling](docs/failover-and-scaling.md) and [costs](docs/deploy/cost.md)
- [CLI](docs/reference/cli.md), [metrics](docs/reference/metrics.md),
  [troubleshooting](docs/troubleshooting.md) and [glossary](docs/glossary.md)
- [Roadmap](ROADMAP.md), [design decisions](docs/adr) and
  [reporting vulnerabilities](SECURITY.md)

All of it also builds as a site: `./scripts/docs-site.sh` (needs
`cargo install mdbook --version 0.5.4`), then open `target/book/index.html`.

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
