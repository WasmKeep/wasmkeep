# WasmKeep

**Run small programs that remember, on your own servers.**

Give each chat room, device or customer a name. WasmKeep starts an *actor*
for each name, with its own SQLite database. An actor handles one event at a
time, so you never write a lock. When a server dies, another one takes over
its actors.

If you know Cloudflare Durable Objects, this is the same idea on machines
you choose.

[Documentation](https://docs.wasmkeep.dev) ·
[Install](#install) ·
[Examples](examples/README.md) ·
[Changelog](CHANGELOG.md)

| | |
| --- | --- |
| **Good for** | Chat, live pages, rate limits, orders, reminders, device state, AI agents |
| **Runs too** | APIs and functions that keep nothing, static sites, React apps |
| **Works with** | PostgreSQL, MySQL, Redis, NATS, S3, and the app you already have |
| **You write** | Rust, TypeScript, Python, Go, C or Zig, built to WebAssembly |
| **You run** | One program on one Linux server, or on several with an S3-compatible bucket |
| **Status** | Alpha. Ready for side projects, internal tools and staging. [What that means](#where-it-stands) |

[wasmkeep.dev](https://wasmkeep.dev) is a WasmKeep app
([its source](https://github.com/WasmKeep/website)).

## When to use it

Use WasmKeep when your app has many things that each keep their own state, and
each needs one place that decides.

| You are building | One actor for each | Start from |
| --- | --- | --- |
| Chat, a live document, a game lobby | room | [Chat room](examples/chat-room), [thousands in one room](examples/ts-big-room) |
| A page that updates while people look at it | list or board | [React todos](examples/react-todos) |
| Rate limits, quotas, credits | API key or customer | [Rate limiter](examples/rate-limiter) |
| Orders, payments, webhooks | order | [Shop](examples/shop), [workflows](examples/ts-workflows) |
| An AI assistant that remembers | conversation | [Agent](examples/agent) |
| Uptime checks, reminders, nightly jobs | site or task | [Uptime monitor](examples/watch), [scheduled job](examples/ts-scheduled-job) |
| An app with sign-in and private data | user | [Todo app](examples/ts-todo-front) |
| An API, a webhook receiver, a website | none needed | [Hello](examples/hello), [static site](docs/build/static-site.md) |

You get this without a cache, a queue, a cron server or a lock service.
[All examples](examples/README.md), in every language, and [four apps step by
step](docs/start/use-cases.md#four-apps-step-by-step).

## Install

You need Linux (x86_64 or aarch64, glibc 2.28 or newer) and `curl`.
On macOS or Windows, [see the options](docs/start/first-actor.md).

<!-- test: download -->
```bash
v=0.31.0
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

You should see `OK` and the version number. Other ways:
[install script](docs/start/first-actor.md#other-ways-to-install),
[container image](deploy/compose/README.md#the-image-on-its-own),
[from source](docs/start/first-actor.md#building-from-source).
To check who built the file, [verify its signature](docs/deploy/single-node.md#1-install-the-binary).

## Run your first actor

This example is in Rust. You need [rustup](https://rustup.rs) with Rust 1.97
or later, and a C linker (`sudo apt install build-essential` on Debian or
Ubuntu, `sudo dnf install gcc` on Fedora). No compiler at hand? Use the
[prebuilt counter](docs/start/first-actor.md#try-the-counter-without-a-compiler).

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

The address names the class (`counter`) and the actor (`alice` or `bob`).
Same code, separate data. Save a change and it rebuilds. Restart, and the
counts are still there.

[Your first actor](docs/start/first-actor.md) goes on from here: three nodes,
a killed server, a backup and a restore. It takes about an hour.

## Where it stands

WasmKeep is **alpha**, and ready for side projects, internal tools, prototypes
and staging. We release often, and [kill servers under
load](#when-a-server-dies) to test it. Until 1.0:

- Keep [backups](docs/operate/backup-and-restore.md), and test a restore.
  Do not keep your only copy of important data in it.
- Run only code you trust. Actors on a node share a process, and there has
  been no independent [security](docs/reference/security.md) audit.
- A new version can change an interface or a stored format. Read the
  [upgrade guide](docs/operate/upgrading.md) first.

**It scales by splitting.** One actor handles one event at a time; many actors
use all your cores and servers. For search, reports and joins over everything,
[connect your PostgreSQL](docs/connect/postgres.md) and use both.

## When a server dies

Several nodes share one bucket. The bucket holds the data, and says which node
runs each actor. If a node dies, its actors start on another one about 15
seconds later. Until then, a request waits or gets a `503`.

**You choose what a successful write means:**

- A plain write is fast. It can be lost if the node dies first.
- `exec-durable` waits until the write is safe: in the bucket, or on disk on a
  single server.
- [More modes](docs/build/what-saved-means.md) sit in between.

We test this by killing servers under load. In the
[latest test](docs/about/benchmarks.md#three-nodes-against-a-real-bucket)
(WasmKeep 0.30.0, three servers, two hours, 39 kills), all 896,175 confirmed
durable writes survived, each exactly once. We did not cut the power, or test
on AWS S3.

<details>
<summary>Try it: three nodes on your machine, and kill one</summary>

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

The last command waits for the takeover, then answers `2`: the write was in
the bucket. Tried with Podman; the kill is not tested with Docker yet. The
[example's README](deploy/compose/README.md) has more, with Prometheus and
Grafana.

</details>

## Where to go next

| I want to | Read |
| --- | --- |
| Understand it | [What is WasmKeep?](docs/overview.md), [Concepts](docs/build/concepts.md) |
| Build an app | [Your first app](docs/start/first-app.md), [Languages](docs/build/languages.md), [A static site](docs/build/static-site.md), [React](docs/build/react.md) |
| Connect a database | [PostgreSQL, MySQL, Redis, NATS, S3](docs/connect/connections.md) |
| Put it online | [One server](docs/deploy/single-node.md), [Three nodes](docs/deploy/three-nodes.md), [HTTPS](docs/deploy/https.md), [Costs](docs/deploy/cost.md) |
| Keep it running | [Backups](docs/operate/backup-and-restore.md), [Upgrades](docs/operate/upgrading.md), [Monitoring](docs/operate/monitoring.md), [Troubleshooting](docs/operate/troubleshooting.md) |
| Look something up | [Command line](docs/reference/cli.md), [Project file](docs/reference/project-file.md), [API](docs/reference/api.md), [Limits](docs/reference/limitations.md) |

## How it compares

- [Cloudflare Workers and Durable Objects](docs/about/compared-with-workers.md):
  a managed worldwide network. With WasmKeep you run the servers yourself, and
  pay only your own provider.
- [celld](docs/about/compared-with-celld.md): the same idea for existing
  Workers code, on your servers. It is discontinued.
- [Benchmarks](docs/about/benchmarks.md): the same counter on each of them,
  with every build, date and limit. [Run them yourself](bench/README.md).

## Contributing

Tried it on something real? [Tell me what worked and what did
not](https://github.com/WasmKeep/wasmkeep/issues/new). For code, start with
[CONTRIBUTING.md](CONTRIBUTING.md); your first pull request asks you to sign
the [CLA](CLA.md) with one comment. What comes next is in the
[roadmap](ROADMAP.md). Report a security problem [privately](SECURITY.md).

## License

Copyright 2026 Julien Turbide. [Apache License 2.0](LICENSE)
([NOTICE](NOTICE)). The name is covered by [TRADEMARK.md](TRADEMARK.md).
[Licences and compliance](docs/about/legal.md) covers the dependencies, and what
you inherit when you ship an actor.

Product names in these docs belong to their owners. WasmKeep is not affiliated
with or endorsed by any of them.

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
  ([the validation flow](CONTRIBUTING.md)). Some tests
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
