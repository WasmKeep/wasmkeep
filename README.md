<div align="center">

<img src="docs/images/logo.svg" alt="" width="88" height="88">

# WasmKeep

**Durable actors on your own servers.**<br>
A small program for each room, user or order, with its own SQLite database.<br>
When a server dies, another one goes on with the data.

<p>
  <a href="https://github.com/WasmKeep/wasmkeep/actions/workflows/ci.yml?query=branch%3Amain"><img alt="CI on main" src="https://img.shields.io/github/actions/workflow/status/WasmKeep/wasmkeep/ci.yml?branch=main&amp;label=CI"></a>
  <a href="https://github.com/WasmKeep/wasmkeep/releases"><img alt="Latest release" src="https://img.shields.io/github/v/release/WasmKeep/wasmkeep?include_prereleases&amp;label=release&amp;color=1162ff"></a>
  <a href="https://crates.io/crates/wasmkeep-sdk"><img alt="crates.io" src="https://img.shields.io/crates/v/wasmkeep-sdk?label=crates.io&amp;color=1162ff"></a>
  <a href="https://www.npmjs.com/package/@wasmkeep/sdk"><img alt="npm" src="https://img.shields.io/npm/v/@wasmkeep/sdk?label=npm&amp;color=1162ff"></a>
  <a href="https://pypi.org/project/wasmkeep/"><img alt="PyPI" src="https://img.shields.io/pypi/v/wasmkeep?label=PyPI&amp;color=1162ff"></a>
  <a href="https://docs.wasmkeep.dev"><img alt="Documentation" src="https://img.shields.io/badge/docs-docs.wasmkeep.dev-1162ff"></a>
  <a href="LICENSE"><img alt="Apache License 2.0" src="https://img.shields.io/github/license/WasmKeep/wasmkeep?label=license&amp;color=1162ff"></a>
</p>

[Quickstart](docs/start/quickstart.md) &nbsp;|&nbsp;
[Documentation](https://docs.wasmkeep.dev) &nbsp;|&nbsp;
[Examples](examples/README.md) &nbsp;|&nbsp;
[Roadmap](ROADMAP.md) &nbsp;|&nbsp;
[Changelog](CHANGELOG.md)

<a href="https://docs.wasmkeep.dev/start/kill-a-node.html"><img src="docs/images/kill-a-node.svg" alt="Three nodes run actors, each with its own database, and each write goes to the shared bucket before its user gets an answer. Node a is killed. The others wait until it is certain to have stopped. Then its actors, alice and bob, start again on nodes b and c with every saved write, about 16 seconds after the kill." width="880"></a>

</div>

## A chat server, complete

<!-- test: room -->
```ts
import { defineActor, sockets, storage } from "@wasmkeep/sdk";

// One actor for each room, each with its own SQLite database.
export default defineActor({
  init() {
    storage.exec("CREATE TABLE IF NOT EXISTS messages (id INTEGER PRIMARY KEY, text TEXT)");
  },

  websocket: {
    // Someone joins: show the last 20 messages.
    open(conn) {
      const last = storage.query("SELECT text FROM messages ORDER BY id DESC LIMIT 20");
      for (const row of last.reverse()) sockets.send(conn, String(row.text));
    },

    // Someone speaks: save it, then show it to everyone in the room.
    message(_conn, text) {
      if (typeof text !== "string") return;
      storage.exec("INSERT INTO messages (text) VALUES (?)", text);
      sockets.broadcast(text);
    },
  },
});
```

Connect a WebSocket to `/actor/room/lobby` and you are in the room `lobby`. Every
other name is another room, with its own data. There is no database to set up,
no Redis, no lock, and no list of rooms to keep.

If you know Cloudflare Durable Objects, this is the same idea on machines you
choose.

## Why WasmKeep

- **State lives with the code.** Each actor has its own SQLite database, on the
  same machine. A read is a function call, not a network trip.
- **No locks.** An actor handles one event at a time, so two people cannot take
  the last seat.
- **It survives a dead server.** Every database is copied to your S3 bucket. In
  our [latest test](docs/about/benchmarks.md#when-a-server-dies)
  we killed servers 39 times in two hours: all 931,127 confirmed durable writes
  were still there.
- **Idle actors sleep.** After 30 seconds without an event, an actor leaves
  memory. The next event wakes it. Its WebSockets stay open meanwhile.
- **One program to run.** HTTP, WebSockets, alarms, scheduled jobs, queues,
  workflows, files, static sites, automatic HTTPS, backups and metrics are all
  in it. Start on one server, add more later.
- **Your language.** Rust, TypeScript, Python, Go, C and Zig, built to
  WebAssembly. They all pass the same tests.

## Quickstart

You need Linux and [Node.js](https://nodejs.org/en/download) 22 or later. ([macOS
and Windows](docs/start/install.md#macos-and-windows), [other ways to
install](docs/start/install.md), [in Rust](docs/start/quickstart.md#2-make-an-app))

<!-- test: install-script -->
```bash
curl -fsSL https://wasmkeep.dev/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"
wasmkeep --version
```

<!-- test: new-typescript -->
```bash
wasmkeep new hits --lang typescript && cd hits
npm install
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

Change the code and it reloads. Restart it and the counts are still there. The
[Quickstart](docs/start/quickstart.md) goes on from here, then shows you how to
[kill a node and keep the data](docs/start/kill-a-node.md).

## What to build with it

| You build | One actor for each | Start from |
| --- | --- | --- |
| Chat, live documents, game lobbies | room | [Chat room](examples/ts-chat-room), [thousands in one room](examples/ts-big-room) |
| Pages that update by themselves | list or board | [React todos](examples/react-todos), [live poll](examples/live-poll) |
| Bookings, seats, stock | day or show | [Booking page](examples/booking) |
| Rate limits, quotas, credits | API key or customer | [Rate limiter](examples/rate-limiter) |
| Orders, payments, webhooks | order | [Shop](examples/shop), [workflows](examples/ts-workflows) |
| AI assistants that remember | conversation | [Agent](examples/agent) |
| Reminders, monitors, nightly jobs | site or task | [Uptime monitor](examples/watch), [scheduled job](examples/ts-scheduled-job) |
| Forms and small tools for a site | form or link | [Contact form](examples/contact-form), [short links](examples/short-links) |
| Apps with sign-in and private data | user | [Todo app](examples/ts-todo-front) |

It also runs [APIs](examples/hello) and [static sites](docs/build/static-site.md)
that keep nothing, and works beside your
[PostgreSQL, MySQL, Redis, NATS and S3](docs/connect/connections.md).
[wasmkeep.dev](https://wasmkeep.dev) is a WasmKeep app
([source](https://github.com/WasmKeep/website)). See [all
examples](examples/README.md).

## How it works

<img src="docs/images/how-it-works.svg" alt="Three nodes run actors, each with its own SQLite database, and copy every database to one shared bucket. Node b has stopped, and its actor chat/room-42 runs again on node c, from the bucket." width="880">

One server needs nothing else. Several servers share one S3-compatible bucket:
it holds the data, and says which node runs each actor. If a node dies, its
actors start on another one about 16 seconds later. Until then, a request waits
or gets a `503`.

**You choose what a successful write means.** A plain write is fast, and can be
lost if the node dies first. `execDurable` waits until the write is safe: in the
bucket, or on disk on a single server. [More
modes](docs/build/what-saved-means.md) sit in between.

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

## Documentation

| | |
| --- | --- |
| **Start** | [Quickstart](docs/start/quickstart.md), [Your first app](docs/start/first-app.md), [What to build](docs/start/use-cases.md) |
| **Build** | [Concepts](docs/build/concepts.md), [Languages](docs/build/languages.md), [React](docs/build/react.md), [Workflows](docs/build/workflows.md), [Testing](docs/build/testing.md) |
| **Deploy** | [One server](docs/deploy/single-node.md), [Three nodes](docs/deploy/three-nodes.md), [HTTPS](docs/deploy/https.md), [Costs](docs/deploy/cost.md) |
| **Operate** | [Backups](docs/operate/backup-and-restore.md), [Upgrades](docs/operate/upgrading.md), [Monitoring](docs/operate/monitoring.md), [Troubleshooting](docs/operate/troubleshooting.md) |
| **Look up** | [Command line](docs/reference/cli.md), [Project file](docs/reference/project-file.md), [API](docs/reference/api.md), [Limits](docs/reference/limitations.md), [Security](docs/reference/security.md) |
| **Compare** | [Cloudflare Workers](docs/about/compared-with-workers.md), [celld](docs/about/compared-with-celld.md), [Benchmarks](docs/about/benchmarks.md) |

## Status

WasmKeep is in **alpha**, and moves fast: more than 60 releases since November
2026. **Beta is next, then 1.0 for production.** The [roadmap](ROADMAP.md) says
what is left.

Use it now for side projects, internal tools, prototypes and staging. Keep
[backups](docs/operate/backup-and-restore.md) of data that matters, run only code
that you trust, and read the [upgrade guide](docs/operate/upgrading.md) before a
new version.

One actor handles one event at a time, so WasmKeep grows by using many actors.
For search and reports over all your data, [connect
PostgreSQL](docs/connect/postgres.md) and use both.

## Contributing

Tried it on something real? [Tell me what worked and what did
not](https://github.com/WasmKeep/wasmkeep/issues/new). For code, start with
[CONTRIBUTING.md](CONTRIBUTING.md); your first pull request asks you to sign
the [CLA](CLA.md) with one comment. Report a security problem
[privately](SECURITY.md).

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

One person decides the design and answers for every change. AI models write most
of the code, the tests and the docs, under strict rules. [How WasmKeep is
made](docs/about/how-it-is-made.md) has the whole story.

## License

Copyright 2026 Julien Turbide. [Apache License 2.0](LICENSE)
([NOTICE](NOTICE)). The name is covered by [TRADEMARK.md](TRADEMARK.md), and
[Licences and compliance](docs/about/legal.md) covers the dependencies and what
you inherit when you ship an actor. Product names in these docs belong to their
owners. WasmKeep is not affiliated with or endorsed by any of them.
