# WasmKeep

<p class="lead">Durable actors on your own servers: a small program for each
room, user or order, with its own SQLite database. When a server dies, another
one goes on with the data.</p>

<div class="cards">
<a class="card first" href="start/quickstart.md"><strong>Quickstart</strong><span>Install it, make an app and change it while it runs. Five minutes.</span></a>
<a class="card" href="start/use-cases.md"><strong>What to build with it</strong><span>Chat, rate limits, orders, reminders, AI assistants: one actor for each.</span></a>
<a class="card" href="build/concepts.md"><strong>Concepts</strong><span>What an actor can do, how it lives and sleeps, and its limits.</span></a>
<a class="card" href="start/first-app.md"><strong>Your first app</strong><span>A page, an API and sign-in, deployed and rolled back.</span></a>
<a class="card" href="deploy/single-node.md"><strong>Put it online</strong><span>One server with HTTPS, or several that take over from each other.</span></a>
<a class="card" href="reference/cli.md"><strong>Reference</strong><span>Every command, setting, limit and call.</span></a>
</div>

## A chat server, complete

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

Connect a WebSocket to `/actor/room/lobby` and you are in the room `lobby`. The
address names the **class**, `room`, which is this program, and the **actor**,
`lobby`. Every other name is another actor, with its own data:

```text
/actor/room/lobby       class "room", actor "lobby"
/actor/room/kitchen     the same program, another room, another database
```

The first request to a name creates the actor. There is nothing to register and
no database to set up. You can write the same in Rust, Python, Go, C or Zig.

## How an actor behaves

- **One event at a time.** HTTP requests, WebSocket messages and alarms wait in
  a queue and run in order of arrival. You never write a lock.
- **Its own database.** No other actor can open it. A plain write is fast, and
  can be lost if the node dies. A durable write is answered once it is safe: on
  disk on a single server, in the bucket on a cluster. [What saved
  means](build/what-saved-means.md) has every mode.
- **It sleeps when idle.** After 30 seconds without an event its code leaves
  memory. The next event wakes it. Its data, its alarm and its open WebSockets
  stay.
- **It runs in a sandbox.** It has its database, alarms, calls to other actors,
  WebSockets, outbound HTTP, clocks, random numbers, and its own configuration
  and secrets. It has no files. What it prints goes to the node's log.
- **It has limits.** By default 50 ms of CPU for each event, and 128 MiB for
  each of at most two linear memories.

Different actors run in parallel. More actors use more cores and more servers;
one actor does not get faster.

## What happens when a server dies

<img src="images/how-it-works.svg" alt="Three nodes run actors, each with its own SQLite database, and copy every database to one shared bucket. Node b has stopped, and its actor chat/room-42 runs again on node c, from the bucket." width="880">

One server needs nothing else. Several share one S3-compatible bucket, which
holds the data and says which node runs each actor. If a node dies, its actors
start on another one about 15 seconds later. [Kill a node
yourself](start/kill-a-node.md), or read [what your callers
see](operate/failover-and-scaling.md).

We [test this](about/benchmarks.md#three-nodes-against-a-real-bucket) by killing
servers under load. Keep [backups](operate/backup-and-restore.md) all the same.
[Where it stands](../README.md#status): alpha today, beta next.

## When to use it

Use WasmKeep when your app has many things that each keep their own state. Good
signs:

- **Two requests must not both win:** the last seat, a quota, a payment.
- **People see each other's changes live:** chat, boards, games.
- **Something must happen later:** a reminder, a retry, an expiry.
- **Each customer needs separate data**, and a limit on what they use.
- **You run it yourself:** your servers, your bucket, no fee for each request to
  a platform.

A node also answers [without any actor](../examples/hello), and serves [static
sites](build/static-site.md) and [React apps](build/react.md), so one program can
hold your whole app. [wasmkeep.dev](https://wasmkeep.dev) is one
([source](https://github.com/WasmKeep/website)).

## When to add something else

| You need | Do this |
| --- | --- |
| Search and reports over all your data | Use [PostgreSQL](connect/postgres.md) beside WasmKeep. Actors can write to it |
| One thing that everybody writes to at once | [Split it](build/hot-actors.md) over several actors. One actor uses one core at a time |
| A server near every user in the world | Use a worldwide network. WasmKeep runs in [one region](deploy/three-nodes.md#one-region). See [the comparison](about/compared-with-workers.md) |
| To run code from strangers | Give each one servers and a bucket of its own. [Why](reference/security.md) |

## How it is built

- **Runtime:** [Wasmtime](https://wasmtime.dev). Components are compiled ahead
  of time and cached.
- **Interface:** the standard `wasi:http/proxy`, plus WasmKeep's own
  [`wasmkeep:actor`](../crates/wasmkeep-wit/wit/actor.wit) for storage, alarms,
  calls and WebSockets.
- **Languages:** Rust, TypeScript, Python, Go, C and Zig have SDKs and pass the
  same tests. [Others are experimental](about/language-support.md).
- **Storage:** one SQLite file for each actor. `ATTACH`, extensions and pragmas
  that change state are refused.
- **Cluster:** nodes share one S3-compatible bucket. It holds the data and says
  which node owns each actor. If a node dies, another one takes its actors, and
  they pause until then. There is no other service to run.
- **Decisions:** why it is built this way is in the [design decisions](adr/).
