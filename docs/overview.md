# What is WasmKeep?

WasmKeep runs **actors** on your own servers. An actor is a small program that
has a name and its own SQLite database.

You write the program once, as a *class*, and build it to WebAssembly. Each name
you use is a separate actor of that class:

```text
/actor/chat/room-42      class "chat", actor "room-42"
/actor/limit/api-key-7   class "limit", actor "api-key-7"
```

The first request to a name creates the actor. There is nothing to register and
no database to set up.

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

## When not to use it

| You have | Use instead |
| --- | --- |
| One big dataset to search or report on | A database such as [PostgreSQL](connect/postgres.md), alone or beside WasmKeep. Reading across all actors is slow by design |
| One object that everybody writes to | Split it: one actor per room, not one for the app. One actor uses one core at a time. See [Busy actors](build/hot-actors.md) |
| Functions that keep nothing | Spin or wasmCloud. Plain `wasi:http` components work here, but those are built for them |
| Users everywhere who need a server near them | A worldwide network. WasmKeep does not send users to the nearest location. See [Compared with Cloudflare Workers](about/compared-with-workers.md) |
| Code from people you do not trust | Not WasmKeep yet: see [Security](reference/security.md) |
| The only copy of data you cannot lose | Not WasmKeep yet: it is alpha. Keep [backups](operate/backup-and-restore.md) |

Side projects, internal tools and staging are a good fit today. We [test
clusters](about/benchmarks.md#three-nodes-against-a-real-bucket) by killing
processes on three servers under load. WasmKeep has not yet carried real users'
traffic.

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

## Next

- [Your first actor](start/first-actor.md): try it.
- [What to build with it](start/use-cases.md): is it right for your app?
- [Concepts](build/concepts.md): how actors behave, in detail.
- [When a server dies, and how it scales](operate/failover-and-scaling.md): what
  your callers see.
- [Design decisions](adr/): why it is built this way.
