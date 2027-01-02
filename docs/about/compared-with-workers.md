# WasmKeep and Cloudflare Workers

WasmKeep works like Cloudflare's Durable Objects: one instance per name, one
event at a time, its own storage, alarms and WebSockets. The difference is where
it runs, and in which languages.

| Choose WasmKeep if | Choose Workers if |
| --- | --- |
| You want your own servers and your own bucket | You want a managed network, close to users worldwide |
| You write Rust, Go, C, Zig or Python | You write JavaScript, and want npm packages |
| One region per cluster is enough | You need a product with years of production behind it. WasmKeep is young, and [alpha](../../README.md#status) |
| You trust all the code that you run | You run code from people who do not trust each other |

An app built around one actor per room, user or document keeps its design on
either. Its code must be ported: the APIs are different.

**Workers** is the hosted platform. **workerd** is its open-source runtime,
which you can run yourself. Much of what makes Workers strong is the platform.

## Where WasmKeep is the better choice

- **Failover on your own servers.** Each actor's SQLite database is copied to
  your bucket. When a node dies, another takes over. In the [2027-01-01 test on
  0.32.0](benchmarks.md#when-a-server-dies), 39 process kills in
  two hours lost no confirmed durable write. A separate test lost writes held by
  a peer when both holders failed.
- **More languages.** Actors are WebAssembly components: Rust, TypeScript,
  Python, C, Zig and Go. What each SDK can do [varies](../build/languages.md).
  On Workers, languages other than JavaScript run inside a JavaScript isolate.
- **Many actors that write at once.** See the numbers below.
- **Your data and your bill.** SQLite files in a [documented
  format](../adr/0007-replication-protocol.md), in a bucket that you own. No
  WasmKeep fee: you pay your provider for servers, storage, requests and
  network.
- **[Workflows](../build/workflows.md) as a library**, on actors and alarms.

**workerd has an [experimental cluster](https://workerd.dev/docs/cluster/)
too.** Its instances share a bucket, and [each write waits for
it](https://workerd.dev/docs/guarantees/). By its
[limits](https://workerd.dev/docs/limitations/), checked on 2026-12-24, it runs
one app, does not encrypt traffic between instances, and does not move objects
to balance the load. WasmKeep runs several apps on a cluster, uses mutual TLS
between nodes by default, and moves actors by hand or by load.

## Where Workers is the better choice

- **JavaScript-heavy code.** V8 compiles JavaScript. WasmKeep runs
  TypeScript on QuickJS, an interpreter, by default. In the [counter test](../../bench/results/2027-01-01-c683dd6d0.csv)
  (WasmKeep 0.32.0 (`c683dd6d0`), 2027-01-01), eight clients wrote to
  1,000 actors. workerd 1.20261227.1 used 84.66 µs of server CPU per
  write. WasmKeep used 315.93 µs with TypeScript (3.73 times as much)
  and 137.49 µs with Rust (1.62 times as much). With Rust it still answered
  sooner: a write took 85 µs in the median, and 124 µs on workerd.
- **Maturity.** Years in production, a hardened sandbox, web-standard APIs, npm
  and good tools.
- **Several things at once in one request.** A WasmKeep handler waits for each
  outside call, and the actor's other events wait too. It can send a batch
  together (`http.fetchAll`, `actors.callMany`). The experimental [WASI
  0.3](../build/wasi-0-3.md) can do more.
- **Untrusted code side by side.** WasmKeep has no separate process or VM for
  each customer yet ([security](../reference/security.md)).
- **The platform around it.** A global network, and managed key-value, queues,
  SQL and object storage.
- **One very busy actor, with the defaults.** workerd's cluster confirmed four
  times as many writes of a single actor. With [`gated`
  writes](../build/what-saved-means.md#gated-writes), a setting of each class, the two are equal.

## The numbers

WasmKeep 0.32.0 against workerd 1.20261227.1 on one machine. Medians of five
rounds, 2027-01-01 ([all products, and how it was measured](benchmarks.md)).
Waking without a bucket (WasmKeep 0.31.0), and workerd's waking and killed
server, are from the evening before. Each ran as one server; three ran for the
row in which one is killed.

| | WasmKeep | workerd |
| --- | --- | --- |
| **Each write safe in a bucket** | | experimental cluster |
| Writes per second, 100 actors | **1,107** | 1,005 |
| Writes per second, one actor | 205 | **818** |
| The same, with `gated` writes | **841** | 818 |
| First read of an actor that slept, median | 14.5 ms | **1.5 ms** |
| Server killed, until its last actor takes writes again | **15.5 s** | 22.6 s |
| **On its own disk, no bucket** | | |
| Writes per second, 100 actors | **1,005** | 272 |
| Writes per second, one actor | 232 | **257** |
| First read of an actor that slept, median | **0.8 ms** | 2.1 ms |

These are numbers of workerd on our machine, not of Cloudflare's network.

Cloudflare Workers, Durable Objects and workerd are Cloudflare's products, named
here only to identify them ([licences](legal.md#trademarks-of-others)).
