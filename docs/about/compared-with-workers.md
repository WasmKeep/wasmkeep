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
- **Many actors on one server.** Eight clients wrote to 1,000 actors: WasmKeep
  took 54,831 writes per second in Rust and 24,803 in TypeScript, workerd
  11,604. It spread over the cores, where one workerd process kept to about one.
  With every write safe in a bucket, it was ahead for 100 actors too. See [the
  numbers](#the-numbers).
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

- **Heavy JavaScript, and CPU per write.** V8 compiles JavaScript. WasmKeep runs
  TypeScript on QuickJS, an interpreter, by default. For one write, workerd used
  85 µs of CPU, WasmKeep 137 µs in Rust and 316 µs in TypeScript.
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
- **Waking an actor that keeps its data in a bucket.** workerd's cluster took
  1.5 ms, WasmKeep 14 ms.

One very busy actor is a draw, with [`gated`
writes](../build/what-saved-means.md#gated-writes), a setting of each class.
Without it, workerd's cluster confirmed four times as many.

## The numbers

WasmKeep 0.32.0 against workerd 1.20261227.1 on one machine. Medians of five
rounds, 2027-01-01 ([all products, and how it was measured](benchmarks.md)).
Waking without a bucket (WasmKeep 0.31.0), and workerd's waking and killed
server, are from the evening before. Each ran as one server; three ran for the
row in which one is killed.

| | WasmKeep | workerd |
| --- | --- | --- |
| **Each write safe in a bucket** | `gated` writes | experimental cluster |
| Writes per second, 100 actors | **1,115** | 1,005 |
| Writes per second, one actor | **841** | 818 |
| The same, without `gated` | 205 | **818** |
| First read of an actor that slept, median | 14.2 ms | **1.5 ms** |
| Server killed, until its last actor takes writes again | **15.5 s** | 22.6 s |
| **On its own disk, each write flushed** | | |
| Writes per second, 100 actors | **1,005** | 272 |
| Writes per second, one actor | 232 | **257** |
| First read of an actor that slept, median | **0.8 ms** | 2.1 ms |
| **On its own disk, no flush for each write** | Rust | JavaScript |
| Writes per second, 1,000 actors | **54,831** | 11,604 |
| One write, median | **85 µs** | 124 µs |
| One read, median | **77 µs** | 107 µs |
| CPU for one write | 137 µs | **85 µs** |
| Memory for each actor | 261 KB | 250 KB |

The one-actor rows are draws: the rounds of the two overlap, but for the row
without `gated`. The last five rows are one run of [another
test](measurements.md#the-same-counter-in-every-language), [the same counter in
both](../../bench/results/2027-01-01-c683dd6d0.csv), where TypeScript on
WasmKeep is as well: 24,803 writes per second, 191 µs, 190 µs, 316 µs and 1.2 MB.

These are numbers of workerd on our machine, not of Cloudflare's network.

Cloudflare Workers, Durable Objects and workerd are Cloudflare's products, named
here only to identify them ([licences](legal.md#trademarks-of-others)).
