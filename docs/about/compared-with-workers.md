# WasmKeep and Cloudflare Workers

WasmKeep works like Cloudflare's Durable Objects: one instance per name, one
event at a time, its own storage, alarms and WebSockets. The difference is where
it runs, and in which languages.

| Choose WasmKeep if | Choose Workers if |
| --- | --- |
| You want your own servers and your own bucket | You want a managed network, close to users worldwide |
| You write Rust, Go, C, Zig or Python | You write JavaScript, and want npm packages |
| One region per cluster is enough | You need a product with years of production behind it. WasmKeep is young, and [alpha](../../README.md#where-it-stands) |
| You trust all the code that you run | You run code from people who do not trust each other |

An app built around one actor per room, user or document keeps its design on
either. Its code must be ported: the APIs are different.

**Workers** is the hosted platform. **workerd** is its open-source runtime,
which you can run yourself. Much of what makes Workers strong is the platform.

## Where WasmKeep is the better choice

- **Failover on your own servers.** Each actor's SQLite database is copied to
  your bucket. When a node dies, another takes over. In the [2026-12-31 test on
  0.30.0](benchmarks.md#three-nodes-against-a-real-bucket), 39 process kills in
  two hours lost no confirmed durable write, and one plain write. A separate
  test lost writes held by a peer when both holders failed.
- **More languages.** Actors are WebAssembly components: Rust, TypeScript,
  Python, C, Zig and Go. What each SDK can do [varies](../build/languages.md).
  On Workers, languages other than JavaScript run inside a JavaScript isolate.
- **Less CPU in Rust, C and Zig.** See the numbers below.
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
between nodes by default, and moves actors by hand or by load. The two clusters
have not been measured side by side.

## Where Workers is the better choice

- **JavaScript-heavy code.** V8 compiles JavaScript. WasmKeep's TypeScript runs
  on QuickJS, an interpreter, and used about 1.9 times workerd's CPU per
  request.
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

## The numbers

The counter tests measured WasmKeep 0.2.0 code (`e3856a5`, 2026-11-10) and a
pre-release build (`ae5416c`, 2026-11-05) against workerd 1.20261016.1. The same
counter ran on both.

| | WasmKeep, Rust | workerd |
| --- | --- | --- |
| Server CPU per request, 16-core workstation | 109 µs | 130 µs |
| Server CPU per request, VM with 4 vCPU | 39% of workerd's | |
| Memory per actor in memory | 250 KB | 277 KB |

On the workstation, reads and writes took less than half as long at the median.
[How it was measured](benchmarks.md#wasmkeep-against-workerd-the-same-counter),
and [bucket requests at rest](benchmarks.md#bucket-requests-at-rest).

Cloudflare Workers, Durable Objects and workerd are Cloudflare's products, named
here only to identify them ([licences](legal.md#trademarks-of-others)).
