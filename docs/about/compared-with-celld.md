# WasmKeep and celld

**celld is discontinued.** Its [repository](https://github.com/denoland/celld)
is archived. Its authors say that there will be no more releases, and that the
work goes on in [workerd](https://github.com/cloudflare/workerd). This page
describes the last release, v0.6.3.

Both do the same thing in the same way: actors like Durable Objects on your own
servers, each with its own SQLite database, copied to an S3-compatible bucket,
and taken over by another node when one dies.

| | WasmKeep | celld |
| --- | --- | --- |
| Best for | Rust, TypeScript, Python, C, Zig, Go | Workers code that you already have |
| Runs | WebAssembly components on Wasmtime | The Workers API on V8 |
| Traffic between nodes | Mutual TLS by default | No TLS. Use a private network |
| Status | Alpha | Discontinued |

## What a write waits for

This is the biggest difference with several nodes.

| Mode | Answers once |
| --- | --- |
| WasmKeep, `exec-durable` | The bucket has the write |
| WasmKeep, plain `exec` | The node has it. It can be lost with the node |
| WasmKeep, [held by a peer](../build/what-saved-means.md#peer-held-writes) (opt-in) | A second node has it on disk. Not in the numbers below |
| celld, one node | The bucket has it |
| celld, two or more nodes, `fleet` (the default) | A second node has it on disk, or the bucket, whichever is first |
| celld, `CELLD_DURABILITY=bucket` | The bucket has it |

## The numbers

WasmKeep 0.32.0 against celld 0.6.3 on one machine, each write confirmed once
the bucket had it. Medians of five rounds, 2027-01-01
([all products, and how it was measured](benchmarks.md)); the last two rows of
celld are from the evening before. Each ran as one server;
three ran for the row in which one is killed.

| | WasmKeep | celld |
| --- | --- | --- |
| Writes per second, 100 actors | **1,107** | 509 |
| Writes per second, one actor | 205 | **367** |
| The same, with [`gated` writes](../build/what-saved-means.md#gated-writes) (preview) | **841** | 367 |
| A room's message at the last of 100 sockets, slowest | **9.5 ms** | 32.4 ms |
| First read of an actor that slept, median | **14.5 ms** | 35.9 ms |
| Server killed, until its last actor takes writes again | 15.5 s | **9.8 s** |

**Neither lost a confirmed write** when a server was killed. Each took over in
about the time of its default lease: 15 s and 10 s.

## Where celld is the better choice

- **Existing Workers code.** The same counter ran on workerd and celld
  unchanged. WasmKeep has its own API, and [plans no Workers
  compatibility](https://github.com/WasmKeep/wasmkeep/blob/main/ROADMAP.md).
- **JavaScript-heavy code.** V8 compiles it. WasmKeep runs TypeScript on an
  interpreter
  ([more](compared-with-workers.md#where-workers-is-the-better-choice)).
- **Faster start and takeover** with the defaults.
- **More built in:** key-value, queues, D1-style SQL and R2-style object
  storage. WasmKeep has [files](../build/files.md) built in. [Key-value and
  queues](../build/kv-and-queues.md), [workflows](../build/workflows.md) and a
  [database](../connect/database.md) come as SDK patterns on actors.

## Not measured

- **A cloud bucket,** and nodes on separate machines. With both, celld's default
  mode should confirm a write sooner than its bucket mode, since a second node
  is closer than the bucket.
- **Long runs of celld.** WasmKeep has a [two-hour test against a real
  bucket](benchmarks.md#when-a-server-dies).

celld is Deno's project. Cloudflare Workers and Durable Objects are Cloudflare's
products. They are named here only to identify them
([licences](legal.md#trademarks-of-others)).
