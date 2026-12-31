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
| WasmKeep, [held by a peer](../build/what-saved-means.md#peer-held-writes) (opt-in) | A second node has it on disk. Not in the tests below |
| celld, one node | The bucket has it |
| celld, two or more nodes, `fleet` (the default) | A second node has it on disk, or the bucket, whichever is first |
| celld, `CELLD_DURABILITY=bucket` | The bucket has it |

With a cloud bucket, celld's default should answer sooner, since a second node
is closer than the bucket. **That is not measured.** In the tests here all nodes
shared one disk, and it was celld's slowest mode in every run. This is not
explained.

**Neither lost a confirmed durable write.** Each of WasmKeep durable, celld
fleet and celld bucket had sixty kills, half of them with the node's disk
removed. A control run that had to lose writes lost them each time, so the check
works. It did not test a power loss, or nodes on separate machines ([lost
writes](benchmarks.md#lost-writes)).

## The numbers

The 2026-11-11 tests measured WasmKeep 0.2.0 code (`488369d` on one node,
`c556110` on three) against celld v0.6.3. Both ran the same counter, on the same
machine, with the same bucket. These are medians of five runs, with the nodes'
data on disk unless it says tmpfs.

**One node, each write in the bucket**
([details](benchmarks.md#wasmkeep-against-celld-every-write-in-a-bucket))

| | WasmKeep, Rust | celld |
| --- | --- | --- |
| CPU per request | 85% of celld's | |
| Memory for 1,000 actors | 334 MB | 388 MB |
| One write, median | 2.31 ms | 2.55 ms |
| One write, median, tmpfs | 0.53 ms | 0.93 ms |
| Reads | About twice as fast | |
| Writes per second | About 5% behind | |

**Three nodes, one killed under writes**
([details](benchmarks.md#three-nodes-wasmkeep-against-celld))

| | WasmKeep | celld |
| --- | --- | --- |
| Reads, median | 92 µs | About 220 µs |
| Memory for 1,000 actors | 459 MB | About 520 MB |
| Dead node's actors writable again | 15 to 16 s | 9 to 10 s |
| Node start | 15 s, or about 1.6 s once its peers have fenced it | About 0.1 s |
| Durable writes per second, 8 clients, bucket mode | 1,710 | 1,857 |
| The same, tmpfs | 9,137 | 5,888 |
| One durable write, median, bucket mode | 2.30 ms. Later than celld at p99 | 2.68 ms |
| Plain writes | 13,416 per second, 0.55 ms at the median | Not offered |

- Each took over in the time of its default lease: 15 s and 10 s.
- The 15 s start is a check that no other process uses the same node ID.
- **Plain writes are the only mode that lost writes:** 0 to 3 of about 86,000 in
  a run.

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

- **A cloud bucket next to the nodes.** It decides which one answers a durable
  write sooner.
- **Nodes on separate machines.** The three nodes shared one machine and one
  disk.
- **Longer celld runs.** celld ran for minutes. WasmKeep 0.30.0 had a [two-hour
  test against a real bucket](benchmarks.md#three-nodes-against-a-real-bucket)
  on 2026-12-31.

celld is Deno's project. Cloudflare Workers and Durable Objects are Cloudflare's
products. They are named here only to identify them
([licences](legal.md#trademarks-of-others)).
