# WasmKeep components @VERSION@

WebAssembly components, already built, for a `wasmkeep` of the same version
(<https://github.com/WasmKeep/wasmkeep>). They need no toolchain, and run on
every platform that `wasmkeep` runs on.

## Classes for your app, in whatever language it is

| File | What it is |
| --- | --- |
| `kv.wasm`, `queue.wasm` | [A key-value shard and a queue](https://github.com/WasmKeep/wasmkeep/blob/@REF@/docs/kv-and-queues.md) |
| `sharded-kv.wasm`, `directory.wasm`, `map-operator.wasm` | [A key-value store in shards](https://github.com/WasmKeep/wasmkeep/blob/@REF@/docs/kv-and-queues.md#the-map-without-a-rust-toolchain): the shards, the published map, its operator |
| `db.wasm` | [A database](https://github.com/WasmKeep/wasmkeep/blob/@REF@/docs/database.md) |
| `big-room.wasm`, with `directory.wasm` | [A room for many readers](https://github.com/WasmKeep/wasmkeep/blob/@REF@/docs/designing-for-hot-actors.md) |
| `tree.wasm`, with `directory.wasm` | [Counters that many write to](https://github.com/WasmKeep/wasmkeep/blob/@REF@/docs/designing-for-hot-actors.md#add-into-an-aggregation-tree) |
| `workflow.wasm` | [Workflows with named steps](https://github.com/WasmKeep/wasmkeep/blob/@REF@/docs/named-steps.md) |

## To try

| File | What it is |
| --- | --- |
| `counter.wasm` | A counter, in Rust |
| `counter-typescript.wasm`, `counter-python.wasm`, `counter-go.wasm`, `counter-c.wasm`, `counter-zig.wasm` | The same counter in five other languages |
| `workflows-orders.wasm`, `workflows-ledger.wasm` | [The example workflow](https://github.com/WasmKeep/wasmkeep/blob/@REF@/docs/workflows.md), and the class its steps call |

```bash
wasmkeep serve --actor counter=counter.wasm
```

In another terminal:

```bash
curl -X POST localhost:8080/actor/counter/alice   # 1
```

`THIRD_PARTY_NOTICES-components.txt` holds the licenses of the libraries and
language runtimes compiled into them.
