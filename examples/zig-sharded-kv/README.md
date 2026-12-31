# Sharded key-value and a page-view tree, in Zig

The [sharded key-value store](../sharded-kv) and an aggregation tree, with
the app in Zig: the [Zig SDK](../../sdks/zig)'s `wk.kv.MapClient`, `wk.shard.Admin` and `wk.aggregate.Client`
([guide](../../docs/build/kv-and-queues.md#zig)). Only the app is Zig: the
shard, directory and operator classes are the Rust components of
[`examples/sharded-kv`](../sharded-kv) (`kv`, `directory` and `operator`), and the tree's
`leaf` and `sum` classes those of the Rust SDK's aggregation guest, which
the Zig SDK calls over their `v1` wire. Deploy the app as class `app`; its
routes are listed at the top of [`sharded_kv.zig`](sharded_kv.zig).

```bash
(cd examples/zig-sharded-kv && ./build.sh)   # writes examples/zig-sharded-kv/sharded_kv.wasm
(cd examples/sharded-kv/kv && cargo build --release --target wasm32-wasip2)
(cd examples/sharded-kv/directory && cargo build --release --target wasm32-wasip2)
(cd examples/sharded-kv/operator && cargo build --release --target wasm32-wasip2)
cargo run -p wasmkeep-cli -- serve \
  --actor kv=examples/sharded-kv/kv/target/wasm32-wasip2/release/sharded_kv_kv.wasm \
  --actor directory=examples/sharded-kv/directory/target/wasm32-wasip2/release/sharded_kv_directory.wasm \
  --actor operator=examples/sharded-kv/operator/target/wasm32-wasip2/release/sharded_kv_operator.wasm \
  --actor app=examples/zig-sharded-kv/sharded_kv.wasm \
  --access kv=internal --access directory=internal --access operator=internal
```

In another terminal:

```bash
A=localhost:8080/actor/app/main
curl -X POST $A/admin/setup?n=2                  # 2: the map has two shards
curl -X PUT $A/kv/user:42 -d Ada                 # the version
curl $A/kv/user:42                               # Ada
curl -X POST "$A/admin/split?lo=0&at=4611686018427387904"   # the change's op
curl $A/admin/status                             # idle 3, then each shard's rows
```

A key request that a shard refuses (the key moved, or its range is moving)
was not run: the client follows the map and sends it again, for up to 10 s.
A failed call is never sent again. The admin routes are open here: put the
app's own access check in front of them before exposing it. The tree routes
(`/hit`, `/tree`) also need the `leaf` and `sum` classes, deployed batched;
[`patterns_langs.rs`](../../crates/wasmkeep-server/tests/patterns_langs.rs)
deploys all of them.
