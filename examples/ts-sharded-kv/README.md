# Sharded key-value, in TypeScript

A [key-value store on a map](../../docs/kv-and-queues.md#a-store-on-a-map-preview)
whose app is written in TypeScript, with
[`@wasmkeep/sdk`](../../sdks/typescript)'s `kv.Client.onMap` and `shard.Admin`. The map's shards, their keeper
and its directory are ready components that a release carries: you need no Rust
toolchain. The app's routes are listed at the top of [`src/index.ts`](src/index.ts).

Build the app, and fetch the three components (`$v` is the version of your
`wasmkeep`, 0.27.0 or later):

```bash
cd examples/ts-sharded-kv
(cd ../../sdks/typescript && npm ci) && npm ci && npm run build   # writes app.wasm
c=wasmkeep-components-$v
curl -fsSL "https://github.com/WasmKeep/wasmkeep/releases/download/v$v/$c.tar.gz" |
  tar xz --strip-components=1 "$c/sharded-kv.wasm" "$c/directory.wasm" "$c/map-operator.wasm"
wasmkeep serve --project .   # wasmkeep.toml names the four classes
```

From a clone, build them instead: `cargo build --release --target wasm32-wasip2`
in [`examples/sharded-kv/kv`](../sharded-kv/kv),
[`directory`](../sharded-kv/directory) and [`operator`](../sharded-kv/operator), then copy
`sharded_kv_kv.wasm` here as `sharded-kv.wasm`, `sharded_kv_directory.wasm` as
`directory.wasm` and `sharded_kv_operator.wasm` as `map-operator.wasm`.

In another terminal:

```bash
A=localhost:8080/actor/app/main
curl -X POST "$A/admin/setup?n=2"                # 2: the map has two shards
curl -X PUT $A/kv/user:42 -d Ada                 # the version
curl $A/kv/user:42                               # Ada
curl -X POST "$A/admin/split?lo=0&at=4611686018427387904"   # the change's number
curl $A/admin/status                             # idle 3, then each shard's rows
curl -X POST $A/admin/auto                       # from now on it splits and merges by size
```

A key request that a shard refuses (the key moved, or its range is moving) was not
run: the client follows the map and sends it again, for up to 10 s. A failed call is
never sent again. The admin routes are open here: put the app's own access check in
front of them before exposing it.
