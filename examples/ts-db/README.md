# A database kept by one actor, in TypeScript

The [db example](../db) with its app in TypeScript, over
[`@wasmkeep/sdk`](../../sdks/typescript)'s `db.Client` ([guide](../../docs/database.md)). The
database's class is a ready component that a release carries, and
[`src/app.ts`](src/app.ts) brings its schema. The routes and answers are the Rust app's.

Build the app, and fetch the component (`$v` is the version of your `wasmkeep`, 0.27.0 or later):

```bash
cd examples/ts-db
(cd ../../sdks/typescript && npm ci) && npm ci && npm run build   # writes app.wasm
c=wasmkeep-components-$v
curl -fsSL "https://github.com/WasmKeep/wasmkeep/releases/download/v$v/$c.tar.gz" |
  tar xz --strip-components=1 "$c/db.wasm"
wasmkeep serve --project .   # wasmkeep.toml names both classes, db.env has the limits
```

From a clone, build it instead: `cargo build --release --target wasm32-wasip2` in
[`examples/patterns/db`](../patterns/db), then copy `patterns_db.wasm` here as `db.wasm`.
`npm run build:starlingmonkey` builds the app as `app-starlingmonkey.wasm`.

Then the requests in the [Rust example's README](../db/README.md#run-it).
