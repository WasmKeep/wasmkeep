# Orders in PostgreSQL, in TypeScript

The [pg example](../pg) in TypeScript, over
[`@wasmkeep/sdk/pg`](../../sdks/typescript/README.md#postgresql)
([guide](../../docs/connect-postgres.md)): [`src/index.ts`](src/index.ts)
has the Rust example's routes and the same answers, and the same keyed
write, safe to run again after an unknown outcome.

From this directory, with a PostgreSQL on this machine:

```bash
(cd ../../sdks/typescript && npm ci)
npm ci && npm run build          # writes orders.wasm (npm run build:starlingmonkey: orders-starlingmonkey.wasm)
echo 'main=postgres://orders:secret@127.0.0.1:5432/orders?sslmode=disable' > .connections.local
chmod 600 .connections.local
cargo run --manifest-path ../../Cargo.toml -p wasmkeep-cli -- dev
```

Then the requests in the [Rust example's README](../pg/README.md#run-it).
