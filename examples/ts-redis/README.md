# Visits in Redis or Valkey, in TypeScript

The [redis example](../redis) in TypeScript, over
[`@wasmkeep/sdk/redis`](../../sdks/typescript/README.md#redis-and-valkey)
([guide](../../docs/connect-redis.md)): [`src/index.ts`](src/index.ts)
has the Rust example's routes and the same answers, and the same keyed
write, safe to run again after an unknown outcome.

From this directory, with a Redis or Valkey on this machine and a user
that cannot run `MIGRATE` or `CLUSTER MEET`, which scripts need
([why](../../docs/connect-redis.md#scripts-need-a-narrowed-redis-user)):

```bash
redis-cli ACL SETUSER visits on '>visits-pw' '~*' '&*' '+@all' -migrate '-cluster|meet'
(cd ../../sdks/typescript && npm ci)
npm ci && npm run build          # writes visits.wasm (npm run build:starlingmonkey: visits-starlingmonkey.wasm)
echo 'cache=redis://visits:visits-pw@127.0.0.1:6379/0' > .connections.local
chmod 600 .connections.local
cargo run --manifest-path ../../Cargo.toml -p wasmkeep-cli -- dev
```

Then the requests in the [Rust example's README](../redis/README.md#run-it).
