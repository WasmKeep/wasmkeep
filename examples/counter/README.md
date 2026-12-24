# Counter

One actor per name, each its own counter: `GET` reads it, `POST` adds one. The
value is in the actor's SQLite database, so it survives a restart. The counters in
the other languages do the same and pass the same test
(`crates/wasmkeep-server/tests/languages.rs`).

```bash
(cd examples/counter && cargo build --release --target wasm32-wasip2)
cargo run -p wasmkeep-cli -- serve --actor counter=examples/counter/target/wasm32-wasip2/release/counter.wasm
```

In another terminal:

```bash
curl -X POST localhost:8080/actor/counter/a    # 1
```
