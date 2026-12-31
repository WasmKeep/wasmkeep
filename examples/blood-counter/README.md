# Counter, in Blood

The [Rust counter](../counter) in Blood, with the
[Blood SDK](../../sdks/blood) (experimental; its README has the tools to
install and the limits). It passes the same black-box test
(`crates/wasmkeep-server/tests/languages.rs`). The whole component is about
70 KB ([measured](../../docs/build/languages.md#size-cpu-and-memory)).

```bash
(cd examples/blood-counter && ./build.sh)   # writes examples/blood-counter/counter.wasm (see sdks/blood/build.sh for the tools)
cargo run -p wasmkeep-cli -- serve --actor counter=examples/blood-counter/counter.wasm
```

In another terminal:

```bash
curl -X POST localhost:8080/actor/counter/a    # 1
```
