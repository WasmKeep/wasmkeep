# Counter, in Goose

The [Rust counter](../counter) in Goose, with the
[Goose SDK](../../sdks/goose) (experimental; its README has the tools to
install and the limits). It passes the same black-box test
(`crates/wasmkeep-server/tests/languages.rs`). The whole component is about
75 KB ([measured](../../docs/build/languages.md#size-cpu-and-memory)).

```bash
(cd examples/goose-counter && ./build.sh)   # writes examples/goose-counter/counter.wasm (see sdks/goose/build.sh for the tools)
cargo run -p wasmkeep-cli -- serve --actor counter=examples/goose-counter/counter.wasm
```

In another terminal:

```bash
curl -X POST localhost:8080/actor/counter/a    # 1
```
