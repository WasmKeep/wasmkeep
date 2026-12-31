# Counter, for WASI 0.3

The [Rust counter](../counter) built for WASI 0.3, which is experimental and for
code you trust ([WASI 0.3](../../docs/build/wasi-0-3.md)). A node runs it only with
`--experimental-wasi-0-3`.

```bash
(cd examples/counter-p3 && cargo build --release --target wasm32-wasip2)
cargo run -p wasmkeep-cli -- serve --experimental-wasi-0-3 \
  --actor counter=examples/counter-p3/target/wasm32-wasip2/release/counter_p3.wasm
```

In another terminal:

```bash
curl -X POST localhost:8080/actor/counter/a    # 1
```
