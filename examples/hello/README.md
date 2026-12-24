# Hello

A plain `wasi:http` component, with no actor and no state: it answers every request
with a greeting, and the method and path it received.

```bash
(cd examples/hello && cargo build --release --target wasm32-wasip2)
cargo run -p wasmkeep-cli -- serve examples/hello/target/wasm32-wasip2/release/hello.wasm
```

In another terminal:

```bash
curl localhost:8080/some/path
```
