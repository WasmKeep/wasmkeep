# Counter, in Python

The [Rust counter](../counter) in Python, with the
[Python SDK](../../sdks/python), which builds it with
[componentize-py](https://github.com/bytecodealliance/componentize-py).
It passes the same black-box test (`crates/wasmkeep-server/tests/languages.rs`). The component
embeds CPython (about 19 MB,
[measured](../../docs/build/languages.md#size-cpu-and-memory)).

```bash
pip install componentize-py==0.25.1
(cd examples/py-counter && ./build.sh)   # writes examples/py-counter/counter.wasm
cargo run -p wasmkeep-cli -- serve --actor counter=examples/py-counter/counter.wasm
```

In another terminal:

```bash
curl -X POST localhost:8080/actor/counter/a    # 1
```
