# Counter, in standard Go

The [Go counter](../go-counter), built with standard Go (not TinyGo)
through [componentize-go](https://github.com/bytecodealliance/componentize-go):
the same source, unchanged, on the same [Go SDK](../../sdks/go), which
picks componentize-go's bindings with a build constraint. It passes the
same black-box test as the Rust counter
(`crates/wasmkeep-server/tests/languages.rs`). The component is about
2.75 MB, most of it Go's runtime
([measured](../../docs/languages.md#component-sizes)).

```bash
examples/go-std-counter/build.sh   # writes examples/go-std-counter/counter.wasm (see build.sh for the tools)
cargo run -p wasmkeep-cli -- serve --actor counter=examples/go-std-counter/counter.wasm
```

In another terminal:

```bash
curl -X POST localhost:8080/actor/counter/a    # 1
```

`build.sh` runs `componentize-go build` in `examples/go-counter`: the
SDK's `componentize-go.toml` names the world and its WIT, so the command
takes no other option. What works and what is missing:
[standard Go](../../docs/languages.md#standard-go-through-componentize-go).
