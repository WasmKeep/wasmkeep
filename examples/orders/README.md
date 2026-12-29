# Orders that are kept once

A class in Rust that keeps orders, and tests in which its node dies
([Test what a death leaves](../../docs/build/testing.md)):

```bash
cargo test
```

It needs the `wasmkeep` command of this version, on `PATH` or named by `WASMKEEP_BIN`, and
builds the component itself. From a clone:

```bash
cargo build -p wasmkeep-cli --manifest-path ../../Cargo.toml
WASMKEEP_BIN=$PWD/../../target/debug/wasmkeep cargo test
```

A client that gets no answer sends its order again. The `idempotency-key` makes that safe;
one of the tests leaves it out, and has two orders after one of the deaths.
For the same actor and key, the item must match exactly. A different item
gets `409`. Send UTF-8 text of at most 1,000 bytes.
