#!/usr/bin/env bash
# Builds zig_fetch.wasm, a test guest, as examples/zig-counter builds the
# counter: C bindings with wit-bindgen, the Zig SDK (sdks/zig, over the C SDK
# in sdks/c), a wasm32-wasi reactor, then the WASI 0.2 adapter.
#   Zig 0.17 (or `pip install ziglang==0.17.1` and ZIG="python -m ziglang"),
#   wit-bindgen 0.64.0, wasm-tools: see examples/zig-counter
set -euo pipefail
cd "$(dirname "$0")"
ROOT=../../../../..
WIT=$ROOT/crates/wasmkeep-wit/wit
SDK=$ROOT/sdks
ZIG=${ZIG:-zig}
rm -rf gen
mkdir -p gen
wit-bindgen c "$WIT" --world actor --out-dir gen >/dev/null
$ZIG translate-c -target wasm32-wasi -lc -I gen -I "$SDK/c" "$SDK/c/wasmkeep.h" > gen/wasmkeep_c.zig
$ZIG build-exe -target wasm32-wasi -fno-entry -mexec-model=reactor -rdynamic -O ReleaseSmall --stack 1048576 \
  -lc -I gen -I "$SDK/c" "$SDK/c/wasmkeep.c" "$SDK/c/wasmkeep_kv.c" "$SDK/c/wasmkeep_wire.c" "$SDK/c/wasmkeep_workflow.c" "$SDK/c/wasmkeep_patterns.c" "$SDK/c/wasmkeep_connect.c" "$SDK/c/wasmkeep_db.c" gen/actor.c gen/actor_component_type.o \
  --dep wasmkeep -Mroot=fetch.zig \
  --dep wasmkeep_c -Mwasmkeep="$SDK/zig/wasmkeep.zig" \
  -Mwasmkeep_c=gen/wasmkeep_c.zig \
  -femit-bin=gen/core.wasm
$ROOT/scripts/componentize-core.sh gen/core.wasm zig_fetch.wasm
echo "wrote $(pwd)/zig_fetch.wasm ($(wc -c < zig_fetch.wasm) bytes)"
