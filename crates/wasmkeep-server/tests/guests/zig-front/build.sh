#!/usr/bin/env bash
# Builds zig_front.wasm, a test's front, as examples/zig-counter builds the counter, but
# for the front's world: its C bindings keep the actor's names (--rename-world), and
# -DWK_FRONT leaves out what only an actor has.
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
wit-bindgen c "$WIT" --world front --rename-world actor --out-dir gen >/dev/null
$ZIG translate-c -target wasm32-wasi -lc -DWK_FRONT -I gen -I "$SDK/c" "$SDK/c/wasmkeep.h" > gen/wasmkeep_c.zig
$ZIG build-exe -target wasm32-wasi -fno-entry -mexec-model=reactor -rdynamic -O ReleaseSmall --stack 1048576 \
  -lc -DWK_FRONT -I gen -I "$SDK/c" "$SDK/c/wasmkeep.c" "$SDK/c/wasmkeep_front.c" "$SDK/c/wasmkeep_kv.c" "$SDK/c/wasmkeep_wire.c" "$SDK/c/wasmkeep_workflow.c" "$SDK/c/wasmkeep_patterns.c" "$SDK/c/wasmkeep_db.c" gen/actor.c gen/actor_component_type.o \
  --dep wasmkeep -Mroot=front.zig \
  --dep wasmkeep_c -Mwasmkeep="$SDK/zig/wasmkeep.zig" \
  -Mwasmkeep_c=gen/wasmkeep_c.zig \
  -femit-bin=gen/core.wasm
$ROOT/scripts/componentize-core.sh gen/core.wasm zig_front.wasm
echo "wrote $(pwd)/zig_front.wasm ($(wc -c < zig_front.wasm) bytes)"
