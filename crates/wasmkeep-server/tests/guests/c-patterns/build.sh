#!/usr/bin/env bash
# Builds c_patterns.wasm, a test guest, as examples/c-counter builds the
# counter: bindings with wit-bindgen, the C SDK (sdks/c), and clang for
# wasm32-wasip2 (a reactor), which links a WASI 0.2 component directly.
#   wasi-sdk 25 or later, wit-bindgen 0.64.0: see examples/c-counter
set -euo pipefail
cd "$(dirname "$0")"
ROOT=../../../../..
WIT=$ROOT/crates/wasmkeep-wit/wit
if [ -n "${WASI_SDK:-}" ]; then
  CC=${CC:-$WASI_SDK/bin/clang}
  SYSROOT=${SYSROOT:-$WASI_SDK/share/wasi-sysroot}
else
  CC=${CC:-clang}
  SYSROOT=${SYSROOT:-/usr/share/wasi-sysroot}
fi
rm -rf gen
mkdir -p gen
wit-bindgen c "$WIT" --world actor --out-dir gen >/dev/null
SDK=$ROOT/sdks/c
"$CC" --target=wasm32-wasip2 --sysroot="$SYSROOT" -O2 -mexec-model=reactor -Wl,--strip-debug -Wall -Wextra -Igen -I"$SDK" \
  patterns.c "$SDK/wasmkeep.c" "$SDK/wasmkeep_kv.c" "$SDK/wasmkeep_wire.c" "$SDK/wasmkeep_workflow.c" "$SDK/wasmkeep_patterns.c" gen/actor.c gen/actor_component_type.o -o c_patterns.wasm
echo "wrote $(pwd)/c_patterns.wasm ($(wc -c < c_patterns.wasm) bytes)"
