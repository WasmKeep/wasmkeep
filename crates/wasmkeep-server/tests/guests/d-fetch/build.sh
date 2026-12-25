#!/usr/bin/env bash
# Builds d_fetch.wasm, a test guest, as examples/d-counter builds the
# counter: bindings with wit-bindgen d, the D SDK (sdks/d), LDC with
# -betterC, clang against wasi-libc, then the WASI 0.2 adapter.
#   LDC 1.43, clang, lld, wasi-libc, wit-bindgen 0.64.0, wasm-tools: see examples/d-counter
set -euo pipefail
cd "$(dirname "$0")"
ROOT=../../../../..
WIT=$ROOT/crates/wasmkeep-wit/wit
LDC=${LDC:-ldc2}
CC=${CC:-clang}
if [ -z "${SYSROOT:-}" ]; then
  if [ -d /usr/share/wasi-sysroot ]; then SYSROOT=/usr/share/wasi-sysroot; else SYSROOT=/usr; fi
fi
rm -rf gen
mkdir -p gen
wit-bindgen d "$WIT" --world actor --out-dir gen >/dev/null
SDK=$ROOT/sdks/d
"$LDC" -mtriple=wasm32-unknown-wasi -betterC -O2 -release -Igen -I"$SDK" -od=gen/obj -oq -c \
  fetch.d script.d "$SDK"/wasmkeep*.d $(find gen/wit -name '*.d')
# A 1 MiB call stack, as Rust's, below all data: one that overflows traps instead of running
# over the actor's static data. What is not used takes no memory.
"$CC" --target=wasm32-wasi --sysroot="$SYSROOT" -mexec-model=reactor -nostartfiles \
  -Wl,--stack-first -Wl,-z,stack-size=1048576 -Wl,--no-entry -Wl,--export-dynamic -Wl,--strip-debug gen/obj/*.o -o gen/core.wasm
$ROOT/scripts/componentize-core.sh gen/core.wasm d_fetch.wasm
echo "wrote $(pwd)/d_fetch.wasm ($(wc -c < d_fetch.wasm) bytes)"
