#!/usr/bin/env bash
# Builds jobs.wasm: bindings with wit-bindgen d, the D SDK with its kv,
# queue and workflow clients (sdks/d), LDC with -betterC for wasm32-wasi,
# linked by clang against wasi-libc (a reactor), then the WASI 0.2 adapter.
#   LDC 1.43: https://github.com/ldc-developers/ldc/releases (Arch: pacman -S ldc)
#   clang, lld, wasi-libc: as for examples/c-counter
#   cargo install wit-bindgen-cli --version 0.64.0 && cargo install wasm-tools
set -euo pipefail
cd "$(dirname "$0")"
WIT=../../crates/wasmkeep-wit/wit
LDC=${LDC:-ldc2}
CC=${CC:-clang}
# Debian puts wasi-libc under /usr; Arch under /usr/share/wasi-sysroot.
if [ -z "${SYSROOT:-}" ]; then
  if [ -d /usr/share/wasi-sysroot ]; then SYSROOT=/usr/share/wasi-sysroot; else SYSROOT=/usr; fi
fi
rm -rf gen
mkdir -p gen
wit-bindgen d "$WIT" --world actor --out-dir gen >/dev/null
SDK=../../sdks/d
"$LDC" -mtriple=wasm32-unknown-wasi -betterC -O2 -release -Igen -I"$SDK" -od=gen/obj -oq -c \
  jobs.d "$SDK"/*.d $(find gen/wit -name '*.d')
# A 1 MiB call stack, as Rust's, below all data: one that overflows traps instead of running
# over the actor's static data. What is not used takes no memory.
"$CC" --target=wasm32-wasi --sysroot="$SYSROOT" -mexec-model=reactor -nostartfiles \
  -Wl,--stack-first -Wl,-z,stack-size=1048576 -Wl,--no-entry -Wl,--export-dynamic -Wl,--strip-debug gen/obj/*.o -o gen/core.wasm
../../scripts/componentize-core.sh gen/core.wasm jobs.wasm
echo "wrote $(pwd)/jobs.wasm ($(wc -c < jobs.wasm) bytes)"
