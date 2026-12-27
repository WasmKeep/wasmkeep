#!/usr/bin/env bash
# Builds c_fetch.wasm, a test guest, as examples/c-counter builds the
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
# A 1 MiB call stack, as Rust's, below all data: one that overflows traps instead of running
# over the actor's static data. What is not used takes no memory.
"$CC" --target=wasm32-wasip2 --sysroot="$SYSROOT" -O2 -mexec-model=reactor -Wl,--strip-debug -Wl,--stack-first -Wl,-z,stack-size=1048576 -Wall -Wextra -Igen -I"$SDK" \
  fetch.c files.c pg.c mysql.c redis.c nats.c s3.c room.c db.c script.c "$SDK/wasmkeep.c" "$SDK/wasmkeep_kv.c" "$SDK/wasmkeep_wire.c" "$SDK/wasmkeep_workflow.c" "$SDK/wasmkeep_patterns.c" "$SDK/wasmkeep_connect.c" "$SDK/wasmkeep_db.c" gen/actor.c gen/actor_component_type.o -o c_fetch.wasm
echo "wrote $(pwd)/c_fetch.wasm ($(wc -c < c_fetch.wasm) bytes)"
