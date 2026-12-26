#!/usr/bin/env bash
# Builds c_front.wasm, a front for the tests, as examples/c-counter builds the counter, but for the front's
# world: its bindings keep the actor's names (--rename-world), and -DWK_FRONT leaves out what
# only an actor has.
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
wit-bindgen c "$WIT" --world front --rename-world actor --out-dir gen >/dev/null
SDK=$ROOT/sdks/c
# A 1 MiB call stack, as Rust's, below all data: one that overflows traps instead of running
# over the actor's static data. What is not used takes no memory.
"$CC" --target=wasm32-wasip2 --sysroot="$SYSROOT" -O2 -mexec-model=reactor -Wl,--strip-debug -Wl,--stack-first -Wl,-z,stack-size=1048576 -Wall -Wextra -DWK_FRONT -Igen -I"$SDK" \
  front.c "$SDK/wasmkeep.c" "$SDK/wasmkeep_front.c" "$SDK/wasmkeep_kv.c" "$SDK/wasmkeep_wire.c" "$SDK/wasmkeep_workflow.c" "$SDK/wasmkeep_patterns.c" "$SDK/wasmkeep_db.c" gen/actor.c gen/actor_component_type.o -o c_front.wasm
echo "wrote $(pwd)/c_front.wasm ($(wc -c < c_front.wasm) bytes)"
