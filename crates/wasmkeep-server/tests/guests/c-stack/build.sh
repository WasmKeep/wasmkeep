#!/usr/bin/env bash
# Builds c_stack.wasm, a test guest, with the command of examples/c-counter
# (see there for the tools).
set -euo pipefail
cd "$(dirname "$0")"
ROOT=../../../../..
SDK=$ROOT/sdks/c
if [ -n "${WASI_SDK:-}" ]; then
  CC=${CC:-$WASI_SDK/bin/clang}
  SYSROOT=${SYSROOT:-$WASI_SDK/share/wasi-sysroot}
else
  CC=${CC:-clang}
  SYSROOT=${SYSROOT:-/usr/share/wasi-sysroot}
fi
mkdir -p gen
wit-bindgen c "$ROOT/crates/wasmkeep-wit/wit" --world actor --out-dir gen >/dev/null
# The flags under test: --stack-first and the stack's size.
"$CC" --target=wasm32-wasip2 --sysroot="$SYSROOT" -O2 -mexec-model=reactor -Wl,--strip-debug -Wl,--stack-first -Wl,-z,stack-size=1048576 \
  -Wall -Wextra -Igen -I"$SDK" stack.c "$SDK"/wasmkeep{,_kv,_wire,_workflow,_patterns}.c \
  gen/actor.c gen/actor_component_type.o -o c_stack.wasm
echo "wrote $(pwd)/c_stack.wasm ($(wc -c < c_stack.wasm) bytes)"
