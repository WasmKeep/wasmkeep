#!/usr/bin/env bash
# Builds order_steps.wasm: bindings with wit-bindgen, the C SDK (sdks/c), and clang for wasm32-wasip2
# (a reactor), which links a WASI 0.2 component directly: no adapter.
#   wasi-sdk 25 or later (clang, wasi-libc, wasm-component-ld): WASI_SDK=/opt/wasi-sdk
#     (scripts/install-wasi-sdk.sh DIR downloads the pinned release on Linux x86_64)
#   Arch: pacman -S clang lld wasi-libc wasi-compiler-rt wasm-component-ld (sysroot /usr/share/wasi-sysroot)
#   Debian and Ubuntu's wasi-libc has no wasm32-wasip2: use wasi-sdk there.
#   cargo install wit-bindgen-cli --version 0.64.0
set -euo pipefail
cd "$(dirname "$0")"
WIT=../../crates/wasmkeep-wit/wit
if [ -n "${WASI_SDK:-}" ]; then
  CC=${CC:-$WASI_SDK/bin/clang}
  SYSROOT=${SYSROOT:-$WASI_SDK/share/wasi-sysroot}
else
  CC=${CC:-clang}
  SYSROOT=${SYSROOT:-/usr/share/wasi-sysroot}
fi
mkdir -p gen
wit-bindgen c "$WIT" --world actor --out-dir gen >/dev/null
SDK=../../sdks/c
# A 1 MiB call stack, as Rust's, below all data: one that overflows traps instead of running
# over the actor's static data. What is not used takes no memory.
"$CC" --target=wasm32-wasip2 --sysroot="$SYSROOT" -O2 -mexec-model=reactor -Wl,--strip-debug -Wl,--stack-first -Wl,-z,stack-size=1048576 -Wall -Wextra -Igen -I"$SDK" \
  order_steps.c "$SDK/wasmkeep.c" "$SDK/wasmkeep_kv.c" "$SDK/wasmkeep_wire.c" "$SDK/wasmkeep_steps.c" "$SDK/wasmkeep_workflow.c" "$SDK/wasmkeep_patterns.c" gen/actor.c gen/actor_component_type.o -o order_steps.wasm
echo "wrote $(pwd)/order_steps.wasm ($(wc -c < order_steps.wasm) bytes)"
