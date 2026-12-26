#!/usr/bin/env bash
# Builds front.wasm, the todo app's front, as examples/c-counter builds the counter, but for the front's
# world: its bindings keep the actor's names (--rename-world), and -DWK_FRONT leaves out what
# only an actor has.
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
wit-bindgen c "$WIT" --world front --rename-world actor --out-dir gen >/dev/null
SDK=../../sdks/c
# A 1 MiB call stack, as Rust's, below all data: one that overflows traps instead of running
# over the actor's static data. What is not used takes no memory.
"$CC" --target=wasm32-wasip2 --sysroot="$SYSROOT" -O2 -mexec-model=reactor -Wl,--strip-debug -Wl,--stack-first -Wl,-z,stack-size=1048576 -Wall -Wextra -DWK_FRONT -Igen -I"$SDK" \
  front.c "$SDK/wasmkeep.c" "$SDK/wasmkeep_front.c" "$SDK/wasmkeep_kv.c" "$SDK/wasmkeep_wire.c" "$SDK/wasmkeep_workflow.c" "$SDK/wasmkeep_patterns.c" gen/actor.c gen/actor_component_type.o -o front.wasm
echo "wrote $(pwd)/front.wasm ($(wc -c < front.wasm) bytes)"
