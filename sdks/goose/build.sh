#!/usr/bin/env bash
# Builds a WasmKeep actor from a Goose program: its root file, which exports
# actor_init, actor_fetch and actor_alarm (those it needs) and imports
# wasmkeep.
#
#   sdks/goose/build.sh APP.goose OUT.wasm
#
# Goose writes the program as one C file; clang links it with the C SDK and
# the bindings into a WASI 0.2 component, with no adapter. WebAssembly has no
# protected pages, which Goose counts on to stop a data stack that outgrows
# its reservation: guard.h says what this build puts in their place. It works
# in gen, beside APP.goose, which is replaced; a gen directory this script did
# not write is left alone, and the build stops.
#   Goose v2026.6, exactly: scripts/install-goose.sh DIR downloads it, checked,
#     on Linux x86_64. GOOSE=/path/to/goose, or goose on PATH.
#   wasi-sdk 25 or later: WASI_SDK=/opt/wasi-sdk (scripts/install-wasi-sdk.sh).
#     Without WASI_SDK: clang, lld, wasi-libc, compiler-rt for wasm32 and
#     wasm-component-ld from the system (SYSROOT, by default
#     /usr/share/wasi-sysroot)
#   cargo install wit-bindgen-cli --version 0.64.0
# GOOSE_STACK: the memory reserved for each data stack, by default 4M: the
# most that one growing array, with what shares its stack, can take. A
# program has a few stacks (goose check --stacks), and an actor 128 MB by
# default for everything; what is not used costs no memory.
set -euo pipefail
[ $# -eq 2 ] || { echo 'usage: sdks/goose/build.sh APP.goose OUT.wasm' >&2; exit 2; }
version=v2026.6
sdk="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$sdk/../.." && pwd)"
app="$(cd "$(dirname "$1")" && pwd)"
main="$(basename "$1")"
out="$2"
wit="$root/crates/wasmkeep-wit/wit"
goose=${GOOSE:-goose}
if [ -n "${WASI_SDK:-}" ]; then
  cc="$WASI_SDK/bin/clang" nm="$WASI_SDK/bin/llvm-nm" sysroot="$WASI_SDK/share/wasi-sysroot"
else
  cc=${CC:-clang} nm=${NM:-llvm-nm} sysroot=${SYSROOT:-/usr/share/wasi-sysroot}
fi
for tool in "$goose" "$cc" "$nm" wit-bindgen; do
  command -v "$tool" >/dev/null || { echo "missing: $tool (see the top of $0)" >&2; exit 1; }
done
# The checks below are made for the C this version writes.
found=$("$goose" version)
case "$found" in
  "goose $version "*) ;;
  *) echo "sdks/goose needs Goose $version, found: $found" >&2; exit 1 ;;
esac
[ -f "$app/$main" ] || { echo "no $app/$main" >&2; exit 1; }

gen="$app/gen"
if [ -e "$gen" ] && [ ! -f "$gen/.wasmkeep-build" ] && [ -n "$(ls -A "$gen" 2>/dev/null)" ]; then
  echo "$gen exists and was not written by this script: move it, it would be replaced" >&2
  exit 1
fi
rm -rf "$gen"
mkdir -p "$gen/c"
touch "$gen/.wasmkeep-build"
# A failed build leaves no component of an earlier one.
rm -f "$out"

# The program's C. This SDK's module joins a copy of the standard library, so
# that the program is compiled where it is.
stdlib=${GOOSE_STDLIB:-$(dirname "$(command -v "$goose")")/stdlib}
[ -f "$stdlib/std.goose" ] || { echo "no std.goose in $stdlib (set GOOSE_STDLIB)" >&2; exit 1; }
cp -R "$stdlib" "$gen/stdlib"
cp "$sdk/wasmkeep.goose" "$gen/stdlib/"
GOOSE_HOME="$gen/home" "$goose" --stdlib "$gen/stdlib" --standalone --stack-reserve "${GOOSE_STACK:-4M}" -D GS_STACK_GAP=65536 \
  --include "$sdk/guard.h" --include "$sdk/adapter.h" --header "$gen/app.h" -o "$gen/app.c" "$app/$main"
# Each step of a stack's top, or of a cursor that becomes it, is checked in
# the program's code (guard.h).
code='/^\/\* ---- code/,$'
sed -E -e "$code {
  s/(^|[^A-Za-z0-9_.>])(t[0-9]+) \\+= ([^;{}]+);/\\1GS_BUMP(\\2, \\3);/g
  s/(^ *|; )([^;={}]*(->|\.)top) \\+= ([^;{}]+);/\\1GS_BUMP(\\2, \\4);/g
  s/->top = (t[0-9]+) \\+ (t[0-9]+);/->top = gwk_after(\\1, \\2);/g
}" "$gen/app.c" > "$gen/guarded.c"
# A step written in another way would go unchecked: stop instead. The steps
# left in the head of a for walk over values that are there already.
if sed -nE "$code { s/, t[0-9]+ \\+= gs_size_[A-Za-z0-9_]+\\(t[0-9]+\\)\\) \\{/) {/; p; }" "$gen/guarded.c" \
  | grep -E '(^|[^A-Za-z0-9_.>])t[0-9]+ \+= |top (\+=|= [^;]*\+)' >&2 \
  || ! grep -q '^/\* ---- code' "$gen/guarded.c"; then
  echo "Goose wrote a step of a data stack this script does not know (guard.h)" >&2
  exit 1
fi

wit-bindgen c "$wit" --world actor --out-dir "$gen/c" >/dev/null
flags=(--target=wasm32-wasip2 --sysroot="$sysroot" -O2)
# Every write calls guard.c first. The sanitizer's own runtime is not used.
# -flto puts the check in the place of the call when it links; for that,
# guard.c takes the same flags (the pass leaves __asan_ functions alone).
checked=(-flto -I"$sdk/compat" -Xclang -fsanitize=kernel-address
  -mllvm -asan-instrumentation-with-call-threshold=0 -mllvm -asan-instrument-reads=0
  -mllvm -asan-stack=0 -mllvm -asan-globals=0 -mllvm -asan-kernel-mem-intrinsic-prefix=1)
"$cc" "${flags[@]}" "${checked[@]}" -D_Exit=gwk_exit -c "$gen/guarded.c" -o "$gen/app.o"
used=$("$nm" -u "$gen/app.o" | awk '{print $NF}')
for f in __asan_store1 __asan_store4 mprotect; do
  grep -qx "$f" <<<"$used" || { echo "the writes of $gen/guarded.c are not checked: no $f (guard.h)" >&2; exit 1; }
done
"$cc" "${flags[@]}" "${checked[@]}" -Wall -Wextra -c "$sdk/guard.c" -o "$gen/guard.o"
# A 1 MiB call stack, as Rust's (the linker's default is 64 KiB), below all
# data: one that overflows traps too.
"$cc" "${flags[@]}" -mexec-model=reactor -Wl,--strip-debug -Wl,--stack-first -Wl,-z,stack-size=1048576 -Wall -Wextra \
  -I"$gen" -I"$gen/c" -I"$root/sdks/c" "$gen/app.o" "$gen/guard.o" "$sdk/start.c" "$root/sdks/c/flat/flat.c" \
  "$root"/sdks/c/wasmkeep{,_kv,_wire,_workflow,_patterns}.c "$gen/c/actor.c" "$gen/c/actor_component_type.o" -o "$out"
