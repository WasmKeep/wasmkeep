#!/usr/bin/env bash
# Builds a WasmKeep actor from a Blood app package: the directory holding its
# package.blood and .blood files, which exports "actor_init", "actor_fetch"
# and "actor_alarm" (those it needs) and depends on the package "wasmkeep" at
# ../wasmkeep.
#
#   sdks/blood/build.sh APP_DIR OUT.wasm
#
# It makes a Blood workspace in APP_DIR/gen from the app and this SDK, with
# the C SDK, its bindings and wasi-libc as libraries, builds a WASI 0.1 module
# with `blood build --emit cdylib`, and makes the component with the pinned
# WASI 0.1 adapter (scripts/componentize-core.sh). APP_DIR/gen is replaced; a
# gen directory this script did not write is left alone, and the build stops.
#   Blood 0.0.22, exactly: scripts/install-blood.sh DIR downloads it, checked,
#     on Linux x86_64. BLOOD=/path/to/blood, or blood on PATH.
#   wasi-sdk 25 or later: WASI_SDK=/opt/wasi-sdk (scripts/install-wasi-sdk.sh).
#     Without WASI_SDK: clang, lld, wasi-libc and compiler-rt for wasm32 from
#     the system (SYSROOT, by default /usr/share/wasi-sysroot)
#   cargo install wit-bindgen-cli --version 0.64.0 && cargo install wasm-tools
set -euo pipefail
[ $# -eq 2 ] || { echo 'usage: sdks/blood/build.sh APP_DIR OUT.wasm' >&2; exit 2; }
version=0.0.22
sdk="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$sdk/../.." && pwd)"
app="$(cd "$1" && pwd)"
out="$2"
wit="$root/crates/wasmkeep-wit/wit"
blood=${BLOOD:-blood}
if [ -n "${WASI_SDK:-}" ]; then
  cc="$WASI_SDK/bin/clang" ar="$WASI_SDK/bin/llvm-ar" nm="$WASI_SDK/bin/llvm-nm" sysroot="$WASI_SDK/share/wasi-sysroot"
  export BLOOD_CC="$cc" BLOOD_WASM_LD="$WASI_SDK/bin/wasm-ld"
else
  cc=${CC:-clang} ar=${AR:-llvm-ar} nm=${NM:-llvm-nm} sysroot=${SYSROOT:-/usr/share/wasi-sysroot}
fi
for tool in "$blood" "$cc" "$ar" "$nm" wit-bindgen wasm-tools; do
  command -v "$tool" >/dev/null || { echo "missing: $tool (see the top of $0)" >&2; exit 1; }
done
# Blood changes with every release, and breaks: another version is not tested.
# (No pipe into grep -q: under pipefail it may stop the printing early.)
found=$("$blood" --version)
case "$found" in
  "blood $version "*) ;;
  *) echo "sdks/blood needs Blood $version, found: $found" >&2; exit 1 ;;
esac
[ -f "$app/package.blood" ] || { echo "no package.blood in $app" >&2; exit 1; }
package=$(sed -n 's/^ *name: *"\([^"]*\)".*/\1/p' "$app/package.blood" | head -n 1)
[ -n "$package" ] || { echo "no name in $app/package.blood" >&2; exit 1; }

gen="$app/gen"
if [ -e "$gen" ] && [ ! -f "$gen/.wasmkeep-build" ] && [ -n "$(ls -A "$gen" 2>/dev/null)" ]; then
  echo "$gen exists and was not written by this script: move it, it would be replaced" >&2
  exit 1
fi
rm -rf "$gen"
mkdir -p "$gen/c" "$gen/app" "$gen/wasmkeep/lib"
touch "$gen/.wasmkeep-build"
# A failed build leaves no component of an earlier one.
rm -f "$out"

# The C half: the bindings, the C SDK, flat.c, wasi-libc and the builtins.
# Blood's runtime replaces some of libc for the C linked with it, and its
# snprintf writes nothing: the C calls flat.c's instead (-Dsnprintf).
wit-bindgen c "$wit" --world actor --out-dir "$gen/c" >/dev/null
for f in "$root"/sdks/c/wasmkeep{,_kv,_wire,_workflow,_patterns}.c "$gen/c/actor.c" "$root/sdks/c/flat/flat.c"; do
  "$cc" --target=wasm32-wasip1 --sysroot="$sysroot" -O2 -ffunction-sections -fdata-sections -Wall -Wextra -Dsnprintf=wk_flat_snprintf \
    -I"$gen/c" -I"$root/sdks/c" -c "$f" -o "$gen/c/$(basename "$f" .c).o"
done
# The others it replaces with less than libc's: the C must not come to need them.
stubs=$("$nm" -u "$gen"/c/*.o | awk '{print $NF}' | sort -u | grep -xE 'snprintf|d?printf|putchar|fflush|strto(d|ll|ull)|getenv|read|write' || true)
[ -z "$stubs" ] || { echo "the C calls what Blood's runtime replaces: $stubs (see sdks/c/flat/flat.c)" >&2; exit 1; }
"$ar" rcs "$gen/wasmkeep/lib/libwasmkeep.a" "$gen"/c/*.o
cp "$sysroot/lib/wasm32-wasip1/libc.a" "$gen/wasmkeep/lib/"
cp "$("$cc" --target=wasm32-wasip1 --sysroot="$sysroot" -print-libgcc-file-name)" "$gen/wasmkeep/lib/libbuiltins.a"

# The Blood half: a package takes libraries only from inside itself, so the
# SDK's package is copied beside them.
cp "$sdk/package.blood" "$sdk/wasmkeep.blood" "$gen/wasmkeep/"
(cd "$app" && find . \( -name gen -o -name .blood \) -prune -o -type f -name '*.blood' -print) | while IFS= read -r f; do
  mkdir -p "$gen/app/$(dirname "$f")"
  cp "$app/$f" "$gen/app/$f"
done
echo 'Workspace { members: ["app", "wasmkeep"] }' > "$gen/workspace.blood"
(cd "$gen" && "$blood" build "$package" --emit cdylib --target wasm32-wasip1 -o "$gen/core.wasm")
"$root/scripts/componentize-core.sh" "$gen/core.wasm" "$out"
