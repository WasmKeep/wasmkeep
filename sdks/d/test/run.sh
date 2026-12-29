#!/usr/bin/env bash
# The D SDK against fake hosts, each test actor built as a wasm32 core module
# as examples/d-counter builds one and run under Node:
# - body_test.d, its request handler with the WASI HTTP imports faked
#   (sdks/test/fake-http.mjs): a body that ends with failed trailers must
#   not read as a complete one;
# - params_test.d, its init with storage faked (params.mjs): an unsigned
#   parameter past long.max is a bind error, never sent wrapped.
# Then wire_test.d, compiled for the host: the kv, queue and workflow
# clients' framing, codecs, shard hash and read cache (wasmkeep_wire.d).
# Needs what examples/d-counter needs (LDC, clang, wasi-libc, wit-bindgen),
# Node, and a C linker for the host.
set -euo pipefail
cd "$(dirname "$0")"
WIT=../../../crates/wasmkeep-wit/wit
LDC=${LDC:-ldc2}
CC=${CC_WASM:-clang}
if [ -z "${SYSROOT:-}" ]; then
  if [ -d /usr/share/wasi-sysroot ]; then SYSROOT=/usr/share/wasi-sysroot; else SYSROOT=/usr; fi
fi
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
wit-bindgen d "$WIT" --world actor --out-dir "$out/gen" >/dev/null
build() {
  "$LDC" -mtriple=wasm32-unknown-wasi -betterC -O2 -I"$out/gen" -I.. -od="$out/$1" -oq -c \
    "$1.d" ../wasmkeep.d "${@:2}" $(find "$out/gen/wit" -name '*.d')
  "$CC" --target=wasm32-wasi --sysroot="$SYSROOT" -mexec-model=reactor -nostartfiles \
    -Wl,--no-entry -Wl,--export-dynamic "$out/$1"/*.o -o "$out/$1.wasm"
}
build cache_test ../wasmkeep_clients.d ../wasmkeep_wire.d
node ../../test/delayed-kv.mjs "$out/cache_test.wasm"
build body_test
node ../../test/fake-http.mjs "$out/body_test.wasm"
build params_test
node params.mjs "$out/params_test.wasm"
"$LDC" -betterC -O -I.. -od="$out/wire" -of="$out/wire_test" wire_test.d ../wasmkeep_wire.d
"$out/wire_test"
