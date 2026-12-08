#!/usr/bin/env bash
# The D SDK's request-body reader against a fake host (sdks/test/fake-http.mjs):
# a test actor (body_test.d) built as a wasm32 core module, as
# examples/d-counter builds one, and its request handler run under Node with
# the WASI HTTP imports faked: a body that ends with failed trailers must
# not read as a complete one. Needs what examples/d-counter needs (LDC,
# clang, wasi-libc, wit-bindgen) and Node.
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
"$LDC" -mtriple=wasm32-unknown-wasi -betterC -O2 -I"$out/gen" -I.. -od="$out/obj" -oq -c \
  body_test.d ../wasmkeep.d $(find "$out/gen/wit" -name '*.d')
"$CC" --target=wasm32-wasi --sysroot="$SYSROOT" -mexec-model=reactor -nostartfiles \
  -Wl,--no-entry -Wl,--export-dynamic "$out"/obj/*.o -o "$out/core.wasm"
node ../../test/fake-http.mjs "$out/core.wasm"
