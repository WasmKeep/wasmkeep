#!/usr/bin/env bash
# Native tests of a request's body and headers and of the connectors' client.
# Generates declarations only; fake imports in http_test.c and connect_test.c
# replace the generated implementation.
set -euo pipefail
cd "$(dirname "$0")"
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
CC=${CC:-cc}
# Sanitizers when the compiler has them, as in run.sh.
san=(-fsanitize=address,undefined -fno-sanitize-recover=undefined -fno-omit-frame-pointer)
if echo 'int main(void){return 0;}' | "$CC" -x c - "${san[@]}" -o "$out/probe" 2>/dev/null; then
  echo "C SDK HTTP tests: $CC, with the address and undefined-behaviour sanitizers"
elif [ "${WASMKEEP_C_SANITIZERS:-}" = required ]; then
  echo "C SDK HTTP tests: $CC cannot build with -fsanitize=address,undefined" >&2
  exit 1
else
  echo "C SDK HTTP tests: $CC has no sanitizers, plain build"
  san=()
fi
wit-bindgen c ../../../crates/wasmkeep-wit/wit --world actor --out-dir "$out"
"$CC" -std=c11 -D_POSIX_C_SOURCE=200809L -O1 -g -Wall -Wextra -Werror -ffunction-sections -fdata-sections \
  -I.. -I"$out" "${san[@]}" http_test.c ../wasmkeep_wire.c ../wasmkeep_front.c -Wl,--gc-sections -o "$out/http_test"
"$out/http_test"
# The connectors' client over a fake host, against the shared vectors.
"$CC" -std=c11 -D_POSIX_C_SOURCE=200809L -O1 -g -Wall -Wextra -Werror -ffunction-sections -fdata-sections \
  -I.. -I"$out" "${san[@]}" connect_test.c -Wl,--gc-sections -lm -o "$out/connect_test"
"$out/connect_test"
