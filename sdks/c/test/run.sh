#!/usr/bin/env bash
# Native unit tests of the C SDK's kv, queue and workflow clients (sdks/c/test/wire_test.c):
# the pure parts (framing, codecs, shard hash, read cache, workflow status) and the clients over a
# fake actors.call, then the scaling patterns' callers against the shared vectors
# (sdks/c/test/patterns_test.c) the client of a database (sdks/c/test/db_test.c)
# and the test kit (sdks/c/test/test_kit_test.c), compiled with the host's C compiler. No WASI toolchain needed.
#   CC=gcc ./run.sh to use another compiler.
set -euo pipefail
cd "$(dirname "$0")"
CC=${CC:-cc}
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
# Sanitizers when the compiler has them; plain -O1 otherwise, said in the
# output. WASMKEEP_C_SANITIZERS=required (CI) fails instead.
san=(-fsanitize=address,undefined -fno-sanitize-recover=undefined -fno-omit-frame-pointer)
if echo 'int main(void){return 0;}' | "$CC" -x c - "${san[@]}" -o "$out/probe" 2>/dev/null; then
  echo "C SDK unit tests: $CC, with the address and undefined-behaviour sanitizers"
elif [ "${WASMKEEP_C_SANITIZERS:-}" = required ]; then
  echo "C SDK unit tests: $CC cannot build with -fsanitize=address,undefined" >&2
  exit 1
else
  echo "C SDK unit tests: $CC has no sanitizers, plain build"
  san=()
fi
"$CC" -std=c11 -O1 -g -Wall -Wextra -Werror -I.. "${san[@]}" \
  wire_test.c ../wasmkeep_wire.c ../wasmkeep_kv.c ../wasmkeep_workflow.c -o "$out/wire_test"
"$out/wire_test"
"$CC" -std=c11 -O1 -g -Wall -Wextra -Werror -I.. "${san[@]}" \
  patterns_test.c ../wasmkeep_front.c ../wasmkeep_patterns.c ../wasmkeep_db.c ../wasmkeep_wire.c ../wasmkeep_kv.c ../wasmkeep_workflow.c -o "$out/patterns_test"
"$out/patterns_test"
"$CC" -std=c11 -O1 -g -Wall -Wextra -Werror -D_POSIX_C_SOURCE=200809L -I.. "${san[@]}" \
  db_test.c ../wasmkeep_wire.c ../wasmkeep_kv.c -lm -o "$out/db_test"
"$out/db_test"
# The test kit is for the machine, and asks a real `wasmkeep` where WASMKEEP_BIN names one.
"$CC" -std=c11 -O1 -g -Wall -Wextra -Werror -D_POSIX_C_SOURCE=200809L -I.. "${san[@]}" \
  test_kit_test.c ../wasmkeep_test_kit.c -o "$out/test_kit_test"
"$out/test_kit_test"
