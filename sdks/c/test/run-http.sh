#!/usr/bin/env bash
# Native HTTP failure-path tests. Generates declarations only; fake WASI
# imports in http_test.c replace the generated implementation.
set -euo pipefail
cd "$(dirname "$0")"
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
wit-bindgen c ../../../crates/wasmkeep-wit/wit --world actor --out-dir "$out"
"${CC:-cc}" -std=c11 -D_POSIX_C_SOURCE=200809L -O1 -g -Wall -Wextra -Werror -ffunction-sections -fdata-sections \
  -I.. -I"$out" http_test.c -Wl,--gc-sections -o "$out/http_test"
"$out/http_test"
