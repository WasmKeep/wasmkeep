#!/usr/bin/env bash
# Native tests of the HTTP failure paths and of the connectors' client.
# Generates declarations only; fake imports in http_test.c and connect_test.c
# replace the generated implementation.
set -euo pipefail
cd "$(dirname "$0")"
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
wit-bindgen c ../../../crates/wasmkeep-wit/wit --world actor --out-dir "$out"
"${CC:-cc}" -std=c11 -D_POSIX_C_SOURCE=200809L -O1 -g -Wall -Wextra -Werror -ffunction-sections -fdata-sections \
  -I.. -I"$out" http_test.c -Wl,--gc-sections -o "$out/http_test"
"$out/http_test"
# The connectors' client over a fake host, against the shared vectors.
"${CC:-cc}" -std=c11 -D_POSIX_C_SOURCE=200809L -O1 -g -Wall -Wextra -Werror -ffunction-sections -fdata-sections \
  -I.. -I"$out" connect_test.c -Wl,--gc-sections -lm -o "$out/connect_test"
"$out/connect_test"
