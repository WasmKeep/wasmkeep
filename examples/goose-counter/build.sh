#!/usr/bin/env bash
# Builds counter.wasm with the Goose SDK's build script (see
# sdks/goose/build.sh for the tools).
set -euo pipefail
cd "$(dirname "$0")"
../../sdks/goose/build.sh counter.goose counter.wasm
echo "wrote $(pwd)/counter.wasm ($(wc -c < counter.wasm) bytes)"
