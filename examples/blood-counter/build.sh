#!/usr/bin/env bash
# Builds counter.wasm with the Blood SDK's build script (see
# sdks/blood/build.sh for the tools).
set -euo pipefail
cd "$(dirname "$0")"
../../sdks/blood/build.sh . counter.wasm
echo "wrote $(pwd)/counter.wasm ($(wc -c < counter.wasm) bytes)"
