#!/usr/bin/env bash
# Builds jobs.wasm with the MoonBit SDK's build script (see
# sdks/moonbit/build.sh for the tools).
set -euo pipefail
cd "$(dirname "$0")"
../../sdks/moonbit/build.sh . jobs.wasm
echo "wrote $(pwd)/jobs.wasm ($(wc -c < jobs.wasm) bytes)"
