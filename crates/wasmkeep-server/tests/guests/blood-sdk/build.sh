#!/usr/bin/env bash
# Builds blood_sdk.wasm, a test guest, with the Blood SDK's build script (see
# sdks/blood/build.sh for the tools).
set -euo pipefail
cd "$(dirname "$0")"
../../../../../sdks/blood/build.sh . blood_sdk.wasm
echo "wrote $(pwd)/blood_sdk.wasm ($(wc -c < blood_sdk.wasm) bytes)"
