#!/usr/bin/env bash
# Builds goose_sdk.wasm, a test guest, with the Goose SDK's build script (see
# sdks/goose/build.sh for the tools).
set -euo pipefail
cd "$(dirname "$0")"
GOOSE_STACK=1M ../../../../../sdks/goose/build.sh guest.goose goose_sdk.wasm
echo "wrote $(pwd)/goose_sdk.wasm ($(wc -c < goose_sdk.wasm) bytes)"
