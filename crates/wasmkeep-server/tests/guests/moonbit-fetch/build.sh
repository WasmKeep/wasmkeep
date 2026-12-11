#!/usr/bin/env bash
# Builds moonbit_fetch.wasm, a test guest, with the MoonBit SDK's build
# script (see sdks/moonbit/build.sh for the tools).
set -euo pipefail
cd "$(dirname "$0")"
../../../../../sdks/moonbit/build.sh . moonbit_fetch.wasm
echo "wrote $(pwd)/moonbit_fetch.wasm ($(wc -c < moonbit_fetch.wasm) bytes)"
