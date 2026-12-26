#!/usr/bin/env bash
# Builds front.wasm with componentize-py (CPython embedded in the component).
#   pip install componentize-py==0.25.1
set -euo pipefail
cd "$(dirname "$0")"
PYTHONPATH=../../sdks/python "${PYTHON:-python3}" -m wasmkeep build app --world front -o front.wasm
