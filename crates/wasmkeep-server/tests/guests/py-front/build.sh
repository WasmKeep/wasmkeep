#!/usr/bin/env bash
# Builds py_front.wasm, a front, as py-fetch builds an actor.
#   pip install componentize-py==0.25.1
set -euo pipefail
cd "$(dirname "$0")"
PYTHONPATH=../../../../../sdks/python "${PYTHON:-python3}" -m wasmkeep build app --world front -o py_front.wasm
