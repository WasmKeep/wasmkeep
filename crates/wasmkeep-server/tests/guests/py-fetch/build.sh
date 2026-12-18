#!/usr/bin/env bash
# Builds py_fetch.wasm, a test guest, as examples/py-counter builds the
# counter: the SDK's build command (componentize-py, CPython embedded) on the
# WIT world the SDK carries (sdks/python).
#   pip install componentize-py==0.25.1
set -euo pipefail
cd "$(dirname "$0")"
PYTHONPATH=../../../../../sdks/python "${PYTHON:-python3}" -m wasmkeep build app -o py_fetch.wasm
