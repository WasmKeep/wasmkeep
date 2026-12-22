#!/usr/bin/env bash
# Copies the WIT world from crates/wasmkeep-wit into the package, so an
# installed wheel carries the world its modules are written against.
# scripts/check.sh and CI fail when the copy differs.
set -euo pipefail
cd "$(dirname "$0")/.."
python3 -I ../../scripts/sync-wit.py --sdk python
