#!/usr/bin/env bash
# Builds go_front.wasm, a front for the tests, with TinyGo's wasip2 target, for the front's world in the
# WIT that the Go SDK ships (sdks/go/wit).
#   TinyGo 0.45 (with Go 1.27): https://tinygo.org/getting-started/install/
set -euo pipefail
cd "$(dirname "$0")"
TINYGO=${TINYGO:-tinygo}
SDK=$(go list -m -f '{{.Dir}}' github.com/wasmkeep/wasmkeep/sdks/go)
"$TINYGO" build -target=wasip2 -no-debug -opt=2 \
  --wit-package "$SDK/wit" --wit-world front-tinygo -o go_front.wasm .
echo "wrote $(pwd)/go_front.wasm ($(wc -c < go_front.wasm) bytes)"
