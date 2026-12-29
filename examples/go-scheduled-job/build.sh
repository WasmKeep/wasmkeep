#!/usr/bin/env bash
# Builds scheduled-job.wasm with TinyGo's wasip2 target, which writes a component
# directly (no adapter), against the WIT the Go SDK ships (sdks/go/wit).
#   TinyGo 0.45 (with Go 1.27): https://tinygo.org/getting-started/install/
set -euo pipefail
cd "$(dirname "$0")"
TINYGO=${TINYGO:-tinygo}
SDK=$(go list -m -f '{{.Dir}}' github.com/wasmkeep/wasmkeep/sdks/go)
"$TINYGO" build -target=wasip2 -no-debug -opt=2 \
  --wit-package "$SDK/wit" --wit-world actor-tinygo -o scheduled-job.wasm .
echo "wrote $(pwd)/scheduled-job.wasm ($(wc -c < scheduled-job.wasm) bytes)"
