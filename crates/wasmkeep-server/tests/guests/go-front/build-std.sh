#!/usr/bin/env bash
# Builds go_front-std.wasm, a front for the tests, with standard Go (not TinyGo) through
# componentize-go.
#   Go 1.27.1 or newer (GO_STD names it when the go on PATH is older)
#   go install github.com/bytecodealliance/componentize-go@v0.5.4  # downloads its binary, unchecked, on first use
# or both pinned and checked by SHA-256, as CI does:
#   export $(scripts/install-standard-go.sh DIR)   # GO_STD, COMPONENTIZE_GO
set -euo pipefail
cd "$(dirname "$0")"
GO=$(command -v "${GO_STD:-go}")
export PATH="$(dirname "$GO"):$PATH" GOTOOLCHAIN=local   # componentize-go runs `go list` too
COMPONENTIZE_GO=${COMPONENTIZE_GO:-componentize-go}
SDK=$(go list -m -f '{{.Dir}}' github.com/wasmkeep/wasmkeep/sdks/go)
# The world by name, in the place of the actor's in the SDK's componentize-go.toml.
GOFLAGS="${GOFLAGS:-} -buildvcs=false" "$COMPONENTIZE_GO" -d "$SDK/wit" -w wasmkeep:actor/front@0.2.0 --ignore-toml-files \
  build --go "$GO" -o go_front-std.wasm
echo "wrote $(pwd)/go_front-std.wasm ($(wc -c < go_front-std.wasm) bytes)"
