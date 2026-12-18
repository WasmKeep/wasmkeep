#!/usr/bin/env bash
# Builds go_patterns-std.wasm, the same test guest with standard Go (not
# TinyGo) through componentize-go, which takes the world and its WIT from
# the Go SDK's componentize-go.toml.
#   Go 1.27.1 or newer (GO_STD names it when the go on PATH is older)
#   go install github.com/bytecodealliance/componentize-go@v0.5.4  # downloads its binary, unchecked, on first use
# or both pinned and checked by SHA-256, as CI does:
#   export $(scripts/install-standard-go.sh DIR)   # GO_STD, COMPONENTIZE_GO
set -euo pipefail
cd "$(dirname "$0")"
GO=$(command -v "${GO_STD:-go}")
export PATH="$(dirname "$GO"):$PATH" GOTOOLCHAIN=local   # componentize-go runs `go list` too
COMPONENTIZE_GO=${COMPONENTIZE_GO:-componentize-go}
GOFLAGS="${GOFLAGS:-} -buildvcs=false" "$COMPONENTIZE_GO" build --go "$GO" -o go_patterns-std.wasm
echo "wrote $(pwd)/go_patterns-std.wasm ($(wc -c < go_patterns-std.wasm) bytes)"
