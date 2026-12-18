#!/usr/bin/env bash
# Builds chat_room.wasm with standard Go (not TinyGo) through componentize-go,
# from the TinyGo chat room's source (examples/go-chat-room), unchanged: the Go
# SDK picks componentize-go's bindings with a build constraint, and the
# componentize-go.toml it ships names the world and its WIT.
#   Go 1.27.1 or newer (GO_STD names it when the go on PATH is older)
#   go install github.com/bytecodealliance/componentize-go@v0.5.4  # downloads its binary, unchecked, on first use
# or both pinned and checked by SHA-256, as CI does:
#   export $(scripts/install-standard-go.sh DIR)   # GO_STD, COMPONENTIZE_GO
set -euo pipefail
cd "$(dirname "$0")"
out=$(pwd)/chat_room.wasm
GO=$(command -v "${GO_STD:-go}")
export PATH="$(dirname "$GO"):$PATH" GOTOOLCHAIN=local   # componentize-go runs `go list` too
COMPONENTIZE_GO=${COMPONENTIZE_GO:-componentize-go}
cd ../go-chat-room
GOFLAGS="${GOFLAGS:-} -buildvcs=false" "$COMPONENTIZE_GO" build --go "$GO" -o "$out"
echo "wrote $out ($(wc -c < "$out") bytes)"
