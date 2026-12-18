#!/usr/bin/env bash
# Downloads the standard-Go toolchain the Go SDK's standard-Go builds use (Go
# and the componentize-go release binary) into DIR, each checked by a pinned
# SHA-256, and prints the two variables the build scripts read:
#
#   scripts/install-standard-go.sh "$RUNNER_TEMP" >> "$GITHUB_ENV"   # CI
#   export $(scripts/install-standard-go.sh ~/.cache/wasmkeep)       # a shell
#
#   GO_STD=DIR/go-VERSION/bin/go
#   COMPONENTIZE_GO=DIR/componentize-go-VERSION/componentize-go
#
# The binary is the one `go install github.com/bytecodealliance/componentize-go`
# would fetch on first use, unchecked, into the user's cache directory; here it
# is checked first. Go is the release deploy/toolchain/Dockerfile pins
# (GO_VERSION): a released Go, no patch. componentize-go downloads a patched Go
# only for a world that uses component-model async, which WasmKeep's
# WASI 0.2 actor world does not.
#
# Linux x86_64 only: it is the CI's toolchain. Elsewhere, install Go 1.27.1 or
# later and componentize-go 0.5.4 from their release pages.
set -euo pipefail
[ $# -eq 1 ] || { echo 'usage: scripts/install-standard-go.sh DIR' >&2; exit 2; }
go_version=1.27.4
go_sha256=7226736c2339719cda28fbf3a54d71aa63bcefe376e98cef00034268dab24840   # of go1.27.4.linux-amd64.tar.gz
cg_version=0.5.4
cg_sha256=51083f38c1a4b50887e6e53b94aa14fe3b55c3f18faaee0c47c7f136f7417486   # of componentize-go-linux-amd64.tar.gz
mkdir -p "$1"
dir=$(cd "$1" && pwd)
go_dir=$dir/go-$go_version
cg_dir=$dir/componentize-go-$cg_version
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
if [ ! -x "$go_dir/bin/go" ]; then
  curl -sSfL -o "$tmp/go.tar.gz" "https://go.dev/dl/go$go_version.linux-amd64.tar.gz"
  echo "$go_sha256  $tmp/go.tar.gz" | sha256sum -c --quiet >&2
  rm -rf "$go_dir" && mkdir -p "$go_dir"
  tar xzf "$tmp/go.tar.gz" -C "$go_dir" --strip-components=1
fi
if [ ! -x "$cg_dir/componentize-go" ]; then
  curl -sSfL -o "$tmp/cg.tar.gz" "https://github.com/bytecodealliance/componentize-go/releases/download/v$cg_version/componentize-go-linux-amd64.tar.gz"
  echo "$cg_sha256  $tmp/cg.tar.gz" | sha256sum -c --quiet >&2
  rm -rf "$cg_dir" && mkdir -p "$cg_dir"
  tar xzf "$tmp/cg.tar.gz" -C "$cg_dir" componentize-go
  chmod +x "$cg_dir/componentize-go"
fi
echo "GO_STD=$go_dir/bin/go"
echo "COMPONENTIZE_GO=$cg_dir/componentize-go"
