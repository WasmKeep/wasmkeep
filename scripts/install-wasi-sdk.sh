#!/usr/bin/env bash
# Downloads the wasi-sdk release the C and C++ examples build with (clang, wasi-libc for
# wasm32-wasip2 and wasm-component-ld) into DIR/wasi-sdk-VERSION, checked by a pinned
# SHA-256, and prints that directory, to use as WASI_SDK:
#
#   WASI_SDK=$(scripts/install-wasi-sdk.sh "$RUNNER_TEMP")
#
# Linux x86_64 only: it is the CI's and the release's toolchain. Elsewhere, install wasi-sdk
# 25 or later from its releases page (WebAssembly/wasi-sdk on GitHub).
set -euo pipefail
[ $# -eq 1 ] || { echo 'usage: scripts/install-wasi-sdk.sh DIR' >&2; exit 2; }
version=29
sha256=87d1d1a2879d139cdc624b968efad3d4a97b8078cdff95e63ac88ecafd1a0171   # of wasi-sdk-29.0-x86_64-linux.tar.gz
mkdir -p "$1"
sdk=$(cd "$1" && pwd)/wasi-sdk-$version
if [ ! -x "$sdk/bin/clang" ]; then
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  curl -sSfL -o "$tmp/sdk.tar.gz" "https://github.com/WebAssembly/wasi-sdk/releases/download/wasi-sdk-$version/wasi-sdk-$version.0-x86_64-linux.tar.gz"
  echo "$sha256  $tmp/sdk.tar.gz" | sha256sum -c --quiet
  mkdir -p "$sdk"
  tar xzf "$tmp/sdk.tar.gz" -C "$sdk" --strip-components=1
fi
echo "$sdk"
