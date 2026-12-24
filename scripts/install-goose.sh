#!/usr/bin/env bash
# Downloads the Goose release the Goose SDK builds with (sdks/goose) into
# DIR/goose-VERSION, checked by a pinned SHA-256, and prints the compiler's
# path, to use as GOOSE:
#
#   export GOOSE=$(scripts/install-goose.sh ~/.cache/wasmkeep)
#
# Linux x86_64 only: it is the nightly's toolchain. Goose's other archives are
# on its releases page (aardappel/goose on GitHub). To move to another
# release, change the version and the sum here, and the version in
# sdks/goose/build.sh, whose checks read the C that Goose writes.
set -euo pipefail
[ $# -eq 1 ] || { echo 'usage: scripts/install-goose.sh DIR' >&2; exit 2; }
version=v2026.6
sha256=76a4b32b72f8af6e2dbe117a7bcb39318a95781c1f0292e27bc946a83702640b   # of goose-v2026.6-linux-x64.tar.gz
mkdir -p "$1"
dir=$(cd "$1" && pwd)/goose-$version
if [ ! -x "$dir/goose" ]; then
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  curl -sSfL -o "$tmp/goose.tar.gz" "https://github.com/aardappel/goose/releases/download/$version/goose-$version-linux-x64.tar.gz"
  echo "$sha256  $tmp/goose.tar.gz" | sha256sum -c --quiet >&2
  mkdir -p "$dir"
  # The compiler and its stdlib, which must stay side by side.
  tar xzf "$tmp/goose.tar.gz" -C "$dir" --strip-components=1 --no-same-owner
fi
echo "$dir/goose"
