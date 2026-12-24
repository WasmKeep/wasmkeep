#!/usr/bin/env bash
# Downloads the Blood release the Blood SDK builds with (sdks/blood) into
# DIR/blood-VERSION, checked by a pinned SHA-256, and prints the compiler's
# path, to use as BLOOD:
#
#   export BLOOD=$(scripts/install-blood.sh ~/.cache/wasmkeep)
#
# Linux x86_64 only (a CPU with AVX2): it is the nightly's toolchain. Blood's
# other archives are on its releases page (anomalyco/blood on GitHub). To move
# to another release, change the version and the sum here, and the version in
# sdks/blood/build.sh.
set -euo pipefail
[ $# -eq 1 ] || { echo 'usage: scripts/install-blood.sh DIR' >&2; exit 2; }
version=0.0.22
sha256=f2189452575967f00d754e8a9c67dc6a915f9d8e8110b65514dcf52547e20b7b   # of blood-0.0.22-linux-x86_64.tar.gz
mkdir -p "$1"
dir=$(cd "$1" && pwd)/blood-$version
if [ ! -x "$dir/blood" ]; then
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  curl -sSfL -o "$tmp/blood.tar.gz" "https://github.com/anomalyco/blood/releases/download/v$version/blood-$version-linux-x86_64.tar.gz"
  echo "$sha256  $tmp/blood.tar.gz" | sha256sum -c --quiet >&2
  mkdir -p "$dir"
  # The compiler and its std-store, which must stay side by side.
  tar xzf "$tmp/blood.tar.gz" -C "$dir" --no-same-owner
fi
echo "$dir/blood"
