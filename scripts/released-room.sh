#!/usr/bin/env bash
# A big room whose classes are of the released version TAG on one node and this tree's on the
# other, as while a deploy goes from node to node (crates/wasmkeep-server/tests/cluster/room_versions.rs).
#
#   scripts/released-room.sh TAG [nextest arguments]        TAG: v0.21.0
#
# `big-room.wasm` is built here from the tag, as the release built it, and not fetched.
set -euo pipefail
cd "$(dirname "$0")/.."

tag=${1:-}
case "$tag" in
  v[0-9]*.[0-9]*.[0-9]*) shift ;;
  *) echo "usage: $0 TAG [nextest arguments], as v0.21.0" >&2; exit 2 ;;
esac
if ! git rev-parse --verify --quiet "refs/tags/$tag^{commit}" >/dev/null; then
  echo "no tag $tag here, so NOTHING WAS TESTED: git fetch origin refs/tags/$tag:refs/tags/$tag" >&2
  exit 1
fi

copy=$PWD/target/released/room-$tag
if ! mkdir -p target/released || ! mkdir "$copy"; then
  echo "$copy is there: another run of this script, or one that was killed" >&2
  exit 1
fi
trap 'rm -rf -- "${copy:?}"' EXIT
git archive "$tag" Cargo.toml Cargo.lock rust-toolchain.toml crates examples/patterns/big-room | tar -xf - -C "$copy"
(cd "$copy/examples/patterns/big-room" &&
  CARGO_TARGET_DIR=$copy/built cargo build --release --locked --target wasm32-wasip2)
export WASMKEEP_RELEASED_ROOM=$copy/built/wasm32-wasip2/release/patterns_big_room.wasm
echo "-- a room of $tag beside this tree's"
cargo nextest run -p wasmkeep-server --test cluster --locked --no-fail-fast -E 'test(/^room_versions::/)' "$@"
