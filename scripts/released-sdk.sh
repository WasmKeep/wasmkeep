#!/usr/bin/env bash
# A sharded map whose actors run two SDKs: the released one of TAG (v0.19.1) and
# this tree's, in the model (crates/wasmkeep-sdk/src/shard/model_released.rs). A
# deploy reaches one actor after another, so each mix must work. And an app built with
# the released SDK that calls a map of this tree on a real node, and reads its answers.
#
#   scripts/released-sdk.sh TAG [nextest arguments]
#
# The released SDK is no part of the repository: it comes from the tag, into a
# copy of the workspace under target/released/, and is a dependency only there.
# WASMKEEP_SHARD_TIMES, _FROM and _SEEDS as in the other walks of the model.
set -euo pipefail
cd "$(dirname "$0")/.."

tag=${1:-}
case "$tag" in
  v[0-9]*.[0-9]*.[0-9]*) shift ;;
  *) echo "usage: $0 TAG [nextest arguments], as v0.19.1" >&2; exit 2 ;;
esac
if ! git rev-parse --verify --quiet "refs/tags/$tag^{commit}" >/dev/null; then
  echo "no tag $tag here, so NOTHING WAS TESTED: git fetch origin refs/tags/$tag:refs/tags/$tag" >&2
  exit 1
fi

# One place for each tag, with its own target directory: a test binary knows the path
# that it was built in.
copy=$PWD/target/released/$tag
if ! mkdir -p target/released || ! mkdir "$copy"; then
  echo "$copy is there: another run of this script, or one that was killed" >&2
  exit 1
fi
trap 'rm -rf -- "${copy:?}"' EXIT
git ls-files -z -- Cargo.toml Cargo.lock rust-toolchain.toml .config bench conformance crates examples sdks/typescript/test/fixtures sim vendor |
  tar --null --files-from=- --ignore-failed-read -cf - | tar -xf - -C "$copy"
old=crates/wasmkeep-sdk/tests/released
mkdir -p "$copy/$old"
git archive "$tag" crates/wasmkeep-sdk | tar -xf - -C "$copy/$old" --strip-components=2 \
  crates/wasmkeep-sdk/Cargo.toml crates/wasmkeep-sdk/README.md crates/wasmkeep-sdk/src crates/wasmkeep-sdk/wit
python3 -I - "$copy" "$old" "${tag#v}" <<'PY'
import re
import sys

root, old, version = sys.argv[1:]
path = f'{root}/{old}/Cargo.toml'
text = open(path).read()
# Its own tests are not run, and its name must not be this tree's.
text = text.split('\n[dev-dependencies]\n')[0] + '\n'
text = text.replace('name = "wasmkeep-sdk"', 'name = "wasmkeep-sdk-released"', 1)
text = text.replace('version.workspace = true', f'version = "{version}"', 1)
text = re.sub(r'^publish = true$', 'publish = false', text, flags=re.M)
text = text.replace('\n[lints]\nworkspace = true\n', '\n')
open(path, 'w').write(text)
path = f'{root}/crates/wasmkeep-sdk/Cargo.toml'
text = open(path).read()
head = '\n[dev-dependencies]\n'
if text.count(head) != 1:
    sys.exit('no [dev-dependencies] in the manifest of wasmkeep-sdk')
text = text.replace(head, head + 'wasmkeep-sdk-released = { path = "tests/released" }\n')
open(path, 'w').write(text)
# The caller of a map on a real node, built with the released SDK.
path = f'{root}/crates/wasmkeep-sdk/tests/shard-caller/Cargo.toml'
text = open(path).read()
ours = 'wasmkeep-sdk = { path = "../.." }'
if text.count(ours) != 1:
    sys.exit('no path to the SDK in the manifest of shard-caller')
text = text.replace(ours, 'wasmkeep-sdk = { package = "wasmkeep-sdk-released", path = "../released" }')
open(path, 'w').write(text)
PY

echo "-- this SDK beside the released $tag"
export CARGO_TARGET_DIR=$PWD/target/released/target-$tag
export RUSTFLAGS="${RUSTFLAGS:-} --cfg wasmkeep_released"
# From 0.19 its actors know a restore: they are told who they are, and who calls.
case "$tag" in
  v0.[0-9].* | v0.1[0-8].*) ;;
  *) RUSTFLAGS="$RUSTFLAGS --cfg wasmkeep_released_019" ;;
esac
# From 0.20 the directory's "not found" and "forbidden" have a text.
case "$tag" in
  v0.[0-9].* | v0.1[0-9].*) ;;
  *) RUSTFLAGS="$RUSTFLAGS --cfg wasmkeep_released_020" ;;
esac
cd "$copy"
cargo nextest run -p wasmkeep-sdk --all-features --lib --no-fail-fast --profile walks \
  -E 'test(/::beside::/)' "$@"
(cd crates/wasmkeep-sdk/tests/shard-caller && cargo update --quiet --workspace)
RUSTFLAGS='' cargo nextest run -p wasmkeep-server --test shard --no-fail-fast \
  -E 'test(=a_caller_reads_every_answer_of_a_map)'
