#!/usr/bin/env bash
# What this checkout's wasmkeep does with an app that a released version made
# (ADR 0043, the oldest floor), against a local moto:
# - a node, `upgrade status` and a restore in place refuse it, and write nothing;
# - its backup restores into another prefix, which then serves what the old
#   version wrote; the same backup restores in place over that app;
# - by the way that the refusal names (a start on the release in between, then
#   its `cluster upgrade finalize`), the app starts here with its writes. Only
#   for an app that this release starts: one minor version older.
#
# Usage: scripts/drills/old-app.sh [vX.Y.Z...]      (default: v0.17.6 v0.18.7)
#   DRILL_THROUGH (default v0.19.0): the release in between.
#   DRILL_BIN: the wasmkeep to judge, instead of a build of this checkout.
#   DRILL_PORT_BASE (default 18470): the node's port; moto's is one above.
#
# Needs Linux x86_64, cargo with wasm32-wasip2, curl, uv (for uvx) and gh, which
# fetches a release once into target/mixed-version/cache. Its SHA-256 must be the
# one pinned in scripts/mixed-version.sh. Exit status: 0 when every check passed.
set -euo pipefail
cd "$(dirname "$0")/../.."
[ "$(uname -sm)" = 'Linux x86_64' ] || { echo 'the releases used here are for Linux x86_64' >&2; exit 2; }
versions=("$@"); [ $# -gt 0 ] || versions=(v0.17.6 v0.18.7)
through=${DRILL_THROUGH:-v0.19.0}
port=${DRILL_PORT_BASE:-18470}; moto_port=$((port + 1))
for p in $port $moto_port; do
  if (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; then echo "port $p is in use: set DRILL_PORT_BASE" >&2; exit 2; fi
done

export CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-4}
if [ -z "${DRILL_BIN:-}" ]; then
  cargo build -p wasmkeep-cli --locked
  DRILL_BIN=${CARGO_TARGET_DIR:-target}/debug/wasmkeep
fi
cargo build --manifest-path examples/counter/Cargo.toml --release --locked --target wasm32-wasip2 \
  --target-dir examples/counter/target
wasm=$PWD/examples/counter/target/wasm32-wasip2/release/counter.wasm

mkdir -p target
run=$(mktemp -d "$PWD/target/old-app.XXXXXX")
node=; moto=
cleanup() {
  # SIGTERM, which uvx passes on to moto.
  for p in $node $moto; do kill "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; done
  rm -rf "$run"
}
trap cleanup EXIT

release() { # release VERSION: its binary in $bin
  local asset=wasmkeep-${1#v}-x86_64-unknown-linux-gnu.tar.gz dir=target/mixed-version/cache/$1 sum
  sum=$(sed -n "s/^  \[$1\]=\([0-9a-f]\{64\}\)$/\1/p" scripts/mixed-version.sh)
  [ -n "$sum" ] || { echo "no SHA-256 pinned for $1 in scripts/mixed-version.sh" >&2; exit 2; }
  mkdir -p "$dir" "$run/$1"
  [ -f "$dir/$asset" ] || gh release download "$1" --repo WasmKeep/wasmkeep --pattern "$asset" --dir "$dir"
  echo "$sum  $dir/$asset" | sha256sum --strict --quiet -c - \
    || { echo "$dir/$asset is not the pinned file" >&2; exit 2; }
  tar -xzf "$dir/$asset" -C "$run/$1"
  bin=$run/$1/${asset%.tar.gz}/wasmkeep
}

uvx --quiet --from 'moto[server]==5.2.5' moto_server -H 127.0.0.1 -p "$moto_port" > "$run/moto.log" 2>&1 &
moto=$!
s3=http://127.0.0.1:$moto_port/drill
for k in $(seq 1 121); do
  curl -sf -o /dev/null "http://127.0.0.1:$moto_port/moto-api/" && break
  if [ "$k" -gt 120 ] || ! kill -0 $moto 2>/dev/null; then cat "$run/moto.log" >&2; exit 1; fi
  sleep 0.5
done
curl -sf -X PUT -H 'Content-Length: 0' "$s3" > /dev/null
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=us-east-1
export AWS_ENDPOINT=http://127.0.0.1:$moto_port AWS_ALLOW_HTTP=true

fails=0
check() { # check WHAT WANTED GOT: GOT contains WANTED
  case $3 in
    *"$2"*) echo "PASS $1" ;;
    *) echo "FAIL $1: no '$2' in: $3"; fails=$((fails + 1)) ;;
  esac
}
signed() { curl -sf --aws-sigv4 aws:amz:us-east-1:s3 --user test:test "$@"; }
# Every key under PREFIX with its ETag: the same list, nothing was written.
keys() { signed "$s3?list-type=2&prefix=$1/" | grep -oE '<(Key|ETag)>[^<]*'; }
floor() { signed "$s3/$1/formats/acme/shop/floor" | tail -1; }
actor() { curl -s -X "$1" "http://127.0.0.1:$port/actor/counter/alice"; }
starts=0
serve() { # serve BIN PREFIX: true once it answers; false once it said why not
  starts=$((starts + 1)); log=$run/node$starts.log
  "$1" serve --app acme/shop --bucket "s3://drill/$2" --data-dir "$run/data$starts" \
    --listen "127.0.0.1:$port" --node-id n1 --advertise "http://127.0.0.1:$port" \
    --cluster-plaintext accept > "$log" 2>&1 &
  node=$!
  for _ in $(seq 1 180); do
    curl -sf -o /dev/null "http://127.0.0.1:$port/actor/counter/alice" && return 0
    if grep -q 'takes over an app from' "$log" || ! kill -0 $node 2>/dev/null; then return 1; fi
    sleep 0.5
  done
  return 1
}
stop() { kill "$node" 2>/dev/null || true; wait "$node" 2>/dev/null || true; node=; }
said() { grep -oE 'this version takes over.*' "$log" | head -1 || true; }
restore() { # restore ARCHIVE PREFIX [OPTIONS]: what the command says
  "$DRILL_BIN" backup restore --from "s3://drill/$1" --app acme/shop --bucket "s3://drill/$2" "${@:3}" 2>&1 || true
}

release "$through"; middle=$bin
echo "judged: $("$DRILL_BIN" --version)"
refusal='takes over an app from 0.19 on'
for v in "${versions[@]}"; do
  echo "== an app of $v"
  release "$v"; old=$bin; live=live-$v; archive=archive-$v; new=new-$v
  "$old" deploy --app acme/shop --actor counter="$wasm" --bucket "s3://drill/$live" > "$run/deploy.log" 2>&1 \
    || { cat "$run/deploy.log" >&2; exit 1; }
  serve "$old" "$live" || { cat "$log" >&2; exit 1; }
  for _ in 1 2 3; do actor POST > /dev/null; done
  stop
  "$old" backup create --bucket "s3://drill/$live" --to "s3://drill/$archive" --app acme/shop \
    > "$run/backup.log" 2>&1 || { cat "$run/backup.log" >&2; exit 1; }
  before=$(keys "$live")

  serve "$DRILL_BIN" "$live" && started=yes || started=no
  stop
  check 'a node refuses it' "no: this version $refusal" "$started: $(said)"
  status=0; out=$("$DRILL_BIN" cluster upgrade status --bucket "s3://drill/$live" 2>&1) || status=$?
  check 'upgrade status names it' "acme/shop: this version $refusal" "$out"
  check 'and exits with 1' 1 "$status"
  check 'a restore over it is refused' 'Nothing was written' \
    "$(restore "$archive" "$live" --in-place --deploy backup)"
  [ "$before" = "$(keys "$live")" ] && same=yes || same=no
  check 'nothing of it changed' yes "$same"

  check 'its backup restores into another prefix' 'Restored acme/shop' "$(restore "$archive" "$new")"
  given=$(floor "$new" || true)
  check 'on the floor 0.19 at least' 0.19 "$(printf '0.19\n%s\n' "${given:-none}" | sort -V | head -1)"
  serve "$DRILL_BIN" "$new" || cat "$log"
  check 'and serves what the old version wrote' 3 "$(actor GET)"
  check 'and takes a write' 4 "$(actor POST)"
  stop
  check 'it restores in place over that app' 'Restored acme/shop' \
    "$(restore "$archive" "$new" --in-place --deploy backup)"
  serve "$DRILL_BIN" "$new" || cat "$log"
  check 'which is then as in the backup' 3 "$(actor GET)"
  stop

  if ! serve "$middle" "$live"; then
    echo "NOTE $through does not start it: such an app goes through each minor version in turn"
    stop
    continue
  fi
  "$middle" cluster upgrade finalize --bucket "s3://drill/$live" --app acme/shop --yes > "$run/finalize.log" 2>&1 \
    || cat "$run/finalize.log"
  stop
  serve "$DRILL_BIN" "$live" || cat "$log"
  check "finalized on $through, it starts here with its writes" 3 "$(actor GET)"
  stop
done
[ $fails = 0 ] || { echo "$fails checks failed"; exit 1; }
echo 'every check passed'
