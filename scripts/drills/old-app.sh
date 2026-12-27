#!/usr/bin/env bash
# What this checkout's wasmkeep does with an app that a released version made
# (ADR 0043, the oldest floor), against a local moto. The app has a strict, a
# batched and a deleted actor, files, a front, assets, sealed secrets, a
# connection with a total, and recorded heads: the forms of 0.4 to 0.16.
# - a node, `upgrade status` and a restore in place refuse it, and write nothing;
# - its backup restores into another prefix, which then serves what the old
#   version wrote; the same backup restores in place over that app;
# - after a start and a finalize on each intervening minor release, the app
#   starts here with its writes;
# - a server without a cluster beside such an app gets there by the command that
#   its own refusal gives, and still has its own data.
#
# Usage: scripts/drills/old-app.sh [vX.Y.Z...]      (default: v0.16.1 v0.17.6 v0.18.7)
#   DRILL_THROUGH: use this pinned patch for its minor instead of the latest.
#   DRILL_BIN: the wasmkeep to judge, instead of a build of this checkout.
#   DRILL_PORT_BASE (default 18470): the node's port; moto's is one above.
#
# Needs Linux x86_64, cargo with wasm32-wasip2, curl, moto_server or uv (for uvx), and gh,
# which fetches a release once into target/mixed-version/cache. Its SHA-256 must be the
# one pinned in scripts/mixed-version.sh. Exit status: 0 when every check passed.
set -euo pipefail
cd "$(dirname "$0")/../.."
[ "$(uname -sm)" = 'Linux x86_64' ] || { echo 'the releases used here are for Linux x86_64' >&2; exit 2; }
versions=("$@"); [ $# -gt 0 ] || versions=(v0.16.1 v0.17.6 v0.18.7)
port=${DRILL_PORT_BASE:-18470}; moto_port=$((port + 1))
for p in $port $moto_port; do
  if (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; then echo "port $p is in use: set DRILL_PORT_BASE" >&2; exit 2; fi
done

export CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-4}
if [ -z "${DRILL_BIN:-}" ]; then
  cargo build -p wasmkeep-cli --locked
  DRILL_BIN=${CARGO_TARGET_DIR:-target}/debug/wasmkeep
fi
guests=crates/wasmkeep-server/tests/guests
wasm=()
for guest in examples/counter $guests/blob-actor $guests/test-front; do
  cargo build --manifest-path "$guest/Cargo.toml" --release --locked --target wasm32-wasip2 \
    --target-dir "$guest/target"
  name=$(basename "$guest"); wasm+=("$PWD/$guest/target/wasm32-wasip2/release/${name//-/_}.wasm")
done

mkdir -p target
run=$(mktemp -d "$PWD/target/old-app.XXXXXX")
node=; moto=
cleanup() {
  # SIGTERM, which uvx passes on to moto.
  for p in $node $moto; do kill "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; done
  rm -rf "$run"
}
trap cleanup EXIT

mkdir -p "$run/app/site"
echo 'a page' > "$run/app/site/page.txt"
cat > "$run/app/wasmkeep.toml" <<TOML
[app]
tenant = "acme"
name = "shop"
[front]
component = "${wasm[2]}"
[assets]
dir = "site"
[classes.counter]
access = "open"
component = "${wasm[0]}"
[classes.fast]
access = "open"
component = "${wasm[0]}"
writes = "batched"
[classes.files]
access = "open"
component = "${wasm[1]}"
[connections.db]
kind = "postgres"
classes = ["counter"]
pool-total = 8
TOML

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

moto_server=(uvx --quiet --from 'moto[server]==5.2.5' moto_server)
command -v uvx > /dev/null || moto_server=(moto_server)
"${moto_server[@]}" -H 127.0.0.1 -p "$moto_port" > "$run/moto.log" 2>&1 &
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
ask() { curl -s -X "$1" "http://127.0.0.1:$port$2" "${@:3}"; }
# All that a user of the app can see of it, on one line.
seen() {
  echo "strict $(ask GET /actor/counter/alice), batched $(ask GET /actor/fast/alice)," \
    "file $(ask GET /actor/files/alice/b/doc), deleted $(ask GET /actor/files/gone/list)," \
    "asset $(ask GET /page.txt), secret $(ask GET '/env?name=TOKEN')"
}
written='strict 3, batched 2, file a document, deleted next=-, asset a page, secret sesame'
# secrets BIN PREFIX: the app's.
secrets() {
  local to=(--bucket "s3://drill/$2" --app acme/shop --key "$run/key")
  if ! echo -n sesame | "$1" secrets set "${to[@]}" --front TOKEN > "$run/secrets.log" 2>&1 \
    || ! echo -n 'postgres://u:p@db.invalid/x' | "$1" secrets set "${to[@]}" --connection db > "$run/secrets.log" 2>&1; then
    cat "$run/secrets.log" >&2; exit 1
  fi
}
# A sealed set is bound to its prefix: the same values, for another one.
reseal() {
  "$DRILL_BIN" secrets reset --bucket "s3://drill/$1" --app acme/shop --new-key "$run/key" --from "$run/set" \
    --nodes-have-new-key > "$run/secrets.log" 2>&1 || cat "$run/secrets.log"
}
starts=0
as_node=(--node-id n1 --advertise "http://127.0.0.1:$port" --cluster-plaintext accept)
serve() { # serve BIN PREFIX [OPTIONS]: true once it answers; false once it said why not
  starts=$((starts + 1)); log=$run/node$starts.log
  local how=("${@:3}"); [ $# -gt 2 ] || how=("${as_node[@]}" --data-dir "$run/data$starts")
  "$1" serve --app acme/shop --bucket "s3://drill/$2" --secrets-key "$run/key" \
    --listen "127.0.0.1:$port" "${how[@]}" > "$log" 2>&1 &
  node=$!
  for _ in $(seq 1 180); do
    curl -sf -o /dev/null "http://127.0.0.1:$port/actor/counter/alice" && return 0
    if grep -q 'takes over an app from' "$log" || ! kill -0 $node 2>/dev/null; then return 1; fi
    sleep 0.5
  done
  return 1
}
stop() { kill "$node" 2>/dev/null || true; wait "$node" 2>/dev/null || true; node=; }
said() { grep -oE '(this server has no cluster|this version takes over).*' "$log" || true; }
restore() { # restore ARCHIVE PREFIX [OPTIONS]: what the command says
  "$DRILL_BIN" backup restore --from "s3://drill/$1" --app acme/shop --bucket "s3://drill/$2" "${@:3}" 2>&1 || true
}

current=$("$DRILL_BIN" --version)
echo "judged: $current"

# From the minor after the old app up to the one before the binary under test.
steps() {
  local old=$1 version=$2 major first end i tag
  [[ $old =~ ^v([0-9]+)\.([0-9]+)\.[0-9]+$ ]] || { echo "bad release $old" >&2; return 2; }
  major=${BASH_REMATCH[1]}
  first=${BASH_REMATCH[2]}
  [[ $version =~ ^wasmkeep\ $major\.([0-9]+)\.[0-9]+ ]] || { echo "cannot upgrade $old to $version" >&2; return 2; }
  end=${BASH_REMATCH[1]}
  for ((i = first + 1; i < end; i++)); do
    tag=$(sed -nE "s/^  \\[(v${major}[.]${i}[.][0-9]+)\\]=[0-9a-f]{64}$/\\1/p" scripts/mixed-version.sh | sort -V | tail -1)
    if [[ ${DRILL_THROUGH:-} =~ ^v$major\.$i\.[0-9]+$ ]]; then tag=$DRILL_THROUGH; fi
    [ -n "$tag" ] || { echo "no pinned release for $major.$i" >&2; return 2; }
    echo "$tag"
  done
}

"$DRILL_BIN" secrets new-key --out "$run/key" > /dev/null
printf '_connection db 27\npostgres://u:p@db.invalid/x\n_front TOKEN 6\nsesame\n' > "$run/set"
refusal='takes over an app from 0.19 on'
for v in "${versions[@]}"; do
  echo "== an app of $v"
  upgrades=$(steps "$v" "$current")
  release "$v"; old=$bin; live=live-$v; archive=archive-$v; new=new-$v
  "$old" deploy --project "$run/app" --yes --bucket "s3://drill/$live" > "$run/deploy.log" 2>&1 \
    || { cat "$run/deploy.log" >&2; exit 1; }
  "$old" app format --enable --app acme/shop --bucket "s3://drill/$live" > "$run/deploy.log" 2>&1 \
    || { cat "$run/deploy.log" >&2; exit 1; }
  secrets "$old" "$live"
  serve "$old" "$live" || { cat "$log" >&2; exit 1; }
  for _ in 1 2 3; do ask POST /actor/counter/alice > /dev/null; done
  for _ in 1 2; do ask POST /actor/fast/alice > /dev/null; done
  ask PUT /actor/files/alice/b/doc -d 'a document' > /dev/null
  ask PUT /actor/files/gone/b/doc -d 'a document' > /dev/null
  ask POST /actor/files/gone/delete-durable > /dev/null
  ask DELETE /actor/files/gone/b/after > /dev/null
  check "what $v has" "$written" "$(seen)"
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
  reseal "$new"
  serve "$DRILL_BIN" "$new" || cat "$log"
  check 'and serves what the old version wrote' "$written" "$(seen)"
  check 'and takes a write' 4 "$(ask POST /actor/counter/alice)"
  stop
  check 'it restores in place over that app' 'Restored acme/shop' \
    "$(restore "$archive" "$new" --in-place --deploy backup)"
  reseal "$new"
  serve "$DRILL_BIN" "$new" || cat "$log"
  check 'which is then as in the backup' "$written" "$(seen)"
  stop

  # A server without a cluster keeps its data on its own disk: what the bucket
  # has of the app is another's, and it is refused all the same.
  alone=(--data-dir "$run/alone-$v")
  serve "$old" "$live" "${alone[@]}" || { cat "$log" >&2; exit 1; }
  ask POST /actor/counter/alice > /dev/null
  stop
  serve "$DRILL_BIN" "$live" "${alone[@]}" && started=yes || started=no
  stop
  check 'a server without a cluster is refused' 'no: this server has no cluster' "$started: $(said)"
  # The node that this refusal names, word for word.
  read -ra how <<< "$(said | grep -oE -- '--node-id upgrade [^`]*' | head -1)"
  [ "${#how[@]}" -gt 0 ] || { cat "$log" >&2; exit 1; }
  for through in $upgrades; do
    echo "== upgrade $v through $through"
    release "$through"
    serve "$bin" "$live" "${how[@]/AN-EMPTY-FOLDER/$run/empty-$v-$through}" || { cat "$log" >&2; exit 1; }
    "$bin" cluster upgrade finalize --bucket "s3://drill/$live" --app acme/shop --yes > "$run/finalize.log" 2>&1 \
      || { cat "$run/finalize.log" >&2; exit 1; }
    stop
    expected=${through%.*}
    given=$(floor "$live")
    [ "$given" = "${expected#v}" ] || { echo "after $through the floor is $given" >&2; exit 1; }
  done
  serve "$DRILL_BIN" "$live" || { cat "$log" >&2; exit 1; }
  check "after the upgrades, $v starts here with its writes" "$written" "$(seen)"
  stop
  serve "$DRILL_BIN" "$live" "${alone[@]}" || cat "$log"
  check 'and the server without a cluster starts, with its own' 1 "$(ask GET /actor/counter/alice)"
  stop
done
[ $fails = 0 ] || { echo "$fails checks failed"; exit 1; }
echo 'every check passed'
