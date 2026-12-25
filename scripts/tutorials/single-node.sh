# docs/deploy/single-node.md, the parts that need no root: a `wasmkeep new`
# project packed as the page packs it and served by the unit's own command,
# with its paths under a temporary directory; the snapshot script on the
# running server, on an empty directory and on a damaged database; the
# snapshot served on another data directory; a new version copied over the
# old one.
# Sourced by scripts/test-tutorials.sh after lib.sh, from the root of the
# repository.
#
# Not run: systemd, the users and modes of the service, the proxy, the
# bucket (crates/wasmkeep-cli/tests/serve_project.rs tests starting with one).

need cargo curl awk sqlite3 tar
root=$PWD
TUTORIAL=$root/$TUTORIAL
port=8080
ports_free "$port" $((port + 1))
work=$(mktemp -d)
pid=
stop_all() {
  [ -z "$pid" ] || kill -9 "$pid" 2>/dev/null || true
  wait 2>/dev/null || true
  rm -rf "$work"
}
show_logs() { tail -n 40 "$work"/*.log 2>/dev/null; }
trap stop_all EXIT
trap 'exit 143' TERM
on_fail show_logs

cargo build --release --locked -p wasmkeep-cli
wasmkeep=$(cargo metadata --no-deps --format-version 1 \
  | python3 -Ic 'import json, sys; print(json.load(sys.stdin)["target_directory"])')/release/wasmkeep
rustup target list --installed 2>/dev/null | grep -qx wasm32-wasip2 \
  || skip "the wasm32-wasip2 Rust target is not installed (rustup target add wasm32-wasip2)"

# 2. The project, built and packed.
cd "$work"
mkdir .cargo app data cache
printf '[patch.crates-io]\nwasmkeep-sdk = { path = "%s" }\n' "$root/crates/wasmkeep-sdk" > .cargo/config.toml
"$wasmkeep" new hits --lang rust >/dev/null
cd hits
build() { (cd counter && cargo build --quiet --release --target wasm32-wasip2); }
build
run pack-rust
expect_status 0
tar xzf hits.tar.gz -C "$work/app"

# 3. The unit's command, its directories and its port moved.
# $1: the data directory, $2: the port.
serve() {
  local command
  command=$(awk '/^ExecStart=/ { on = 1 } on { print } on && !/\\$/ { exit }' "$TUTORIAL" \
    | sed -e 's/^ExecStart=//' -e "s#/usr/local/bin/wasmkeep#$wasmkeep#" \
      -e "s#/var/lib/wasmkeep/data#$1#" -e "s#/var/lib/wasmkeep/#$work/#" -e "s#:8080#:$2#")
  grep -q -- "--project $work/app" <<<"$command" || fail "the unit does not serve the project: $command"
  (eval "exec $command") > "$work/serve-$2.log" 2>&1 &
  pid=$!
  curl -fs --retry 30 --retry-delay 1 --retry-connrefused "localhost:$2/_wasmkeep/ready" >/dev/null \
    || fail "the server is not ready"
}
stop() { kill "$pid"; wait "$pid" || true; pid=; }
is() { # what, expected
  [ "$1" = "$2" ] || fail "expected '$2', got '$1'"
  echo "  ok: $2"
}
serve "$work/data" "$port"
is "$(curl -s -X POST "localhost:$port/actor/counter/hello")" 1
is "$(curl -s -X POST "localhost:$port/actor/counter/hello")" 2
is "$(curl -s -X POST "localhost:$port/actor/counter/other")" 1
[ -d "$work/data/state/my-team/hits/actors/counter" ] || fail "the data is not under the app's name"

# 6. The snapshot, while the server runs.
block snapshot > "$work/wasmkeep-snapshot"
snapshot() { bash "$work/wasmkeep-snapshot" "$@" 2>&1; }
is "$(snapshot "$work/data" "$work/copy")" "2 databases copied to $work/copy"
# No database, a TO that is there, or a database that cannot be read: an error.
mkdir -p "$work/empty/state" "$work/damaged/state"
if OUT=$(snapshot "$work/empty" "$work/none"); then fail "a copy of nothing succeeded"; fi
expect 'no database under'
if OUT=$(snapshot "$work/data" "$work/copy"); then fail "it wrote over a copy"; fi
expect 'exists already'
head -c 20000 /dev/urandom > "$work/damaged/state/x.db"
if OUT=$(snapshot "$work/damaged" "$work/none"); then fail "a damaged database was copied"; fi
[ ! -e "$work/none" ] || fail "a failed snapshot left a directory that looks whole"
if OUT=$(snapshot "$work/nowhere" "$work/none"); then fail "a missing directory was copied"; fi
echo "  ok: it fails loudly"
# Later than the copy: not in it.
is "$(curl -s -X POST "localhost:$port/actor/counter/hello")" 3
stop
mkdir "$work/restored"
cp -a "$work/copy/state" "$work/restored/"
serve "$work/restored" $((port + 1))
is "$(curl -s "localhost:$((port + 1))/actor/counter/hello")" 2
is "$(curl -s "localhost:$((port + 1))/actor/counter/other")" 1
stop

# 7. A new version: the files copied over the old ones, and a restart.
sed -i 's|format!("{value}\\n")|format!("{value} hits\\n")|' counter/src/lib.rs
build
run pack-rust
tar xzf hits.tar.gz -C "$work/app"
serve "$work/data" "$port"
is "$(curl -s "localhost:$port/actor/counter/hello")" "3 hits"
stop
