# docs/start/quickstart.md, install.md and kill-a-node.md, the first hour, as someone
# who never cloned the repository has it: a release-like tarball checked and installed in an
# empty home, `wasmkeep new`, dev, the changed handler, a restart, three
# nodes, a kill -9, a backup and its restore. In Rust from start to end, and
# in TypeScript up to the restart.
# Sourced by scripts/test-tutorials.sh after lib.sh, from the root of the
# repository, which is only used to make what a release would hold: the
# binary's tarball with its SHA256SUMS, and the SDKs as `cargo package` and
# `npm pack` write them.
#
#   WASMKEEP_RELEASED=1 ./scripts/test-tutorials.sh quickstart
#
# downloads the release the page names and takes the SDKs from crates.io and
# npm instead: what a reader does today. A directory in the place of 1 holds
# the release's files, already downloaded.
#
# Not run: cosign (a release alone has signatures), the build from source.

need cargo curl awk timeout sha256sum tar
if command -v uvx >/dev/null 2>&1; then moto_block=moto-uvx
elif command -v moto_server >/dev/null 2>&1; then moto_block=moto-pip
else skip "no local S3 store: install uv (for uvx) or moto[server]==5.2.5 (moto_server)"
fi

root=$PWD
# The blocks that follow are those of this page.
page() { TUTORIAL=$root/docs/start/$1.md; }
page_ports=(8080 8081 8082 8083 8084 7481 7482 7483 7484 9000)
ports_free "${page_ports[@]}"

work=$(mktemp -d)
# What the tools keep in the reader's home stays where it is.
export CARGO_HOME=${CARGO_HOME:-$HOME/.cargo} RUSTUP_HOME=${RUSTUP_HOME:-$HOME/.rustup}
export npm_config_cache=${npm_config_cache:-$HOME/.npm}
export UV_CACHE_DIR=${UV_CACHE_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/uv}
export PYTHONUSERBASE=${PYTHONUSERBASE:-$HOME/.local}
export UV_PYTHON_INSTALL_DIR=${UV_PYTHON_INSTALL_DIR:-${XDG_DATA_HOME:-$HOME/.local/share}/uv/python}

dev_pid=
stop_all() {
  local pid
  for pid in "$work"/*/hits/dev.pid "$work"/*/hits/.wasmkeep/cluster/*.pid; do
    [ -f "$pid" ] || continue
    case $pid in
      */moto.pid) kill "$(cat "$pid")" 2>/dev/null || true ;;
      *) kill -9 "$(cat "$pid")" 2>/dev/null || true ;;
    esac
  done
  wait 2>/dev/null || true
  rm -rf "$work"
}
show_logs() {
  local log
  for log in "$work"/*/hits/dev.log "$work"/*/hits/.wasmkeep/cluster/*.log; do
    [ -f "$log" ] || continue
    echo "--- last lines of $log"; tail -n 40 "$log"
  done
}
trap stop_all EXIT
trap 'exit 143' TERM
on_fail show_logs

# What the release would hold, beside the page's version of it.
version=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -n 1)
page install
page_version=$(block download | sed -n 's/^v=//p')
[ "$version" = "$page_version" ] || fail "the page installs $page_version, this is $version"
target=$(cargo metadata --no-deps --format-version 1 \
  | python3 -Ic 'import json, sys; print(json.load(sys.stdin)["target_directory"])')
sdk_tgz=
released=${WASMKEEP_RELEASED:-}
if [ -z "$released" ]; then
  cargo build --release --locked -p wasmkeep-cli
  cargo package -p wasmkeep-sdk --locked --no-verify --allow-dirty --quiet
  mkdir "$work/release" "$work/.cargo"
  name=wasmkeep-$version-$(uname -m)-unknown-linux-gnu
  mkdir "$work/release/$name"
  cp "$target/release/wasmkeep" LICENSE NOTICE "$work/release/$name/"
  tar -C "$work/release" -czf "$work/release/$name.tar.gz" "$name"
  (cd "$work/release" && sha256sum -- *.tar.gz > SHA256SUMS)
  # The published crate, until this version is published.
  tar -C "$work/release" -xzf "$target/package/wasmkeep-sdk-$version.crate"
  printf '[patch.crates-io]\nwasmkeep-sdk = { path = "%s" }\n' \
    "$work/release/wasmkeep-sdk-$version" > "$work/.cargo/config.toml"
fi

# Wait for dev to serve what was last built, at most five minutes (a first
# build). $1: how often its log says so.
dev_says() {
  local line=$1 times=$2 start=$SECONDS
  while [ "$(grep -c -- "$line" dev.log || true)" -lt "$times" ]; do
    kill -0 "$dev_pid" 2>/dev/null || fail "wasmkeep dev ended"
    [ $((SECONDS - start)) -lt 300 ] || fail "dev.log has no '$line' ($times) after 300 s"
    sleep 1
  done
}
# The reader's first terminal.
start_dev() {
  printf '\n-- dev (the first terminal)\n'
  # `exec`, so that the pid is wasmkeep's and not a shell's.
  (eval "exec $(block dev)") > dev.log 2>&1 &
  dev_pid=$!
  echo "$dev_pid" > dev.pid
  dev_says 'listening on http' 1
}
stop_dev() { # Ctrl-C, as far as a process without a terminal gets one
  kill -TERM "$dev_pid"
  wait "$dev_pid" || true
  dev_pid=
  rm dev.pid
}

# The quickstart in one language, in a home of its own.
first_steps() { # rust | typescript
  local lang=$1
  mkdir "$work/$lang"
  cd "$work/$lang"
  export HOME=$work/$lang

  # 1. Install: by the script in TypeScript, by hand in Rust. The script downloads a
  # release, so before one both are by hand (scripts/test-install.sh tests the script).
  if [ "$released" = 1 ] && [ "$lang" = typescript ]; then
    page quickstart
    run install-script
    expect_status 0
    expect "^wasmkeep $version"
  else
    page install
    if [ "$released" = 1 ]; then
      run download
      expect_status 0
    else
      v=$version
      f=wasmkeep-$v-$(uname -m)-unknown-linux-gnu.tar.gz
      cp "${released:-$work/release}/$f" "${released:-$work/release}/SHA256SUMS" .
    fi
    run install
    expect_status 0
    expect "^wasmkeep-$version-.*\.tar\.gz: OK$"
    expect "^wasmkeep $version"
  fi
  page quickstart
  [ "$(command -v wasmkeep)" = "$HOME/.local/bin/wasmkeep" ] || fail "wasmkeep is not the one just installed"

  # 2. The app.
  run "new-$lang"
  expect_status 0
  expect '^wrote my-team/hits in hits '
  [ "$PWD" = "$work/$lang/hits" ] || fail "the block did not cd into hits"

  # 3. dev.
  start_dev
  run try
  [ "$OUT" = "$(printf '1\n2\n0')" ] || fail "expected 1, 2 and 0"
  echo "  ok: 1, 2, 0"

  # 4. The change: the file as the page has it builds, and is formatted.
  run "change-$lang"
  expect_status 0
  dev_says reloaded 1
  if [ "$lang" = rust ]; then
    (cd counter && cargo fmt --check) || fail "the page's Rust is not formatted"
    (cd counter && cargo clippy --quiet --release --target wasm32-wasip2 -- -D warnings) \
      || fail "clippy on the page's Rust"
  fi
  run ids
  [ "$OUT" = "$(printf '1: hit-1\n2: hit-1, hit-2\n2: hit-1, hit-2')" ] || fail "expected each id once"
  echo "  ok: each id once"

  # 5. The restart.
  stop_dev
  start_dev
  run after-restart
  [ "$OUT" = '2: hit-1, hit-2' ] || fail "expected both hits after the restart"
  echo "  ok: both hits after the restart"
  stop_dev
}

if [ -z "$released" ] && command -v npm >/dev/null 2>&1; then
  mkdir "$work/pack"
  (cd "$root/sdks/typescript" && npm pack --loglevel=error --pack-destination "$work/pack" >/dev/null)
  sdk_tgz=$(echo "$work"/pack/*.tgz)
fi
# The page's `npm install`, with the packed SDK in the place of the registry's.
npm() {
  if [ -n "$sdk_tgz" ] && [ "$*" = install ]; then
    command npm install --no-audit --no-fund --loglevel=error "$sdk_tgz"
  else
    command npm "$@"
  fi
}
if command -v npm >/dev/null 2>&1; then
  (first_steps typescript)
elif [ "${WASMKEEP_TUTORIALS_NO_SKIP:-}" = 1 ]; then
  fail "npm is not installed"
else
  echo "not run: the TypeScript steps (npm is not installed)"
fi

first_steps rust

# Kill a node, keep the data: three nodes.
page kill-a-node
run "$moto_block"
run deploy
expect_status 0
expect '^  class counter: added \(open\)$'
expect '^my-team/hits: version [0-9a-f]{16} is current \(deploy 1\)$'
run nodes
expect_status 0
[ "$(grep -o ready <<<"$OUT" | wc -l)" = 3 ] || fail "expected ready three times"
echo "  ok: ready three times"
run cluster-ids
expect '^1: hit-1$'
expect '^x-wasmkeep-node: a$'
expect '^2: hit-1, hit-2$'

# The kill.
run kill
expect '^HTTP/1.1 503 Service Unavailable'
# Lost with the connection that a had open, or refused before it was sent.
expect "^the actor's node did not answer; (the request may have run|retry)$"
started=$SECONDS
run retry
expect_status 0
expect '^3: hit-1, hit-2, hit-3$'
[ $((SECONDS - started)) -le 40 ] || fail "the hit was taken after $((SECONDS - started)) s only"
echo "  ok: taken after $((SECONDS - started)) s"

# The backup.
run backup
expect_status 0
run restore
expect_status 0
expect '3: hit-1, hit-2, hit-3$'

# Clean up.
run cleanup
[ ! -e .wasmkeep/cluster ] || fail ".wasmkeep/cluster is still there"
ports_free "${page_ports[@]}"
echo "  ok: cleaned up"
