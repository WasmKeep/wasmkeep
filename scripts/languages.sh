#!/usr/bin/env bash
# What the CI's "examples" and "languages" jobs run, locally (part of
# `scripts/check.sh --full`):
#   1. every Rust example: fmt, clippy, a release build for wasm32-wasip2,
#      and its component checked against the world it claims (alone with
#      --rust-examples: what the CI's "examples" job runs);
#   2. the TypeScript SDK: its WIT and types in sync with the host, the type
#      check and its tests;
#   3. every example in another language built (TypeScript on both engines,
#      C, Zig, Python, Go on TinyGo and standard Go, D,
#      MoonBit, C#);
#   4. the counter contract, the chat suite, jobs, workflows, outbound
#      fetch and the database pattern against every language, the todo
#      front in every language, and every project `wasmkeep new`
#      writes, with WASMKEEP_REQUIRE_LANGS=1: a component that is
#      missing fails instead of being skipped.
# It installs no toolchain (see `scripts/doctor.sh --full`), except that it
# runs `npm ci` where a TypeScript package has no node_modules yet.
set -euo pipefail
cd "$(dirname "$0")/.."
# Languages whose tools need setup beyond installing a package are built
# only when that setup is there; otherwise they are skipped, listed in
# $LANGUAGES_SKIPPED (check.sh shows them as not run), and their tests
# are left out. CI builds them all.
skipped_list=${LANGUAGES_SKIPPED:-/dev/null}
# WASMKEEP_TEST_THREADS=N caps every nextest run here, as in scripts/check.sh.
threads=()
if [ -n "${WASMKEEP_TEST_THREADS:-}" ]; then
  case "$WASMKEEP_TEST_THREADS" in
    *[!0-9]*|0*) echo 'WASMKEEP_TEST_THREADS must be a positive integer' >&2; exit 2 ;;
  esac
  threads=(--test-threads "$WASMKEEP_TEST_THREADS")
fi
tests='all()'
skip_lang() { # name, the tests to leave out
  echo "skipped: $1"
  echo "$1" >> "$skipped_list"
  tests="$tests - ($2)"
}
root=$(pwd)
wit="$root/crates/wasmkeep-wit/wit"

# Rust examples: directory, then the component's file name ("" means the
# directory name, dashes as underscores), then the world ("" for plain
# wasi:http).
rust_examples=(
  'hello||'
  'counter||actor'
  'orders||actor'
  'shop||actor'
  'rate-limiter||actor'
  'chat-room||actor'
  'watch/monitor|watch_monitor|actor'
  'watch/hub|watch_hub|actor'
  'watch/board|watch_board|actor'
  'agent||actor'
  'jobs/kv|jobs_kv|actor'
  'jobs/queue|jobs_queue|actor'
  'jobs/app|jobs_app|actor'
  'scheduled-job||actor'
  'sharded-kv/kv|sharded_kv_kv|actor'
  'sharded-kv/directory|sharded_kv_directory|actor'
  'sharded-kv/operator|sharded_kv_operator|actor'
  'patterns/tree|patterns_tree|actor'
  'patterns/big-room|patterns_big_room|actor'
  'patterns/db|patterns_db|actor'
  'patterns/workflow|workflow|actor'
  'order-steps||actor'
  'sharded-kv/app|sharded_kv_app|actor'
  'workflows/orders|workflows_orders|actor'
  'workflows/ledger|workflows_ledger|actor'
  'workflows/app|workflows_app|actor'
  'db/database|db_database|actor'
  'db/app|db_app|actor'
  'pg||actor'
  'redis||actor'
  'mysql||actor'
  'nats||actor'
  'todo-front/todos|todo_todos|actor'
  'todo-front/front|todo_front|front'
)
# One && chain: `set -e` is off inside a function called on the left of
# `||`, so a failed command would not stop it otherwise.
check_rust_example() { # directory, component's file name, world
  local dir=$1 name=$2 world=$3 wasm
  [ -n "$name" ] || name=$(tr - _ <<<"$dir")
  wasm="target/wasm32-wasip2/release/$name.wasm"
  cd "$root/examples/$dir" &&
    cargo fmt --check &&
    cargo clippy --release --target wasm32-wasip2 --locked "${quiet[@]}" -- -D warnings &&
    cargo build --release --target wasm32-wasip2 --locked "${quiet[@]}" &&
    wasm-tools validate "$wasm" &&
    wasm-tools component wit "$wasm" >/dev/null &&
    if [ -n "$world" ]; then wasm-tools component targets "$wit" --world "$world" "$wasm"; fi
}
# An example that fails does not stop the others; the run fails at the end.
quiet=(--quiet)
[ -z "${GITHUB_ACTIONS:-}" ] || quiet=()
failed=()
for entry in "${rust_examples[@]}"; do
  IFS='|' read -r dir name world <<<"$entry"
  if [ -n "${GITHUB_ACTIONS:-}" ]; then echo "::group::examples/$dir"; else echo "-- examples/$dir"; fi
  (check_rust_example "$dir" "$name" "$world") || failed+=("$dir")
  if [ -n "${GITHUB_ACTIONS:-}" ]; then echo '::endgroup::'; fi
done
# Watch's own tests: the board's rules, the list they share, and the probe, a
# program for this machine, against servers of its own.
check_watch() { # directory
  cd "$root/examples/watch/$1" &&
    cargo fmt --check &&
    cargo clippy --all-targets --locked "${quiet[@]}" -- -D warnings &&
    cargo nextest run --locked "${threads[@]}"
}
for dir in checks board probe; do
  echo "-- examples/watch/$dir (tests)"
  (check_watch "$dir") || failed+=("watch/$dir")
done
if [ "${#failed[@]}" -gt 0 ]; then
  printf 'examples/%s failed\n' "${failed[@]}" >&2
  exit 1
fi
# The CI's "examples" job runs this much and no more.
if [ "${1:-}" = --rust-examples ]; then echo 'every Rust example passed'; exit 0; fi

echo '-- sdks/typescript'
(
  cd sdks/typescript
  [ -d node_modules ] || npm ci --silent
  npm run --silent sync
  git diff --exit-code -- wit types
  npm run --silent check
  npm test --silent
)

for ex in examples/ts-*/; do
  echo "-- $ex"
  (cd "$ex" && { [ -d node_modules ] || npm ci --silent; } && npm run --silent build && npm run --silent build:starlingmonkey)
done
# A TypeScript actor and a React page over one contract (docs/build/react.md).
echo '-- examples/react-todos/'
(cd examples/react-todos && { [ -d node_modules ] || npm ci --silent; } && npm run --silent build && npm test --silent)
# Four apps in TypeScript. Their tests build them and start a node, so they need the command.
for app in booking contact-form live-poll short-links; do
  echo "-- examples/$app/"
  (
    cd "examples/$app"
    [ -d node_modules ] || npm ci --silent
    npm run --silent build
    ../../sdks/typescript/node_modules/.bin/tsc --noEmit -p .
    if [ -n "${WASMKEEP_BIN:-}" ]; then npm test --silent; else echo 'built; set WASMKEEP_BIN to run its tests'; fi
  )
done
for ex in examples/c-*/ examples/py-*/ examples/go-*/ examples/d-*/; do
  case $ex in examples/go-std-*) continue ;; esac
  echo "-- $ex"
  "$ex/build.sh"
done
# C and C++ link as components (wasi-sdk's wasm32-wasip2 target): none of the
# C components carries the WASI 0.1 adapter.
echo '-- crates/wasmkeep-server/tests/guests/c-fetch'
crates/wasmkeep-server/tests/guests/c-fetch/build.sh
echo '-- crates/wasmkeep-server/tests/guests/c-stack'
crates/wasmkeep-server/tests/guests/c-stack/build.sh
echo '-- crates/wasmkeep-server/tests/guests/c-front'
crates/wasmkeep-server/tests/guests/c-front/build.sh
for wasm in examples/c-counter/counter.wasm examples/c-chat-room/chat_room.wasm examples/c-jobs/jobs.wasm examples/c-order-steps/order_steps.wasm \
  examples/c-scheduled-job/scheduled-job.wasm \
  examples/c-sharded-kv/sharded_kv.wasm examples/c-todo-front/front.wasm crates/wasmkeep-server/tests/guests/c-fetch/c_fetch.wasm; do
  # Print first: a failed print stops the script (set -e), and only grep's no-match is tolerated.
  printed=$(wasm-tools print "$wasm")
  hits=$(printf '%s\n' "$printed" | grep -c 'wasi_snapshot_preview1' || true)
  if [ "$hits" != 0 ]; then
    echo "$wasm carries the WASI 0.1 adapter" >&2
    exit 1
  fi
done
echo '-- crates/wasmkeep-server/tests/guests/py-fetch'
crates/wasmkeep-server/tests/guests/py-fetch/build.sh
echo '-- crates/wasmkeep-server/tests/guests/py-front'
crates/wasmkeep-server/tests/guests/py-front/build.sh
echo '-- crates/wasmkeep-server/tests/guests/go-fetch'
crates/wasmkeep-server/tests/guests/go-fetch/build.sh
echo '-- crates/wasmkeep-server/tests/guests/go-front'
crates/wasmkeep-server/tests/guests/go-front/build.sh
echo '-- crates/wasmkeep-server/tests/guests/go-patterns'
crates/wasmkeep-server/tests/guests/go-patterns/build.sh
echo '-- crates/wasmkeep-server/tests/guests/ts-fetch'
(cd crates/wasmkeep-server/tests/guests/ts-fetch && { [ -d node_modules ] || npm ci --silent; } && npm run --silent build && npm run --silent build:starlingmonkey)
echo '-- crates/wasmkeep-server/tests/guests/files-ts'
(cd crates/wasmkeep-server/tests/guests/files-ts && { [ -d node_modules ] || npm ci --silent; } && npm run --silent build && npm run --silent build:starlingmonkey)
echo '-- crates/wasmkeep-server/tests/guests/ts-released'
(cd crates/wasmkeep-server/tests/guests/ts-released && { [ -d node_modules ] || npm ci --silent; } && npm run --silent build)
echo '-- bench/channels-room'
(cd bench/channels-room && { [ -d node_modules ] || npm ci --silent; } && npm run --silent build)
# Standard Go: componentize-go ($COMPONENTIZE_GO, or on PATH) and Go 1.27.1+
# ($GO_STD, or go); scripts/install-standard-go.sh installs both, pinned.
if command -v "${COMPONENTIZE_GO:-componentize-go}" >/dev/null 2>&1; then
  for ex in examples/go-std-*/; do
    echo "-- $ex"
    "$ex/build.sh"
  done
  echo '-- crates/wasmkeep-server/tests/guests/go-fetch (standard Go)'
  crates/wasmkeep-server/tests/guests/go-fetch/build-std.sh
  echo '-- crates/wasmkeep-server/tests/guests/go-front, examples/go-todo-front (standard Go)'
  crates/wasmkeep-server/tests/guests/go-front/build-std.sh
  examples/go-todo-front/build-std.sh
  examples/go-scheduled-job/build-std.sh
  echo '-- crates/wasmkeep-server/tests/guests/go-patterns (standard Go)'
  crates/wasmkeep-server/tests/guests/go-patterns/build-std.sh
else
  skip_lang 'standard Go (componentize-go on PATH, Go 1.27.1+)' 'test(go_standard)'
fi
echo '-- crates/wasmkeep-server/tests/guests/d-fetch'
crates/wasmkeep-server/tests/guests/d-fetch/build.sh
# MoonBit: moon, and its core library bundled for wasm (the official
# installer bundles it; some distribution packages do not).
if command -v moon >/dev/null 2>&1 && [ -d "${MOON_HOME:-$HOME/.moon}/lib/core/_build/wasm/release/bundle" ]; then
  for ex in examples/moonbit-*/; do
    echo "-- $ex"
    "$ex/build.sh"
  done
  echo '-- crates/wasmkeep-server/tests/guests/moonbit-fetch'
  crates/wasmkeep-server/tests/guests/moonbit-fetch/build.sh
else
  skip_lang 'MoonBit (moon, with its core bundled: moon bundle --target wasm --release in $MOON_HOME/lib/core)' 'test(moonbit)'
fi
# C#: opt-in (CHECK_CSHARP=1), since the first build restores about 800 MB
# of preview packages into the NuGet cache ($NUGET_PACKAGES, default
# ~/.nuget/packages).
if [ "${CHECK_CSHARP:-}" = 1 ] && command -v dotnet >/dev/null 2>&1; then
  for ex in examples/csharp-*/; do
    echo "-- $ex"
    "$ex/build.sh"
  done
else
  skip_lang 'C# (CHECK_CSHARP=1 with dotnet: restores ~800 MB of packages)' 'test(csharp)'
fi
# Blood and Goose: their tests are ignored here and run in nightly jobs of
# their own, with the compilers scripts/install-blood.sh and install-goose.sh
# pin.
skip_lang 'Blood (the nightly runs it: scripts/install-blood.sh, sdks/blood/README.md)' 'test(=blood)'
skip_lang 'Goose (the nightly runs it: scripts/install-goose.sh, sdks/goose/README.md)' 'test(=goose)'
for ex in examples/zig-*/; do
  echo "-- $ex"
  ZIG="${ZIG:-zig}" "$ex/build.sh"
done
echo '-- crates/wasmkeep-server/tests/guests/zig-fetch'
ZIG="${ZIG:-zig}" crates/wasmkeep-server/tests/guests/zig-fetch/build.sh
echo '-- crates/wasmkeep-server/tests/guests/zig-front'
ZIG="${ZIG:-zig}" crates/wasmkeep-server/tests/guests/zig-front/build.sh
# A call stack that overflows traps, instead of damaging static data.
python3 -I scripts/check-call-stack.py examples/{c,d,zig}-*/*.wasm crates/wasmkeep-server/tests/guests/{c,d,zig}-*/*.wasm

echo '-- every language against the same tests'
WASMKEEP_REQUIRE_LANGS=1 cargo nextest run -p wasmkeep-server --locked -E "$tests" \
  --test languages --test chat --test sharded_kv --test patterns_langs --test jobs_langs --test workflows_ts --test workflows_langs --test workflow_steps --test fetch_langs --test db_langs --test room_langs --test front_langs --test big_room "${threads[@]}"
echo '-- scheduled report contracts in every language'
WASMKEEP_REQUIRE_LANGS=1 cargo nextest run -p wasmkeep-server --locked --lib \
  -E "test(/scheduler_examples::/) and ($tests)" "${threads[@]}"
echo '-- what each language was told is saved, on two nodes, and its files'
WASMKEEP_REQUIRE_LANGS=1 cargo nextest run -p wasmkeep-server --locked --test cluster -E "(test(/^saved_langs/) | test(/^https::scheme_/) | test(/sdk_keeps_files/)) and ($tests)" "${threads[@]}"
echo '-- the connectors from every language (WASMKEEP_TEST_POSTGRES_URL, _MYSQL_URL, _REDIS_URL, _NATS_URL; nothing without)'
WASMKEEP_REQUIRE_LANGS=1 cargo nextest run -p wasmkeep-server --locked --test connect_langs -E "$tests" "${threads[@]}"
echo '-- a counting tree whose nodes are TypeScript, taken over by the released ones'
WASMKEEP_REQUIRE_LANGS=1 cargo nextest run -p wasmkeep-server --locked --test aggregate -E 'test(/^typescript_/)' "${threads[@]}"
echo '-- the todo front, in every language, and the projects wasmkeep new writes (four languages)'
WASMKEEP_REQUIRE_LANGS=1 cargo nextest run -p wasmkeep-cli --locked --test todo_front --test new_project "${threads[@]}"
echo '-- apps whose node dies at every write, in every language that has the test kit'
cargo build -p wasmkeep-cli --locked
for dir in examples/orders examples/shop examples/order-steps examples/todo-front/deaths examples/agent; do
  (cd "$dir" && WASMKEEP_BIN="$root/target/debug/wasmkeep" cargo test --locked)
done
(cd sdks/typescript && WASMKEEP_BIN="$root/target/debug/wasmkeep" npm test --silent -- test-kit)
WASMKEEP_BIN="$root/target/debug/wasmkeep" sdks/python/test/run.sh -k test_kit
(cd sdks/go && WASMKEEP_BIN="$root/target/debug/wasmkeep" go test -count=1 ./testkit)
WASMKEEP_BIN="$root/target/debug/wasmkeep" sdks/c/test/run.sh
WASMKEEP_BIN="$root/target/debug/wasmkeep" sdks/zig/test/run.sh
echo '-- a sharded map whose shards are TypeScript, repaired by the released operator'
WASMKEEP_REQUIRE_LANGS=1 cargo nextest run -p wasmkeep-cli --locked --test shard_restored -E 'test(/^typescript_/)' "${threads[@]}"
echo '-- an open page of a big room that is put back, whose room is TypeScript, then Rust'
WASMKEEP_REQUIRE_LANGS=1 cargo nextest run -p wasmkeep-cli --locked --test numbers_restored -E 'test(/^rooms::/)' "${threads[@]}"
