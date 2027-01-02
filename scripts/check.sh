#!/usr/bin/env bash
# Quick checks follow changed files; --full is the local pre-merge code gate.
# --s3 runs the suites gated on an S3 bucket (moto unless WASMKEEP_TEST_S3_BUCKET
# and the AWS_* variables already name one). --connect runs the suites gated
# on a PostgreSQL (scripts/connect-suites.sh: the database
# WASMKEEP_TEST_POSTGRES_URL names, or one it starts with docker or podman,
# else listed as not run). --deep runs every simulation
# for CHECK_DEEP_SEEDS seeds (20,000 by default), one at a time, in release
# mode at low priority (about half an hour at 20,000 on an 8-core desktop:
# about 11 s of tests at 200 seeds), logging to target/deep/.
# WASMKEEP_TEST_THREADS=N caps the threads of every nextest run here, the
# S3 suites and the languages included (--test-threads N), for a loaded or small machine; unset, nextest picks.
# Whatever a run does not cover is listed at the end under "not run", so a
# green run says what it skipped.
# The guest SDKs' own unit tests (TypeScript, Python, Go, C, D, MoonBit) run when their files change (or with --full),
# each skipped with a note when its toolchain is missing.
set -euo pipefail
cd "$(dirname "$0")/.."
full=false
s3=false
connect=false
deep=false
for arg in "$@"; do
  case "$arg" in
    --full) full=true ;;
    --s3) s3=true ;;
    --connect) connect=true ;;
    --deep) deep=true ;;
    *) echo "usage: $0 [--full] [--s3] [--connect] [--deep] (WASMKEEP_TEST_THREADS=N caps nextest's threads)" >&2; exit 2 ;;
  esac
done
threads=()
if [ -n "${WASMKEEP_TEST_THREADS:-}" ]; then
  case "$WASMKEEP_TEST_THREADS" in
    *[!0-9]*|0*) echo 'WASMKEEP_TEST_THREADS must be a positive integer' >&2; exit 2 ;;
  esac
  threads=(--test-threads "$WASMKEEP_TEST_THREADS")
  # The child runners (the S3 suites, the languages) read the same cap.
  export WASMKEEP_TEST_THREADS
fi
not_run=()
skip() { echo "skipped: $*"; not_run+=("$*"); }
base=$(git merge-base HEAD "${CHECK_BASE:-origin/main}") || {
  echo 'Cannot determine check base; fetch origin/main or set CHECK_BASE.' >&2; exit 1;
}
mapfile -d '' -t changed < <(git diff --name-only -z "$base"; git ls-files --others --exclude-standard -z)
step() { printf '\n== %s\n' "$*"; }
# Check staged blobs as well as every introduced commit, including leaks removed
# in a later commit. The light check also scans unstaged/untracked changed files.
step 'publication paths'
python3 -I scripts/check-benchmark-paths.py
python3 -I scripts/check-benchmark-paths.py --range "$base..HEAD"
python3 -I scripts/check-docs.py "${changed[@]}"
# Every metric the server serves is on the metrics reference, and none else.
step 'metrics reference'
python3 -I scripts/check-metrics-reference.py
# Packages carry WIT copies; check missing, extra and changed files too.
step 'WIT copies'
python3 -I scripts/sync-wit.py --check
step 'embedded scheduler inputs'
python3 -I scripts/build-scheduler.py inputs
# A tag's release text is its version's part of docs/changelog/X.Y.md
# (release.yml): a version bump writes it in the same change.
step 'release notes'
version=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
[ -n "$(./scripts/release-notes.sh "$version")" ] || {
  echo "docs/changelog/${version%.*}.md has no notes of $version, the workspace version" >&2; exit 1;
}
# Reminders, never a failure: the index is read on GitHub, whose mobile app may
# not open a long page, and docs/about/releasing.md says how long the notes of a
# change are. A minor version's page has every patch and no limit.
for page in CHANGELOG.md docs/changelog/unreleased.md; do
  max=14000
  [ "$page" = CHANGELOG.md ] || max=8000
  size=$(wc -c < "$page")
  [ "$size" -le "$max" ] || echo "warning: $page is $size bytes, over $max: see \"The changelog\" in docs/about/releasing.md"
done
# The SDKs carry the server's version: a manifest left behind by a bump
# would be released under another number than the binary's.
step 'one version'
python3 -I scripts/check-versions.py
# Every SDK behaves the same: each reads the shared vectors, or an issue says why not.
step 'shared vectors'
python3 -I scripts/check-vectors.py
# A test that leaves itself out says so, or scripts/skips.txt says who runs it.
step 'tests left out'
python3 -I scripts/check-skips.py
# The toolchain image pins the tools CI builds the examples with.
step 'toolchain image pins'
python3 -I scripts/check-toolchain.py
# SQLite is upstream's, and the advisories are read for its version.
step 'vendored SQLite'
python3 -I scripts/vendored.py check

# Keep the synchronous storage and actor runtime below the server's networking
# and cluster layers. Check declared dependencies before feature unification.
step 'crate layering'
python3 -I - <<'PYTHON'
from pathlib import Path
import re
import tomllib

workspace = tomllib.loads(Path('Cargo.toml').read_text())['workspace']['dependencies']
for crate in ('wasmkeep-runtime', 'wasmkeep-storage'):
    root = Path('crates') / crate
    manifest = tomllib.loads((root / 'Cargo.toml').read_text())
    tables = [manifest, *manifest.get('target', {}).values()]
    tokio_names = set()
    for table in tables:
        for section in ('dependencies', 'build-dependencies'):
            for name, spec in table.get(section, {}).items():
                spec = {'version': spec} if isinstance(spec, str) else spec
                inherited = workspace.get(name, {}) if spec.get('workspace') else {}
                inherited = {'version': inherited} if isinstance(inherited, str) else inherited
                package = spec.get('package', inherited.get('package', name))
                if package in ('hyper', 'hyper-util', 'wasmkeep-server', 'wasmkeep-cluster'):
                    raise SystemExit(f'{crate}: forbidden dependency {package}')
                if package == 'tokio':
                    tokio_names.add(name)
                    features = set(spec.get('features', [])) | set(inherited.get('features', []))
                    if features & {'net', 'full'}:
                        raise SystemExit(f'{crate}: tokio networking feature {features}')
    for features in manifest.get('features', {}).values():
        for feature in features:
            dependency, _, enabled = feature.partition('/')
            if dependency.rstrip('?') in tokio_names and enabled in ('net', 'full'):
                raise SystemExit(f'{crate}: forbidden feature {feature}')
    for source in (root / 'src').rglob('*.rs'):
        if re.search(r'\btokio\s*::\s*net\b', source.read_text()):
            raise SystemExit(f'{source}: tokio::net belongs in the server')
PYTHON

rust=false; everything=false; simulation=false; scripts=false; preflight=false
measure=false; nodes=false; clock=false
workflows=false; room_harness=false; ledger_check=false; channels_check=false
channels_room=false; shard_check=false; agg_check=false; metrics_delta=false; speed=false
packages=(); sdk_ts=false; sdk_py=false; sdk_go=false; sdk_c=false; sdk_zig=false; sdk_d=false; sdk_moonbit=false
for path in "${changed[@]}"; do
  case "$path" in
    # Text, as scripts/ci-changes.sh has it: no Rust test reads these.
    vendor/*.md|sdks/*/README.md|examples/*/README.md) ;;
    Cargo.toml|Cargo.lock|vendor/*|rust-toolchain.toml|.cargo/*|examples/*|sdks/*|wit/*|crates/wasmkeep-wit/*)
      rust=true; everything=true ;;
    crates/*/*|bench/compare/*|bench/roomload/*|bench/ledgerload/*|bench/shardload/*|bench/aggload/*)
      rust=true
      dir=$(cut -d/ -f1-2 <<<"$path")
      if [ ! -f "$dir/Cargo.toml" ]; then everything=true; continue; fi
      name=$(sed -n 's/^name *= *"\([^"]*\)"/\1/p' "$dir/Cargo.toml" | head -n 1)
      if [ -n "$name" ]; then packages+=("$name"); else everything=true; fi ;;
  esac
  case "$path" in
    # The simulations build wasmkeep-sim and wasmkeep-cluster only.
    sim/*|crates/wasmkeep-cluster/*|Cargo.toml|Cargo.lock)
      simulation=true ;;
  esac
  case "$path" in scripts/*|.github/actions/deploy/*|docs/deploy/from-github.md) scripts=true ;; esac
  case "$path" in .github/workflows/*) workflows=true ;; esac
  case "$path" in
    sdks/typescript/*) sdk_ts=true ;;
    sdks/python/*) sdk_py=true ;;
    sdks/go/*) sdk_go=true ;;
    sdks/c/*) sdk_c=true ;;
    sdks/zig/*) sdk_zig=true ;;
    sdks/test-kit-story.txt|sdks/test-kit-fake.py) sdk_ts=true; sdk_py=true; sdk_go=true; sdk_c=true; sdk_zig=true ;;
    sdks/d/*) sdk_d=true ;;
    sdks/moonbit/*) sdk_moonbit=true ;;
    # Read by the tests of each.
    crates/wasmkeep-sdk/src/*vectors.txt) sdk_ts=true; sdk_py=true; sdk_go=true; sdk_c=true ;;
    # The fake host the D and MoonBit body tests run under.
    sdks/test/*) sdk_d=true; sdk_moonbit=true ;;
  esac
  case "$path" in bench/*.sh) preflight=true ;; esac
  case "$path" in bench/measure*.py|bench/measure/*|bench/rivet/*|bench/test_measure.py) measure=true ;; esac
  case "$path" in bench/nodes.py|bench/idle-requests.py|bench/test_nodes.py) nodes=true ;; esac
  case "$path" in bench/kill/clock.c|bench/kill/node.py|bench/test_clock.py) clock=true ;; esac
  case "$path" in bench/ledger_check.py|bench/test_ledger_check.py|bench/kill/pairs.py|bench/kill/pairs_check.py|bench/kill/collect.py|bench/kill/rule.py|bench/test_pairs_check.py|bench/kill/check.py|bench/kill/tenures_check.py|bench/test_tenures_check.py|bench/kill/relay.py|bench/test_relay.py|bench/kill/uploads.py|bench/test_uploads.py|bench/kill/apps.py|bench/kill/apps_check.py|bench/test_apps_check.py|bench/kill/live.py|bench/kill/live_check.py|bench/kill/upgrade.sh|bench/test_live_check.py|bench/kill/unused.py|bench/test_unused.py|bench/kill/recorded/*) ledger_check=true ;; esac
  case "$path" in bench/kill/gated.py|bench/kill/gated_check.py|bench/kill/live_local.py|bench/test_gated_check.py|bench/kill/trouble.py|bench/kill/trouble_check.py|bench/test_trouble_check.py) ledger_check=true ;; esac
  case "$path" in bench/channels_check.py|bench/test_channels_check.py) channels_check=true ;; esac
  case "$path" in bench/shardcheck.py|bench/test_shardcheck.py|bench/shardwindow.py|bench/test_shardwindow.py) shard_check=true ;; esac
  case "$path" in bench/metrics_delta.py|bench/test_metrics_delta.py) metrics_delta=true ;; esac
  case "$path" in bench/aggcheck.py|bench/test_aggcheck.py) agg_check=true ;; esac
  case "$path" in bench/speed.py|bench/test_speed.py) speed=true ;; esac
  case "$path" in bench/*.mjs|bench/test/*|bench/channelsload/*|sdks/typescript/src/room-*|sdks/typescript/src/channels-client.ts) room_harness=true ;; esac
  case "$path" in bench/channels-room/*) channels_room=true ;; esac
  if [[ "$path" == *.sh && -f "$path" ]]; then bash -n "$path"; fi
done

if $full; then
  ./scripts/doctor.sh
elif $rust; then
  ./scripts/doctor.sh --rust-tests
elif $simulation || $preflight; then
  ./scripts/doctor.sh --rust
fi
# A workflow GitHub cannot load starts no job at all, so no check reports
# it: lint the workflows here (actionlint finds a duplicate key, an unknown
# context, a job that needs a missing one).
if $full || $workflows; then
  if command -v actionlint >/dev/null; then
    step 'workflows (actionlint)'; actionlint -shellcheck= .github/workflows/*.yml
  else
    skip 'the workflow lint (actionlint not installed)'
  fi
fi
if $full || $scripts; then
  step 'script tests'
  for test in scripts/test_*.py; do python3 -I "$test"; done
fi
if $full || $measure; then python3 -I bench/test_measure.py; fi
if $full || $nodes; then python3 -I bench/test_nodes.py; fi
if $full || $clock; then python3 -I bench/test_clock.py; fi
# The ledger checker's own test, on synthetic logs, and those of the test that
# kills a node and its witness together, of the one with old tenures and starts, of
# the one with apps that begin with this version, and of the relays: the one that cuts a network, and the one that holds uploads.
if $full || $ledger_check; then
  step 'ledger checker test'
  python3 -I bench/test_ledger_check.py
  python3 -I bench/test_pairs_check.py
  python3 -I bench/test_tenures_check.py
  python3 -I bench/test_relay.py
  python3 -I bench/test_uploads.py
  python3 -I bench/test_apps_check.py
  python3 -I bench/test_live_check.py
  python3 -I bench/test_gated_check.py
  python3 -I bench/test_trouble_check.py
  python3 -I bench/test_unused.py
fi
# The sharded store's checker test, on synthetic logs and a fake node.
if $full || $shard_check; then
  step 'shard checker test'
  python3 -I bench/test_shardcheck.py
  python3 -I bench/test_shardwindow.py
fi
# The per-step metrics comparison's test, on synthetic metrics pages.
if $full || $metrics_delta; then
  step 'metrics delta test'
  python3 -I bench/test_metrics_delta.py
fi
# The aggregation tree's checker test, on synthetic logs and a fake front.
if $full || $speed; then python3 -I bench/test_speed.py; fi
if $full || $agg_check; then
  step 'aggregation checker test'
  python3 -I bench/test_aggcheck.py
fi
# The channels checker's own test, on synthetic generator files.
if $full || $channels_check; then
  step 'channels checker test'
  python3 -I bench/test_channels_check.py
fi
# The channels bench app's routing tests (its build is CI's, with the examples).
if $full || $channels_room; then
  if [ -d sdks/typescript/node_modules ]; then step 'channels bench app tests'; node --test bench/channels-room/test/*.test.mjs
  else skip 'the channels bench app tests (run npm ci in sdks/typescript)'; fi
fi
# The room harness's own tests (bench/test) run against a mocked transport,
# with the TypeScript SDK's esbuild; the real-node smoke stays
# scripts/check-room-bench.py.
if $full || $room_harness; then
  if [ -d sdks/typescript/node_modules ]; then step 'room harness tests'; node --test bench/test/*.test.mjs
  else skip 'the room harness tests (run npm ci in sdks/typescript)'; fi
fi
if $full || $sdk_ts || $sdk_py || $sdk_go || $sdk_c || $sdk_zig || $sdk_d || $sdk_moonbit; then
  step 'SDK unit tests'
  if $full || $sdk_ts; then
    if [ -d sdks/typescript/node_modules ]; then (cd sdks/typescript && npm test --silent)
    else skip 'TypeScript (run npm ci in sdks/typescript)'; fi
  fi
  if $full || $sdk_py; then sdks/python/test/run.sh; fi
  # The C SDK's pure parts and clients, natively (the Zig SDK wraps them).
  if $full || $sdk_c; then
    sdks/c/test/run.sh
    # The request-body reader over fake WASI imports, with generated declarations.
    if command -v wit-bindgen >/dev/null 2>&1; then sdks/c/test/run-http.sh
    else skip 'the C SDK body tests (wit-bindgen not installed)'; fi
  fi
  # The Zig SDK's clients over the C SDK, natively.
  if [ -f sdks/zig/test/run.sh ] && { $full || $sdk_c || $sdk_zig; }; then
    # $ZIG may hold a command and its arguments (ZIG="python -m ziglang"), as sdks/zig/test/run.sh reads it.
    # shellcheck disable=SC2086
    if ${ZIG:-zig} version >/dev/null 2>&1; then sdks/zig/test/run.sh
    else skip 'Zig (no zig on PATH, and ZIG does not run)'; fi
  fi
  # The D and MoonBit request-body readers, built as core modules and run
  # under Node against a fake host (sdks/test/fake-http.mjs).
  if $full || $sdk_d; then
    if command -v ldc2 >/dev/null 2>&1 && command -v clang >/dev/null 2>&1 \
      && command -v wit-bindgen >/dev/null 2>&1 && command -v node >/dev/null 2>&1; then sdks/d/test/run.sh
    else skip 'the D SDK body tests (ldc2, clang, wit-bindgen and node)'; fi
  fi
  if $full || $sdk_moonbit; then
    if command -v moon >/dev/null 2>&1 && [ -d "${MOON_HOME:-$HOME/.moon}/lib/core/_build/wasm/release/bundle" ] \
      && command -v wit-bindgen >/dev/null 2>&1 && command -v wasm-tools >/dev/null 2>&1 \
      && command -v node >/dev/null 2>&1; then sdks/moonbit/test/run.sh
    else skip 'the MoonBit SDK body tests (moon with its core bundled for wasm, wit-bindgen, wasm-tools and node)'; fi
  fi
  if $full || $sdk_go; then
    # The generated bindings (internal/gen) read the host's pointers out of
    # linear memory, which vet's unsafeptr check flags by design.
    # shellcheck disable=SC2046 # package paths, one word each
    if command -v go >/dev/null 2>&1; then (cd sdks/go && go vet $(go list ./... | grep -v /internal/gen/) && go vet -unsafeptr=false ./internal/gen/... && GOOS=wasip1 GOARCH=wasm go vet ./wasmkeep && go test ./...)
    else skip 'Go (go not installed)'; fi
  fi
fi
if $full || $rust || $simulation; then
  step fmt; cargo fmt --all --check
  step clippy; cargo clippy --workspace --all-targets --locked -- -D warnings
  # As a front builds it: the workspace turns the feature on for every build.
  step 'clippy (the SDK without its actor feature)'
  cargo clippy -p wasmkeep-sdk --lib --no-default-features --locked -- -D warnings
fi
if $full || $rust; then
  step tests
  if $full; then
    cargo nextest run --workspace --locked --no-fail-fast "${threads[@]}"
    # The cluster suite and the unit tests again as the next minor release,
    # every format it gates in force (scripts/next-release-suites.sh); the
    # TLS copy runs so in CI.
    step 'cluster suite and unit tests as the next release'
    ./scripts/next-release-suites.sh --lib --bins --test cluster
    skip 'the cluster suite over TLS as the next release (CI)'
  else
    # The cluster suite over TLS repeats the cluster suite on another
    # transport: --full only.
    if $everything; then
      filter='all()'
    else
      mapfile -t packages < <(printf '%s\n' "${packages[@]}" | sort -u)
      filter=$(printf 'rdeps(%s) | ' "${packages[@]}")
      filter="(${filter% | })"
    fi
    cargo nextest run --workspace --locked --no-fail-fast -E "$filter - binary(cluster_over_tls)" "${threads[@]}"
    skip 'the cluster suite over TLS (cluster_over_tls): --full'
  fi
elif $preflight; then
  cargo nextest run -p wasmkeep-compare --test preflight --locked "${threads[@]}"
fi
# Every simulation, ADR 0034's split batched model included; new
# madsim_*.rs suites join this 200-seed gate and the deep sweep
# automatically.
gate_sims=()
for test in sim/tests/madsim_*.rs; do
  [ -e "$test" ] || continue
  gate_sims+=(--test "$(basename "$test" .rs)")
done
if $full || $simulation; then
  # The simulation tests compile only under --cfg madsim: the workspace
  # clippy above does not see them.
  step 'clippy (simulations)'
  RUSTFLAGS='--cfg madsim' cargo clippy -p wasmkeep-sim --locked --all-targets --target-dir target/madsim -- -D warnings
  step 'simulations (200 seeds)'
  RUSTFLAGS='--cfg madsim' WASMKEEP_SIM_SEEDS=200 cargo test -p wasmkeep-sim --locked --target-dir target/madsim --lib "${gate_sims[@]}"
fi
if $deep; then
  seeds=${CHECK_DEEP_SEEDS:-20000}
  step "simulations ($seeds seeds, release, one at a time)"
  mkdir -p target/deep
  log="target/deep/$(date -u +%Y%m%dT%H%M%SZ)-$(git rev-parse --short HEAD)-$seeds.log"
  # A failing suite does not stop the sweep: every suite runs, then the
  # failures are listed and the run exits non-zero (pipefail sees cargo's
  # status through tee).
  deep_failed=()
  for test in sim/tests/madsim_*.rs; do
    [ -e "$test" ] || continue
    name=$(basename "$test" .rs)
    started=$(date +%s)
    status=0
    RUSTFLAGS='--cfg madsim' WASMKEEP_SIM_SEEDS=$seeds nice -n 19 \
      cargo test -p wasmkeep-sim --locked --release --target-dir target/madsim-release \
      --test "$name" -- --nocapture --test-threads 1 2>&1 | tee -a "$log" || status=$?
    [ "$status" -eq 0 ] || deep_failed+=("$name")
    echo "deep: $name $seeds seeds in $(( $(date +%s) - started )) s (exit $status)" | tee -a "$log"
  done
  echo "deep: log in $log"
  if [ "${#deep_failed[@]}" -gt 0 ]; then
    echo "deep: failed: ${deep_failed[*]}" | tee -a "$log" >&2
    exit 1
  fi
fi
if $s3; then
  step 'S3 suites'
  ./scripts/s3-suites.sh
elif $full || $rust; then
  skip 'the S3 suites (s3, failover, cluster_tls, cluster_status, deploy_config, cluster_diagnose, actor_list, serve_project, cluster files/assets/feed): --s3'
fi
if $connect; then
  step 'PostgreSQL suites'
  connect_skipped=$(mktemp)
  CONNECT_SKIPPED="$connect_skipped" ./scripts/connect-suites.sh
  while IFS= read -r line; do not_run+=("$line"); done < "$connect_skipped"
  rm -f "$connect_skipped"
elif $full || $rust; then
  skip 'the PostgreSQL suites (the connector): --connect'
fi
# The feed's PostgreSQL target tests, wherever the nextest run above selects
# the CLI, pass without a database when the variable is unset: say so.
if { $full || $rust; } && [ -z "${WASMKEEP_TEST_POSTGRES_URL:-}" ]; then
  skip "the feed's PostgreSQL target tests, where selected (WASMKEEP_TEST_POSTGRES_URL unset)"
fi
if $full; then
  # Every example and every language against the same tests, as the CI's
  # "examples" and "languages" jobs run them; skipped only on request
  # (CHECK_SKIP_LANGS=1), and then listed as not run.
  if [ "${CHECK_SKIP_LANGS:-}" = 1 ]; then
    skip 'the examples and every language (CHECK_SKIP_LANGS=1)'
  else
    step 'examples and languages'
    langs_skipped=$(mktemp)
    LANGUAGES_SKIPPED="$langs_skipped" ./scripts/languages.sh
    while IFS= read -r line; do not_run+=("$line"); done < "$langs_skipped"
    rm -f "$langs_skipped"
  fi
  step 'Rust SDK package'; ./scripts/package-rust-sdk.sh --allow-dirty >/dev/null
  msrv=$(sed -n 's/^rust-version = "\([^"]*\)"/\1/p' Cargo.toml)
  step MSRV; cargo +"$msrv" check --workspace --all-targets --locked
  step dependencies; cargo deny check; ./scripts/licenses.sh >/dev/null
  cargo deny --manifest-path vendor/upstream/Cargo.toml --config deny.toml check
  step 'CLI reference'; ./scripts/cli-reference.sh --check
  step 'docs site'; ./scripts/docs-site.sh >/dev/null
fi
# Never covered here: other operating systems and architectures, the LTX
# conformance against the Go implementation, and a soak against a real
# bucket.
if $full; then
  not_run+=('other platforms, LTX Go conformance, real-bucket soak')
fi
if [ "${#not_run[@]}" -gt 0 ]; then
  step 'not run'
  printf -- '- %s\n' "${not_run[@]}"
fi
step 'selected checks passed'
