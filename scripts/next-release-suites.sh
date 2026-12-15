#!/usr/bin/env bash
# The cluster suites (crates/wasmkeep-server/tests/cluster/ and its TLS
# copy, cluster_over_tls) as the next minor release: every node of this
# checkout reports the next minor version, so a fresh app's upgrade floor
# is created there and every format gated on it is in force. A format a
# release turns on (the removal of ended actors' records at 0.15, ADR 0054)
# is otherwise first run by the ordinary suites when the release's pull
# request bumps the workspace version, and a test it breaks then blocks the
# release. The build uses the test-only cargo feature `test-version` of
# wasmkeep-cluster and WASMKEEP_TEST_VERSION (see its build.rs): the nodes
# report `<next>+test.<commit>`. No other suite is run this way: the deploy
# writers, the CLI and the unit tests compare against this build's version
# as well, and the cluster suites are where nodes meet a gated format.
#
# NEXT_RELEASE_VERSION=X.Y.Z overrides the version (default: the workspace
# version's next minor, X.(Y+1).0, and never below 0.17.0: while 0.16 is
# built, the suites run as 0.17.0, so a format 0.16 turns on is in force
# too). Arguments go to nextest after the
# suites' own: `--test cluster` alone runs one copy, and `--partition
# hash:1/3` or `--profile pr` work as in any run. WASMKEEP_TEST_THREADS=N
# caps nextest's threads, as in scripts/check.sh.
#
# Usage: scripts/next-release-suites.sh [nextest arguments...]
set -euo pipefail
cd "$(dirname "$0")/.."
version=$(sed -n '/^\[workspace.package\]/,/^\[/s/^version = "\(.*\)"/\1/p' Cargo.toml)
[[ $version =~ ^([0-9]+)\.([0-9]+)\.[0-9]+$ ]] || {
  echo "the workspace version '$version' is not X.Y.Z" >&2; exit 2; }
default_next=${BASH_REMATCH[1]}.$((BASH_REMATCH[2] + 1)).0
# Never below 0.17.0 (0.16 is being built; its formats are in force there).
if [ "$(printf '%s\n0.17.0\n' "$default_next" | sort -V | tail -1)" = 0.17.0 ]; then
  default_next=0.17.0
fi
next=${NEXT_RELEASE_VERSION:-$default_next}
[[ $next =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || {
  echo "NEXT_RELEASE_VERSION '$next' is not X.Y.Z" >&2; exit 2; }
suites=(--test cluster --test cluster_over_tls)
for arg in "$@"; do
  # A `--test` given (`--test NAME` or `--test=NAME`) chooses the suites.
  case "$arg" in --test|--test=*) suites=() ;; esac
done
threads=()
if [ -n "${WASMKEEP_TEST_THREADS:-}" ]; then
  threads=(--test-threads "$WASMKEEP_TEST_THREADS")
fi
echo "the cluster suites as $next (this checkout is $version)"
WASMKEEP_TEST_VERSION=$next cargo nextest run -p wasmkeep-server --locked \
  --features wasmkeep-cluster/test-version "${suites[@]}" "${threads[@]}" "$@"
