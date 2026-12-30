#!/usr/bin/env bash
# The cluster suites (crates/wasmkeep-server/tests/cluster/ and its TLS
# copy, cluster_over_tls) and the unit tests of the cluster, server and CLI
# crates as the next minor release: every node of this
# checkout reports the next minor version, so a fresh app's upgrade floor
# is created there and every format gated on it is in force. A format a
# release turns on (the removal of ended actors' records at 0.15, ADR 0054)
# is otherwise first run by the ordinary suites when the release's pull
# request bumps the workspace version, and a test it breaks then blocks the
# release. The build uses the test-only cargo feature `test-version` of
# wasmkeep-cluster and WASMKEEP_TEST_VERSION (see its build.rs): the nodes
# report `<next>+test.<commit>`. The unit tests are in it because some hold
# a constant against this build's version (a form still to come names a
# later release), and would otherwise fail first on the release's pull
# request too. A test there reads the version from wasmkeep_cluster
# (`VERSION`, `this_minor`), never from CARGO_PKG_VERSION, which stays.
#
# NEXT_RELEASE_VERSION=X.Y.Z overrides the version (default: the workspace
# version's next minor, X.(Y+1).0). `after-next` is X.(Y+2).0: the release
# commit of X.(Y+1).0 is the first that CI runs as that, so the nightly does it
# before. In that mode run the whole workspace, since integration
# binaries outside the cluster suites also depend on the floor.
# Arguments go to nextest after the defaults. `--test cluster` runs one
# copy, `--lib --bins` the unit tests. `--partition hash:1/3` and
# `--profile pr` work as in any run. WASMKEEP_TEST_THREADS=N
# caps nextest's threads, as in scripts/check.sh.
#
# Usage: scripts/next-release-suites.sh [nextest arguments...]
set -euo pipefail
cd "$(dirname "$0")/.."
version=$(sed -n '/^\[workspace.package\]/,/^\[/s/^version = "\(.*\)"/\1/p' Cargo.toml)
[[ $version =~ ^([0-9]+)\.([0-9]+)\.[0-9]+$ ]] || {
  echo "the workspace version '$version' is not X.Y.Z" >&2; exit 2; }
default_next=${BASH_REMATCH[1]}.$((BASH_REMATCH[2] + 1)).0
after_next=${BASH_REMATCH[1]}.$((BASH_REMATCH[2] + 2)).0
next=${NEXT_RELEASE_VERSION:-$default_next}
packages=(-p wasmkeep-cluster -p wasmkeep-server -p wasmkeep-cli)
suites=(--lib --bins --test cluster --test cluster_over_tls)
scope="the cluster suites and unit tests"
if [ "$next" = after-next ]; then
  next=$after_next
  packages=(--workspace)
  suites=()
  scope="the workspace"
fi
[[ $next =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || {
  echo "NEXT_RELEASE_VERSION '$next' is not X.Y.Z" >&2; exit 2; }
for arg in "$@"; do
  # A target given (`--test NAME`, `--test=NAME`, `--lib`, `--bins`) chooses
  # what runs.
  case "$arg" in --test|--test=*|--lib|--bins) suites=() ;; esac
done
threads=()
if [ -n "${WASMKEEP_TEST_THREADS:-}" ]; then
  threads=(--test-threads "$WASMKEEP_TEST_THREADS")
fi
echo "$scope as $next (this checkout is $version)"
WASMKEEP_TEST_VERSION=$next cargo nextest run --locked \
  "${packages[@]}" \
  --features wasmkeep-cluster/test-version "${suites[@]}" "${threads[@]}" "$@"
